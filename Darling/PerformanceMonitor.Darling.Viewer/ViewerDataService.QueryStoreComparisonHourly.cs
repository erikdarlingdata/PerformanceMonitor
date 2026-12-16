/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #11493: splits one wide window <c>(lo, hi]</c> of the Query Store comparison into the whole hours the per-id hourly rollup
/// (<c>collect.query_store_comparison_hourly</c>, V361) answers and the ranges of the wide table that answer the rest. A rollup hour <c>h</c>
/// holds the wide rows with <c>collection_time</c> in <c>[h, h+1h)</c>, so only a whole hour inside <c>(lo, hi]</c> can be read from it:
/// the first candidate is <c>floor(lo) + 1h</c> and never <c>ceil(lo)</c>, because a row stamped exactly at an on-the-hour <c>lo</c> is outside
/// the window (<c>collection_time &gt; lo</c>) and the hour that starts at <c>lo</c> holds it. The last candidate ends at <c>floor(hi)</c>.
/// With no valid hour the caller keeps the wide read as it is.
/// </summary>
internal static class QueryStoreComparisonHourlyEdges
{
    /// <summary>A stretch of <c>collection_time</c> the wide table answers. A window's first range starts at <c>lo</c> (exclusive) and its last
    /// ends at <c>hi</c> (inclusive); every other bound is an hour boundary, where a range ends exclusive and the next starts inclusive.</summary>
    internal readonly record struct WideRange(DateTime Start, bool StartInclusive, DateTime End, bool EndInclusive);

    /// <summary><see cref="SummaryHours"/> come from the hourly rollup, <see cref="SummaryDays"/> (whole UTC days, #11493) from the daily table, <see cref="WideRanges"/> (ascending, never touching) from the wide table.
    /// A day's 24 hours are in neither <see cref="SummaryHours"/> nor the wide ranges.</summary>
    internal sealed record Plan(IReadOnlyList<DateTime> SummaryHours, IReadOnlyList<WideRange> WideRanges, IReadOnlyList<DateTime>? SummaryDays = null);

    /// <summary>
    /// Moves the days the daily table holds out of <paramref name="plan"/>'s hours (#11493). A day is taken only when all 24 of its hours are in the plan's hours, so the
    /// daily rows can only stand in for hours the hourly rollup answers for this window already, and the window's wide ranges are the plan's own. With no such day the plan is returned as it is.
    /// </summary>
    internal static Plan WithDays(Plan plan, IEnumerable<DateTime> validDays)
    {
        var hours = new HashSet<DateTime>(plan.SummaryHours.Select(FloorHour));
        var days = new List<DateTime>();
        foreach (var day in validDays.Select(d => d.Date).Distinct().OrderBy(d => d))
        {
            var dayHours = Enumerable.Range(0, 24).Select(i => DateTime.SpecifyKind(day.AddHours(i), DateTimeKind.Unspecified)).ToList();
            if (dayHours.All(hours.Contains))
            {
                days.Add(DateTime.SpecifyKind(day, DateTimeKind.Unspecified));
                dayHours.ForEach(h => hours.Remove(h));
            }
        }

        return days.Count == 0 ? plan : new Plan(plan.SummaryHours.Where(h => hours.Contains(FloorHour(h))).ToList(), plan.WideRanges, days);
    }

    /// <summary>The whole hour at or before <paramref name="value"/>, as an unspecified-kind time.</summary>
    internal static DateTime FloorHour(DateTime value) =>
        new(value.Ticks - value.Ticks % TimeSpan.TicksPerHour, DateTimeKind.Unspecified);

    /// <summary>The first hour the rollup may answer for the window starting after <paramref name="lo"/>: <c>floor(lo) + 1h</c>.</summary>
    internal static DateTime FirstCandidateHour(DateTime lo) => FloorHour(lo).AddHours(1);

    /// <summary>The first hour the rollup may NOT answer for the window ending at <paramref name="hi"/>: <c>floor(hi)</c>. The hour that starts
    /// at an on-the-hour <c>hi</c> is read from the wide table, as its rows at exactly <c>hi</c> are inside the window.</summary>
    internal static DateTime EndCandidateHour(DateTime hi) => FloorHour(hi);

    /// <summary>
    /// Splits <c>(lo, hi]</c>. <paramref name="validHours"/> are the hours the ledger says the rollup holds exactly for this window
    /// (<see cref="ViewerDataService.ComparisonValidHoursSql"/>). Returns null when none of them lies in <c>[floor(lo)+1h, floor(hi))</c>: the
    /// window is then read as it is today.
    /// </summary>
    internal static Plan? Segment(DateTime lo, DateTime hi, IEnumerable<DateTime> validHours)
    {
        var valid = new HashSet<DateTime>(validHours.Select(FloorHour));
        var first = FirstCandidateHour(lo);
        var last = EndCandidateHour(hi);
        var summary = new List<DateTime>();
        var ranges = new List<WideRange>();

        var inWide = true;
        var runStart = lo;
        var runStartInclusive = false;
        for (var hour = first; hour < last; hour = hour.AddHours(1))
        {
            if (valid.Contains(hour))
            {
                if (inWide)
                {
                    ranges.Add(new WideRange(runStart, runStartInclusive, hour, EndInclusive: false));
                    inWide = false;
                }

                summary.Add(hour);
            }
            else if (!inWide)
            {
                runStart = hour;
                runStartInclusive = true;
                inWide = true;
            }
        }

        if (summary.Count == 0)
        {
            return null;
        }

        /* The trailing stretch: the open run if the last candidate hour was not valid, else [floor(hi), hi]. */
        ranges.Add(inWide ? new WideRange(runStart, runStartInclusive, hi, EndInclusive: true) : new WideRange(last, true, hi, true));
        return new Plan(summary, ranges);
    }
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The hours of <c>[$2, $3)</c> the comparison's hourly rollup holds exactly for a window whose first-execution bounds are <c>$4 - margin</c>
    /// and <c>$5 + slack</c> (#11493): hours in the compose stamp's hours table whose pair for server <c>$1</c> is absent (an hour with no wide row for
    /// the server, valid and empty) or has <c>cmp_built_seq</c> equal to <c>late_seq</c> (a NULL one is never equal: an old build wrote the pair, or the rollup insert
    /// failed), <c>cmp_fe_min</c> at or above the window's lower first-execution bound and <c>cmp_fe_max</c> at or below its upper one. A pair with no rolled row has
    /// NULL for both and passes. The window's arms of the wide read keep exactly those two bounds, so the hour holds no row the wide read would drop.
    /// </summary>
    internal static string ComparisonValidHoursSql(TimeSpan edgeMargin) => $@"
SELECT h.hour
FROM collect.query_store_compose_stamp_hours AS h
WHERE h.hour >= $2
AND   h.hour < $3
AND   NOT EXISTS
      (
          SELECT 1
          FROM collect.query_store_compose_stamp_built AS b
          WHERE b.server_id = $1
          AND   b.hour = h.hour
          AND   (   b.cmp_built_seq IS DISTINCT FROM b.late_seq
                 OR b.cmp_fe_min < $4::timestamp - {QueryStoreIntervalWide.EdgeMarginSqlFor(edgeMargin)}
                 OR b.cmp_fe_max > $5::timestamp + {QueryStoreIntervalWide.FirstExecUpperSlackSql})
      )
ORDER BY h.hour";

    /// <summary>True when the store has the V361 rollup (the schema probe says V361 or later). An unknown version (the probe failed) says no.</summary>
    private async Task<bool> ComparisonHourlyRollupAvailableAsync(CancellationToken cancellationToken)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= QueryStoreComparisonHourly.Version;
    }

    /// <summary>True when the store has the V365 daily table (#11493). An unknown version says no, and the read keeps to the hourly rollup.</summary>
    private async Task<bool> ComparisonDailyTableAvailableAsync(CancellationToken cancellationToken)
    {
        var version = _cachedStoreSchemaVersion ??= await GetStoreSchemaVersionAsync(cancellationToken);
        return version is int known && known >= QueryStoreComparisonDaily.Version;
    }

    /// <summary>Reads the valid hours of one wide window in the caller's snapshot and segments the window. Null: read the window as today.</summary>
    internal static async Task<QueryStoreComparisonHourlyEdges.Plan?> ReadComparisonHourlyPlanAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, DateTime lo, DateTime hi, TimeSpan edgeMargin, CancellationToken cancellationToken,
        bool useDailyTable = false)
    {
        var first = QueryStoreComparisonHourlyEdges.FirstCandidateHour(lo);
        var last = QueryStoreComparisonHourlyEdges.EndCandidateHour(hi);
        if (first >= last)
        {
            return null;
        }

        var hours = new List<DateTime>();
        await using (var command = new NpgsqlCommand(ComparisonValidHoursSql(edgeMargin), connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(first, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(last, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(lo, DateTimeKind.Unspecified) });
            command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(hi, DateTimeKind.Unspecified) });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                hours.Add(reader.GetDateTime(0));
            }
        }

        var plan = QueryStoreComparisonHourlyEdges.Segment(lo, hi, hours);
        if (plan is null || !useDailyTable)
        {
            return plan;
        }

        /* #11493: the whole UTC days the daily table holds exactly for this window, in the same snapshot. A day is read from it only when all its hours are hours this plan reads from the rollup. */
        var days = await QueryStoreComparisonDaily.ReadValidDaysAsync(
            connection, transaction, serverId, first, last, lo, hi, edgeMargin, ViewerCommandDeadlines.CurrentInteractiveReadSeconds, cancellationToken);
        return QueryStoreComparisonHourlyEdges.WithDays(plan, days);
    }

    /// <summary>
    /// #11493: <see cref="QueryStoreComparisonTableSql"/> with a window's per-id aggregate (<c>current_ids</c> / <c>baseline_ids</c>) read from the hourly rollup for the
    /// whole hours <paramref name="currentHourly"/> / <paramref name="baselineHourly"/> name, and from the wide table for the ranges they leave. A window with no plan is
    /// <see cref="QueryStoreComparisonTableSql"/>'s own text. Every range of the window's wide arm takes its own start minus the edge margin as the first-execution lower
    /// bound and the window's <c>hi</c> plus the slack as the upper (a short edge range then reads its own hour of the first-execution index, not the window's span, and still
    /// reads every row the unsegmented window reads, as no row's first execution is older than its collection minus the margin), arms two and three (#11531, the open interval at the end) are untouched, and from <c>top_current AS (</c> on, the text is
    /// <see cref="QueryStoreComparisonSql"/>'s byte for byte, the #5420 cut included. The rollup rows are aliased <c>query_store_stats</c>, so the self-statement key test applies.
    /// Extra parameters from <c>$7</c>: per windows with a plan, its hours (a <c>timestamp[]</c>, none when the daily table answers them all), its days (a <c>timestamp[]</c>, none without days) then the interior bounds of its ranges, current window first. The returned
    /// parameters are those, in order.
    /// </summary>
    internal static (string Sql, List<NpgsqlParameter> Parameters) QueryStoreComparisonHourlySql(
        bool currentWide, TimeSpan currentEdgeMargin, QueryStoreComparisonHourlyEdges.Plan? currentHourly,
        bool baselineWide, TimeSpan baselineEdgeMargin, QueryStoreComparisonHourlyEdges.Plan? baselineHourly)
    {
        var dev = QueryStoreComparisonSql;
        var currentAt = dev.IndexOf("deduped_current AS (", StringComparison.Ordinal);
        var baselineAt = dev.IndexOf("deduped_baseline AS (", StringComparison.Ordinal);
        var currentIdsAt = dev.IndexOf("current_ids AS (", StringComparison.Ordinal);
        var baselineIdsAt = dev.IndexOf("baseline_ids AS (", StringComparison.Ordinal);
        var topAt = dev.IndexOf("top_current AS (", StringComparison.Ordinal);
        if (currentAt < 0 || baselineAt < currentAt || currentIdsAt < baselineAt || baselineIdsAt < currentIdsAt || topAt < baselineIdsAt)
        {
            throw new InvalidOperationException("QueryStoreComparisonSql no longer has the deduped_current, deduped_baseline, current_ids, baseline_ids and top_current markers.");
        }

        if ((currentHourly is not null && !currentWide) || (baselineHourly is not null && !baselineWide))
        {
            throw new ArgumentException("An hourly plan needs a wide window.");
        }

        var parameters = new List<NpgsqlParameter>();
        var next = 7;

        (string Deduped, string Ids) Window(
            string name, string idsName, string lo, string hi, bool wide, TimeSpan margin, QueryStoreComparisonHourlyEdges.Plan? plan, string rawDeduped, string rawIds)
        {
            if (!wide)
            {
                return (rawDeduped, rawIds);
            }

            if (plan is null)
            {
                return (ComparisonWideWindowCte(name, lo, hi, margin), rawIds);
            }

            int? hoursParameter = null;
            if (plan.SummaryHours.Count > 0)
            {
                hoursParameter = next++;
                parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                    Value = plan.SummaryHours.Select(h => DateTime.SpecifyKind(h, DateTimeKind.Unspecified)).ToArray(),
                });
            }

            int? daysParameter = null;
            if (plan.SummaryDays is { Count: > 0 } summaryDays)
            {
                daysParameter = next++;
                parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                    Value = summaryDays.Select(d => DateTime.SpecifyKind(d, DateTimeKind.Unspecified)).ToArray(),
                });
            }

            string Bound(DateTime value, bool atWindowEdge, string windowEdge)
            {
                if (atWindowEdge)
                {
                    return windowEdge;
                }

                parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = DateTime.SpecifyKind(value, DateTimeKind.Unspecified) });
                return $"${next++}::timestamp";
            }

            var times = new List<(string Time, string Start)>();
            foreach (var range in plan.WideRanges)
            {
                /* The window's own lo and hi are $2/$3 (or $4/$5), never a second parameter: the first range starts exclusive at lo and the last ends inclusive at hi. */
                var start = Bound(range.Start, !range.StartInclusive, lo);
                var end = Bound(range.End, range.EndInclusive, hi);
                /* The range's own start is its first-execution lower bound (minus the margin) in ComparisonWideWindowCte (#11493). */
                times.Add(($"collection_time {(range.StartInclusive ? ">=" : ">")} {start} AND collection_time {(range.EndInclusive ? "<=" : "<")} {end}", start));
            }

            return (ComparisonWideWindowCte(name, lo, hi, margin, times), ComparisonHourlyIdsCte(idsName, name, hoursParameter, daysParameter));
        }

        var rawCurrent = dev[currentAt..baselineAt].TrimEnd().TrimEnd(',');
        var rawBaseline = dev[baselineAt..currentIdsAt].TrimEnd().TrimEnd(',');
        var rawCurrentIds = dev[currentIdsAt..baselineIdsAt].TrimEnd().TrimEnd(',');
        var rawBaselineIds = dev[baselineIdsAt..topAt].TrimEnd().TrimEnd(',');

        var current = Window("deduped_current", "current_ids", "$2", "$3", currentWide, currentEdgeMargin, currentHourly, rawCurrent, rawCurrentIds);
        var baseline = Window("deduped_baseline", "baseline_ids", "$4", "$5", baselineWide, baselineEdgeMargin, baselineHourly, rawBaseline, rawBaselineIds);
        var sql = "WITH "
            + current.Deduped + ",\n        " + baseline.Deduped + ",\n        "
            + current.Ids + ",\n        " + baseline.Ids + ",\n        "
            + dev[topAt..];
        return (sql, parameters);
    }

    /// <summary>
    /// The per-id aggregate of a window that reads whole hours from the rollup: the wide rows' own per-row weights (<c>rn = 1</c> and a positive count, as
    /// <see cref="QueryStoreComparisonSql"/>'s <c>current_ids</c> takes them) and the rollup's partials, summed per (database, hash, query id). Each wide row is in one
    /// hour, so the hours' partials and the ranges' rows add up to the window's sums, and <c>MAX</c> of the per-hour <c>MAX</c> is the window's <c>MAX</c>.
    /// The rollup is aliased <c>query_store_stats</c> so the self-statement key test, which names that relation, applies.
    /// </summary>
    private static string ComparisonHourlyIdsCte(string idsName, string dedupedName, int? hoursParameter, int? daysParameter)
    {
        /* The rollup arms are one SELECT each over the same columns: the hourly rollup for the hours, the daily table (#11493) for the whole days. Each is aliased query_store_stats so the self-statement key test applies. */
        string Arm(string table, string column, int parameter) => $$"""
                UNION ALL
                SELECT query_store_stats.database_name, query_store_stats.query_hash, query_store_stats.query_id,
                       query_store_stats.exec_count, query_store_stats.duration_weight, query_store_stats.cpu_weight, query_store_stats.reads_weight,
                       query_store_stats.inline_text
                FROM {{table}} AS query_store_stats
                WHERE query_store_stats.server_id = $1
                AND   query_store_stats.{{column}} = ANY(${{parameter}}::timestamp[])
                AND   ($6::text[] IS NULL OR query_store_stats.database_name = ANY($6))
                /*SELFKEY:stats*/
""";

        var hourArm = hoursParameter is { } h ? Arm("collect.query_store_comparison_hourly", "hour", h) : string.Empty;
        var dayArm = daysParameter is { } d ? Arm("collect.query_store_comparison_daily", "day", d) : string.Empty;
        return $$"""
        {{idsName}} AS (
            /* #11493: the whole days of the window come from the per-id daily table, the other whole hours from the per-id hourly rollup, the rest from the wide table's rows. All are (database, hash, query id) partials, so the sums
               add up to the sums the wide rows give on their own: each wide row is in one hour and one day, and the weights are integer-valued doubles from bigint sources, exact in any order. */
            SELECT u.database_name, u.query_hash, u.query_id,
                   SUM(u.exec_count) AS exec_count,
                   SUM(u.duration_weight) AS duration_weight,
                   SUM(u.cpu_weight) AS cpu_weight,
                   SUM(u.reads_weight) AS reads_weight,
                   MAX(u.inline_text) AS inline_text
            FROM (
                SELECT qs.database_name, qs.query_hash, qs.query_id,
                       qs.execution_count AS exec_count,
                       qs.execution_count * qs.avg_duration_us::double precision AS duration_weight,
                       qs.execution_count * qs.avg_cpu_time_us::double precision AS cpu_weight,
                       qs.execution_count * qs.avg_logical_io_reads::double precision AS reads_weight,
                       qs.query_text AS inline_text
                FROM {{dedupedName}} qs
                WHERE qs.rn = 1
                AND   qs.execution_count > 0
        {{hourArm}}
        {{dayArm}}
            ) AS u
            GROUP BY u.database_name, u.query_hash, u.query_id
        )
        """;
    }
}
