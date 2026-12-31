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
/// #11493: splits the collection time around one window <c>[lo, hi)</c> into the whole hours the hourly rollup (<c>collect.query_store_comparison_hourly</c>, V361)
/// answers and the ranges of the wide table that answer the rest. A rollup hour <c>h</c> holds rows with <c>collection_time</c> in <c>[h, h+1h)</c>.
/// The first candidate is <c>floor(lo) + 1h</c>, because the hour of <c>lo</c> also holds the last snapshots of intervals that began before the window.
/// The last candidate ends at <c>floor(hi)</c>. With no valid hour the caller keeps the wide read. #13342: the window is placed by interval start, so
/// the first range has no lower collection bound and the last no upper one: an interval's last snapshot is collected after it ends.
/// </summary>
internal static class QueryStoreComparisonHourlyEdges
{
    /// <summary>A stretch of <c>collection_time</c> the wide table answers. A window's first range starts at <c>lo</c> with <c>StartInclusive</c> false and its
    /// last ends at <c>hi</c> with <c>EndInclusive</c> true: the read puts no collection bound on those two sides (#13342). Every other bound is an hour
    /// boundary, where a range ends exclusive and the next starts inclusive.</summary>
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

    /// <summary>The first hour the rollup may NOT answer for the window ending at <paramref name="hi"/>: <c>floor(hi)</c>. From there on
    /// the wide table answers, because the last snapshots of the window's last intervals are collected after <c>hi</c>.</summary>
    internal static DateTime EndCandidateHour(DateTime hi) => FloorHour(hi);

    /// <summary>
    /// Splits the collection time around <c>[lo, hi)</c>. <paramref name="validHours"/> are the hours the ledger says the rollup holds exactly
    /// (<see cref="ViewerDataService.ComparisonValidHoursSql"/>). Returns null when none lies in <c>[floor(lo)+1h, floor(hi))</c>.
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

        /* The trailing stretch: the open run if the last candidate hour was not valid, else the one from floor(hi) on. */
        ranges.Add(inWide ? new WideRange(runStart, runStartInclusive, hi, EndInclusive: true) : new WideRange(last, true, hi, true));
        return new Plan(summary, ranges);
    }
}

public sealed partial class ViewerDataService
{
    /// <summary>
    /// The hours of <c>[$2, $3)</c> whose rolled rows all start inside the window <c>[$4, $5)</c> (#11493, #13342). A first execution lies in its interval, so one
    /// before <c>$5</c> has its start before it, and one at or after <c>$4</c> its start too when <c>$4</c> is an interval border. When it is not
    /// known to be one, <paramref name="startSlack"/> is one interval.
    /// An hour qualifies when its pair for server <c>$1</c> is absent (valid and empty) or has <c>cmp_built_seq</c> equal to <c>late_seq</c>
    /// (NULL never matches: an old build wrote it, or the rollup insert failed), and <c>cmp_fe_min</c> / <c>cmp_fe_max</c> sit inside the bounds.
    /// A pair with no rolled row has NULL for both and passes.
    /// </summary>
    internal static string ComparisonValidHoursSql(TimeSpan startSlack) => $@"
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
                 OR b.cmp_fe_min < $4::timestamp + {QueryStoreIntervalWide.EdgeMarginSqlFor(startSlack)}
                 OR b.cmp_fe_max >= $5::timestamp)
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
        bool useDailyTable = false, TimeSpan? longestSpan = null)
    {
        var first = QueryStoreComparisonHourlyEdges.FirstCandidateHour(lo);
        var last = QueryStoreComparisonHourlyEdges.EndCandidateHour(hi);
        if (first >= last)
        {
            return null;
        }

        var span = longestSpan ?? QueryStoreIntervalWide.IntervalSpanMargin;
        var startSlack = lo.Ticks % span.Ticks == 0 ? TimeSpan.Zero : span;
        var hours = new List<DateTime>();
        await using (var command = new NpgsqlCommand(ComparisonValidHoursSql(startSlack), connection, transaction) { CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds })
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
    /// #11493: <see cref="QueryStoreComparisonTableSql"/> with a window's per-id aggregate read from the hourly rollup for
    /// <paramref name="currentHourly"/> / <paramref name="baselineHourly"/> hours and from the wide table for the rest. A window with no
    /// plan gets <see cref="QueryStoreComparisonTableSql"/>'s text. Each wide range takes its start minus the edge
    /// margin as the first-execution lower bound and <c>hi</c> plus the slack as upper. From <c>top_current AS (</c> on the
    /// text is <see cref="QueryStoreComparisonSql"/>'s byte for byte. Rollup rows are aliased <c>query_store_stats</c> so the
    /// self-statement key test applies. Extra parameters from <c>$7</c>, per window with a plan: hours and days
    /// (<c>timestamp[]</c>), then ranges' interior
    /// bounds, current window first. The returned parameters are those, in order.
    /// </summary>
    internal static (string Sql, List<NpgsqlParameter> Parameters) QueryStoreComparisonHourlySql(
        bool currentWide, TimeSpan currentEdgeMargin, QueryStoreComparisonHourlyEdges.Plan? currentHourly,
        bool baselineWide, TimeSpan baselineEdgeMargin, QueryStoreComparisonHourlyEdges.Plan? baselineHourly,
        TimeSpan? currentSplitSpan = null, TimeSpan? baselineSplitSpan = null)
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
            string name, string idsName, string lo, string hi, bool wide, TimeSpan margin, TimeSpan? splitSpan, QueryStoreComparisonHourlyEdges.Plan? plan, string rawDeduped, string rawIds)
        {
            if (!wide)
            {
                return (rawDeduped, rawIds);
            }

            if (plan is null)
            {
                return (ComparisonWideWindowCte(name, lo, hi, margin, splitSpan), rawIds);
            }

            int? hoursParameter = null;
            if (plan.SummaryHours.Count > 0)
            {
                hoursParameter = next++;
                parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                    Value = PeriodRuns.Values(plan.SummaryHours, TimeSpan.FromHours(1)),
                });
            }

            int? daysParameter = null;
            if (plan.SummaryDays is { Count: > 0 } summaryDays)
            {
                daysParameter = next++;
                parameters.Add(new NpgsqlParameter
                {
                    NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp,
                    Value = PeriodRuns.Values(summaryDays, TimeSpan.FromDays(1)),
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

            var times = new List<(string Time, string Start, string? End)>();
            foreach (var range in plan.WideRanges)
            {
                /* The first range starts at the window's lo and the last ends at its hi: neither bounds the collection time on that side (#13342). */
                var start = Bound(range.Start, !range.StartInclusive, lo);
                var end = Bound(range.End, range.EndInclusive, hi);
                /* The range's own start is its first-execution lower bound (minus the margin) in ComparisonWideWindowCte (#11493). */
                times.Add((string.Join(" AND ", new[] { range.StartInclusive ? $"collection_time >= {start}" : null, range.EndInclusive ? null : $"collection_time < {end}" }.OfType<string>()), start, range.EndInclusive ? null : end));
            }

            return (ComparisonWideWindowCte(name, lo, hi, margin, splitSpan, times), ComparisonHourlyIdsCte(idsName, name, plan, hoursParameter, daysParameter));
        }

        var rawCurrent = dev[currentAt..baselineAt].TrimEnd().TrimEnd(',');
        var rawBaseline = dev[baselineAt..currentIdsAt].TrimEnd().TrimEnd(',');
        var rawCurrentIds = dev[currentIdsAt..baselineIdsAt].TrimEnd().TrimEnd(',');
        var rawBaselineIds = dev[baselineIdsAt..topAt].TrimEnd().TrimEnd(',');

        var current = Window("deduped_current", "current_ids", "$2", "$3", currentWide, currentEdgeMargin, currentSplitSpan, currentHourly, rawCurrent, rawCurrentIds);
        var baseline = Window("deduped_baseline", "baseline_ids", "$4", "$5", baselineWide, baselineEdgeMargin, baselineSplitSpan, baselineHourly, rawBaseline, rawBaselineIds);
        var sql = "WITH "
            + current.Deduped + ",\n        " + baseline.Deduped + ",\n        "
            + current.Ids + ",\n        " + baseline.Ids + ",\n        "
            + dev[topAt..];
        return (sql, parameters);
    }

    /// <summary>
    /// The per-id aggregate of a window that reads whole hours from the rollup: the wide rows' per-row weights (as <see cref="QueryStoreComparisonSql"/>'s
    /// <c>current_ids</c> takes them) plus the rollup's partials, summed per (database, hash, query id).
    /// The rollup is aliased <c>query_store_stats</c> so the self-statement key test applies.
    /// </summary>
    private static string ComparisonHourlyIdsCte(string idsName, string dedupedName, QueryStoreComparisonHourlyEdges.Plan plan, int? hoursParameter, int? daysParameter)
    {
        /* The rollup arms are one SELECT each over the same columns: the hourly rollup for the hours, the daily table (#11493) for the whole days. Each is aliased query_store_stats so the self-statement key test applies. */
        /* #14177: a rollup row keeps no last execution time, so its hour or day end stands for it. */
        string Arm(string table, string column, string width, string periods) => $$"""
                UNION ALL
                SELECT query_store_stats.database_name, query_store_stats.query_hash, query_store_stats.query_id,
                       query_store_stats.exec_count, query_store_stats.duration_weight, query_store_stats.cpu_weight, query_store_stats.reads_weight,
                       query_store_stats.{{column}} + interval '{{width}}' AS last_exec,
                       query_store_stats.inline_text
                FROM {{table}} AS query_store_stats
                WHERE query_store_stats.server_id = $1
                AND   {{periods}}
                AND   ($6::text[] IS NULL OR query_store_stats.database_name = ANY($6))
                /*TAG:hash:query_store_stats.query_hash*/
                /*SELFKEY:stats*/
""";

        var hourArm = hoursParameter is { } h ? Arm("collect.query_store_comparison_hourly", "hour", "1 hour", PeriodRuns.Predicate("query_store_stats.hour", h, plan.SummaryHours, TimeSpan.FromHours(1))) : string.Empty;
        var dayArm = daysParameter is { } d ? Arm("collect.query_store_comparison_daily", "day", "1 day", PeriodRuns.Predicate("query_store_stats.day", d, plan.SummaryDays!, TimeSpan.FromDays(1))) : string.Empty;
        return $$"""
        {{idsName}} AS (
            /* #11493: the whole days of the window come from the per-id daily table, the other whole hours from the per-id hourly rollup, the rest from the wide table's rows. All are (database, hash, query id) partials, so the sums
               add up to the sums the wide rows give on their own: each wide row is in one hour and one day, and the weights are integer-valued doubles from bigint sources, exact in any order. */
            SELECT u.database_name, u.query_hash, u.query_id,
                   SUM(u.exec_count) AS exec_count,
                   SUM(u.duration_weight) AS duration_weight,
                   SUM(u.cpu_weight) AS cpu_weight,
                   SUM(u.reads_weight) AS reads_weight,
                   MAX(u.last_exec) AS last_exec,
                   MAX(u.inline_text) AS inline_text
            FROM (
                SELECT qs.database_name, qs.query_hash, qs.query_id,
                       qs.execution_count AS exec_count,
                       qs.execution_count * qs.avg_duration_us::double precision AS duration_weight,
                       qs.execution_count * qs.avg_cpu_time_us::double precision AS cpu_weight,
                       qs.execution_count * qs.avg_logical_io_reads::double precision AS reads_weight,
                       qs.last_execution_time AS last_exec,
                       qs.query_text AS inline_text
                FROM {{dedupedName}} qs
                WHERE qs.rn = 1
                AND   qs.execution_count > 0
                /*TAG:hash:qs.query_hash*/
        {{hourArm}}
        {{dayArm}}
            ) AS u
            GROUP BY u.database_name, u.query_hash, u.query_id
        )
        """;
    }
}
