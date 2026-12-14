/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Service.ChangeWatch;

/// <summary>One measure's numbers in the three windows, and whether it moved (#6234).</summary>
public sealed record ChangeWatchMeasure(string Name, string Unit, double? Before, double After, double? WeekEarlier, bool Moved, string? Note = null);

/// <summary>A measure the target has no signal for (a PostgreSQL target with no CPU source, no wait collection, no statement statistics) and why (#6234). Never reported as flat.</summary>
public sealed record ChangeWatchNotMeasured(string Measure, string Reason);

/// <summary>What a watch window showed: every measure's numbers, which moved, and the text the investigation request carries.</summary>
public sealed record ChangeWatchEvaluation(
    bool HadData, IReadOnlyList<ChangeWatchMeasure> Measures, string DetailText, string ResultJson, IReadOnlyList<string>? Notes = null,
    IReadOnlyList<ChangeWatchNotMeasured>? NotMeasured = null)
{
    public bool Moved => Measures.Any(m => m.Moved);
}

/// <summary>
/// #6234: compares a watch's after-window with the 60 minutes before its first change, and, when the store has the same window 7 days
/// earlier, with that too. A measure counts as moved only when it moved against BOTH, so the daily load curve does not fire it.
/// <para>The thresholds are this feature's own: the analysis engine for SQL Server targets keeps no threshold for a rise in total wait
/// time per second, average CPU or a query's average duration between two windows, so none was reused.</para>
/// </summary>
public sealed partial class ChangeWatchEvaluator
{
    /// <summary>Total wait time per second must rise by this fraction of the before-window's...</summary>
    public const double WaitRiseFraction = 0.5;

    /// <summary>...and by at least this many milliseconds per second.</summary>
    public const double WaitRiseMinMsPerSecond = 500;

    /// <summary>Average CPU must rise by this many percentage points.</summary>
    public const double CpuRisePoints = 15;

    /// <summary>A query's average duration must grow by this factor...</summary>
    public const double DurationFactor = 2.0;

    /// <summary>...with at least this many executions in each window compared.</summary>
    public const long MinExecutions = 10;

    /// <summary>
    /// #10246: ...and it must also have added at least this much total elapsed time in the after window, in microseconds (60 seconds): the rise in the
    /// average times the after window's executions. A query going from 1 ms to 2 ms doubled just like one going from 2 s to 4 s, and with up to
    /// <see cref="TopQueries"/> queries read, one doubling by chance on a busy day opened a request for a few seconds of work.
    /// </summary>
    public const double DurationMinAddedUs = 60_000_000;

    /// <summary>The queries read for a change that is not a plan change: the top by total duration in the after-window.</summary>
    public const int TopQueries = 20;

    /* Total wait time per second over the time actually collected (#6234). wait_stats holds one row per wait type per collection, each
       carrying its own sample_interval_seconds, the seconds since that wait type's previous sighting (#8078): a type that returns after
       missing some passes stores several cadences while its siblings store one, and its delta is the whole of that type's wait since it was
       last seen. The collection credits every rated row's positive delta whole, over the collection's cadence, the shortest interval any of
       its rows measured, so no wait is lost and the window's total equals the sum of the per-type rates over the same rows. A row whose
       interval is 0 (the first sighting or a counter reset: no delta is knowable) adds nothing, a collection whose every row is 0 covers no
       seconds, and a legacy collection with no stored interval on any row falls back to the gap since the previous collection. The rate is
       the window's delta over those seconds, so a gap in collection thins the window's coverage instead of its rate, and the first row after
       a gap, which carries the whole gap's delta over the gap's seconds, stays a rate. A row whose own interval began before the window's
       start counts only the part inside the window (the delta is taken as spread evenly over the interval), and the collection's seconds are
       clipped to the time since the start, so a collection that follows a long gap, or a returning type whose interval reaches back past the
       start, does not carry pre-window waits into the window or inflate its coverage.
       Columns: the rate, the seconds covered, the collections read. */
    private const string WaitSql = @"
WITH c AS (
    SELECT collection_time,
           sum(CASE WHEN delta_wait_time_ms > 0 THEN delta_wait_time_ms ELSE 0 END)::double precision AS total_wait_ms,
           sum(CASE WHEN delta_wait_time_ms > 0 AND sample_interval_seconds > 0
                    THEN delta_wait_time_ms::double precision * least(1.0, extract(epoch FROM collection_time - $2)::double precision / NULLIF(sample_interval_seconds, 0))
               END) AS clipped_wait_ms,
           min(sample_interval_seconds) FILTER (WHERE sample_interval_seconds > 0) AS cadence_seconds,
           max(sample_interval_seconds) IS NULL AS unstored
    FROM v_wait_stats
    WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
    GROUP BY collection_time
), d AS (
    SELECT collection_time, unstored,
           CASE WHEN unstored THEN total_wait_ms ELSE coalesce(clipped_wait_ms, 0) END AS wait_ms,
           CASE WHEN unstored THEN extract(epoch FROM collection_time - lag(collection_time) OVER (ORDER BY collection_time))::double precision
                ELSE cadence_seconds::double precision END AS seconds
    FROM c
), e AS (
    SELECT CASE WHEN unstored THEN wait_ms * f.share ELSE wait_ms END AS wait_ms, seconds * f.share AS seconds
    FROM d
    CROSS JOIN LATERAL (SELECT CASE WHEN seconds > 0
                                    THEN least(1.0, extract(epoch FROM collection_time - $2)::double precision / seconds)
                                    ELSE 1.0 END AS share) f
)
SELECT CASE WHEN coalesce(sum(seconds) FILTER (WHERE seconds > 0), 0) > 0
            THEN (sum(wait_ms) FILTER (WHERE seconds > 0) / sum(seconds) FILTER (WHERE seconds > 0))::double precision
            ELSE 0::double precision END,
       coalesce(sum(seconds) FILTER (WHERE seconds > 0), 0)::double precision,
       count(*)::bigint
FROM e";

    /* Average CPU over the samples whose own instant is in the window (#6234): the ring-buffer collector ingests a backlog of up to hours of
       samples under the post-gap collection_time, so the window rides sample_time_utc (collection_time on a row from before V134 that has
       none). collection_time only bounds the scan: a sample is never collected before it was taken. The ring buffer holds one sample per
       minute, so the covered seconds are the distinct minutes seen times 60. Columns: the average, the seconds covered, the samples read. */
    private const string CpuSql = @"
SELECT coalesce(avg(sqlserver_cpu_utilization), 0)::double precision,
       (count(DISTINCT date_trunc('minute', coalesce(sample_time_utc, collection_time))) * 60)::double precision,
       count(*)::bigint
FROM v_cpu_utilization_stats
WHERE server_id = $1
  AND collection_time > $2 AND collection_time <= $3 + interval '1 day'
  AND coalesce(sample_time_utc, collection_time) > $2 AND coalesce(sample_time_utc, collection_time) <= $3
  AND sqlserver_cpu_utilization IS NOT NULL";

    /* $4 is the query-hash list (text[]) or NULL for the top-N read; $5 the databases (text[]) or NULL; $6 the row cap; $7 and $8 are parallel arrays of
       (database, query hash) pairs left out (#10246: the queries automatic plan correction acted on, empty arrays for none; a NULL database_name is never
       left out, since an acted-on query always names its database). One row per (database, query
       hash) (#8772): a hash cached in several databases (code shared across tenant databases) runs at a different speed in each, so the databases are
       never summed into one average and none is named by max(). A NULL database_name is its own group. */
    private const string QuerySql = @"
SELECT query_hash::text, database_name, sum(delta_execution_count)::bigint, sum(delta_elapsed_time)::double precision
FROM v_query_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3
  AND ($4::text[] IS NULL OR query_hash::text = ANY($4))
  AND ($5::text[] IS NULL OR database_name = ANY($5))
  AND NOT EXISTS (SELECT 1 FROM unnest($7::text[], $8::text[]) AS x(d, h) WHERE x.h = query_hash::text AND x.d = database_name)
GROUP BY query_hash::text, database_name
HAVING sum(delta_execution_count) > 0
ORDER BY sum(delta_elapsed_time) DESC
LIMIT $6";

    /* #10246: the plan-cache query hashes of Query Store queries. $1 server, $2/$3 the collection_time bound, $4 and $5 parallel arrays of database and query_id.
       Query Store and the plan cache hold the same query_hash text for a query, so a query automatic plan correction acted on (named by query_id)
       is found in the plan cache top list by its hash. */
    private const string QueryHashSql = @"
SELECT DISTINCT s.database_name, s.query_hash
FROM query_store_stats AS s
JOIN unnest($4::text[], $5::bigint[]) AS a(d, q) ON a.d = s.database_name AND a.q = s.query_id
WHERE s.server_id = $1 AND s.collection_time >= $2 AND s.collection_time <= $3 AND s.query_hash IS NOT NULL";

    /* $1 server, $2 database, $3 query_id, $4/$5 the window. The same dedup the Query Store duration trend runs: an interval is snapshotted
       many times, so each interval counts at its last (cumulative) snapshot. {placement} puts an interval in the window (#6234): by its
       START for the after-window and the week-earlier window, and by its END for the before-window, so the baseline holds only intervals
       that ended at or before the change. An interval is as long as Query Store's interval length (60 minutes by default), so one that
       straddles the change holds executions from both sides and belongs to neither. A row from before V155 has no stored end; its end is its
       start plus the interval length the database last reported (v_query_store_health), and an interval whose end cannot be known is left out
       of the before-window rather than guessed at. */
    private const string QueryStoreSqlTemplate = @"
WITH len AS (
    SELECT max(interval_length_minutes) AS minutes
    FROM v_query_store_health
    WHERE server_id = $1 AND database_name = $2 AND interval_length_minutes > 0
      AND capture_time >= $4 - interval '2 days' AND capture_time <= $5 + interval '1 day'
)
SELECT coalesce(sum(execution_count), 0)::bigint,
       coalesce(sum(execution_count::double precision * avg_duration_us::double precision), 0)::double precision,
       count(*)
FROM (
    SELECT execution_count, avg_duration_us,
           ROW_NUMBER() OVER (PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                              ORDER BY collection_time DESC, execution_count DESC) AS rn
    FROM query_store_stats
    WHERE server_id = $1 AND database_name = $2 AND query_id = $3
      AND {placement}
      AND collection_time >= $4 - interval '1 day' AND collection_time <= $5 + interval '1 day'
) AS x
WHERE rn = 1";

    private const string IntervalEndSql = "coalesce(interval_end_time_utc, interval_start_time_utc + (SELECT minutes FROM len) * interval '1 minute')";

    private static readonly string QueryStoreByStartSql =
        QueryStoreSqlTemplate.Replace("{placement}", "interval_start_time_utc >= $4 AND interval_start_time_utc < $5", StringComparison.Ordinal);

    private static readonly string QueryStoreByEndSql =
        QueryStoreSqlTemplate.Replace("{placement}", IntervalEndSql + " > $4 AND " + IntervalEndSql + " <= $5", StringComparison.Ordinal);

    /* #6555: the same read as QueryStoreSqlTemplate, one row per plan (plan_id, executions, total elapsed microseconds). A query that ran several plans at
       once (parameter sensitivity, automatic plan correction churn) has an average that moves with the plan mix, so a duration that looks regressed is
       compared again at the before-window's mix (AdjustAfterToMix). Read only for a query whose whole-query average moved. */
    private const string QueryStorePlansSqlTemplate = @"
WITH len AS (
    SELECT max(interval_length_minutes) AS minutes
    FROM v_query_store_health
    WHERE server_id = $1 AND database_name = $2 AND interval_length_minutes > 0
      AND capture_time >= $4 - interval '2 days' AND capture_time <= $5 + interval '1 day'
)
SELECT coalesce(plan_id::text, ''), sum(execution_count)::bigint, coalesce(sum(execution_count::double precision * avg_duration_us::double precision), 0)::double precision
FROM (
    SELECT plan_id, execution_count, avg_duration_us,
           ROW_NUMBER() OVER (PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                              ORDER BY collection_time DESC, execution_count DESC) AS rn
    FROM query_store_stats
    WHERE server_id = $1 AND database_name = $2 AND query_id = $3
      AND {placement}
      AND collection_time >= $4 - interval '1 day' AND collection_time <= $5 + interval '1 day'
) AS x
WHERE rn = 1
GROUP BY coalesce(plan_id::text, '')
HAVING sum(execution_count) > 0";

    private static readonly string QueryStorePlansByStartSql =
        QueryStorePlansSqlTemplate.Replace("{placement}", "interval_start_time_utc >= $4 AND interval_start_time_utc < $5", StringComparison.Ordinal);

    private static readonly string QueryStorePlansByEndSql =
        QueryStorePlansSqlTemplate.Replace("{placement}", IntervalEndSql + " > $4 AND " + IntervalEndSql + " <= $5", StringComparison.Ordinal);

    /* #6555: one query hash's plans in a window (the plan cache's query_plan_hash), the per-plan counterpart of QuerySql. $5 is the database of the
       (database, hash) pair being measured (NULL matches a NULL database_name, #8772), so the plans describe the population the averages do. $6 is the
       same database list QuerySql takes (NULL for none). */
    private const string QueryPlansSql = @"
SELECT coalesce(query_plan_hash, ''), sum(delta_execution_count)::bigint, coalesce(sum(delta_elapsed_time), 0)::double precision
FROM v_query_stats
WHERE server_id = $1 AND collection_time > $2 AND collection_time <= $3 AND query_hash::text = $4
  AND database_name IS NOT DISTINCT FROM $5::text
  AND ($6::text[] IS NULL OR database_name = ANY($6))
GROUP BY coalesce(query_plan_hash, '')
HAVING sum(delta_execution_count) > 0";

    private readonly NpgsqlDataSource _dataSource;
    private readonly int _commandTimeoutSeconds;

    public ChangeWatchEvaluator(NpgsqlDataSource dataSource, int commandTimeoutSeconds)
    {
        _dataSource = dataSource ?? throw new ArgumentNullException(nameof(dataSource));
        _commandTimeoutSeconds = commandTimeoutSeconds;
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private NpgsqlCommand Command(NpgsqlConnection connection, string sql, int serverId, DateTime start, DateTime end)
    {
        var command = new NpgsqlCommand(sql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(start) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(end) });
        return command;
    }

    /// <summary>The wait rise test: a fraction AND an absolute rate, both against <paramref name="baseline"/>.</summary>
    public static bool WaitMoved(double baseline, double after) =>
        after >= baseline * (1 + WaitRiseFraction) && after - baseline >= WaitRiseMinMsPerSecond;

    /// <summary>The CPU rise test, in percentage points.</summary>
    public static bool CpuMoved(double baseline, double after) => after - baseline >= CpuRisePoints;

    /// <summary>The factor half of the duration test: the after-window's average is at least <see cref="DurationFactor"/> times the baseline's.</summary>
    internal static bool DurationDoubled(double baselineAvgUs, double afterAvgUs) => baselineAvgUs > 0 && afterAvgUs >= baselineAvgUs * DurationFactor;

    /// <summary>
    /// The duration test: the after-window's average is at least <see cref="DurationFactor"/> times the baseline's AND the query added at least
    /// <see cref="DurationMinAddedUs"/> of total elapsed time in the after window, which ran <paramref name="afterExecutions"/> times (#10246).
    /// </summary>
    public static bool DurationMoved(double baselineAvgUs, double afterAvgUs, long afterExecutions) =>
        DurationDoubled(baselineAvgUs, afterAvgUs) && (afterAvgUs - baselineAvgUs) * afterExecutions >= DurationMinAddedUs;

    /// <summary>#10246: the query's duration passes <see cref="DurationMoved"/> against the before window and, when one was measured, the week-earlier window.</summary>
    internal static bool DurationMovedAgainstBoth(double beforeAvgUs, double? weekAvgUs, double afterAvgUs, long afterExecutions) =>
        DurationMoved(beforeAvgUs, afterAvgUs, afterExecutions) && (weekAvgUs is null || DurationMoved(weekAvgUs.Value, afterAvgUs, afterExecutions));

    /// <summary>#10246: the query doubled against both baselines but <see cref="DurationMovedAgainstBoth"/> failed, so only the added-time floor kept it from counting.</summary>
    internal static bool DoubledBelowFloor(double beforeAvgUs, double? weekAvgUs, double afterAvgUs, long afterExecutions) =>
        DurationDoubled(beforeAvgUs, afterAvgUs) && (weekAvgUs is null || DurationDoubled(weekAvgUs.Value, afterAvgUs))
        && !DurationMovedAgainstBoth(beforeAvgUs, weekAvgUs, afterAvgUs, afterExecutions);

    /// <summary>#10246: the one line the result carries when queries doubled but stayed under the floor.</summary>
    internal static string BelowFloorNote(int queries) =>
        $"query_avg_duration_ms: {CountText.Plural(queries, "query")} at least doubled but added under {DurationMinAddedUs / 1_000_000:0} seconds of total elapsed time in the after window, so {(queries == 1 ? "it was" : "they were")} not counted as moved";

    /// <summary>#6581: a change that names one Query Store query (a forced or unforced plan, a Query Store hint set, changed or cleared). A watch of only these measures those queries.</summary>
    internal static bool IsQueryScopedKind(string kind) => kind is "plan_force" or "query_store_hint";

    /// <summary>One plan's runtime in a window (#6555): executions and total elapsed microseconds.</summary>
    internal readonly record struct PlanRuntime(long Executions, double ElapsedUs);

    /// <summary>
    /// #6555: the after-window's average duration, in microseconds, at the plan mix of <paramref name="reference"/> (a before or week-earlier window), so a shift
    /// in which plan ran more does not read as a change in how fast the query runs. A plan present in both windows keeps its after-window average but takes its
    /// share of the shared executions from the reference window; the shares of the shared plans are scaled to the share of the after-window's executions
    /// that ran on shared plans. A plan that ran only after (a plan change, the thing a watch is about) keeps its own contribution, and a plan that ran only
    /// before is ignored. With no shared plan, or one plan in each window, the result is the plain after-window average.
    /// </summary>
    internal static double AdjustAfterToMix(IReadOnlyDictionary<string, PlanRuntime> reference, IReadOnlyDictionary<string, PlanRuntime> after)
    {
        double afterExecutions = 0, afterElapsed = 0;
        foreach (var plan in after.Values)
        {
            afterExecutions += plan.Executions;
            afterElapsed += plan.ElapsedUs;
        }

        if (afterExecutions <= 0)
        {
            return 0;
        }

        var plain = afterElapsed / afterExecutions;
        if (reference.Count <= 1 && after.Count <= 1)
        {
            return plain;
        }

        double sharedReferenceExecutions = 0, sharedAfterExecutions = 0, sharedAfterElapsed = 0;
        foreach (var (plan, runtime) in after)
        {
            if (reference.TryGetValue(plan, out var reference1) && reference1.Executions > 0 && runtime.Executions > 0)
            {
                sharedReferenceExecutions += reference1.Executions;
                sharedAfterExecutions += runtime.Executions;
                sharedAfterElapsed += runtime.ElapsedUs;
            }
        }

        if (sharedReferenceExecutions <= 0)
        {
            return plain;
        }

        var sharedShare = sharedAfterExecutions / afterExecutions;
        double adjustedShared = 0;
        foreach (var (plan, runtime) in after)
        {
            if (reference.TryGetValue(plan, out var reference2) && reference2.Executions > 0 && runtime.Executions > 0)
            {
                adjustedShared += sharedShare * (reference2.Executions / sharedReferenceExecutions) * (runtime.ElapsedUs / runtime.Executions);
            }
        }

        return adjustedShared + ((afterElapsed - sharedAfterElapsed) / afterExecutions);
    }

    /// <summary>
    /// #6555: whether any plan the query ran in both windows got slower on its own: it ran at least <see cref="MinExecutions"/> times in each window and its
    /// own average passes <see cref="DurationMoved"/> (the factor, and the added-time floor on that plan's after executions, #10246). The mix adjustment answers "did the average move once the mix is held", which a plan that was a minority
    /// before and now carries most of the executions can slip under (its slowdown is weighted by the share it used to have), so this is the second question.
    /// </summary>
    internal static bool AnySharedPlanMoved(IReadOnlyDictionary<string, PlanRuntime> reference, IReadOnlyDictionary<string, PlanRuntime> after)
    {
        foreach (var (plan, runtime) in after)
        {
            if (reference.TryGetValue(plan, out var before) && before.Executions >= MinExecutions && runtime.Executions >= MinExecutions
                && DurationMoved(before.ElapsedUs / before.Executions, runtime.ElapsedUs / runtime.Executions, runtime.Executions))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>The busiest plans of the after-window with their share of the executions and their average, before then after, so a note says which plan moved.</summary>
    internal static string PlanBreakdown(IReadOnlyDictionary<string, PlanRuntime> before, IReadOnlyDictionary<string, PlanRuntime> after)
    {
        double beforeTotal = before.Values.Sum(p => p.Executions), afterTotal = after.Values.Sum(p => p.Executions);
        var parts = new List<string>();
        foreach (var (plan, runtime) in after.OrderByDescending(p => p.Value.Executions).ThenBy(p => p.Key, StringComparer.Ordinal).Take(3))
        {
            var afterText = string.Create(CultureInfo.InvariantCulture, $"{runtime.Executions * 100 / afterTotal:0}% at {runtime.ElapsedUs / runtime.Executions / 1000:0.##} ms");
            var beforeText = before.TryGetValue(plan, out var was) && was.Executions > 0 && beforeTotal > 0
                ? string.Create(CultureInfo.InvariantCulture, $"{was.Executions * 100 / beforeTotal:0}% at {was.ElapsedUs / was.Executions / 1000:0.##} ms")
                : "not run";
            parts.Add($"plan {plan}: {beforeText} before, {afterText} after");
        }

        return string.Join("; ", parts);
    }

    /// <summary>
    /// #6555: decides one query's duration measure, given the plan-level reads of the three windows. The whole-query averages are the first test; for a
    /// query that ran more than one plan the after average is then compared again at the before-window's plan mix (and at the week-earlier window's), and a
    /// plan that got slower on its own keeps the measure moved whatever the mix did (<see cref="AnySharedPlanMoved"/>), so a shift in the mix alone is not a
    /// regression. <paramref name="note"/> says what the plans were; it is set whenever more than one plan ran in a window.
    /// </summary>
    internal static bool QueryDurationMoved(
        double beforeAvgUs, double afterAvgUs, double? weekAvgUs, long afterExecutions,
        IReadOnlyDictionary<string, PlanRuntime> beforePlans, IReadOnlyDictionary<string, PlanRuntime> afterPlans, IReadOnlyDictionary<string, PlanRuntime> weekPlans,
        out string? note)
    {
        note = null;
        var adjusted = AdjustAfterToMix(beforePlans, afterPlans);
        var adjustedWeek = weekAvgUs is null ? (double?)null : AdjustAfterToMix(weekPlans, afterPlans);
        var movedBefore = DurationMoved(beforeAvgUs, adjusted, afterExecutions) || AnySharedPlanMoved(beforePlans, afterPlans);
        var movedWeek = weekAvgUs is null || DurationMoved(weekAvgUs.Value, adjustedWeek!.Value, afterExecutions) || AnySharedPlanMoved(weekPlans, afterPlans);
        if (Math.Max(beforePlans.Count, afterPlans.Count) > 1)
        {
            note = string.Create(CultureInfo.InvariantCulture,
                $"{CountText.Plural(beforePlans.Count, "plan")} before, {afterPlans.Count} after; the average moves with the plan mix, so it is compared at the before-window's mix: {adjusted / 1000:0.##} ms there against {afterAvgUs / 1000:0.##} ms as measured; {PlanBreakdown(beforePlans, afterPlans)}");
        }

        return movedBefore && movedWeek;
    }

    /// <summary>One window's rate from a statement that returns (rate, seconds covered, rows read).</summary>
    private async Task<RateSample> ReadRateAsync(
        NpgsqlConnection connection, string sql, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        await using var command = Command(connection, sql, serverId, start, end);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new RateSample(reader.GetDouble(0), reader.GetDouble(1), reader.GetInt64(2));
    }

    /// <summary>One window's reading of a rate (#6234): the rate over the time collected, the seconds the collection actually covered, and how many collections held rows.</summary>
    internal readonly record struct RateSample(double Rate, double CoveredSeconds, long Rows);

    /// <summary>A window is compared only when at least this fraction of its length was collected (#6234).</summary>
    public const double MinCoverage = 0.5;

    internal static double Coverage(RateSample sample, double nominalSeconds) => Math.Min(1, sample.CoveredSeconds / Math.Max(1, nominalSeconds));

    private static string Percent(double fraction) => (fraction * 100).ToString("0", CultureInfo.InvariantCulture) + "%";

    /// <summary>
    /// Decides one rate measure (#6234), the same way for both engines. The after and before windows must each hold rows AND cover at least
    /// <see cref="MinCoverage"/> of their length, or the measure is listed under not-measured with the coverage and never read as flat. A
    /// week-earlier window below that coverage is treated as absent (the measure is compared with the before-window alone) and a note says so.
    /// </summary>
    internal static bool AddRateMeasure(
        string name, string unit, RateSample after, double afterSeconds, RateSample before, double beforeSeconds,
        RateSample week, double weekSeconds, Func<double, double, bool> moved, Func<string, string> noRows,
        List<ChangeWatchMeasure> measures, List<ChangeWatchNotMeasured> notMeasured, List<string> notes)
    {
        var problems = new List<string>();
        Check("after", after, afterSeconds);
        Check("before", before, beforeSeconds);
        if (problems.Count > 0)
        {
            notMeasured.Add(new ChangeWatchNotMeasured(name, string.Join("; ", problems)));
            return false;
        }

        double? weekRate = null;
        if (week.Rows > 0)
        {
            var weekCoverage = Coverage(week, weekSeconds);
            if (weekCoverage >= MinCoverage)
            {
                weekRate = week.Rate;
            }
            else
            {
                notes.Add($"{name}: the week-earlier window was collected for {Percent(weekCoverage)} of its length (under {Percent(MinCoverage)}), so it was not compared");
            }
        }

        measures.Add(new ChangeWatchMeasure(name, unit, before.Rate, after.Rate, weekRate,
            moved(before.Rate, after.Rate) && (weekRate is null || moved(weekRate.Value, after.Rate))));
        return true;

        void Check(string label, RateSample sample, double nominal)
        {
            if (sample.Rows == 0)
            {
                problems.Add(noRows(label));
                return;
            }

            var coverage = Coverage(sample, nominal);
            if (coverage < MinCoverage)
            {
                problems.Add($"the {label} window was collected for {Percent(coverage)} of its length (at least {Percent(MinCoverage)} is needed to compare)");
            }
        }
    }

    /// <summary>Builds the evaluation; both engines end here so they answer in one shape. Each not-measured reason is kept in <c>not_measured</c> only (#8815), not repeated as a note.</summary>
    internal static ChangeWatchEvaluation Complete(
        ChangeWatchRow watch, List<ChangeWatchMeasure> measures, bool hadData, List<string> notes, List<ChangeWatchNotMeasured> notMeasured)
    {
        return new ChangeWatchEvaluation(hadData, measures, DetailText(watch, measures), ResultJson(watch, measures, hadData, notes, notMeasured), notes, notMeasured);
    }

    /// <summary>#8772: one plan cache query as Change Watch measures it, a query hash in ONE database. A NULL database is its own key.</summary>
    internal readonly record struct PlanCacheQueryKey(string? Database, string QueryHash)
    {
        /// <summary>The database as a measure name and label spell it.</summary>
        public string DatabaseName => Database ?? "(unknown)";

        /// <summary>The measure's name, the Query Store arm's <c>query_avg_duration_ms:{database}:{queryId}</c> with the query hash.</summary>
        public string MeasureName => $"query_avg_duration_ms:{DatabaseName}:{QueryHash}";
    }

    private async Task<Dictionary<PlanCacheQueryKey, (long Executions, double ElapsedUs)>> ReadQueriesAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end, string[]? hashes, string[]? databases, int limit,
        (string[] Databases, string[] Hashes) excluded, CancellationToken cancellationToken)
    {
        await using var command = Command(connection, QuerySql, serverId, start, end);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)hashes ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { Value = limit });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = excluded.Databases });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = excluded.Hashes });
        var rows = new Dictionary<PlanCacheQueryKey, (long, double)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows[new PlanCacheQueryKey(reader.IsDBNull(1) ? null : reader.GetString(1), reader.GetString(0))] = (reader.GetInt64(2), reader.GetDouble(3));
        }

        return rows;
    }

    /// <summary>
    /// #10246: the Query Store queries the engine acted on by itself in a watch that ALSO holds another kind of change: a plan automatic plan correction forced
    /// or unforced, or a Query Store hint CE feedback set, changed or cleared (<see cref="ChangeWatchChange.IsAutomatic"/>). Such a query moved because a plan
    /// regressed, which is what set the correction off (its own alerts say so, #6550), or because the engine retuned it, so the watch's duration measure leaves it
    /// out. A query a non-automatic change in the watch also names is not left out, so a person's own change on it is measured. A watch of only automatic changes
    /// (closed as <see cref="ChangeWatchStore.ResultAutoPlanCorrection"/> when something moved) and a watch with none returns none.
    /// </summary>
    internal static IReadOnlyList<(string Database, long QueryId)> AutoActedQueries(ChangeWatchRow watch)
    {
        var auto = watch.Changes.Where(c => c.IsAutomatic).ToList();
        if (auto.Count == 0 || auto.Count == watch.Changes.Count)
        {
            return [];
        }

        /* A query a person's change in the watch also names stays in: automatic plan correction forced plan A and a person forced plan B, or a person set a hint
           on a query whose CE feedback hint the engine dropped. The person's change is measured, so the query is left out only when no non-automatic change names it. */
        var named = watch.Changes.Where(c => !c.IsAutomatic && c.DatabaseName is not null && c.QueryId is not null)
            .Select(c => (Database: c.DatabaseName!, QueryId: c.QueryId!.Value)).ToHashSet();
        return auto.Where(c => c.DatabaseName is not null && c.QueryId is not null)
            .Select(c => (Database: c.DatabaseName!, QueryId: c.QueryId!.Value)).Where(q => !named.Contains(q)).Distinct()
            .OrderBy(q => q.Database, StringComparer.Ordinal).ThenBy(q => q.QueryId).ToList();
    }

    /// <summary>The one line that says which queries were left out and why (#10246), capped at five names.</summary>
    internal static string AutoActedNote(IReadOnlyList<(string Database, long QueryId)> queries)
    {
        const int shown = 5;
        var names = string.Join(", ", queries.Take(shown).Select(q => $"{q.QueryId} in {q.Database}"));
        var more = queries.Count > shown ? $" and {queries.Count - shown} more" : "";
        return $"query_avg_duration_ms: left out {queries.Count} {(queries.Count == 1 ? "query" : "queries")} (query {names}{more}) that automatic plan correction or CE feedback acted on in this watch, because the engine made those changes itself and its regression has its own alerts, so it is not an effect of the other changes";
    }

    /// <summary>The plan-cache (database, query hash) pairs of <paramref name="queries"/>, read from Query Store's own rows for them (#10246).</summary>
    private async Task<(string[] Databases, string[] Hashes)> ReadQueryHashesAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<(string Database, long QueryId)> queries, DateTime start, DateTime end,
        CancellationToken cancellationToken)
    {
        if (queries.Count == 0)
        {
            return ([], []);
        }

        await using var command = Command(connection, QueryHashSql, serverId, start.AddDays(-1), end.AddDays(1));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = queries.Select(q => q.Database).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint, Value = queries.Select(q => q.QueryId).ToArray() });
        var databases = new List<string>();
        var hashes = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            databases.Add(reader.GetString(0));
            hashes.Add(reader.GetString(1));
        }

        return (databases.ToArray(), hashes.ToArray());
    }

    /// <summary>Reads the three windows of <paramref name="watch"/> and decides each measure. The after-window runs from the first change to the window's end.</summary>
    public async Task<ChangeWatchEvaluation> EvaluateAsync(ChangeWatchRow watch, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(watch);
        var afterStart = watch.FirstChangeUtc;
        var afterEnd = watch.WindowEndsUtc;
        var beforeStart = afterStart - ChangeWatchStore.Window;
        var weekStart = afterStart.AddDays(-7);
        var weekEnd = afterEnd.AddDays(-7);
        var afterSeconds = Math.Max(1, (afterEnd - afterStart).TotalSeconds);
        var beforeSeconds = Math.Max(1, (afterStart - beforeStart).TotalSeconds);

        if (await IsPostgresTargetAsync(watch.ServerId, cancellationToken))
        {
            return await EvaluatePostgresAsync(watch, cancellationToken);
        }

        await using var connection = await _dataSource.OpenConnectionAsync(StoreSessionNames.ChangeWatch, cancellationToken);

        /* #10253: a restart inside the windows this watch compares splits them across two instances, the old one with a warm plan cache and the new one with an
           empty one, and a cold cache moves durations by itself. Nothing is compared across it, so every measure is recorded as not measured. */
        var (restartInWindows, weekBreak) = await RestartsInComparedSpansAsync(connection, watch, weekStart, weekEnd, beforeStart, afterEnd, cancellationToken);
        if (restartInWindows is { } restart)
        {
            return NotComparedAcrossRestart(watch, restart);
        }

        /* #10253: the week-earlier window is on another instance or other capacity when the instance restarted inside it, or was resized after it began and before
           the hour before. Every measure that would be compared with it is then not measured against it, and the week-earlier window is not read. The week-earlier
           window is what keeps the daily load curve from firing a measure (a measure moves only when it moved against the hour before AND against the week
           earlier), so a measure that moved against the hour before alone is recorded with its before-hour numbers and is not counted as moved: leaving the week
           out must not loosen the verdict. A plain restart between the week-earlier window and the hour before leaves that comparison as it is. */
        var weekBroken = weekBreak is not null;
        var weekQueriesCompared = false;
        var measures = new List<ChangeWatchMeasure>();
        var notMeasured = new List<ChangeWatchNotMeasured>();
        var notes = new List<string>();
        var hadData = false;

        /* Total wait time per second, over the time the wait collector actually covered in each window. */
        var waitAfter = await ReadRateAsync(connection, WaitSql, watch.ServerId, afterStart, afterEnd, cancellationToken);
        var waitBefore = await ReadRateAsync(connection, WaitSql, watch.ServerId, beforeStart, afterStart, cancellationToken);
        var waitWeek = weekBroken ? default : await ReadRateAsync(connection, WaitSql, watch.ServerId, weekStart, weekEnd, cancellationToken);
        var waitMeasured = AddRateMeasure("total_wait_ms_per_second", "ms/s", waitAfter, afterSeconds, waitBefore, beforeSeconds, waitWeek, afterSeconds,
            WaitMoved, window => $"the wait_stats collector stored no rows for this target in the {window} window", measures, notMeasured, notes);
        hadData |= waitMeasured;
        if (waitMeasured && weekBreak is { } waitBreak)
        {
            measures[^1] = measures[^1] with { Moved = false };
            notMeasured.Add(WeekEarlierNotMeasured("total_wait_ms_per_second", waitBreak));
        }

        /* Average CPU. */
        var cpuAfter = await ReadRateAsync(connection, CpuSql, watch.ServerId, afterStart, afterEnd, cancellationToken);
        var cpuBefore = await ReadRateAsync(connection, CpuSql, watch.ServerId, beforeStart, afterStart, cancellationToken);
        var cpuWeek = weekBroken ? default : await ReadRateAsync(connection, CpuSql, watch.ServerId, weekStart, weekEnd, cancellationToken);
        var cpuMeasured = AddRateMeasure("avg_cpu_percent", "%", cpuAfter, afterSeconds, cpuBefore, beforeSeconds, cpuWeek, afterSeconds,
            CpuMoved, window => $"the cpu_utilization_stats collector stored no samples for this target in the {window} window", measures, notMeasured, notes);
        hadData |= cpuMeasured;
        if (cpuMeasured && weekBreak is { } cpuBreak)
        {
            measures[^1] = measures[^1] with { Moved = false };
            notMeasured.Add(WeekEarlierNotMeasured("avg_cpu_percent", cpuBreak));
        }

        /* Query duration. A watch of plan or Query Store hint changes alone measures THAT query (Query Store's own runtime intervals, the source the duration
           trend reads, keyed by database and query_id); where Query Store has no usable intervals for it, the top 20 by total duration
           of the changed databases are measured instead and the result says so. Any other mix reads the top 20 server-wide.
           The before-window holds only intervals that ENDED at or before the change and the after-window only intervals that STARTED at or
           after it (QueryStoreByEndSql, QueryStoreByStartSql): at Query Store's default 60-minute interval an interval that straddles the change
           holds executions from both sides, and counting it as "before" compared the regressed plan with itself. */
        var planDatabases = watch.Changes.Where(c => IsQueryScopedKind(c.Kind) && c.DatabaseName is not null)
            .Select(c => c.DatabaseName!).Distinct(StringComparer.Ordinal).ToArray();
        var onlyPlan = watch.Changes.Count > 0 && watch.Changes.All(c => IsQueryScopedKind(c.Kind));
        var scope = onlyPlan && planDatabases.Length > 0 ? planDatabases : null;
        var needTopQueries = true;
        var belowAddedFloor = 0;
        /* #10246: in a watch that mixes automatic plan correction with another change, the queries it acted on are left out of the duration measure. */
        var autoActed = AutoActedQueries(watch);
        if (autoActed.Count > 0)
        {
            notes.Add(AutoActedNote(autoActed));
        }

        if (onlyPlan)
        {
            var planQueries = watch.Changes.Where(c => c.DatabaseName is not null && c.QueryId is not null)
                .Select(c => (Database: c.DatabaseName!, QueryId: c.QueryId!.Value)).Distinct().Where(q => !autoActed.Contains(q)).ToList();
            if (planQueries.Count > 0)
            {
                needTopQueries = false;
                foreach (var (database, queryId) in planQueries)
                {
                    var measureName = $"query_avg_duration_ms:{database}:{queryId}";
                    var queryAfter = await ReadQueryStoreAsync(connection, watch.ServerId, database, queryId, afterStart, afterEnd, false, cancellationToken);
                    var queryBefore = await ReadQueryStoreAsync(connection, watch.ServerId, database, queryId, beforeStart, afterStart, true, cancellationToken);
                    if (queryAfter.Intervals == 0 || queryBefore.Intervals == 0)
                    {
                        needTopQueries = true;
                        var reason = queryBefore.Intervals == 0
                            ? $"Query Store holds no interval for query {queryId} in {database} that ended at or before the change (the interval length leaves no whole interval in the hour before it), so there is no pre-change baseline"
                            : $"Query Store holds no interval for query {queryId} in {database} that started at or after the change yet, so there is no post-change measure";
                        notMeasured.Add(new ChangeWatchNotMeasured(measureName, reason));
                        /* The reason is in not_measured (#6239 round 3, L9); only the fallback is added to the notes here. */
                        notes.Add($"{measureName}: the top {TopQueries} queries by total duration in the changed databases were measured instead");
                        continue;
                    }

                    hadData = true;
                    if (queryBefore.Executions < MinExecutions || queryAfter.Executions < MinExecutions)
                    {
                        notMeasured.Add(new ChangeWatchNotMeasured(measureName,
                            $"fewer than {MinExecutions} executions in the before or after window ({queryBefore.Executions} before, {queryAfter.Executions} after)"));
                        continue;
                    }

                    weekQueriesCompared = true;
                    var queryWeek = weekBroken
                        ? (Executions: 0L, ElapsedUs: 0d, Intervals: 0L)
                        : await ReadQueryStoreAsync(connection, watch.ServerId, database, queryId, weekStart, weekEnd, false, cancellationToken);
                    var queryBeforeAvg = queryBefore.ElapsedUs / queryBefore.Executions;
                    var queryAfterAvg = queryAfter.ElapsedUs / queryAfter.Executions;
                    double? queryWeekAvg = queryWeek.Executions >= MinExecutions ? queryWeek.ElapsedUs / queryWeek.Executions : null;
                    if (DurationMovedAgainstBoth(queryBeforeAvg, queryWeekAvg, queryAfterAvg, queryAfter.Executions))
                    {
                        /* #6555: a query that ran several plans is compared per plan (at the before-window's mix), not by the average over all of them. */
                        var beforePlans = await ReadQueryStorePlansAsync(connection, watch.ServerId, database, queryId, beforeStart, afterStart, true, cancellationToken);
                        var afterPlans = await ReadQueryStorePlansAsync(connection, watch.ServerId, database, queryId, afterStart, afterEnd, false, cancellationToken);
                        var weekPlans = queryWeekAvg is null
                            ? new Dictionary<string, PlanRuntime>(StringComparer.Ordinal)
                            : await ReadQueryStorePlansAsync(connection, watch.ServerId, database, queryId, weekStart, weekEnd, false, cancellationToken);
                        var moved = QueryDurationMoved(queryBeforeAvg, queryAfterAvg, queryWeekAvg, queryAfter.Executions, beforePlans, afterPlans, weekPlans, out var mixNote);
                        var where = $"read from Query Store: query_id {queryId} in database {database}; {queryBefore.Executions} -> {queryAfter.Executions} executions";
                        if (moved)
                        {
                            measures.Add(new ChangeWatchMeasure(measureName, "ms", queryBeforeAvg / 1000, queryAfterAvg / 1000,
                                queryWeekAvg / 1000, !weekBroken, mixNote is null ? where : where + "; " + mixNote));
                        }
                        else
                        {
                            notes.Add($"{measureName}: the average duration moved from {Num(queryBeforeAvg / 1000)} ms to {Num(queryAfterAvg / 1000)} ms, but only with the plan mix, so it is not a regression ({where}{(mixNote is null ? "" : "; " + mixNote)})");
                        }
                    }
                    else if (DoubledBelowFloor(queryBeforeAvg, queryWeekAvg, queryAfterAvg, queryAfter.Executions))
                    {
                        belowAddedFloor++;
                    }
                }
            }
        }

        var excluded = needTopQueries
            ? await ReadQueryHashesAsync(connection, watch.ServerId, autoActed, beforeStart, afterEnd, cancellationToken)
            : (Array.Empty<string>(), Array.Empty<string>());
        var afterQueries = needTopQueries
            ? await ReadQueriesAsync(connection, watch.ServerId, afterStart, afterEnd, null, scope, TopQueries, excluded, cancellationToken)
            : new Dictionary<PlanCacheQueryKey, (long Executions, double ElapsedUs)>();
        if (needTopQueries && afterQueries.Count == 0)
        {
            notMeasured.Add(new ChangeWatchNotMeasured("query_avg_duration_ms", "the query_stats collector stored no query with executions in the after window"));
        }
        else if (afterQueries.Count > 0)
        {
            /* The hash list names every database a hash ran in, so the baseline reads can return more pairs than the after-window's top list (the
               hash's other databases): no row cap there, the hashes bound the read and a pair outside the top list is never looked up. */
            var hashes = afterQueries.Keys.Select(k => k.QueryHash).Distinct(StringComparer.Ordinal).ToArray();
            var beforeQueries = await ReadQueriesAsync(connection, watch.ServerId, beforeStart, afterStart, hashes, scope, int.MaxValue, excluded, cancellationToken);
            var weekQueries = weekBroken
                ? new Dictionary<PlanCacheQueryKey, (long Executions, double ElapsedUs)>()
                : await ReadQueriesAsync(connection, watch.ServerId, weekStart, weekEnd, hashes, scope, int.MaxValue, excluded, cancellationToken);
            var missingBefore = 0;
            var belowFloor = 0;
            foreach (var (key, after) in afterQueries)
            {
                var hash = key.QueryHash;
                if (!beforeQueries.TryGetValue(key, out var before))
                {
                    missingBefore++;
                    continue;
                }

                hadData = true;
                if (before.Executions < MinExecutions || after.Executions < MinExecutions)
                {
                    belowFloor++;
                    continue;
                }

                weekQueriesCompared = true;
                var beforeAvg = before.ElapsedUs / before.Executions;
                var afterAvg = after.ElapsedUs / after.Executions;
                double? weekAvg = weekQueries.TryGetValue(key, out var week) && week.Executions >= MinExecutions ? week.ElapsedUs / week.Executions : null;
                if (DurationMovedAgainstBoth(beforeAvg, weekAvg, afterAvg, after.Executions))
                {
                    /* #6555: a query hash that ran several plans is compared per plan (at the before-window's mix), not by the average over all of them. */
                    var beforePlans = await ReadQueryPlansAsync(connection, watch.ServerId, key, beforeStart, afterStart, scope, cancellationToken);
                    var afterPlans = await ReadQueryPlansAsync(connection, watch.ServerId, key, afterStart, afterEnd, scope, cancellationToken);
                    var weekPlans = weekAvg is null
                        ? new Dictionary<string, PlanRuntime>(StringComparer.Ordinal)
                        : await ReadQueryPlansAsync(connection, watch.ServerId, key, weekStart, weekEnd, scope, cancellationToken);
                    var moved = QueryDurationMoved(beforeAvg, afterAvg, weekAvg, after.Executions, beforePlans, afterPlans, weekPlans, out var mixNote);
                    var where = $"read from the plan cache (query_stats), query_hash {hash} in database {key.DatabaseName}; {before.Executions} -> {after.Executions} executions";
                    if (moved)
                    {
                        measures.Add(new ChangeWatchMeasure(key.MeasureName, "ms", beforeAvg / 1000, afterAvg / 1000,
                            weekAvg / 1000, !weekBroken, mixNote is null ? where : where + "; " + mixNote));
                    }
                    else
                    {
                        notes.Add($"{key.MeasureName}: the average duration moved from {Num(beforeAvg / 1000)} ms to {Num(afterAvg / 1000)} ms, but only with the plan mix, so it is not a regression ({where}{(mixNote is null ? "" : "; " + mixNote)})");
                    }
                }
                else if (DoubledBelowFloor(beforeAvg, weekAvg, afterAvg, after.Executions))
                {
                    belowAddedFloor++;
                }
            }

            AddQuerySkips(notMeasured, afterQueries.Count, missingBefore, belowFloor, "query_stats");
        }

        if (belowAddedFloor > 0)
        {
            notes.Add(BelowFloorNote(belowAddedFloor));
        }

        /* moved_no_request also closes a watch of only instance resizes (nothing in it can open a request), and a reader told apart from a moved measure with no
           route reads this line in result_detail.notes. */
        if (watch.Changes.Count > 0 && watch.Changes.All(c => ChangeWatchRestarts.IsInstanceEvent(c.Kind)) && measures.Any(m => m.Moved))
        {
            notes.Add(ResizeOnlyNote);
        }

        /* One entry for the duration measures, as they are one family: the week-earlier half is named once, and only when some query was compared with the hour before. */
        if (weekQueriesCompared && weekBreak is { } queryBreak)
        {
            notMeasured.Add(WeekEarlierNotMeasured("query_avg_duration_ms", queryBreak));
        }

        return Complete(watch, measures, hadData, notes, notMeasured);
    }

    /// <summary>
    /// #10253: the instance events of the target that spoil a comparison, from the watch's own restart changes and the <c>server_properties</c> snapshots, so a
    /// restart that an earlier watch recorded, or that this watch has no change for, still counts. <c>InWindows</c> is the earliest restart after the before
    /// window's start and no later than the after window's end: the hour before and the hour after are on two instances, or one of them is split. <c>WeekEarlier</c>
    /// is the earliest event that leaves the week-earlier window on another instance or other capacity, or null: a restart after that window began and no later than
    /// its end (the window is split across two instances), a resize after it began and no later than the hour before (a restart that moved memory or cores, or a
    /// hot add), and nothing else. A plain restart between the week-earlier window and the hour before leaves that comparison as it is, and an event at or before
    /// the window's start leaves it wholly on the new instance.
    /// </summary>
    internal async Task<(DateTime? InWindows, WeekEarlierBreak? WeekEarlier)> RestartsInComparedSpansAsync(
        NpgsqlConnection connection, ChangeWatchRow watch, DateTime weekStart, DateTime weekEnd, DateTime beforeStart, DateTime afterEnd,
        CancellationToken cancellationToken)
    {
        var times = watch.Changes.Where(c => string.Equals(c.Kind, ChangeWatchRestarts.Kind, StringComparison.Ordinal)).Select(c => c.ChangeTimeUtc).ToList();
        var breaks = new List<WeekEarlierBreak>();
        /* A restart in the window is shown by a snapshot taken at or after it, so the read reaches a day past the window's end. */
        var (restarts, resizes) = await ReadRestartsAsync(connection, watch, weekStart, afterEnd.AddDays(1), cancellationToken);
        foreach (var restart in restarts)
        {
            var at = DateTime.SpecifyKind(restart.DatedUtc, DateTimeKind.Utc);
            times.Add(at);
            if (at > weekStart && at <= weekEnd)
            {
                breaks.Add(new WeekEarlierBreak(at, $"restarted at {ChangeWatchRestart.Minute(at)} UTC, inside the week-earlier window, so that window ran on two instances"));
            }
            else if (at > weekEnd && at <= beforeStart && restart.Resized is { } resized)
            {
                breaks.Add(new WeekEarlierBreak(at, $"restarted at {ChangeWatchRestart.Minute(at)} UTC and was resized ({resized}) after the week-earlier window, so that window ran on other capacity"));
            }
        }

        foreach (var resize in resizes.Where(r => r.SeenUtc > weekStart && r.SeenUtc <= beforeStart))
        {
            var at = DateTime.SpecifyKind(resize.SeenUtc, DateTimeKind.Utc);
            var what = ChangeWatchRestart.ResizeText(resize.MemoryBeforeMb, resize.MemoryAfterMb, resize.CoresBefore, resize.CoresAfter);
            breaks.Add(new WeekEarlierBreak(at, $"was resized without a restart ({what}) at {ChangeWatchRestart.Minute(at)} UTC, after the week-earlier window began, so that window ran on other capacity"));
        }

        return (times.Where(t => t > beforeStart && t <= afterEnd).Select(t => (DateTime?)t).Min(), breaks.OrderBy(b => b.AtUtc).FirstOrDefault());
    }

    /// <summary>
    /// #10253: the target's restarts and resizes from its <c>server_properties</c> snapshots, for the evaluator. A read that fails is not caught here: the evaluation
    /// fails with it, and the watch stays claimed for the attempt and stale-claim retry every failed evaluation gets (<see cref="ChangeWatchPass.EvaluateDueAsync"/>).
    /// Reading no restarts instead would close the watch on a comparison across a restart it never saw.
    /// </summary>
    private Task<(List<ChangeWatchRestart> Restarts, List<ChangeWatchResize> Resizes)> ReadRestartsAsync(
        NpgsqlConnection connection, ChangeWatchRow watch, DateTime after, DateTime upTo, CancellationToken cancellationToken) =>
        RestartReader is { } reader
            ? reader(watch.ServerId, after, upTo, cancellationToken)
            : ChangeWatchRestarts.ReadBothAsync(connection, watch.ServerId, after, upTo, _commandTimeoutSeconds, cancellationToken);

    /// <summary>A test seam: the read of the restarts and resizes (server id, after, up to). Null reads the <c>server_properties</c> snapshots.</summary>
    internal Func<int, DateTime, DateTime, CancellationToken, Task<(List<ChangeWatchRestart> Restarts, List<ChangeWatchResize> Resizes)>>? RestartReader { get; set; }

    /// <summary>#10253: the line a watch of only instance resizes carries when a measure moved, so its <c>moved_no_request</c> reads as "nothing here can open a request", not as "no route matched".</summary>
    internal const string ResizeOnlyNote = "every change in this watch is an instance resize with no restart (memory or cores moved), which is recorded and measured and opens no request, so moved_no_request here does not mean investigations are off or no agent route matched";

    /// <summary>#10253: the event that leaves a watch's week-earlier window on another instance or other capacity, as the words that follow "the SQL Server instance".</summary>
    internal sealed record WeekEarlierBreak(DateTime AtUtc, string What);

    /// <summary>
    /// #10253: the result of a watch whose compared windows hold a restart. Each measure is listed under not-measured with the restart as the reason and nothing is
    /// read or compared, so no measure moved, the watch had no data and it opens no request.
    /// </summary>
    internal static ChangeWatchEvaluation NotComparedAcrossRestart(ChangeWatchRow watch, DateTime restartUtc) =>
        NothingMeasured(watch, $"the SQL Server instance restarted at {ChangeWatchRestart.Minute(restartUtc)} UTC, inside the windows this watch compares, and a restart empties the plan cache, so the numbers from before and after it are not compared");

    /// <summary>
    /// #10253: the result of a watch whose window ended with nobody having read the instance's start time since. It is the result of a restart in the compared
    /// windows with another reason: every measure is not measured, nothing is read or compared, the watch had no data and it opens no request.
    /// </summary>
    internal static ChangeWatchEvaluation NotCheckedAfterWindow(ChangeWatchRow watch, string reason) => NothingMeasured(watch, reason);

    private static ChangeWatchEvaluation NothingMeasured(ChangeWatchRow watch, string reason)
    {
        var notMeasured = new List<ChangeWatchNotMeasured>
        {
            new("total_wait_ms_per_second", reason),
            new("avg_cpu_percent", reason),
            new("query_avg_duration_ms", reason),
        };
        return Complete(watch, [], false, [], notMeasured);
    }

    /// <summary>
    /// #10253: how far the check of the instance's start time has got for a watch whose window has ended. <c>Checked</c>: something read the start time at or after
    /// the window's end (or there is no start time to read, or the watch already holds the restart), so the evaluation compares what the snapshots show.
    /// <c>Waiting</c>: nothing has and the bound (<see cref="ChangeWatchEvaluator.StartTimeBoundAsync"/>) has not passed since the window's end, so the watch stays open for the next
    /// pass. <c>Unchecked</c>: nothing has and the bound has passed, so no measure is compared across a span nobody looked at.
    /// </summary>
    internal enum StartTimeReadiness { Checked, Waiting, Unchecked }

    /// <summary>The readiness of one watch and, for <see cref="StartTimeReadiness.Unchecked"/>, the reason each measure is recorded as not measured with.</summary>
    internal sealed record StartTimeCheck(StartTimeReadiness Readiness, string? Reason = null);

    /* $1 server_id. The newest snapshot that holds a start time, or NULL when the server has none. A snapshot from a wrong clock (the rule every read of the
       snapshots shares, ChangeWatchRestarts.PlausibleStartSql) is not evidence the start time was read: the restart reads leave it out, so a restart whose first
       snapshot it is would be evaluated across unseen. */
    private static readonly string NewestSnapshotSql =
        "SELECT max(p.collection_time) FROM server_properties AS p WHERE p.server_id = $1 AND p.sqlserver_start_time IS NOT NULL AND " + ChangeWatchRestarts.PlausibleStartSql("p");

    /* $1 server_id, $2 the newest snapshot's capture time (NewestSnapshotSql). The snapshots after it that the SQL rule leaves out. The SQL rule reads the start through
       the offset of the capture, so after a fall-back the first snapshot of an instance that started in the repeated hour reads as ahead of its capture and is left out,
       while the exact rule (ChangeWatchRestarts.StartsAfterCapture, through the zone) keeps it: such a snapshot is a move with no snapshot the restart reads can see. */
    private static readonly string DroppedSnapshotsSql =
        "SELECT p.collection_time, p.sqlserver_start_time, p.utc_offset_minutes, p.time_zone_id FROM server_properties AS p\n"
        + "WHERE p.server_id = $1 AND p.sqlserver_start_time IS NOT NULL AND p.collection_time > $2 AND NOT (" + ChangeWatchRestarts.PlausibleStartSql("p") + ")";

    /* The collectors that read the instance's start time on every run (ServerEpoch.ObserveInstance is called from these two and from nothing else on SQL Server). */
    private static readonly string StartTimeCollectors =
        "('" + PerformanceMonitor.Collectors.WaitStatsCollector.Instance.Name + "', '" + PerformanceMonitor.Collectors.CpuUtilizationCollector.Instance.Name + "')";

    /* $1 server_id, $2 the earliest log time read, $3 the window's end, $4 the newest snapshot's capture time. One row, from the successful runs of those two
       collectors, the only runs that say anything about the start time. Column 1: whether a run STARTED at or after the window's end (a run is logged when it ends,
       so collection_time is its end and duration_ms gives its start; EXISTS stops at the first one). Column 2: the notes of the runs logged after the newest snapshot
       that carry identity_epoch_changes=, a run that saw the start time move, whose count the caller reads (a note that only names the measurement is not one). A
       watch overdue by an outage reads one row, not every run. */
    private static readonly string StartTimeRunsSql =
        "SELECT EXISTS (SELECT 1 FROM collection_log\n"
        + "             WHERE server_id = $1 AND status = 'SUCCESS' AND collector_name IN " + StartTimeCollectors + "\n"
        + "               AND collection_time >= $3 AND collection_time - coalesce(duration_ms, 0) * interval '1 millisecond' >= $3),\n"
        + "       ARRAY(SELECT error_message FROM collection_log\n"
        + "             WHERE server_id = $1 AND status = 'SUCCESS' AND collector_name IN " + StartTimeCollectors + "\n"
        + "               AND collection_time >= $2 AND collection_time > $4\n"
        + "               AND strpos(error_message, '" + PerformanceMonitor.Collectors.ServerEpoch.IdentityChangesMeasurement + "=') > 0)";

    /// <summary>
    /// #10253: the longest a watch waits for the instance's start time to be read after its window ended, and how far before the window's end the runs are read:
    /// <see cref="StartTimeBound"/> over this server's schedule rows. A schedule read that fails fails the check (it is read with <c>throwOnFailure</c>): reading the
    /// shipped schedules in its place would close a watch on a slow schedule as not checked after the shipped 30 minutes, on a fault that says nothing about the
    /// server. The pass counts the fault as an attempt (<see cref="ChangeWatchPass.EvaluateDueAsync"/>).
    /// </summary>
    internal async Task<TimeSpan> StartTimeBoundAsync(int serverId, CancellationToken cancellationToken) =>
        StartTimeBound(serverId, await Mcp.DarlingDataReader.ReadScheduleOverridesAsync(_dataSource, serverId, cancellationToken, throwOnFailure: true));

    /// <summary>
    /// #10253: the capture gap limit (<see cref="ChangeWatchPass.CaptureGapLimit"/>, 30 minutes at the shipped one-minute schedule and longer for a slower one, so a
    /// healthy collector whose next run is still to come is waited for) of the slower of the two collectors that read the start time on every run, each resolved on this
    /// server the way the worker resolves it (<see cref="StoreConfigProvider.ResolveSchedule"/>), and at most <see cref="ChangeWatchPass.StartTimeMaxWait"/>, the detect
    /// look-back less the mark slack, so a change made just after the window is still readable when the watch closes. A collector the server has switched off never runs, so
    /// its schedule says nothing about when the next run comes and is left out; with both off the bound is the 30-minute floor.
    /// </summary>
    internal static TimeSpan StartTimeBound(int serverId, IReadOnlyList<ScheduleOverride> overrides)
    {
        var slowestMinutes = 0;
        foreach (var collector in new[] { PerformanceMonitor.Collectors.WaitStatsCollector.Instance.Name, PerformanceMonitor.Collectors.CpuUtilizationCollector.Instance.Name })
        {
            var schedule = StoreConfigProvider.ResolveSchedule(collector, serverId, overrides);
            if (schedule.Enabled)
            {
                slowestMinutes = Math.Max(slowestMinutes, PerformanceMonitor.Collectors.CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(schedule.FrequencyMinutes));
            }
        }

        var bound = slowestMinutes == 0 ? ChangeWatchPass.MinimumCaptureGap : ChangeWatchPass.CaptureGapLimit(slowestMinutes);
        return bound < ChangeWatchPass.StartTimeMaxWait ? bound : ChangeWatchPass.StartTimeMaxWait;
    }

    /// <summary>
    /// #10253: whether the instance's start time has been read since the watch's window ended. A restart in the last collector interval of the window reaches
    /// <c>server_properties</c> only after a collector run sees the start time move and the next sweep takes the snapshot, so a watch judged at the window's end could
    /// compare across a restart nobody had recorded yet. <c>server_properties</c> is an on-load collector with a daily recapture, so waiting for a snapshot at the
    /// window's end would stall every quiet server: the evidence is a regular run instead. The start time is checked when (1) the server has no snapshot with a start
    /// time (no restart exists to find), or (2) a snapshot at or after the window's end exists (it shows every restart before it), or (3) a successful run of a
    /// collector that reads the start time STARTED at or after the window's end and no run since the newest snapshot saw the start time move
    /// (<c>identity_epoch_changes=</c>), as the run that saw the move re-arms the snapshot, which lands on the next sweep. A snapshot after the newest one that the SQL rule
    /// leaves out and the exact rule keeps (a start in the repeated hour of a fall-back, <see cref="ChangeWatchRestarts.PlausibleStartSql"/>) is such a move too, as the
    /// restart reads cannot see it. A watch that already holds a restart in the
    /// windows it compares is checked, as its result is the restart. Otherwise the watch waits, until <see cref="StartTimeBoundAsync"/> (the silence of a collector
    /// that is still healthy, from its own schedule) has passed since the window's end, and then it is unchecked. A read that fails (the snapshots, the schedules or the
    /// runs) is not caught here and never reads as checked: the pass claims the watch and counts the attempt (<see cref="ChangeWatchPass.EvaluateDueAsync"/>), so it is
    /// tried again once the claim is stale and closes as failed at <see cref="ChangeWatchStore.MaxAttempts"/>, and no verdict is given on a span nobody looked at.
    /// Run before the watch is claimed, so a wait is never an attempt.
    /// </summary>
    internal async Task<StartTimeCheck> CheckStartTimeAfterWindowAsync(ChangeWatchRow watch, DateTime nowUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(watch);
        var end = DateTime.SpecifyKind(watch.WindowEndsUtc, DateTimeKind.Utc);
        var beforeStart = watch.FirstChangeUtc - ChangeWatchStore.Window;
        if (watch.Changes.Any(c => string.Equals(c.Kind, ChangeWatchRestarts.Kind, StringComparison.Ordinal) && c.ChangeTimeUtc > beforeStart && c.ChangeTimeUtc <= end))
        {
            return new StartTimeCheck(StartTimeReadiness.Checked);
        }

        await using var connection = await _dataSource.OpenConnectionAsync(StoreSessionNames.ChangeWatch, cancellationToken);
        DateTime? newest;
        await using (var snapshot = new NpgsqlCommand(NewestSnapshotSql, connection) { CommandTimeout = _commandTimeoutSeconds })
        {
            snapshot.Parameters.Add(new NpgsqlParameter { Value = watch.ServerId });
            newest = await snapshot.ExecuteScalarAsync(cancellationToken) is DateTime seen ? DateTime.SpecifyKind(seen, DateTimeKind.Utc) : null;
        }

        if (newest is not { } latest || latest >= end)
        {
            return new StartTimeCheck(StartTimeReadiness.Checked);
        }

        var bound = await StartTimeBoundAsync(watch.ServerId, cancellationToken);
        bool ranAfter;
        bool moveWithoutSnapshot;
        await using (var runs = new NpgsqlCommand(StartTimeRunsSql, connection) { CommandTimeout = _commandTimeoutSeconds })
        {
            runs.Parameters.Add(new NpgsqlParameter { Value = watch.ServerId });
            runs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(end - bound) });
            runs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(end) });
            runs.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(latest) });
            await using var reader = await runs.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            ranAfter = reader.GetBoolean(0);
            moveWithoutSnapshot = reader.GetFieldValue<string[]>(1).Any(note =>
                PerformanceMonitor.Collectors.CollectorMeasurementNote.TryReadCount(note, PerformanceMonitor.Collectors.ServerEpoch.IdentityChangesMeasurement, out var moves) && moves > 0);
        }

        if (!moveWithoutSnapshot)
        {
            await using var dropped = new NpgsqlCommand(DroppedSnapshotsSql, connection) { CommandTimeout = _commandTimeoutSeconds };
            dropped.Parameters.Add(new NpgsqlParameter { Value = watch.ServerId });
            dropped.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(latest) });
            await using var reader = await dropped.ExecuteReaderAsync(cancellationToken);
            while (!moveWithoutSnapshot && await reader.ReadAsync(cancellationToken))
            {
                var row = new ChangeWatchRestarts.Snapshot(
                    reader.GetDateTime(0), reader.GetDateTime(1), null, null, reader.IsDBNull(2) ? null : reader.GetInt32(2), reader.IsDBNull(3) ? null : reader.GetString(3));
                moveWithoutSnapshot = !ChangeWatchRestarts.StartsAfterCapture(row);
            }
        }

        if (ranAfter && !moveWithoutSnapshot)
        {
            return new StartTimeCheck(StartTimeReadiness.Checked);
        }

        if (nowUtc <= end + bound)
        {
            return new StartTimeCheck(StartTimeReadiness.Waiting);
        }

        var seenAt = ChangeWatchRestart.Minute(end);
        return new StartTimeCheck(StartTimeReadiness.Unchecked, ranAfter
            ? $"a collector run saw the instance's start time move and no server_properties snapshot followed it (none at or after {seenAt} UTC), so a restart in the last stretch of the window could not be ruled out and the numbers are not compared"
            : $"the instance's start time was not checked after the window ended (no collector run and no server_properties snapshot at or after {seenAt} UTC), so a restart in the last stretch of the window could not be ruled out and the numbers are not compared");
    }

    /// <summary>
    /// #10253: the week-earlier comparison of one measure, not measured because the instance changed under that window. The measure keeps its numbers against the
    /// hour before and is not counted as moved on them alone, because the week-earlier window is what keeps the daily load curve from firing a measure.
    /// </summary>
    internal static ChangeWatchNotMeasured WeekEarlierNotMeasured(string measure, WeekEarlierBreak change) =>
        new($"{measure} (week earlier)",
            $"the SQL Server instance {change.What}, so the numbers from a week earlier are not compared with the after window, and the measure is not counted as moved on the hour before alone");

    /// <summary>The queries of the top list that could not be compared, one entry per engine pass (#6234): none of their executions are in the before window, or fewer than <see cref="MinExecutions"/> in either window.</summary>
    internal static void AddQuerySkips(List<ChangeWatchNotMeasured> notMeasured, int top, int missingBefore, int belowFloor, string source)
    {
        var reasons = new List<string>();
        if (missingBefore > 0)
        {
            reasons.Add($"{missingBefore} of the {top} top queries have no {source} rows in the before window (new since then, or the statistics were reset), so they were not compared");
        }

        if (belowFloor > 0)
        {
            reasons.Add($"{belowFloor} of the {top} top queries ran fewer than {MinExecutions} times in the before or after window, so they were not compared");
        }

        if (reasons.Count > 0)
        {
            notMeasured.Add(new ChangeWatchNotMeasured("query_avg_duration_ms", string.Join("; ", reasons)));
        }
    }

    /// <summary>One query's Query Store runtime in a window: executions, total elapsed microseconds, and how many intervals it had.
    /// Each interval counts once, at its final cumulative snapshot, the way the duration trend counts it. <paramref name="byEnd"/> places an
    /// interval by its end (the before-window) instead of its start.</summary>
    private async Task<(long Executions, double ElapsedUs, long Intervals)> ReadQueryStoreAsync(
        NpgsqlConnection connection, int serverId, string database, long queryId, DateTime start, DateTime end, bool byEnd, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(byEnd ? QueryStoreByEndSql : QueryStoreByStartSql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = database });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(start) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(end) });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return (reader.GetInt64(0), reader.GetDouble(1), reader.GetInt64(2));
    }

    /// <summary>#6555: <see cref="ReadQueryStoreAsync"/> split by plan: the executions and total elapsed microseconds of each plan_id the query ran in the window.</summary>
    private async Task<Dictionary<string, PlanRuntime>> ReadQueryStorePlansAsync(
        NpgsqlConnection connection, int serverId, string database, long queryId, DateTime start, DateTime end, bool byEnd, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(byEnd ? QueryStorePlansByEndSql : QueryStorePlansByStartSql, connection) { CommandTimeout = _commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter { Value = serverId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = database });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = queryId });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(start) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Naive(end) });
        return await ReadPlansAsync(command, cancellationToken);
    }

    /// <summary>#6555: the plans (query_plan_hash) one query hash ran in one database in the window, from the plan cache's statistics (#8772: per database).</summary>
    private async Task<Dictionary<string, PlanRuntime>> ReadQueryPlansAsync(
        NpgsqlConnection connection, int serverId, PlanCacheQueryKey query, DateTime start, DateTime end, string[]? databases, CancellationToken cancellationToken)
    {
        await using var command = Command(connection, QueryPlansSql, serverId, start, end);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = query.QueryHash });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)query.Database ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = (object?)databases ?? DBNull.Value });
        return await ReadPlansAsync(command, cancellationToken);
    }

    private static async Task<Dictionary<string, PlanRuntime>> ReadPlansAsync(NpgsqlCommand command, CancellationToken cancellationToken)
    {
        var plans = new Dictionary<string, PlanRuntime>(StringComparer.Ordinal);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            plans[reader.GetString(0)] = new PlanRuntime(reader.GetInt64(1), reader.GetDouble(2));
        }

        return plans;
    }

    private static string Num(double? value) => value is { } v ? v.ToString("0.##", CultureInfo.InvariantCulture) : "n/a";

    /// <summary>The text the request's alert row carries: the changes, the window and every measure that moved with its three numbers. Held under the brief's 1,000-character field cap.</summary>
    internal static string DetailText(ChangeWatchRow watch, IReadOnlyList<ChangeWatchMeasure> measures)
    {
        var text = new StringBuilder();
        text.Append("After a recorded change (watch ").Append(watch.FirstChangeUtc.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture))
            .Append(" to ").Append(watch.WindowEndsUtc.ToString("HH:mm", CultureInfo.InvariantCulture)).Append(" UTC): ");
        foreach (var change in watch.Changes.Take(5))
        {
            text.Append(change.ChangeTimeUtc.ToString("HH:mm", CultureInfo.InvariantCulture)).Append(' ').Append(change.Description).Append("; ");
        }

        if (watch.Changes.Count > 5)
        {
            text.Append('+').Append(watch.Changes.Count - 5).Append(" more; ");
        }

        var moved = measures.Where(m => m.Moved).Take(5).ToList();
        foreach (var m in moved)
        {
            text.Append(m.Name).Append(" before ").Append(Num(m.Before)).Append(" after ").Append(Num(m.After))
                .Append(" week earlier ").Append(Num(m.WeekEarlier)).Append(' ').Append(m.Unit).Append("; ");
        }

        /* #6551: a query measure's note names the database and the read (plan cache or Query Store) it came from, so an agent can call the
           matching trend read for the right database without guessing it from another change line. The notes come after every measure line:
           the cut below drops the end of the text, and a note must never push a moved measure out of it. */
        foreach (var m in moved.Where(m => !string.IsNullOrEmpty(m.Note)))
        {
            text.Append(m.Name).Append(": ").Append(m.Note).Append("; ");
        }

        var result = text.ToString().TrimEnd(' ', ';');
        return result.Length <= 990 ? result : result[..987] + "...";
    }

    internal static string ResultJson(
        ChangeWatchRow watch, IReadOnlyList<ChangeWatchMeasure> measures, bool hadData, IReadOnlyList<string>? notes = null,
        IReadOnlyList<ChangeWatchNotMeasured>? notMeasured = null) =>
        JsonSerializer.Serialize(new
        {
            had_data = hadData,
            notes = notes ?? [],
            not_measured = (notMeasured ?? []).Select(n => new { measure = n.Measure, reason = n.Reason }),
            window = new { before_start = watch.FirstChangeUtc - ChangeWatchStore.Window, after_start = watch.FirstChangeUtc, after_end = watch.WindowEndsUtc },
            changes = watch.Changes.Select(c => new { time = c.ChangeTimeUtc, kind = c.Kind, what = c.Description }),
            measures = measures.Select(m => new { measure = m.Name, unit = m.Unit, before = m.Before, after = m.After, week_earlier = m.WeekEarlier, moved = m.Moved, note = m.Note }),
        });
}
