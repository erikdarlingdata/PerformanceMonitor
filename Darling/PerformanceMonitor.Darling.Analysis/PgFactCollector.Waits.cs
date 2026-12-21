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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgFactCollector
{
    /// <summary>
    /// The coverage witness (#3538 A2): how much of the window the collector actually observed, from the wait-stats collection series, the
    /// same rows <see cref="WaitStatsSql"/> sums, so numerator and denominator agree about when the collector was up.
    /// <see cref="WindowCoverage"/> carries the argument for the three rules.
    /// <list type="bullet">
    /// <item><description><c>$1..$3</c> server and window, as every windowed fact query binds them.</description></item>
    /// <item><description><c>$4</c> = window start minus the gap policy: the scan reaches back ONE policy so the first in-window row can
    /// find its predecessor (its interval is clipped to the window by the <c>GREATEST</c>). A predecessor further back would have exceeded
    /// the policy anyway.</description></item>
    /// <item><description><c>$5</c> = <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>, bound rather than inlined so this query and
    /// the calculator that produced the deltas cannot disagree about where "observed" ends. An interval past it is credited as 0 (its delta
    /// was discarded) and reported separately as a discarded stretch for the largest-gap figure.</description></item>
    /// </list>
    /// <c>DISTINCT collection_time</c> because a collection writes one row per wait type and the interval belongs to the collection. Shared
    /// dialect, identical to Lite's: <c>EXTRACT(EPOCH FROM ...)</c>, <c>LAG</c>, <c>GREATEST</c> and <c>COALESCE</c> run unchanged on DuckDB
    /// and Postgres. The lead-in and tail gaps are finished in C# from <c>first_sample</c> / <c>last_sample</c> / <c>orphan_count</c>,
    /// because they are about the WINDOW's edges, which the row set cannot see.
    /// </summary>
    public const string CoverageSql = @"
WITH samples AS (
    SELECT DISTINCT collection_time
    FROM v_wait_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3
),
intervals AS (
    SELECT collection_time,
           LAG(collection_time) OVER (ORDER BY collection_time) AS previous_time
    FROM samples
)
SELECT
    COUNT(*) AS sample_count,
    COALESCE(SUM(CASE
        WHEN previous_time IS NULL THEN 0
        WHEN EXTRACT(EPOCH FROM (collection_time - previous_time)) > $5 THEN 0
        ELSE EXTRACT(EPOCH FROM (collection_time - GREATEST(previous_time, $2)))
    END), 0) AS observed_seconds,
    COALESCE(MAX(CASE
        WHEN previous_time IS NOT NULL AND EXTRACT(EPOCH FROM (collection_time - previous_time)) > $5
        THEN EXTRACT(EPOCH FROM (collection_time - GREATEST(previous_time, $2)))
        ELSE 0
    END), 0) AS largest_discarded_seconds,
    COALESCE(SUM(CASE WHEN previous_time IS NULL THEN 1 ELSE 0 END), 0) AS orphan_count,
    MIN(collection_time) AS first_sample,
    MAX(collection_time) AS last_sample
FROM intervals
WHERE collection_time >= $2";

    /// <summary>
    /// Step 0 of every pass: stamps <see cref="AnalysisContext.Coverage"/> from <see cref="CoverageSql"/> and, when the window was only
    /// partly observed, emits the <see cref="WindowCoverage.FactKey"/> context fact beside the facts it qualifies (#3538 A2).
    ///
    /// <para>It lives in the collector so EVERY path that collects facts (the scheduled pass, <c>get_analysis_facts</c>, both windows of
    /// <c>compare_analysis</c>, a test that hands the collector a bare context) gets the stamp before the first division. It runs BEFORE the
    /// wait read and, like that read, carries no catch: this is the canary series, and a store that cannot answer it should fail the pass
    /// loudly (the service's catch classifies and logs it) rather than degrade into "unobserved", which would report a dead collector for a
    /// store that merely timed out.</para>
    ///
    /// <para>A zero-length or reversed window skips the read and stamps unobserved: there is no time to divide by.</para>
    /// </summary>
    private async Task CollectObservedCoverageAsync(AnalysisContext context, List<Fact> facts)
    {
        var nominalMs = context.PeriodDurationMs;
        if (nominalMs <= 0)
        {
            context.Coverage = WindowCoverage.Unobserved(nominalMs);
            return;
        }

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

        using var command = new NpgsqlCommand(CoverageSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        command.Parameters.AddWithValue(context.ServerId);
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart.AddSeconds(-CollectorDeltaCalculator.DefaultMaxGapSeconds)));
        command.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

        using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
        {
            context.Coverage = WindowCoverage.Unobserved(nominalMs);
            return;
        }

        var sampleCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
        var observedSeconds = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
        var largestDiscardedSeconds = reader.IsDBNull(2) ? 0.0 : Convert.ToDouble(reader.GetValue(2));
        var orphanCount = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
        DateTime? firstSample = reader.IsDBNull(4) ? null : reader.GetDateTime(4);
        DateTime? lastSample = reader.IsDBNull(5) ? null : reader.GetDateTime(5);

        context.Coverage = BuildCoverage(
            context, nominalMs, sampleCount, observedSeconds, largestDiscardedSeconds, orphanCount, firstSample, lastSample);

        if (context.Coverage.IsPartial)
            facts.Add(context.Coverage.ToGapFact(context.ServerId));
    }

    /// <summary>
    /// Finishes the coverage stamp from the query's row. The lead-in gap (window start to a first row that had no predecessor) and the tail
    /// gap (last row to window end, since a collector that died mid-window leaves nothing to LAG from) are window-edge properties computed
    /// here. The in-series discarded stretch comes from the query. Largest gap is the longest of the three.
    ///
    /// <para>Internal (#3542): <see cref="PgTargetFactCollector"/>'s coverage witness reads a different series (<c>pg_database_stats</c>)
    /// with the same five-column shape and finishes it through THIS method, so the two engines agree about a lead-in or a tail gap.</para>
    /// </summary>
    internal static WindowCoverage BuildCoverage(
        AnalysisContext context, double nominalMs, long sampleCount, double observedSeconds,
        double largestDiscardedSeconds, long orphanCount, DateTime? firstSample, DateTime? lastSample)
    {
        if (sampleCount == 0 || firstSample is null || lastSample is null)
            return WindowCoverage.Unobserved(nominalMs);

        var leadInMs = orphanCount > 0 ? Math.Max(0, (firstSample.Value - context.TimeRangeStart).TotalMilliseconds) : 0;
        var tailMs = Math.Max(0, (context.TimeRangeEnd - lastSample.Value).TotalMilliseconds);
        var largestGapMs = Math.Max(largestDiscardedSeconds * 1000.0, Math.Max(leadInMs, tailMs));

        return new WindowCoverage
        {
            NominalMs = nominalMs,
            ObservedMs = Math.Min(nominalMs, Math.Max(0, observedSeconds * 1000.0)),
            SampleCount = (int)Math.Min(int.MaxValue, sampleCount),
            FirstSampleTime = firstSample,
            LastSampleTime = lastSample,
            LargestGapMs = Math.Min(nominalMs, largestGapMs)
        };
    }

    /* One fact per wait across the #4884 spelling change: SQL Server reports a few wait names with a trailing
       space, which the collector stores trimmed from #4884 on. The inner query sums per stored spelling, the
       aggregation this read always ran; the outer query merges the spellings on rtrim(wait_type), once per group
       rather than once per row. Sums of sums are exact. */
    public const string WaitStatsSql = @"
SELECT
    rtrim(wait_type) AS wait_type,
    SUM(waiting_tasks) AS total_waiting_tasks,
    SUM(wait_time_ms) AS total_wait_time_ms,
    SUM(signal_wait_time_ms) AS total_signal_wait_time_ms
FROM
(
    SELECT
        wait_type,
        SUM(delta_waiting_tasks) AS waiting_tasks,
        SUM(delta_wait_time_ms) AS wait_time_ms,
        SUM(delta_signal_wait_time_ms) AS signal_wait_time_ms
    FROM v_wait_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   delta_wait_time_ms > 0
    GROUP BY wait_type
) AS per_spelling
GROUP BY rtrim(wait_type)
ORDER BY SUM(wait_time_ms) DESC";

    /// <summary>
    /// Collects wait stats facts, one Fact per significant wait type. Value is wait_time_ms / the OBSERVED collection time in the window
    /// (<see cref="AnalysisContext.ObservedDurationMs"/>): the fraction of the time the collector was up that this wait type was being waited
    /// on, not of the nominal window (#3538 A2). The metadata keeps <c>period_duration_ms</c> (the nominal window) and adds
    /// <c>coverage_fraction</c>, so the divisor is their product.
    ///
    /// <para><c>delta_wait_time_ms</c> sums the wait time of every CONCURRENT task, so a fraction above 1.0 is legal and the same 25% means
    /// different things on 4 schedulers and on 64. The scoring thresholds do not normalise for that: the correction belongs with the
    /// threshold re-derivation (#3538 A5), not the denominator fix.</para>
    ///
    /// <para>An unobserved window (coverage 0) emits NO wait facts: a fabricated fraction of 0 would read as a quiet server. The service
    /// turns that into the "unavailable" envelope.</para>
    /// </summary>
    private async Task CollectWaitStatsFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

        using var command = new NpgsqlCommand(WaitStatsSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        command.Parameters.AddWithValue(context.ServerId);
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        while (await reader.ReadAsync(context.CancellationToken))
        {
            var waitType = reader.GetString(0);
            var waitingTasks = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
            var waitTimeMs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
            var signalWaitTimeMs = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));

            if (waitTimeMs <= 0) continue;

            var fractionOfPeriod = waitTimeMs / context.ObservedDurationMs;
            var avgMsPerWait = waitingTasks > 0 ? (double)waitTimeMs / waitingTasks : 0;

            var metadata = new Dictionary<string, double>
            {
                ["wait_time_ms"] = waitTimeMs,
                ["waiting_tasks_count"] = waitingTasks,
                ["signal_wait_time_ms"] = signalWaitTimeMs,
                ["resource_wait_time_ms"] = waitTimeMs - signalWaitTimeMs,
                ["avg_ms_per_wait"] = avgMsPerWait,
                ["period_duration_ms"] = context.PeriodDurationMs
            };
            FactCollectorHelpers.AddCoverageFraction(metadata, context);

            facts.Add(new Fact
            {
                Source = "waits",
                Key = FactCollectorHelpers.WaitFactKey(waitType),
                Value = fractionOfPeriod,
                ServerId = context.ServerId,
                Metadata = metadata
            });
        }
    }

    /* #3871: the busiest 4-hour sub-window rides out of the same statement as the whole-window aggregates. date_bin's ORIGIN is the window
       start ($2, reused: Npgsql positional params may repeat), NOT an epoch. With an epoch origin a scheduled 4-hour pass that does not begin
       on a 4-hour epoch boundary splits across two buckets and its peak reads BELOW its own whole-window average, so the 4h-or-less
       degeneracy (a short window IS its own peak bucket) only holds with the window-start origin.

       The window is when the report HAPPENED (event_time), the column the blocking grids and chain reconstruction read, so the fact counts the
       events the grid shows. $4 is the EventWindowFloor for $2: blocked_process_reports is partitioned on collection_time, and an event_time
       bound gives the planner nothing to exclude chunks on. The bucket moves with the window, since a bucket origin on one column over rows
       windowed on the other would split the peak across buckets. */
    /* #5644 W1: the rows the fact counts are WAITS, not blocked-process reports. SQL Server writes a report for a still-blocked session every
       threshold seconds, so one one-minute wait was about eleven events. BlockingWaits.WaitsCteSql is the one definition (a blocked session,
       its blocker and the wait's derived start, the longest wait time kept) the alert engine and the fleet tile share, so this fact's
       event_count, the alert value and the Blocking tile agree. The wait lands in the 4-hour bucket of its latest report. The (10, 50) grading
       pair was measured on reports and now meets waits. */
    private static string BuildBlockingSql(string extraWhere) => @"
WITH " + BlockingWaits.WaitsCteSql(
        BlockingWaits.SqlDialect.Postgres, "waits",
        @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, blocking_status
    FROM blocked_process_reports
    WHERE server_id = $1
    AND   event_time >= $2
    AND   event_time <= $3
    AND   " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate + extraWhere) + @",
reports AS (
    SELECT
        wait_time_ms,
        blocking_spid,
        blocking_status,
        date_bin('4 hours', event_time, $2) AS bucket_start
    FROM waits
),
buckets AS (
    SELECT bucket_start, COUNT(*) AS bucket_event_count
    FROM reports
    GROUP BY bucket_start
)
SELECT
    COUNT(*) AS event_count,
    AVG(wait_time_ms) AS avg_wait_time_ms,
    MAX(wait_time_ms) AS max_wait_time_ms,
    COUNT(DISTINCT blocking_spid) AS distinct_head_blockers,
    COUNT(CASE WHEN blocking_status = 'sleeping' THEN 1 END) AS sleeping_blocker_count,
    (SELECT COALESCE(MAX(bucket_event_count), 0) FROM buckets) AS peak_4h_event_count,
    /* #5644: the report rows before they collapse to waits, the unit the health band's per-hour count tiers were
       measured in. Appended last so every ordinal above is where it was; the fleet tile and the viewer band read it. */
    (SELECT COUNT(*) FROM waits_marked) AS report_count,
    /* #7895: the busiest FULL bucket, and the clipped tail bucket with its own span, so the collector rates each by
       its covered hours (FactCollectorHelpers.PeakBucketRate). With the window-start origin only the last bucket can
       be short. Appended after report_count so every ordinal the fleet tile and the viewer read is where it was. */
    (SELECT COALESCE(MAX(bucket_event_count), 0) FROM buckets WHERE bucket_start + interval '4 hours' <= $3) AS peak_full_bucket_count,
    (SELECT COALESCE(MAX(bucket_event_count), 0) FROM buckets WHERE bucket_start + interval '4 hours' > $3) AS tail_bucket_count,
    (SELECT COALESCE(MAX(EXTRACT(EPOCH FROM ($3 - bucket_start))) / 3600.0, 0) FROM buckets WHERE bucket_start + interval '4 hours' > $3) AS tail_bucket_hours
FROM reports";

    public static string BlockingSql => BuildBlockingSql(@"
    AND   collection_time >= $4");

    /// <summary>The same read for an Azure SQL Database master target: $4 is the names of the databases monitored
    /// as their own targets, whose events are skipped (a NULL database still counts), and $5 the event-window
    /// floor. The list keeps its number from the scoped read and the floor takes the next one, so the floor is
    /// $4 in <see cref="BlockingSql"/> and $5 here.</summary>
    public static string BlockingSqlSkippingSeparate => BuildBlockingSql(@"
    AND   collection_time >= $5
    AND   (database_name IS NULL OR NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x)))");

    /// <summary>
    /// Collects blocking facts from blocked_process_reports into a single BLOCKING_EVENTS fact with event count, rate, and details.
    /// Value is the busiest 4-hour sub-window's events per hour (#3871): the same storm must not grade CRITICAL on a 4-hour pass and
    /// Information on a 24-hour one, and a whole-window average dilutes a one-hour storm. The 4-hour grain is the one the (10, 50) pair was
    /// measured on, and <c>events_per_hour</c> stays published as the whole-window context. Each bucket divides by its OWN covered hours
    /// (#7895, <see cref="FactCollectorHelpers.PeakBucketRate"/>): its span clipped to the window end, never more than the window's observed
    /// hours (#3538 A2: forty events in the one hour the collector saw is a 40/hr storm), never under one hour, and the peak is the highest
    /// rate, not the biggest count. With the window-start bucket origin a window of 4 hours or less is one bucket. <c>period_hours</c> stays
    /// the nominal window and <c>observed_hours</c> the observed. An unobserved window emits no fact.
    /// </summary>
    private async Task CollectBlockingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

        var separate = SeparateDatabases(context);
        using var command = new NpgsqlCommand(separate is null ? BlockingSql : BlockingSqlSkippingSeparate, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        command.Parameters.AddWithValue(context.ServerId);
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        /* The scoped read keeps its list at $4 and takes the floor as $5; the plain read has the floor at $4. */
        if (separate is not null) command.Parameters.AddWithValue(separate);
        command.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

        using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return;

        var eventCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
        if (eventCount <= 0) return;

        var avgWaitTimeMs = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
        var maxWaitTimeMs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
        var distinctHeadBlockers = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
        var sleepingBlockerCount = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
        var peakFullBucketCount = reader.IsDBNull(7) ? 0L : ToInt64(reader.GetValue(7));
        var tailBucketCount = reader.IsDBNull(8) ? 0L : ToInt64(reader.GetValue(8));
        var tailBucketHours = reader.IsDBNull(9) ? 0.0 : Convert.ToDouble(reader.GetValue(9));

        var periodHours = context.PeriodDurationMs / 3_600_000.0;
        var observedHours = context.ObservedDurationMs / 3_600_000.0;
        var eventsPerHour = eventCount / observedHours;
        var (peakEventsPerHour, peakEventCount, peakCoveredHours) =
            FactCollectorHelpers.PeakBucketRate(peakFullBucketCount, tailBucketCount, tailBucketHours, context);

        facts.Add(new Fact
        {
            Source = "blocking",
            Key = "BLOCKING_EVENTS",
            Value = peakEventsPerHour,
            ServerId = context.ServerId,
            Metadata = new Dictionary<string, double>
            {
                ["event_count"] = eventCount,
                ["events_per_hour"] = eventsPerHour,
                ["events_per_hour_peak_4h"] = peakEventsPerHour,
                ["peak_4h_event_count"] = peakEventCount,
                ["peak_4h_covered_hours"] = peakCoveredHours,
                ["avg_wait_time_ms"] = avgWaitTimeMs,
                ["max_wait_time_ms"] = maxWaitTimeMs,
                ["distinct_head_blockers"] = distinctHeadBlockers,
                ["sleeping_blocker_count"] = sleepingBlockerCount,
                ["period_hours"] = periodHours,
                ["observed_hours"] = observedHours
            }
        });
    }

    /// <summary>The window's deadlock count beside its busiest one-hour bucket's count (#7893), by when the deadlocks HAPPENED
    /// (<c>deadlock_time</c>), as the deadlock grids read them. date_bin's origin is the window start ($2, reused), the grain the DEADLOCKS
    /// fact grades, and the sum of the buckets is the count. $4 is the <see cref="EventWindowFloor"/> for $2, the partition-column bound the
    /// event window cannot supply, with no upper bound so a late-collected deadlock still counts.</summary>
    public const string DeadlocksSql = @"
WITH hours AS (
    SELECT date_bin('1 hour', deadlock_time, $2) AS bucket_start, COUNT(*) AS n
    FROM deadlocks
    WHERE server_id = $1
    AND   deadlock_time >= $2
    AND   deadlock_time <= $3
    AND   collection_time >= $4
    GROUP BY 1
)
SELECT COALESCE(SUM(n), 0)::bigint AS deadlock_count,
       COALESCE(MAX(n), 0) AS peak_1h_deadlock_count
FROM hours";

    /// <summary>Deadlocks whose row names a database that is not a separately monitored one (the event's database on the
    /// telemetry arm; a master stamp may be the connection's fallback, so it goes to the graph check): they cannot
    /// be all-in, so they count without their graphs being read. $4 is the raw list (both sides fold with lower()),
    /// $5 the event-window floor; the window is the event time, as <see cref="DeadlocksSql"/> reads it.</summary>
    public const string DeadlockOutsideCountSql = @"
SELECT COUNT(*)
FROM deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   database_name IS NOT NULL
AND   lower(database_name) <> 'master'
AND   NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>The graphs the every-process rule still has to decide: the row's database is unknown, is master, or is a
    /// separately monitored one. Windowed as <see cref="DeadlocksSql"/> ($4 the list, $5 the floor), so
    /// the arms count the same events.</summary>
    public const string DeadlockGraphsSql = @"
SELECT deadlock_graph_xml
FROM deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   (database_name IS NULL OR lower(database_name) = 'master' OR lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>#7893: <see cref="DeadlockOutsideCountSql"/>'s rows grouped into one-hour buckets with the window start
    /// ($2) as the origin, so the scoped DEADLOCKS fact can find its busiest hour without reading the rows.</summary>
    public const string DeadlockOutsideByHourSql = @"
SELECT date_bin('1 hour', deadlock_time, $2) AS bucket_start, COUNT(*)
FROM deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   database_name IS NOT NULL
AND   lower(database_name) <> 'master'
AND   NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))
GROUP BY 1";

    /// <summary>#7893: the graphs <see cref="DeadlockGraphsSql"/> selects, each with its event time, so a graph that
    /// counts can be placed in its hour.</summary>
    public const string DeadlockGraphTimesSql = @"
SELECT deadlock_time, deadlock_graph_xml
FROM deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   (database_name IS NULL OR lower(database_name) = 'master' OR lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>The count and the newest time of the outside rows: <see cref="DeadlockOutsideCountSql"/>'s predicate and
    /// parameters ($4 the list, $5 the floor), reading the newest time beside the count so one statement answers both.</summary>
    public const string DeadlockOutsideCountNewestSql = @"
SELECT COUNT(*), MAX(deadlock_time)
FROM v_deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   database_name IS NOT NULL
AND   lower(database_name) <> 'master'
AND   NOT (lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>The graphs <see cref="DeadlockGraphsSql"/> selects, with each one's event time, so the same pass that
    /// counts the graphs can find the newest of the ones it counts.</summary>
    public const string DeadlockGraphsWithTimeSql = @"
SELECT deadlock_time, deadlock_graph_xml
FROM v_deadlocks
WHERE server_id = $1
AND   deadlock_time >= $2
AND   deadlock_time <= $3
AND   collection_time >= $5
AND   (database_name IS NULL OR lower(database_name) = 'master' OR lower(database_name) = ANY(SELECT lower(x) FROM unnest($4::text[]) x))";

    /// <summary>
    /// The window's deadlocks that do not belong wholly to the separately monitored databases (the rule
    /// <see cref="CountDeadlocksSkippingSeparateAsync"/> counts by) and the newest event time among them, from one pass: the outside rows
    /// come from one statement, each graph is read and parsed once, and a graph that counts adds to the count and the newest time.
    /// <c>Newest</c> is null when none counts or none has an event time. Rows with no event time are outside the window, as in the count.
    /// </summary>
    internal static async Task<(long Count, DateTime? Newest)> CountAndNewestDeadlocksSkippingSeparateAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end,
        IReadOnlyList<string> separate, System.Threading.CancellationToken ct, int commandTimeoutSeconds = FactCommandTimeoutSeconds)
    {
        var bound = separate.ToArray();
        long count;
        DateTime? newest;
        using (var outsideCommand = new NpgsqlCommand(DeadlockOutsideCountNewestSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            outsideCommand.Parameters.AddWithValue(serverId);
            outsideCommand.Parameters.AddWithValue(AsNaive(start));
            outsideCommand.Parameters.AddWithValue(AsNaive(end));
            outsideCommand.Parameters.AddWithValue(bound);
            outsideCommand.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(start));
            using var outsideReader = await outsideCommand.ExecuteReaderAsync(ct);
            await outsideReader.ReadAsync(ct);
            count = outsideReader.IsDBNull(0) ? 0L : outsideReader.GetInt64(0);
            newest = outsideReader.IsDBNull(1) ? null : outsideReader.GetDateTime(1);
        }

        using var command = new NpgsqlCommand(DeadlockGraphsWithTimeSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AsNaive(start));
        command.Parameters.AddWithValue(AsNaive(end));
        command.Parameters.AddWithValue(bound);
        command.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(start));
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var xml = reader.IsDBNull(1) ? null : reader.GetString(1);
            if (PerformanceMonitor.Common.DeadlockGraphDatabases.AllIn(xml, separate))
            {
                continue;
            }

            count++;
            if (!reader.IsDBNull(0))
            {
                var time = reader.GetDateTime(0);
                if (newest is null || time > newest)
                {
                    newest = time;
                }
            }
        }

        return (count, newest);
    }

    /// <summary>The separately monitored databases as the SQL arm binds them (raw: each statement folds both
    /// sides with one lower()), or null when the context names none.</summary>
    internal static string[]? SeparateDatabases(AnalysisContext context)
    {
        var list = context.SeparatelyMonitoredDatabases;
        return list is not null && list.Count > 0 ? list.ToArray() : null;
    }

    /// <summary>Counts the window's deadlocks that do not belong wholly to the separately monitored databases
    /// (the engine's every-process rule, shared with the alert sweep). Deadlocks whose row's database is
    /// not separately monitored are counted in SQL; only the rest are read as graphs and parsed.</summary>
    internal static async Task<long> CountDeadlocksSkippingSeparateAsync(
        NpgsqlConnection connection, string outsideCountSql, string graphsSql, int serverId, DateTime start, DateTime end,
        IReadOnlyList<string> separate, System.Threading.CancellationToken ct, int commandTimeoutSeconds = FactCommandTimeoutSeconds)
    {
        var bound = separate.ToArray();
        long count;
        using (var countCommand = new NpgsqlCommand(outsideCountSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            countCommand.Parameters.AddWithValue(serverId);
            countCommand.Parameters.AddWithValue(AsNaive(start));
            countCommand.Parameters.AddWithValue(AsNaive(end));
            countCommand.Parameters.AddWithValue(bound);
            countCommand.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(start));
            count = Convert.ToInt64(await countCommand.ExecuteScalarAsync(ct) ?? 0L);
        }

        using var command = new NpgsqlCommand(graphsSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AsNaive(start));
        command.Parameters.AddWithValue(AsNaive(end));
        command.Parameters.AddWithValue(bound);
        command.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(start));
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var xml = reader.IsDBNull(0) ? null : reader.GetString(0);
            if (!PerformanceMonitor.Common.DeadlockGraphDatabases.AllIn(xml, separate)) count++;
        }
        return count;
    }

    /// <summary>#7893: <see cref="CountDeadlocksSkippingSeparateAsync"/>'s count beside the busiest one-hour bucket's
    /// count, the buckets taking <paramref name="start"/> as their origin. The outside rows arrive already grouped by
    /// hour (<see cref="DeadlockOutsideByHourSql"/>); each remaining graph is read once with its time
    /// (<see cref="DeadlockGraphTimesSql"/>) and, when it counts, placed in its hour.</summary>
    internal static async Task<(long Count, long PeakHourCount)> CountDeadlocksAndPeakHourSkippingSeparateAsync(
        NpgsqlConnection connection, int serverId, DateTime start, DateTime end,
        IReadOnlyList<string> separate, System.Threading.CancellationToken ct, int commandTimeoutSeconds = FactCommandTimeoutSeconds)
    {
        var bound = separate.ToArray();
        var floor = PerformanceMonitor.Darling.Storage.EventWindowFloor.For(start);
        var perHour = new Dictionary<long, long>();
        long count = 0;
        using (var outsideCommand = new NpgsqlCommand(DeadlockOutsideByHourSql, connection) { CommandTimeout = commandTimeoutSeconds })
        {
            outsideCommand.Parameters.AddWithValue(serverId);
            outsideCommand.Parameters.AddWithValue(AsNaive(start));
            outsideCommand.Parameters.AddWithValue(AsNaive(end));
            outsideCommand.Parameters.AddWithValue(bound);
            outsideCommand.Parameters.AddWithValue(floor);
            using var outsideReader = await outsideCommand.ExecuteReaderAsync(ct);
            while (await outsideReader.ReadAsync(ct))
            {
                var hour = (long)Math.Floor((outsideReader.GetDateTime(0) - AsNaive(start)).TotalHours);
                var n = Convert.ToInt64(outsideReader.GetValue(1));
                count += n;
                perHour[hour] = perHour.TryGetValue(hour, out var have) ? have + n : n;
            }
        }

        using var command = new NpgsqlCommand(DeadlockGraphTimesSql, connection) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(AsNaive(start));
        command.Parameters.AddWithValue(AsNaive(end));
        command.Parameters.AddWithValue(bound);
        command.Parameters.AddWithValue(floor);
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var xml = reader.IsDBNull(1) ? null : reader.GetString(1);
            if (PerformanceMonitor.Common.DeadlockGraphDatabases.AllIn(xml, separate)) continue;
            count++;
            if (reader.IsDBNull(0)) continue;
            var hour = (long)Math.Floor((reader.GetDateTime(0) - AsNaive(start)).TotalHours);
            perHour[hour] = perHour.TryGetValue(hour, out var have) ? have + 1 : 1;
        }
        return (count, perHour.Count == 0 ? 0 : perHour.Values.Max());
    }

    /// <summary>
    /// Collects deadlock facts from the deadlocks table into a single DEADLOCKS fact with count and rate. Value is the busiest ONE-HOUR
    /// bucket's deadlocks (#7893), the server-hour grain the scorer's (5, 20) pair was measured on, so the same storm grades the same on a
    /// 4-hour pass and a 24-hour read, where a whole-window average dilutes a one-hour burst. Buckets take the window-start origin
    /// (<c>date_bin</c>, as the blocking peak does), and a one-hour bucket's rate per hour is its count: one hour is the floor the blocking
    /// peak's covered hours never drop under, so no coverage scaling applies. <c>deadlocks_per_hour</c> stays published as the whole-window
    /// context, per OBSERVED hour (#3538 A2). <c>period_hours</c> is nominal and <c>observed_hours</c> its divisor. An unobserved window
    /// emits no fact.
    /// </summary>
    private async Task CollectDeadlockFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

        long deadlockCount;
        long peakHourCount;
        if (context.SeparatelyMonitoredDatabases is { Count: > 0 } separate)
        {
            (deadlockCount, peakHourCount) = await CountDeadlocksAndPeakHourSkippingSeparateAsync(
                connection, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                separate, context.CancellationToken);
        }
        else
        {
            using var command = new NpgsqlCommand(DeadlocksSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            command.Parameters.AddWithValue(context.ServerId);
            command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            command.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

            using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;
            deadlockCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
            peakHourCount = reader.IsDBNull(1) ? 0L : ToInt64(reader.GetValue(1));
        }
        if (deadlockCount <= 0) return;

        var periodHours = context.PeriodDurationMs / 3_600_000.0;
        var observedHours = context.ObservedDurationMs / 3_600_000.0;
        var deadlocksPerHour = deadlockCount / observedHours;
        var peakDeadlocksPerHour = (double)peakHourCount;

        facts.Add(new Fact
        {
            Source = "blocking",
            Key = "DEADLOCKS",
            Value = peakDeadlocksPerHour,
            ServerId = context.ServerId,
            Metadata = new Dictionary<string, double>
            {
                ["deadlock_count"] = deadlockCount,
                ["deadlocks_per_hour"] = deadlocksPerHour,
                ["deadlocks_per_hour_peak_1h"] = peakDeadlocksPerHour,
                ["peak_1h_deadlock_count"] = peakHourCount,
                ["period_hours"] = periodHours,
                ["observed_hours"] = observedHours
            }
        });
    }

    // SpidFilter keeps this in lockstep with the drill-down + viewer fetch on the apex
    // (Lite maps a missing blocker to spid 0 — see PgBlockingPairRowQuery).
    public const string BlockingChainSql = $@"{BlockingChainHead}
ORDER BY event_time DESC
LIMIT 5000";

    /// <summary>#9346: <see cref="BlockingChainSql"/> with a master target's separately monitored databases cut before the cap too; the list is $5.</summary>
    public const string BlockingChainSkippingSeparateSql = $@"{BlockingChainHead}
{PgBlockingPairRowQuery.SeparateDatabasesBprFilter}
ORDER BY event_time DESC
LIMIT 5000";

    private const string BlockingChainHead = $@"
SELECT
    {PgBlockingPairRowQuery.LeadingColumns},
    blocked_sql_text,
    blocking_sql_text,
    {PgBlockingPairRowQuery.IdentityColumns},
    contentious_object,
    {PgBlockingPairRowQuery.TrailingIdentityColumns}
FROM v_blocked_process_reports
WHERE server_id = $1
AND   event_time >= $2
AND   event_time <= $3
AND   collection_time >= $4
{PgBlockingPairRowQuery.SpidFilter}
{PgBlockingPairRowQuery.NotMonitorOnlyPairFilter}";

    /// <summary>
    /// Reconstructs blocking chains from blocked_process_reports (per-pair rows) and emits one aggregate BLOCKING_CHAIN fact for the worst
    /// chain (apex head blocker, depth, transitive victim count), structure the BLOCKING_EVENTS rate is blind to.
    /// </summary>
    private async Task CollectBlockingChainFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        const int maxPairs = 5000;
        const int maxDepth = 50;
        const int stepBudget = 100_000;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            /* #9346: a master target leaves out the pairs of databases monitored as their own targets (the rule the BLOCKING_EVENTS fact applies), so one chain
               does not page from both targets. Both reads cut them inside the query, before their 5,000-row cap, like the monitor-only pairs. */
            var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } list ? list.ToArray() : null;
            using var command = new NpgsqlCommand(separate is null ? BlockingChainSql : BlockingChainSkippingSeparateSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            command.Parameters.AddWithValue(context.ServerId);
            command.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            command.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            /* The partition-column floor, so a late-collected report still counts and old chunks stay closed. */
            command.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));
            if (separate is not null) command.Parameters.AddWithValue(separate);

            var rows = new List<BlockingPairRow>();
            using (var reader = await command.ExecuteReaderAsync(context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                    rows.Add(PgBlockingPairRowQuery.Read(reader));
            }

            // Always-on DMV blocking snapshot fallback (works when the blocked-process-report XE is empty,
            // e.g. AWS RDS). Merge BEFORE the empty check so DMV-only blocking still produces facts.
            /* A FACTORY that stamps the deadline, not the bare `connection.CreateCommand` method group (#2874). AppendDmvSnapshotRowsAsync sets
               only CommandText on what this returns, so a deadline set HERE is the only one the command can get. A method group has no `(`
               after it, so it matches neither source-check regex. FactCommandTimeoutSeconds because this read shares the pass budget of this
               collector's other commands, not the drill-down's 30 (#2871). */
            await PgBlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
                () =>
                {
                    var dmvCommand = connection.CreateCommand();
                    dmvCommand.CommandTimeout = FactCommandTimeoutSeconds;
                    return dmvCommand;
                },
                rows, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                context.CancellationToken, excludeMonitorOnlyPairs: true, separateDatabases: separate);

            /* #9340: a pair whose two sessions are both the monitor's own is no blocking evidence, as the BLOCKING_EVENTS read leaves it out.
               Both reads cut it inside the query, before their 5,000-row cap, so newer monitor-only rows cannot push real pairs out. */

            if (rows.Count == 0) return;

            var reconstruction = BlockingChainReconstructor.Reconstruct(rows, maxDepth, maxPairs, stepBudget, scopeByMonitorLoop: true);
            if (reconstruction.Chains.Count == 0) return;

            /* Built by the shared BlockingChainFactBuilder, so both products grade and describe the chain the
               same way. The interval is this server's effective blocking-collector cadence (stamped beside the
               latest-value bounds), else the shipped default: it decides whether the chain's newest sample is
               recent enough to say it was still blocking when the window ended. */
            var collectionInterval = context.BlockingCollectionIntervalMinutes
                ?? CollectorScheduleDefaults.DefaultBlockingIntervalMinutes;
            facts.Add(BlockingChainFactBuilder.Build(context, reconstruction, rows, collectionInterval));
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

}
