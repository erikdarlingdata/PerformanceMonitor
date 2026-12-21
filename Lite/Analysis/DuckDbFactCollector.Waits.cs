using System;
using System.Collections.Generic;
using System.Linq;
using System.Numerics;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Analysis;

public partial class DuckDbFactCollector
{
    /// <summary>
    /// Step 0 of every pass (#3538 A2): stamps <see cref="AnalysisContext.Coverage"/> from the wait-stats collection series and,
    /// when the window was only partly observed, emits the <see cref="WindowCoverage.FactKey"/> context fact.
    /// Every rate and fraction fact below divides by this stamp. Darling's <c>PgFactCollector.CollectObservedCoverageAsync</c>
    /// is the twin and the SQL is byte-identical. <see cref="WindowCoverage"/> carries the measurement's argument.
    ///
    /// <para><c>$4</c> is the window start minus the gap policy so the first in-window row finds its predecessor.
    /// <c>$5</c> is <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>, bound so this read and the delta calculator
    /// agree where "observed" ends. The lead-in and tail gaps are finished in C# because the row set cannot see the window's edges.</para>
    ///
    /// <para>It lives here, not in <c>AnalysisService</c>, so every path that collects facts gets the stamp before the first
    /// division. It carries no catch: a store that cannot answer should fail the pass loudly, not degrade into "unobserved",
    /// which would report a dead collector.</para>
    /// </summary>
    private async Task CollectObservedCoverageAsync(AnalysisContext context, List<Fact> facts)
    {
        var nominalMs = context.PeriodDurationMs;
        if (nominalMs <= 0)
        {
            /* A zero-length or reversed window: no time to divide by and nothing the series could say. */
            context.Coverage = WindowCoverage.Unobserved(nominalMs);
            return;
        }

        var plan = await _duckDb.PlanArchiveReadAsync(FactArchiveSpans.WaitStats, context.TimeRangeStart.AddSeconds(-CollectorDeltaCalculator.DefaultMaxGapSeconds), context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var command = connection.CreateCommand();
        command.CommandText = @"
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

        command.CommandText = plan.Apply(command.CommandText);
        command.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart.AddSeconds(-CollectorDeltaCalculator.DefaultMaxGapSeconds) });
        command.Parameters.Add(new DuckDBParameter { Value = CollectorDeltaCalculator.DefaultMaxGapSeconds });

        using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken))
        {
            context.Coverage = WindowCoverage.Unobserved(nominalMs);
            return;
        }

        /* DuckDB hands SUM over integers back as a HUGEINT (BigInteger) — hence ToInt64, the
           BigInteger-tolerant shared reader — and the epoch sums back as DOUBLE. */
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
    /// Finishes the coverage stamp from the query's row. The lead-in gap and the tail gap (a collector that died
    /// mid-window leaves nothing to LAG from) are window-edge properties computed here. Darling's <c>PgFactCollector.BuildCoverage</c> verbatim.
    /// </summary>
    private static WindowCoverage BuildCoverage(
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

    /// <summary>
    /// Collects one wait stats Fact per significant wait type. Value is wait_time_ms over the OBSERVED collection time
    /// (<see cref="AnalysisContext.ObservedDurationMs"/>), not the nominal window (#3538 A2). The metadata keeps
    /// <c>period_duration_ms</c> and <c>coverage_fraction</c>, so the divisor is their product.
    ///
    /// <para><c>delta_wait_time_ms</c> sums every CONCURRENT task, so a fraction above 1.0 is legal and the same 25% means
    /// different things on 4 and 64 schedulers. The thresholds do not normalise for that (#3538 A5).</para>
    ///
    /// <para>An unobserved window (coverage 0) emits no wait facts: a fabricated 0 would read as a quiet server.</para>
    /// </summary>
    private async Task CollectWaitStatsFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        var plan = await _duckDb.PlanArchiveReadAsync(FactArchiveSpans.WaitStats, context.TimeRangeStart, context.CancellationToken);
        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var command = connection.CreateCommand();
        /* Keyed on rtrim(wait_type): rows stored before the collectors trimmed wait names keep the DMV's
           trailing space, and they are the same wait as the clean name (IgnoredWaitTypes.BuildExclusionClause). */
        command.CommandText = @"
SELECT
    rtrim(wait_type) AS wait_type,
    SUM(delta_waiting_tasks) AS total_waiting_tasks,
    SUM(delta_wait_time_ms) AS total_wait_time_ms,
    SUM(delta_signal_wait_time_ms) AS total_signal_wait_time_ms
FROM v_wait_stats
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   delta_wait_time_ms > 0
GROUP BY rtrim(wait_type)
ORDER BY SUM(delta_wait_time_ms) DESC";

        command.CommandText = plan.Apply(command.CommandText);
        command.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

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

    /// <summary>
    /// Collects the BLOCKING_EVENTS fact from blocked_process_reports. Value is the busiest 4-hour sub-window's events per
    /// hour (#3871), the PG collector's shape (see <c>PgFactCollector.CollectBlockingFactsAsync</c>). Each bucket divides by
    /// its OWN covered hours (#7895, <see cref="FactCollectorHelpers.PeakBucketRate"/>), never under one hour.
    /// DuckDB's 3-arg <c>time_bucket</c> takes the same window-start origin as PG's <c>date_bin</c>.
    /// <c>events_per_hour</c> stays published as whole-window context.
    /// </summary>
    private async Task CollectBlockingFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        using var command = connection.CreateCommand();
        var scopeList = context.SeparatelyMonitoredDatabases;
        var scopeFilter = SeparatelyMonitoredScope.BprFilter(scopeList, 4);
        /* #5644 W1: the rows the fact counts are WAITS (BlockingWaits.WaitsCteSql: a blocked session, its blocker
           and the wait's derived start, the longest wait time kept), not blocked-process reports, which SQL
           Server writes for a still-blocked session every threshold seconds. The PG collector counts the same
           way, from the same definition. */
        command.CommandText = (@"
WITH " + BlockingWaits.WaitsCteSql(
            BlockingWaits.SqlDialect.DuckDb, "waits",
            @"SELECT blocked_spid, blocking_spid, event_time, wait_time_ms, blocking_status
    FROM " + StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time <= $3 AND " + PerformanceMonitor.Common.MonitorApplicationNames.StoreNotMonitorOnlyBlockingPairPredicate + "{SCOPE}") + @" AS ev") + @",
reports AS (
    SELECT
        wait_time_ms,
        blocking_spid,
        blocking_status,
        time_bucket(INTERVAL '4 hours', event_time, $2) AS bucket_start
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
    /* #7895: the busiest FULL bucket, and the clipped tail bucket with its own span, so each is rated by its covered
       hours (FactCollectorHelpers.PeakBucketRate). With the window-start origin only the last bucket can be short. */
    (SELECT COALESCE(MAX(bucket_event_count), 0) FROM buckets WHERE bucket_start + INTERVAL '4 hours' <= $3) AS peak_full_bucket_count,
    (SELECT COALESCE(MAX(bucket_event_count), 0) FROM buckets WHERE bucket_start + INTERVAL '4 hours' > $3) AS tail_bucket_count,
    (SELECT COALESCE(MAX(date_diff('second', bucket_start, $3)) / 3600.0, 0) FROM buckets WHERE bucket_start + INTERVAL '4 hours' > $3) AS tail_bucket_hours
FROM reports").Replace("{SCOPE}", scopeFilter);

        command.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
        command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
        SeparatelyMonitoredScope.AddParameters(command, scopeList);

        using var reader = await command.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return;

        var eventCount = reader.IsDBNull(0) ? 0L : ToInt64(reader.GetValue(0));
        if (eventCount <= 0) return;

        var avgWaitTimeMs = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
        var maxWaitTimeMs = reader.IsDBNull(2) ? 0L : ToInt64(reader.GetValue(2));
        var distinctHeadBlockers = reader.IsDBNull(3) ? 0L : ToInt64(reader.GetValue(3));
        var sleepingBlockerCount = reader.IsDBNull(4) ? 0L : ToInt64(reader.GetValue(4));
        var peakFullBucketCount = reader.IsDBNull(5) ? 0L : ToInt64(reader.GetValue(5));
        var tailBucketCount = reader.IsDBNull(6) ? 0L : ToInt64(reader.GetValue(6));
        var tailBucketHours = reader.IsDBNull(7) ? 0.0 : Convert.ToDouble(reader.GetValue(7));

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

    /// <summary>
    /// Collects the DEADLOCKS fact from v_deadlocks, counting each stored deadlock once.
    /// Value is the busiest one-hour bucket's deadlocks (#7893), the grain the scorer's (5, 20) pair was measured on.
    /// A one-hour bucket's rate per hour is its count, so no coverage scaling applies. <c>deadlocks_per_hour</c> stays
    /// published as whole-window context, per OBSERVED hour (#3538 A2). An unobserved window emits no fact.
    /// </summary>
    private async Task CollectDeadlockFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(context.CancellationToken);

        long deadlockCount;
        long peakHourCount;
        if (context.SeparatelyMonitoredDatabases is { Count: > 0 } scopeList)
        {
            (deadlockCount, peakHourCount) = await SeparatelyMonitoredScope.CountDeadlocksAndPeakHourAsync(
                connection, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                inclusiveEnd: true, scopeList, context.CancellationToken);
        }
        else
        {
            using var command = connection.CreateCommand();
            /* #7893: the busiest one-hour bucket beside the window's count, each stored identity counted once in
               both (a copy keeps its first copy's deadlock_time, so copies share a bucket). */
            command.CommandText = @"
SELECT " + StoredEventCopies.DeadlockDistinctCount + @" AS deadlock_count,
    (SELECT COALESCE(MAX(n), 0)
     FROM (SELECT " + StoredEventCopies.DeadlockDistinctCount + @" AS n
           FROM v_deadlocks AS dl
           WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time <= $3
           GROUP BY time_bucket(INTERVAL '1 hour', deadlock_time, $2)) AS hours) AS peak_1h_deadlock_count
FROM v_deadlocks AS dl
WHERE server_id = $1 AND deadlock_time >= $2 AND deadlock_time <= $3";

            command.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });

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

    /// <summary>
    /// Reconstructs blocking chains from blocked_process_reports and emits one BLOCKING_CHAIN fact for the worst chain
    /// (apex head blocker, depth, transitive victim count), which the BLOCKING_EVENTS rate cannot show.
    /// </summary>
    private async Task CollectBlockingChainFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        const int maxPairs = 5000;
        const int maxDepth = 50;
        const int stepBudget = 100_000;

        try
        {
            /* #7256: the snapshot fallback read below reads the hot table alone for a window newer than the archive. */
            var plan = await _duckDb.PlanArchiveReadAsync(FactArchiveSpans.BlockingSnapshots, context.TimeRangeStart, context.CancellationToken);
            using var readLock = _duckDb.AcquireReadLock(context.CancellationToken);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(context.CancellationToken);

            using var command = connection.CreateCommand();
            /* #9346: on an Azure SQL Database master target, pairs of databases monitored as their own targets are skipped, so one chain
               does not page from both targets. Both reads cut them inside the query, before their 5,000-row cap, like the monitor-only
               pairs. A pair with no database stays. */
            var separate = context.SeparatelyMonitoredDatabases is { Count: > 0 } scopedList ? scopedList : null;
            // SpidFilter keeps this in lockstep with the drill-down + viewer fetch on the apex
            // (Lite maps a missing blocker to spid 0 — see BlockingPairRowQuery).
            command.CommandText = $@"
SELECT
    {BlockingPairRowQuery.LeadingColumns},
    blocked_sql_text,
    blocking_sql_text,
    {BlockingPairRowQuery.IdentityColumns},
    contentious_object,
    {BlockingPairRowQuery.TrailingIdentityColumns}
FROM {StoredEventCopies.BlockedProcessReports("server_id = $1 AND event_time >= $2 AND event_time <= $3 " + BlockingPairRowQuery.SpidFilter + " " + BlockingPairRowQuery.NotMonitorOnlyPairFilter + SeparatelyMonitoredScope.BprFilter(separate, 4))} AS ev
ORDER BY event_time DESC
LIMIT 5000";

            command.Parameters.Add(new DuckDBParameter { Value = context.ServerId });
            command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeStart });
            command.Parameters.Add(new DuckDBParameter { Value = context.TimeRangeEnd });
            SeparatelyMonitoredScope.AddParameters(command, separate);

            var rows = new List<BlockingPairRow>();
            using (var reader = await command.ExecuteReaderAsync(context.CancellationToken))
            {
                while (await reader.ReadAsync(context.CancellationToken))
                    rows.Add(BlockingPairRowQuery.Read(reader));
            }

            /* Always-on DMV blocking snapshot fallback (works when the blocked-process-report XE is empty,
               e.g. AWS RDS). Merge BEFORE the empty check so DMV-only blocking still produces facts.
               #9340: a pair whose two sessions are both the monitor's own is no blocking evidence, as the BLOCKING_EVENTS read leaves it out.
               Both reads cut it inside the query, before their 5,000-row cap, so newer monitor-only rows cannot push real pairs out. */
            await BlockingPairRowQuery.AppendDmvSnapshotRowsAsync(
                connection.CreateCommand, rows, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd,
                context.CancellationToken, plan: plan, excludeMonitorOnlyPairs: true, separateDatabases: separate);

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
        catch (Exception ex) when (!AnalysisAbandon.IsExpected(ex, context.CancellationToken))
        {
            /* Degrades to "no facts" so one unavailable input cannot cost this server its other
               facts — but WHY it degraded is reported, not assumed (#2826): a cancelled query is
               not "no data". An abandonment is NOT swallowed here (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

}
