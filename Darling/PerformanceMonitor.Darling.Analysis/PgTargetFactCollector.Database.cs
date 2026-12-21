/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// Per-database counters of the window, differenced per <c>database_name</c> series and summed, one row per database.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window (naive UTC), <c>$4</c> window midpoint (for the <c>PG_TPS</c> second-half rate),
    /// <c>$5</c> <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>: a difference over a longer interval spans a collector
    /// outage and is left out of every sum and of the observed seconds (#8156).
    /// Differencing matches <c>DarlingPgDatabaseReader.PgDatabaseSql</c>: the first sample is excluded by ROW_NUMBER, not
    /// <c>LAG(stats_reset) IS NOT NULL</c>, because a database's first reset moves <c>stats_reset</c> from NULL to a timestamp.
    /// The fleet card's <c>FleetPgDeadlockSql</c> and the buffer composite use the same shape and must agree.
    /// <c>intervals</c> counts differences taken, so a zero is a measurement. <c>blks_hit</c>/<c>blks_read</c> belong to the buffer
    /// composite (D2). No <c>HAVING</c> or <c>LIMIT</c>: the pass sums every database, including the NULL-named shared-relation row.
    /// </summary>
    public const string PgTargetDatabaseCountersSql = @"
WITH differenced AS (
    SELECT
        database_name,
        collection_time,
        xact_commit   - LAG(xact_commit)   OVER series AS raw_xact_commit,
        xact_rollback - LAG(xact_rollback) OVER series AS raw_xact_rollback,
        temp_files    - LAG(temp_files)    OVER series AS raw_temp_files,
        temp_bytes    - LAG(temp_bytes)    OVER series AS raw_temp_bytes,
        deadlocks     - LAG(deadlocks)     OVER series AS raw_deadlocks,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here
    FROM pg_database_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (
        PARTITION BY database_name
        ORDER BY collection_time
    )
),
sampled AS (
    /* #8156: a difference whose own interval is longer than the gap policy ($5) spans a collector outage. The
       coverage witness leaves those seconds out of the observed time, so the deltas leave the counters out too;
       the row stays a sample and its reset stamp still counts. */
    SELECT
        database_name,
        collection_time,
        reset_here,
        interval_sec,
        CASE WHEN interval_sec <= $5 THEN raw_xact_commit   END AS raw_xact_commit,
        CASE WHEN interval_sec <= $5 THEN raw_xact_rollback END AS raw_xact_rollback,
        CASE WHEN interval_sec <= $5 THEN raw_temp_files    END AS raw_temp_files,
        CASE WHEN interval_sec <= $5 THEN raw_temp_bytes    END AS raw_temp_bytes,
        CASE WHEN interval_sec <= $5 THEN raw_deadlocks     END AS raw_deadlocks
    FROM differenced
)
SELECT
    database_name,
    CAST(coalesce(SUM(GREATEST(raw_xact_commit, 0)), 0) AS bigint)   AS xact_commit,
    CAST(coalesce(SUM(GREATEST(raw_xact_rollback, 0)), 0) AS bigint) AS xact_rollback,
    CAST(coalesce(SUM(GREATEST(raw_temp_files, 0)), 0) AS bigint)    AS temp_files,
    CAST(coalesce(SUM(GREATEST(raw_temp_bytes, 0)), 0) AS bigint)    AS temp_bytes,
    CAST(coalesce(SUM(GREATEST(raw_deadlocks, 0)), 0) AS bigint)     AS deadlocks,
    CAST(coalesce(SUM(GREATEST(raw_xact_commit, 0) + GREATEST(raw_xact_rollback, 0)) FILTER (WHERE collection_time > $4), 0) AS bigint) AS xact_second_half,
    CAST(count(raw_deadlocks) FILTER (WHERE collection_time > $4) AS integer) AS intervals_second_half,
    CAST(count(*) FILTER (WHERE reset_here) AS integer)              AS stats_reset_count,
    CAST(count(*) FILTER (WHERE LEAST(raw_xact_commit, raw_xact_rollback, raw_temp_files, raw_temp_bytes, raw_deadlocks) < 0) AS integer) AS counter_rewind_count,
    CAST(count(*) AS integer)                                        AS sample_count,
    CAST(count(raw_deadlocks) AS integer)                            AS intervals,
    coalesce(SUM(interval_sec) FILTER (WHERE raw_deadlocks IS NOT NULL AND collection_time > $4), 0) AS observed_seconds_second_half,
    coalesce(SUM(interval_sec) FILTER (WHERE raw_deadlocks IS NOT NULL), 0) AS observed_seconds
FROM sampled
GROUP BY database_name
ORDER BY coalesce(SUM(GREATEST(raw_temp_bytes, 0)), 0) DESC";

    /// <summary>
    /// Deadlock reports captured from the log for the window, the exemplar figure beside the <c>PG_DEADLOCK_RATE</c> counter.
    /// <c>$4</c> is the <see cref="PerformanceMonitor.Darling.Storage.EventWindowFloor"/> for <c>$2</c>. Windowed on <c>occurred_at</c>,
    /// falling back to <c>collection_time</c> when the parser could not read it (nullable), with the floor as chunk-excluding bound.
    /// </summary>
    public const string PgTargetDeadlockExemplarCountSql = @"
SELECT CAST(count(*) AS integer) AS exemplar_count
FROM pg_deadlocks
WHERE server_id = $1
AND   COALESCE(occurred_at, collection_time) >= $2
AND   COALESCE(occurred_at, collection_time) <= $3
AND   collection_time >= $4";

    /// <summary>
    /// The one <c>pg_database_stats</c> read of the pass, emitting <c>PG_TPS</c>, <c>PG_DEADLOCK_RATE</c> and <c>PG_TEMP_SPILL</c>.
    /// <c>PG_HIT_RATIO</c> is not emitted: it is an arm of <c>PG_BUFFER_CACHE_PRESSURE</c> and a second fact would double-count it (D2).
    /// Rates divide by <see cref="AnalysisContext.ObservedDurationMs"/> (#3538), not the nominal window. Each fact is emitted only
    /// when its own counter moved, and nothing when no difference was taken. The plumbing e2e pins flat counters to the registry fact.
    /// <c>PG_DEADLOCK_RATE</c> is the counter's rate, never a <c>pg_deadlocks</c> row count, because the log tail is lossy on busy servers.
    /// <c>counter_count</c> and <c>exemplar_count</c> ride together. The exemplar read has its own degrade and runs only when the counter moved.
    /// <c>PG_TEMP_SPILL</c> names the top-spilling database. <c>work_mem</c> and <c>max_connections</c> come from the config facts
    /// emitted earlier (Config before Database).
    /// <c>temp_spill_bytes_per_sec</c> is stamped onto <c>CONFIG_PG_WORK_MEM</c> because the scorer grades one fact at a time and
    /// <c>FactScorer.ScoreAll</c> never amplifies a base of 0 (D5).
    /// </summary>
    private async partial Task CollectDatabaseFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        /* #12130: before the rate arms' early returns, which need observed seconds this fact does not. */
        await AddChecksumFailuresFactAsync(context, facts);
        await AddCorruptionLogEventsFactAsync(context, facts);
        await AddLogExhaustionFactsAsync(context, facts);
        await AddParallelWorkerStarvationFactAsync(context, facts);

        if (context.ObservedDurationMs <= 0) return;

        long xactCommit = 0, xactRollback = 0, tempFiles = 0, tempBytes = 0, deadlocks = 0, xactSecondHalf = 0;
        int statsResetCount = 0, counterRewindCount = 0, sampleCount = 0, intervals = 0, intervalsSecondHalf = 0, databases = 0;
        double observedSecondsBySeries = 0, observedSecondsSecondHalf = 0;
        string? topSpillDatabase = null;
        long topSpillBytes = 0;
        string? topDeadlockDatabase = null;
        long topDeadlocks = 0;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetDatabaseCountersSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart + (context.TimeRangeEnd - context.TimeRangeStart) / 2));
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                /* The shared-relation row has a NULL name; it is a real series and sums in, but it cannot be
                   "the database that spilled the most" by name. */
                var databaseName = reader.IsDBNull(0) ? null : reader.GetString(0);
                var rowCommit = ToInt64(reader.GetValue(1));
                var rowRollback = ToInt64(reader.GetValue(2));
                var rowTempFiles = ToInt64(reader.GetValue(3));
                var rowTempBytes = ToInt64(reader.GetValue(4));
                var rowDeadlocks = ToInt64(reader.GetValue(5));

                xactCommit += rowCommit;
                xactRollback += rowRollback;
                tempFiles += rowTempFiles;
                tempBytes += rowTempBytes;
                deadlocks += rowDeadlocks;
                xactSecondHalf += ToInt64(reader.GetValue(6));
                intervalsSecondHalf += Convert.ToInt32(reader.GetValue(7));
                statsResetCount += Convert.ToInt32(reader.GetValue(8));
                counterRewindCount += Convert.ToInt32(reader.GetValue(9));
                sampleCount += Convert.ToInt32(reader.GetValue(10));
                intervals += Convert.ToInt32(reader.GetValue(11));
                observedSecondsSecondHalf = Math.Max(observedSecondsSecondHalf, Convert.ToDouble(reader.GetValue(12)));
                observedSecondsBySeries = Math.Max(observedSecondsBySeries, Convert.ToDouble(reader.GetValue(13)));
                databases++;

                if (databaseName is not null && rowTempBytes > topSpillBytes)
                {
                    topSpillBytes = rowTempBytes;
                    topSpillDatabase = databaseName;
                }

                if (databaseName is not null && rowDeadlocks > topDeadlocks)
                {
                    topDeadlocks = rowDeadlocks;
                    topDeadlockDatabase = databaseName;
                }
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_database_stats is the coverage witness's own table, so a missing table has already failed the
               pass loudly upstream; what reaches here is a timeout or an unclassified fault. An abandonment is
               NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
            return;
        }

        /* A difference needs two samples; none taken means nothing measured (see the SQL's `intervals`). */
        if (intervals <= 0) return;

        var observedSeconds = context.ObservedDurationMs / 1000.0;
        var observedHours = observedSeconds / 3600.0;
        var transactions = xactCommit + xactRollback;

        if (transactions > 0)
        {
            var tps = new Fact
            {
                Source = PgTargetSources.DatabaseSource,
                Key = PgTargetFactKeys.Tps,
                Value = transactions / observedSeconds,
                ServerId = context.ServerId,
                Metadata =
                {
                    [PgTargetScorer.TpsCommitsKey] = xactCommit,
                    [PgTargetScorer.TpsRollbacksKey] = xactRollback,
                    [PgTargetScorer.TpsRollbackShareKey] = xactRollback / (double)transactions,
                    [PgTargetScorer.CounterDatabasesKey] = databases,
                    [PgTargetScorer.CounterSampleCountKey] = sampleCount,
                    [PgTargetScorer.CounterIntervalsKey] = intervals,
                    [PgTargetScorer.CounterStatsResetCountKey] = statsResetCount,
                    [PgTargetScorer.CounterRewindCountKey] = counterRewindCount,
                    [PgTargetScorer.CounterObservedMsKey] = context.ObservedDurationMs,
                },
            };

            /* The trend — a reader's figure on the fact since #3747 retired the raw-trend co-fire hook it was first
               stamped for; nothing in the engine reads it. Each half's rate over ITS OWN observed seconds: the
               seconds of the differences that fell in it, summed per series by the read and taken from the fullest
               series (every database shares the collection's instants, so the sums agree unless a database was
               created or dropped mid-window), so a half the collector missed is not read as a quiet half and a gap
               interval is in neither half (#8156). Stamped only when both halves were observed — at least one rated
               interval each, with seconds behind it — because a trend over one half is not a trend. */
            var intervalsFirstHalf = intervals - intervalsSecondHalf;
            if (intervalsFirstHalf > 0 && intervalsSecondHalf > 0)
            {
                var observedSecondsFirstHalf = observedSecondsBySeries - observedSecondsSecondHalf;
                if (observedSecondsFirstHalf > 0 && observedSecondsSecondHalf > 0)
                {
                    var tpsFirstHalf = (transactions - xactSecondHalf) / observedSecondsFirstHalf;
                    var tpsSecondHalf = xactSecondHalf / observedSecondsSecondHalf;
                    tps.Metadata[PgTargetScorer.TpsFirstHalfKey] = tpsFirstHalf;
                    tps.Metadata[PgTargetScorer.TpsSecondHalfKey] = tpsSecondHalf;
                    tps.Metadata[PgTargetScorer.TpsTrendKey] = tpsSecondHalf - tpsFirstHalf;
                }
            }

            facts.Add(tps);
        }

        if (deadlocks > 0)
            await AddDeadlockRateFactAsync(context, facts, deadlocks, observedHours, topDeadlockDatabase, topDeadlocks,
                databases, sampleCount, intervals, statsResetCount, counterRewindCount);

        if (tempFiles > 0)
            AddTempSpillFact(context, facts, tempBytes, tempFiles, observedSeconds, topSpillDatabase, topSpillBytes,
                databases, sampleCount, intervals, statsResetCount, counterRewindCount);
    }

    private async Task AddDeadlockRateFactAsync(
        AnalysisContext context, List<Fact> facts, long deadlocks, double observedHours, string? topDeadlockDatabase, long topDeadlocks,
        int databases, int sampleCount, int intervals, int statsResetCount, int counterRewindCount)
    {
        var deadlockFact = new Fact
        {
            Source = PgTargetSources.DatabaseSource,
            Key = PgTargetFactKeys.DeadlockRate,
            Value = deadlocks / observedHours,
            ServerId = context.ServerId,
            DatabaseName = topDeadlockDatabase,
            Metadata =
            {
                [PgTargetScorer.DeadlockCounterCountKey] = deadlocks,
                [PgTargetScorer.DeadlocksPerHourKey] = deadlocks / observedHours,
                [PgTargetScorer.DeadlockObservedHoursKey] = observedHours,
                [PgTargetScorer.DeadlockTopDatabaseCountKey] = topDeadlocks,
                [PgTargetScorer.CounterDatabasesKey] = databases,
                [PgTargetScorer.CounterSampleCountKey] = sampleCount,
                [PgTargetScorer.CounterIntervalsKey] = intervals,
                [PgTargetScorer.CounterStatsResetCountKey] = statsResetCount,
                [PgTargetScorer.CounterRewindCountKey] = counterRewindCount,
                [PgTargetScorer.CounterObservedMsKey] = context.ObservedDurationMs,
            },
        };

        /* The exemplar count, behind its own degrade: the rate fact is emitted whether or not this read
           succeeds, and the advice says "the log capture was not read" when the key is absent. */
        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetDeadlockExemplarCountSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(PerformanceMonitor.Darling.Storage.EventWindowFloor.For(context.TimeRangeStart));

            var exemplars = await cmd.ExecuteScalarAsync(context.CancellationToken);
            if (exemplars is not null && exemplars is not DBNull)
                deadlockFact.Metadata[PgTargetScorer.DeadlockExemplarCountKey] = Convert.ToInt32(exemplars);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_deadlocks arrived with the log-capture rung; a pre-migration store raises 42P01 here, which
               the reporter classifies quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }

        facts.Add(deadlockFact);
    }

    private static void AddTempSpillFact(
        AnalysisContext context, List<Fact> facts, long tempBytes, long tempFiles, double observedSeconds, string? topSpillDatabase, long topSpillBytes,
        int databases, int sampleCount, int intervals, int statsResetCount, int counterRewindCount)
    {
        var bytesPerSec = tempBytes / observedSeconds;
        var spill = new Fact
        {
            Source = PgTargetSources.TempSource,
            Key = PgTargetFactKeys.TempSpill,
            Value = bytesPerSec,
            ServerId = context.ServerId,
            DatabaseName = topSpillDatabase,
            Metadata =
            {
                [PgTargetScorer.TempSpillBytesKey] = tempBytes,
                [PgTargetScorer.TempSpillFilesKey] = tempFiles,
                [PgTargetScorer.TempSpillBytesPerSecKey] = bytesPerSec,
                [PgTargetScorer.TempSpillFilesPerSecKey] = tempFiles / observedSeconds,
                [PgTargetScorer.TempSpillTopDatabaseShareKey] = tempBytes > 0 ? topSpillBytes / (double)tempBytes : 0,
                [PgTargetScorer.CounterDatabasesKey] = databases,
                [PgTargetScorer.CounterSampleCountKey] = sampleCount,
                [PgTargetScorer.CounterIntervalsKey] = intervals,
                [PgTargetScorer.CounterStatsResetCountKey] = statsResetCount,
                [PgTargetScorer.CounterRewindCountKey] = counterRewindCount,
                [PgTargetScorer.CounterObservedMsKey] = context.ObservedDurationMs,
            },
        };

        /* The knob and the ceiling, off the config facts emitted a moment ago (emission order: Config before
           Database). Absent when the snapshot has not been collected — the advice then says so. */
        var workMem = facts.Find(f => f.Key == PgTargetFactKeys.ConfigWorkMem);
        if (workMem is not null)
        {
            if (workMem.Metadata.TryGetValue("bytes", out var workMemBytes))
                spill.Metadata[PgTargetScorer.TempSpillWorkMemBytesKey] = workMemBytes;

            /* The D5 stamp — see the method summary: the knob's base is graded from this, one fact at a time. */
            workMem.Metadata[PgTargetScorer.WorkMemSpillBytesPerSecKey] = bytesPerSec;
        }

        var maxConnections = facts.Find(f => f.Key == PgTargetFactKeys.ConfigMaxConnections);
        if (maxConnections is not null)
            spill.Metadata[PgTargetScorer.TempSpillMaxConnectionsKey] = maxConnections.Value;

        facts.Add(spill);
    }
}
