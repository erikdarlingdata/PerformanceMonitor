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
    /// The name a reply gives this family when the on-demand time budget leaves it out (#9966): <c>io</c>, the label
    /// its collection failures carry.
    /// </summary>
    internal static readonly string IoFamily = FamilyOfThisFile();

    /// <summary>
    /// Data-file I/O counters of <c>pg_io_stats</c> (<c>pg_stat_io</c>, PG 16+) differenced per identity over the window, then summed.
    /// <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window, <c>$4</c> <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/>
    /// (#8156: a difference over a longer interval spans a collector outage and is left out).
    /// Only <c>object_type = 'relation'</c>: temp relations and WAL (PG 18) have other latencies and would blur the number.
    /// The series is partitioned per (backend_type, object_type, context) as in <c>PgTargetFactCollector.Buffer.cs</c>'s eviction CTE, with the reset rule of
    /// <c>DarlingPgDatabaseReader.PgDatabaseSql</c>. One <c>stats_reset</c> guards both families because <c>pg_stat_io</c> resets as one view.
    /// NULL is "not reported", never zero: Aurora backends do not write data files, so <c>writes</c> is NULL there and <c>writes_tracked</c>
    /// separates "no writes" from "no write counter". The checkpointer's <c>reads</c> is NULL for the same reason.
    /// Timing off is detected on the data: with <c>track_io_timing = off</c> reads count but their time stays 0, and the knob can flip mid-window.
    /// </summary>
    public const string PgTargetIoLatencySql = @"
WITH differenced AS (
    SELECT
        collection_time,
        backend_type,
        context,
        reads         - LAG(reads)         OVER series AS raw_reads,
        read_time_ms  - LAG(read_time_ms)  OVER series AS raw_read_ms,
        writes        - LAG(writes)        OVER series AS raw_writes,
        write_time_ms - LAG(write_time_ms) OVER series AS raw_write_ms,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series) AS reset_here,
        (reads IS NOT NULL)  AS reads_tracked,
        (writes IS NOT NULL) AS writes_tracked
    FROM pg_io_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    AND   object_type = 'relation'
    WINDOW series AS (
        PARTITION BY backend_type, object_type, context
        ORDER BY collection_time
    )
),
sampled AS (
    /* #8156: a difference across an interval longer than the gap policy ($4) spans a collector outage and is left
       out, as the coverage witness leaves its seconds out of the observed time. */
    SELECT
        collection_time,
        backend_type,
        context,
        reset_here,
        reads_tracked,
        writes_tracked,
        CASE WHEN interval_sec <= $4 THEN raw_reads    END AS raw_reads,
        CASE WHEN interval_sec <= $4 THEN raw_read_ms  END AS raw_read_ms,
        CASE WHEN interval_sec <= $4 THEN raw_writes   END AS raw_writes,
        CASE WHEN interval_sec <= $4 THEN raw_write_ms END AS raw_write_ms
    FROM differenced
)
SELECT
    CAST(coalesce(SUM(GREATEST(raw_reads, 0)), 0) AS bigint)  AS reads,
    coalesce(SUM(GREATEST(raw_read_ms, 0)), 0)                AS read_ms,
    CAST(coalesce(SUM(GREATEST(raw_writes, 0)), 0) AS bigint) AS writes,
    coalesce(SUM(GREATEST(raw_write_ms, 0)), 0)               AS write_ms,
    coalesce(bool_or(reads_tracked), false)                   AS reads_tracked,
    coalesce(bool_or(writes_tracked), false)                  AS writes_tracked,
    CAST(count(*) FILTER (WHERE reset_here) AS integer)       AS stats_reset_count,
    CAST(count(DISTINCT collection_time) AS integer)          AS sample_count,
    CAST(count(DISTINCT collection_time) FILTER (WHERE raw_reads IS NOT NULL OR raw_writes IS NOT NULL) AS integer) AS differenced_samples,
    CAST(count(DISTINCT ROW(backend_type, context)) FILTER (WHERE raw_reads IS NOT NULL OR raw_writes IS NOT NULL) AS integer) AS identity_count
FROM sampled";

    /// <summary>
    /// <c>PG_IO_READ_LATENCY_MS</c> and <c>PG_IO_WRITE_LATENCY_MS</c> from <c>pg_io_stats</c> (PostgreSQL 16+): ms per operation over the window.
    /// Decided in order. (1) A registry major below <see cref="PgTargetScorer.IoStatIoMinimumMajor"/> emits the read fact <c>unavailable</c> with
    /// <see cref="PgTargetScorer.IoReasonPgStatIoAbsentKey"/> and reads nothing. A NULL major is not old: the rows decide.
    /// (2) Fewer than two differenced collections, or a counter never reported, emits no fact.
    /// (3) Operations with time summing to exactly 0 is <c>track_io_timing = off</c>: <c>unavailable</c> with
    /// <see cref="PgTargetScorer.IoReasonTrackIoTimingOffKey"/> and <see cref="Fact.Value"/> = 0 as a placeholder, never rendered as 0.000 ms (#3541).
    /// Otherwise graded only above <see cref="PgTargetScorer.IoMinimumOps"/>, else <see cref="PgTargetScorer.IoInsufficientOpsKey"/> = 1.
    /// <c>ops_per_sec</c> divides by <see cref="AnalysisContext.ObservedDurationMs"/> (#3538). The write fact needs a reported write counter
    /// (NULL throughout on Aurora) and is never graded, since no measured write bar exists.
    /// </summary>
    private async partial Task CollectIoFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
        var major = registry is null ? 0 : (int)registry.Value;
        var isAurora = registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0;
        var timingKnob = facts.Find(f => f.Key == PgTargetFactKeys.ConfigTrackIoTiming);

        if (major > 0 && major < PgTargetScorer.IoStatIoMinimumMajor)
        {
            /* (1) No pg_stat_io on this major: the family cannot know, and says so without a store read. */
            var absent = new Fact
            {
                Source = PgTargetSources.IoSource,
                Key = PgTargetFactKeys.IoReadLatencyMs,
                Value = 0,
                ServerId = context.ServerId,
                Metadata =
                {
                    [PgTargetScorer.IoLatencyMeasuredKey] = 0,
                    [PgTargetScorer.IoUnavailableKey] = 1,
                    [PgTargetScorer.IoReasonPgStatIoAbsentKey] = 1,
                    [PgTargetScorer.IoServerMajorKey] = major,
                    [PgTargetScorer.IoIsAuroraKey] = isAurora ? 1 : 0,
                    [PgTargetScorer.IoObservedMsKey] = context.ObservedDurationMs,
                },
            };
            StampTimingKnob(absent, timingKnob);
            facts.Add(absent);
            return;
        }

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            using var cmd = new NpgsqlCommand(PgTargetIoLatencySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var sampleCount = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7));
            var differencedSamples = reader.IsDBNull(8) ? 0 : Convert.ToInt32(reader.GetValue(8));
            /* (2) A difference needs two rows; a window with none differenced is a family with nothing to say. */
            if (sampleCount < 2 || differencedSamples < 1) return;

            var reads = ToInt64(reader.GetValue(0));
            var readMs = Convert.ToDouble(reader.GetValue(1));
            var writes = ToInt64(reader.GetValue(2));
            var writeMs = Convert.ToDouble(reader.GetValue(3));
            var readsTracked = !reader.IsDBNull(4) && reader.GetBoolean(4);
            var writesTracked = !reader.IsDBNull(5) && reader.GetBoolean(5);
            var resetCount = reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6));
            var identityCount = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));

            if (readsTracked)
            {
                facts.Add(LatencyFact(context, PgTargetFactKeys.IoReadLatencyMs, reads, readMs, resetCount, sampleCount, identityCount, major, isAurora, timingKnob));
            }

            if (writesTracked)
            {
                facts.Add(LatencyFact(context, PgTargetFactKeys.IoWriteLatencyMs, writes, writeMs, resetCount, sampleCount, identityCount, major, isAurora, timingKnob));
            }
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_io_stats arrived in V69; a pre-migration store raises 42P01 here, which the reporter classifies
               quiet. Degrades to "no facts" so one unavailable input cannot cost this server its other facts. An
               abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// One latency fact from a differenced (ops, ms) pair, shared by read and write so both agree on "timing off": ops &gt; 0 with time 0 is
    /// untimed, ops = 0 is "no operations" (a zero rate, not a latency), anything else is a measured quotient.
    /// </summary>
    private static Fact LatencyFact(
        AnalysisContext context, string key, long ops, double opMs, int resetCount, int sampleCount, int identityCount,
        int major, bool isAurora, Fact? timingKnob)
    {
        var observedSeconds = context.ObservedDurationMs / 1000.0;
        var timingOff = ops > 0 && opMs <= 0;
        var measured = !timingOff;

        var fact = new Fact
        {
            Source = PgTargetSources.IoSource,
            Key = key,
            Value = measured && ops > 0 ? opMs / ops : 0.0,
            ServerId = context.ServerId,
            Metadata =
            {
                [PgTargetScorer.IoLatencyMeasuredKey] = measured ? 1 : 0,
                [PgTargetScorer.IoUnavailableKey] = timingOff ? 1 : 0,
                [PgTargetScorer.IoOpsKey] = ops,
                [PgTargetScorer.IoOpTimeMsKey] = opMs,
                [PgTargetScorer.IoOpsPerSecKey] = ops / observedSeconds,
                [PgTargetScorer.IoOpsTrackedKey] = 1,
                [PgTargetScorer.IoResetCountKey] = resetCount,
                [PgTargetScorer.IoSampleCountKey] = sampleCount,
                [PgTargetScorer.IoIdentityCountKey] = identityCount,
                [PgTargetScorer.IoObservedMsKey] = context.ObservedDurationMs,
                [PgTargetScorer.IoServerMajorKey] = major,
                [PgTargetScorer.IoIsAuroraKey] = isAurora ? 1 : 0,
            },
        };

        if (timingOff)
            fact.Metadata[PgTargetScorer.IoReasonTrackIoTimingOffKey] = 1;
        else
            fact.Metadata[PgTargetScorer.IoInsufficientOpsKey] = ops < PgTargetScorer.IoMinimumOps ? 1 : 0;

        StampTimingKnob(fact, timingKnob);
        return fact;
    }

    /// <summary>The <c>track_io_timing</c> knob's value beside the data-side decision, when lane 2's config
    /// snapshot was collected (emission order: Config before Io). Absent when it was not — the advice then
    /// speaks from the data alone rather than assuming the default.</summary>
    private static void StampTimingKnob(Fact fact, Fact? timingKnob)
    {
        if (timingKnob is not null)
            fact.Metadata[PgTargetScorer.IoTrackIoTimingConfigKey] = timingKnob.Value;
    }
}
