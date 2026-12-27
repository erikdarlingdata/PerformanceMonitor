/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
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
    /// <c>pg_io_stats</c> (<c>pg_stat_io</c>, PG 16+) data-file counters differenced per identity, then summed. <c>$1</c> server_id,
    /// <c>$2</c>/<c>$3</c> window, <c>$4</c> <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> (#8156: a longer interval spans an
    /// outage and is left out). Only <c>object_type = 'relation'</c>: temp relations and WAL have other latencies.
    /// Partitioned per (backend_type, object_type, context) as in <c>PgTargetFactCollector.Buffer.cs</c>, with the reset rule of
    /// <c>DarlingPgDatabaseReader.PgDatabaseSql</c>. One <c>stats_reset</c> guards both families because <c>pg_stat_io</c> resets as one
    /// view.
    /// NULL is "not reported", never zero: Aurora backends write no data files (<c>writes</c> NULL, so <c>writes_tracked</c>), and the
    /// checkpointer's <c>reads</c> is NULL. With <c>track_io_timing = off</c> reads count but their time stays 0, so the <c>timed_*</c> sums
    /// (#13574) hold only steps with a recorded time inside the stretches <c>$5</c>/<c>$6</c> (<see cref="DarlingPgIoTiming.TimedSpans"/>).
    /// </summary>
    public const string PgTargetIoLatencySql = $@"
WITH differenced AS (
    SELECT
        collection_time,
        backend_type,
        context,
        reads         - LAG(reads)         OVER series AS raw_reads,
        read_time_ms  - LAG(read_time_ms)  OVER series AS raw_read_ms,
        writes        - LAG(writes)        OVER series AS raw_writes,
        write_time_ms - LAG(write_time_ms) OVER series AS raw_write_ms,
        LAG(collection_time) OVER series AS previous_time,
        CASE WHEN NOT {PostmasterRestart.OtherNodeByStatsResetSql}
             THEN extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) END AS interval_sec,
        {PostmasterRestart.OtherNodeByStatsResetSql} AS other_node,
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
        previous_time,
        other_node,
        backend_type,
        context,
        reset_here,
        reads_tracked,
        writes_tracked,
        EXISTS (
            SELECT 1
            FROM unnest($5::timestamp[], $6::timestamp[]) AS span(from_time, to_time)
            WHERE {DarlingPgIoTiming.StepInSpanSql}) AS time_counts,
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
    CAST(count(DISTINCT ROW(backend_type, context)) FILTER (WHERE raw_reads IS NOT NULL OR raw_writes IS NOT NULL) AS integer) AS identity_count,
    CAST(coalesce(SUM(GREATEST(raw_reads, 0)) FILTER (WHERE raw_read_ms > 0 AND time_counts), 0) AS bigint)   AS timed_reads,
    coalesce(SUM(raw_read_ms) FILTER (WHERE raw_read_ms > 0 AND time_counts), 0)                              AS timed_read_ms,
    CAST(coalesce(SUM(GREATEST(raw_writes, 0)) FILTER (WHERE raw_write_ms > 0 AND time_counts), 0) AS bigint) AS timed_writes,
    coalesce(SUM(raw_write_ms) FILTER (WHERE raw_write_ms > 0 AND time_counts), 0)                            AS timed_write_ms,
    array_agg(DISTINCT ARRAY[previous_time, collection_time]) FILTER (WHERE other_node) AS node_steps
FROM sampled";

    /// <summary>
    /// <c>PG_IO_READ_LATENCY_MS</c> and <c>PG_IO_WRITE_LATENCY_MS</c> (PG 16+): ms per operation over the window. In order:
    /// (1) A registry major below <see cref="PgTargetScorer.IoStatIoMinimumMajor"/> emits the read fact <c>unavailable</c>
    /// (<see cref="PgTargetScorer.IoReasonPgStatIoAbsentKey"/>) and reads nothing. A NULL major is not old: the rows decide.
    /// (2) Too few differenced collections, or a counter never reported, emits no fact.
    /// (3) The latency divides the timed operations only (#13574). Where the setting is not known, a recorded time counts, as in the I/O trend.
    /// (4) Operations with time summing to exactly 0 is <c>track_io_timing = off</c>: <c>unavailable</c>
    /// (<see cref="PgTargetScorer.IoReasonTrackIoTimingOffKey"/>), with <see cref="Fact.Value"/> = 0 as a placeholder, never rendered
    /// (#3541).
    /// Otherwise graded only above <see cref="PgTargetScorer.IoMinimumOps"/> timed operations, else <see cref="PgTargetScorer.IoInsufficientOpsKey"/> = 1.
    /// <c>ops_per_sec</c> divides by <see cref="AnalysisContext.ObservedDurationMs"/> (#3538). The write fact needs a reported write
    /// counter (none on Aurora) and is never graded: there is no measured write bar.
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

            var settings = await ReadTimingHistoryAsync(context, connection, DarlingPgIoTiming.TrackIoTiming, nameof(CollectIoFactsAsync));
            var timing = settings.Over(AsNaive(context.TimeRangeStart), AsNaive(context.TimeRangeEnd));

            using var cmd = new NpgsqlCommand(PgTargetIoLatencySql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);
            settings.AddTimedSpans(cmd.Parameters);

            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            if (!await reader.ReadAsync(context.CancellationToken)) return;

            var sampleCount = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7));
            var differencedSamples = reader.IsDBNull(8) ? 0 : Convert.ToInt32(reader.GetValue(8));
            /* (2) A difference needs two rows; a window with none differenced is a family with nothing to say. */
            if (sampleCount < 2 || differencedSamples < 1) return;

            var reads = new IoSums(ToInt64(reader.GetValue(0)), Convert.ToDouble(reader.GetValue(1)), ToInt64(reader.GetValue(10)), Convert.ToDouble(reader.GetValue(11)));
            var writes = new IoSums(ToInt64(reader.GetValue(2)), Convert.ToDouble(reader.GetValue(3)), ToInt64(reader.GetValue(12)), Convert.ToDouble(reader.GetValue(13)));
            var readsTracked = !reader.IsDBNull(4) && reader.GetBoolean(4);
            var writesTracked = !reader.IsDBNull(5) && reader.GetBoolean(5);
            var resetCount = reader.IsDBNull(6) ? 0 : Convert.ToInt32(reader.GetValue(6));
            var identityCount = reader.IsDBNull(9) ? 0 : Convert.ToInt32(reader.GetValue(9));
            var nodeSteps = reader.IsDBNull(14) ? null : reader.GetFieldValue<DateTime[,]>(14);

            if (readsTracked)
            {
                facts.Add(LatencyFact(context, PgTargetFactKeys.IoReadLatencyMs, reads, timing, nodeSteps, resetCount, sampleCount, identityCount, major, isAurora, timingKnob));
            }

            if (writesTracked)
            {
                facts.Add(LatencyFact(context, PgTargetFactKeys.IoWriteLatencyMs, writes, timing, nodeSteps, resetCount, sampleCount, identityCount, major, isAurora, timingKnob));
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

    /// <summary>The settings history of a timing setting, <see cref="DarlingPgIoTiming.Unread"/> when its read fails: only the latency needs it (#13660).</summary>
    private Task<DarlingPgIoTiming> ReadTimingHistoryAsync(AnalysisContext context, NpgsqlConnection connection, string setting, string collectMethod, [CallerFilePath] string collectFile = "") =>
        ReadOrElseAsync(context, connection, collectMethod, DarlingPgIoTiming.Unread(setting), ct => DarlingPgIoTiming.ReadAsync(
            connection, FactCommandTimeoutSeconds, setting, context.ServerId, context.TimeRangeStart, context.TimeRangeEnd, ct), collectFile);

    /// <summary>A read that only explains the facts. A failure is recorded for the family of <paramref name="collectFile"/>, the caller's, and leaves <paramref name="connection"/> usable for the next read:
    /// a command timeout can close it. When it cannot be opened again, the facts read so far stand and a later read that needs it fails on its own.</summary>
    private async Task<T> ReadOrElseAsync<T>(
        AnalysisContext context, NpgsqlConnection connection, string collectMethod, T notKnown, Func<System.Threading.CancellationToken, Task<T>> read,
        [CallerFilePath] string collectFile = "")
    {
        var answer = await ExplainingRead.OrElseAsync(read, notKnown, ex => ReportCollectionFailure(ex, context, collectMethod, collectFile), context.CancellationToken);
        if (connection.State != System.Data.ConnectionState.Open)
        {
            await ExplainingRead.OrElseAsync(
                async ct =>
                {
                    await connection.CloseAsync();
                    await connection.OpenAsync(ct);
                    return true;
                },
                false, _ => { }, context.CancellationToken);
        }

        return answer;
    }

    /// <summary>One kind of operation over the window: all of it, and the part whose time counts.</summary>
    private readonly record struct IoSums(long Ops, double Ms, long TimedOps, double TimedMs);

    /// <summary>
    /// One latency fact from the differenced sums, shared by read and write so both agree on "timing off": ops &gt; 0 with no time that counts is
    /// untimed, ops = 0 is "no operations" (a zero rate, not a latency), anything else is a measured quotient.
    /// </summary>
    private static Fact LatencyFact(
        AnalysisContext context, string key, IoSums sums, DarlingPgIoTiming.Summary timing, DateTime[,]? nodeSteps, int resetCount, int sampleCount, int identityCount,
        int major, bool isAurora, Fact? timingKnob)
    {
        var observedSeconds = context.ObservedDurationMs / 1000.0;
        var ops = sums.Ops;
        if (timing.ReadFailed && ops > 0)
        {
            /* Which operations were timed is not known, so the operations are stated and no latency is. */
            var unread = new Fact
            {
                Source = PgTargetSources.IoSource,
                Key = key,
                Value = 0.0,
                ServerId = context.ServerId,
                Metadata =
                {
                    [PgTargetScorer.IoLatencyMeasuredKey] = 0,
                    [PgTargetScorer.IoUnavailableKey] = 1,
                    [PgTargetScorer.IoReasonTimingUnreadKey] = 1,
                    [PgTargetScorer.IoOpsKey] = ops,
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
            StampTimingKnob(unread, timingKnob);
            return unread;
        }

        var (timedOps, opMs) = (sums.TimedOps, sums.TimedMs);
        var timingOff = ops > 0 && opMs <= 0;
        var measured = !timingOff;

        var fact = new Fact
        {
            Source = PgTargetSources.IoSource,
            Key = key,
            Value = measured && timedOps > 0 ? opMs / timedOps : 0.0,
            ServerId = context.ServerId,
            Metadata =
            {
                [PgTargetScorer.IoLatencyMeasuredKey] = measured ? 1 : 0,
                [PgTargetScorer.IoUnavailableKey] = timingOff ? 1 : 0,
                [PgTargetScorer.IoOpsKey] = ops,
                [PgTargetScorer.IoTimedOpsKey] = timedOps,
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
            fact.Metadata[PgTargetScorer.IoInsufficientOpsKey] = timedOps < PgTargetScorer.IoMinimumOps ? 1 : 0;

        if (timingOff && sums.Ms > 0)
            fact.Metadata[PgTargetScorer.IoUncountedTimeMsKey] = sums.Ms;

        StampTimingHistory(fact, timing, nodeSteps);
        StampTimingKnob(fact, timingKnob);
        return fact;
    }

    /// <summary>The parts of the window that the timing setting was switched in or is not known for, for the advice to name (#13574).
    /// A change with one of <paramref name="nodeSteps"/> in it (previous sample, sample) can be the difference between two nodes (#13421).</summary>
    private static void StampTimingHistory(Fact fact, DarlingPgIoTiming.Summary timing, DateTime[,]? nodeSteps)
    {
        static double Unix(DateTime utc) => new DateTimeOffset(DateTime.SpecifyKind(utc, DateTimeKind.Utc)).ToUnixTimeSeconds();
        if (timing.Changes.Count > 0)
        {
            fact.Metadata[PgTargetScorer.IoTimingChangesKey] = timing.Changes.Count;
            var named = Math.Min(timing.Changes.Count, PgIoTimingText.NamedChanges);
            for (var i = 0; i < named; i++)
            {
                var change = timing.Changes[timing.Changes.Count - named + i];
                fact.Metadata[PgTargetScorer.IoTimingChangeKey(i, "after_unix")] = Unix(change.AfterUtc);
                fact.Metadata[PgTargetScorer.IoTimingChangeKey(i, "seen_unix")] = Unix(change.SeenUtc);
                fact.Metadata[PgTargetScorer.IoTimingChangeKey(i, "on")] = change.On ? 1 : 0;
                for (var step = 0; step < (nodeSteps?.GetLength(0) ?? 0); step++)
                {
                    if (nodeSteps![step, 0] < change.SeenUtc && nodeSteps[step, 1] > change.AfterUtc)
                        fact.Metadata[PgTargetScorer.IoTimingChangeKey(i, "other_node")] = 1;
                }
            }
        }

        if (!timing.Known) fact.Metadata[PgTargetScorer.IoTimingUnknownKey] = 1;
        if (timing.UnknownBeforeUtc is { } before) fact.Metadata[PgTargetScorer.IoTimingUnknownBeforeKey] = Unix(before);
        if (timing.UnknownAfterUtc is { } after) fact.Metadata[PgTargetScorer.IoTimingUnknownAfterKey] = Unix(after);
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
