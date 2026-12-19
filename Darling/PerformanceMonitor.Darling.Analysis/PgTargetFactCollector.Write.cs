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
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Analysis;

public sealed partial class PgTargetFactCollector
{
    /// <summary>
    /// The checkpointer and WAL counters of <c>pg_write_stats</c> (PG 14+, one-minute cadence) differenced over
    /// the window: requested and timed checkpoints, checkpoint write / sync time, buffers the checkpointer
    /// wrote, WAL bytes and full-page images. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window, <c>$4</c>
    /// <see cref="CollectorDeltaCalculator.DefaultMaxGapSeconds"/> (#8156: a difference whose own interval is longer
    /// than the gap policy spans a collector outage and is left out of every sum, as the coverage witness leaves its
    /// seconds out of the observed time the rates divide by).
    ///
    /// <para><b>The differencing is <c>DarlingPgDatabaseReader.PgDatabaseSql</c>'s, applied to this table's two
    /// reset stamps.</b> Per-sample <c>LAG</c> over the series, <c>GREATEST(raw, 0)</c> so a rewound counter
    /// contributes nothing rather than a negative, and the reset detected as <c>ROW_NUMBER() OVER series &gt; 1
    /// AND stamp IS DISTINCT FROM LAG(stamp)</c> — the comment on that read records why a <c>LAG(stamp) IS NOT
    /// NULL</c> guard misses a database's FIRST reset (NULL → timestamp) and it is not re-derived here. The
    /// checkpointer family is guarded by <c>checkpointer_stats_reset</c> and the WAL family by
    /// <c>wal_stats_reset</c>, because <c>pg_stat_reset_shared</c> resets them independently (the collector
    /// stores three stamps for exactly this reason).</para>
    ///
    /// <para><b>Why per-sample <c>LAG</c> and not the tool's first-minus-last.</b>
    /// <c>DarlingPgWriteStatsReader.PgWriteStatsSql</c> differences the window's edges and reports a family as
    /// NULL when its stamp moved anywhere inside the window — the right answer for a tool that must never
    /// show a number from two epochs. An analysis pass wants the sum of what it OBSERVED: a reset mid-window
    /// should cost one interval, not the whole window's evidence, and the count of resets is carried as
    /// metadata so the reader knows the sum is a floor. The first in-window row has no predecessor and
    /// contributes nothing, exactly as the coverage witness treats it.</para>
    ///
    /// <para><b>NULL is "not reported", never zero.</b> <c>wal_bytes</c> is NULL on every Aurora row
    /// (<c>pg_stat_wal</c> is not implemented there; the collector's comment explains the typed NULL), so
    /// <c>GREATEST(NULL, 0)</c> sums to 0 and <c>wal_tracked</c> is what separates "no WAL" from "no
    /// <c>pg_stat_wal</c>" — the fact carries it and the advice says which. <c>wal_records</c> rides beside the
    /// bytes (the last column, appended so the earlier ordinals did not move) because NULL-ness is only ONE of the
    /// store's ways of saying "not reported": the classification itself is <see cref="ClassifyWal"/>, shared
    /// with the WAL-volume read, and it needs both sums.</para>
    ///
    /// <para><b>A restart-spanning interval's checkpoint figures are unknown, not pressure (#3955).</b> A clean restart
    /// leaves every <c>stats_reset</c> stamp where it was, so the reset guards above cannot see it, and it ADDS the
    /// shutdown checkpoint to counters that kept running: one more requested checkpoint, plus that checkpoint's own
    /// write and sync time and the buffers it flushed, none of which can be told apart from the live checkpoints'.
    /// <c>restart_here</c> is <see cref="PostmasterRestart.SpansSql"/> over the V139 <c>postmaster_start_time</c>
    /// column, and the requested, write-time, sync-time and checkpoint-buffer sums leave those intervals out, the
    /// way a reset interval contributes nothing. The cost is one skipped collection interval per restart; every
    /// other interval of the window still counts. The timed count (a restart does not move it) and the WAL figures
    /// still sum every interval. <c>postmaster_restart_count</c> rides LAST, after <c>wal_records</c>, so the earlier
    /// ordinals did not move, and the fact carries it so the advice can say those intervals were left out.</para>
    /// </summary>
    public const string PgTargetCheckpointSql = $@"
WITH differenced AS (
    SELECT
        collection_time,
        num_requested              - LAG(num_requested)              OVER series AS raw_requested,
        num_timed                  - LAG(num_timed)                  OVER series AS raw_timed,
        checkpoint_write_time_ms   - LAG(checkpoint_write_time_ms)   OVER series AS raw_write_ms,
        checkpoint_sync_time_ms    - LAG(checkpoint_sync_time_ms)    OVER series AS raw_sync_ms,
        buffers_written_checkpoint - LAG(buffers_written_checkpoint) OVER series AS raw_ckpt_buffers,
        wal_bytes                  - LAG(wal_bytes)                  OVER series AS raw_wal_bytes,
        wal_fpi                    - LAG(wal_fpi)                    OVER series AS raw_wal_fpi,
        wal_records                - LAG(wal_records)                OVER series AS raw_wal_records,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND checkpointer_stats_reset IS DISTINCT FROM LAG(checkpointer_stats_reset) OVER series) AS ck_reset_here,
        (ROW_NUMBER() OVER series > 1
         AND wal_stats_reset IS DISTINCT FROM LAG(wal_stats_reset) OVER series) AS wal_reset_here,
        (wal_bytes IS NOT NULL) AS wal_tracked,
        {PostmasterRestart.SpansSql} AS restart_here
    FROM pg_write_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (ORDER BY collection_time)
),
sampled AS (
    /* #8156: a difference across an interval longer than the gap policy ($4) spans a collector outage and is left
       out, as the coverage witness leaves its seconds out of the observed time. */
    SELECT
        collection_time,
        ck_reset_here,
        wal_reset_here,
        wal_tracked,
        restart_here,
        CASE WHEN interval_sec <= $4 THEN raw_requested    END AS raw_requested,
        CASE WHEN interval_sec <= $4 THEN raw_timed        END AS raw_timed,
        CASE WHEN interval_sec <= $4 THEN raw_write_ms     END AS raw_write_ms,
        CASE WHEN interval_sec <= $4 THEN raw_sync_ms      END AS raw_sync_ms,
        CASE WHEN interval_sec <= $4 THEN raw_ckpt_buffers END AS raw_ckpt_buffers,
        CASE WHEN interval_sec <= $4 THEN raw_wal_bytes    END AS raw_wal_bytes,
        CASE WHEN interval_sec <= $4 THEN raw_wal_fpi      END AS raw_wal_fpi,
        CASE WHEN interval_sec <= $4 THEN raw_wal_records  END AS raw_wal_records
    FROM differenced
)
SELECT
    CAST(coalesce(SUM(GREATEST(raw_requested, 0)) FILTER (WHERE NOT restart_here), 0) AS bigint) AS checkpoints_requested,
    CAST(coalesce(SUM(GREATEST(raw_timed, 0)), 0) AS bigint)        AS checkpoints_timed,
    coalesce(SUM(GREATEST(raw_write_ms, 0)) FILTER (WHERE NOT restart_here), 0) AS checkpoint_write_ms,
    coalesce(SUM(GREATEST(raw_sync_ms, 0)) FILTER (WHERE NOT restart_here), 0)  AS checkpoint_sync_ms,
    CAST(coalesce(SUM(GREATEST(raw_ckpt_buffers, 0)) FILTER (WHERE NOT restart_here), 0) AS bigint) AS checkpoint_buffers_written,
    coalesce(SUM(GREATEST(raw_wal_bytes, 0)), 0)                    AS wal_bytes,
    CAST(coalesce(SUM(GREATEST(raw_wal_fpi, 0)), 0) AS bigint)      AS wal_fpi,
    CAST(count(*) FILTER (WHERE ck_reset_here) AS integer)          AS checkpointer_reset_count,
    CAST(count(*) FILTER (WHERE wal_reset_here) AS integer)         AS wal_reset_count,
    coalesce(bool_or(wal_tracked), false)                           AS wal_tracked,
    CAST(count(*) AS integer)                                       AS sample_count,
    CAST(coalesce(SUM(GREATEST(raw_wal_records, 0)), 0) AS bigint)  AS wal_records,
    CAST(count(*) FILTER (WHERE restart_here) AS integer)           AS postmaster_restart_count
FROM sampled";

    /// <summary>
    /// The WAL volume of <c>pg_write_stats</c> rated PER COLLECTION (lane 15 — #3691 step 15, design §3.11):
    /// Δ<c>wal_bytes</c> over each collection's own gap, so the window's peak and mean are in the unit the
    /// <c>pg_wal_bytes_per_sec</c> baseline arm buckets (<c>PgTargetBaselineProvider.Wal.cs</c>) and the anomaly
    /// detector's window read is THIS text by alias (<c>PgTargetAnomalyDetector.WalVolumeWindowSql</c>) — one
    /// differencing, three readers, none re-derived. <c>$1</c> server_id, <c>$2</c>/<c>$3</c> window.
    ///
    /// <para><b>The differencing is <see cref="PgTargetCheckpointSql"/>'s WAL family</b> — per-sample <c>LAG</c>,
    /// <c>GREATEST(raw, 0)</c>, the reset as <c>ROW_NUMBER() OVER series &gt; 1 AND wal_stats_reset IS DISTINCT
    /// FROM LAG(wal_stats_reset)</c> — with the gap taken from the series itself (<c>LAG(collection_time)</c>,
    /// second-truncated, the <c>pg_tps</c> arm's rule) so the first in-window row, having no predecessor, rates
    /// nothing rather than a rate over an unknown interval. <c>rated</c> keeps only rows with a non-NULL
    /// difference and a positive gap, exactly as the baseline's <c>clean</c> does.</para>
    ///
    /// <para><b>Trackedness is read three ways, because the store has three ways of saying "not reported".</b>
    /// <c>wal_tracked</c> is <c>bool_or(wal_bytes IS NOT NULL)</c>: the collector types the WAL columns NULL on
    /// Aurora (<c>pg_stat_wal</c> raises <c>0A000</c> there) and below PG 14 (no view), so an all-NULL window is
    /// the flavour or major saying so. <c>wal_records</c> rides beside <c>wal_bytes</c> so a window in which BOTH
    /// summed to zero across every sample can be classified (#7457): zero beside checkpoint buffers written is a
    /// counter that is not being populated, zero with nothing else written is a server that wrote no WAL. Checkpoints
    /// RUNNING prove nothing - a timed checkpoint skipped because the server was idle still counts in <c>num_timed</c>.
    /// The fact says which.
    /// The decision over those columns is <see cref="ClassifyWal"/>, the one classification both reads apply.</para>
    /// </summary>
    public const string PgTargetWalVolumeSql = @"
WITH sampled AS (
    SELECT
        collection_time,
        wal_bytes   - LAG(wal_bytes)   OVER series AS raw_wal_bytes,
        wal_records - LAG(wal_records) OVER series AS raw_wal_records,
        extract(epoch FROM (date_trunc('second', collection_time) - date_trunc('second', LAG(collection_time) OVER series))) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND wal_stats_reset IS DISTINCT FROM LAG(wal_stats_reset) OVER series) AS wal_reset_here,
        (wal_bytes IS NOT NULL) AS wal_tracked
    FROM pg_write_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (ORDER BY collection_time)
),
rated AS (
    SELECT collection_time, GREATEST(raw_wal_bytes, 0)::DOUBLE PRECISION / interval_sec AS bytes_per_sec
    FROM sampled
    WHERE raw_wal_bytes IS NOT NULL
    AND   interval_sec > 0
)
SELECT
    (SELECT MAX(bytes_per_sec) FROM rated)                                                            AS peak_wal_bytes_per_sec,
    (SELECT AVG(bytes_per_sec) FROM rated)                                                            AS avg_wal_bytes_per_sec,
    (SELECT CAST(count(*) AS integer) FROM rated)                                                     AS rated_samples,
    (SELECT coalesce(SUM(GREATEST(raw_wal_bytes, 0)), 0) FROM sampled)                                AS wal_bytes,
    (SELECT CAST(coalesce(SUM(GREATEST(raw_wal_records, 0)), 0) AS bigint) FROM sampled)              AS wal_records,
    (SELECT CAST(count(*) FILTER (WHERE wal_reset_here) AS integer) FROM sampled)                     AS wal_reset_count,
    (SELECT coalesce(bool_or(wal_tracked), false) FROM sampled)                                       AS wal_tracked,
    (SELECT CAST(count(*) AS integer) FROM sampled)                                                   AS sample_count";

    /// <summary>
    /// <c>PG_CHECKPOINT_PRESSURE</c> from <c>pg_write_stats</c> (filled by lane 2 — #3542 step 2, design §3.7):
    /// the engine's own <c>max_wal_size</c>-exhaustion report. A checkpoint is TIMED when
    /// <c>checkpoint_timeout</c> elapsed and REQUESTED when WAL reached <c>max_wal_size</c> first (or
    /// something asked for one — a base backup, a <c>CHECKPOINT</c> statement, a shutdown); a window in which
    /// requested checkpoints dominate is a window in which WAL volume, not the clock, is deciding when the
    /// server flushes every dirty buffer. The shutdown one is the kind a read can recognise, by the postmaster
    /// restart it spans, and the requested count and the checkpoint write, sync and buffer figures leave those
    /// intervals out (#3955; <c>postmaster_restart_count</c> says how many). <see cref="Fact.Value"/> is the REQUESTED SHARE, Δrequested /
    /// (Δrequested + Δtimed) in [0, 1], and the scorer grades that share; every raw figure rides as metadata
    /// so the advice can say what the server measured rather than what folklore expects.
    ///
    /// <para><b>Rates are over OBSERVED time (#3538 A7).</b> <c>checkpoints_per_hour</c>,
    /// <c>requested_per_hour</c> and <c>wal_bytes_per_sec</c> divide by <see cref="AnalysisContext.ObservedDurationMs"/>,
    /// never the nominal window, so a 24-hour read and a 4-hour read of the same server say the same thing.
    /// <c>expected_timed_checkpoints</c> is what <c>checkpoint_timeout</c> alone would have produced over the
    /// observed time — read off the <c>max_wal_size</c> fact the config collector emitted just before this
    /// method ran — so the advice can state "the engine ran N checkpoints where the timer alone would have
    /// run about M". That sentence is engine-defined; it is deliberately prose and metadata, not a bar.</para>
    ///
    /// <para><b>What is NOT emitted.</b> No fact when the window has no observed time, fewer than two samples
    /// (a difference needs two rows), or no checkpoints at all — an idle PostgreSQL still runs a timed
    /// checkpoint every <c>checkpoint_timeout</c>, so zero checkpoints over a window means the series is not
    /// there (below PG 14 the collector does not apply) and a fact would be a claim about nothing. WAL
    /// per-checkpoint and per-second figures are stamped only when <c>wal_tracked</c>; on Aurora they are
    /// absent, not zero.</para>
    ///
    /// <para><b>On <c>aurora-postgres</c> the fact is emitted and marked <c>not_applicable</c> (lane 15 — #3691
    /// calibration §A4).</b> Fifty Aurora clusters over fourteen days reported sixty timed "checkpoints" an hour
    /// on every one of them — one a minute, a requested share whose p99 was 0 — because Aurora's storage layer
    /// owns checkpointing and the checkpointer counters it surfaces are synthetic: <c>max_wal_size</c> does not
    /// govern them, and nothing an operator sets will move the share. So the fact is a permanent, measured 0
    /// that means nothing, and the honest thing is to SAY so rather than grade it: the fact is still emitted
    /// (with the shape the operator can see — <c>timed_per_hour</c>, <c>requested_share</c> — so
    /// <c>get_analysis_facts</c> shows WHY) and carries <c>not_applicable = 1</c>, <c>not_applicable_on_aurora =
    /// 1</c> and the reason flag <c>reason_aurora_storage_checkpointing = 1</c>; <c>PgTargetScorer.Write.cs</c>
    /// scores it 0 off the flag, so it roots nothing, opens no edge and arms no knob. The same metadata idiom as
    /// the buffer composite's <c>hit_ratio_suppressed</c> — <see cref="Fact.Metadata"/> is numeric, so "status"
    /// and "reason" are flag KEYS rather than strings; there is no parallel status vocabulary to invent. Engine
    /// is read off the registry fact's <c>is_aurora</c> (<see cref="MonitoredEngineKind"/>, never a column's
    /// presence — #2530), the same read the buffer partial takes.</para>
    ///
    /// <para><b><c>PG_WAL_VOLUME_SHIFT</c> (lane 15, the second read).</b> A CONTEXT fact, base 0, stating the
    /// window's WAL volume in the unit the anomaly is judged in — <see cref="Fact.Value"/> the MEAN bytes per
    /// second across the window's rated collections, the PEAK beside it — so an operator reading
    /// <c>get_analysis_facts</c> sees the volume the server wrote whether or not anything fired. It is graded ONLY
    /// through <c>ANOMALY_PG_WAL_VOLUME</c> (peak against the server's own hour-of-week bucket; the detector in
    /// <c>PgTargetAnomalyDetector.Wal.cs</c>): WAL volume is a server-relative quantity — 9 MiB/s is routine on
    /// one server and a deployment gone wrong on another — so there is deliberately no absolute bar and the fact
    /// carries <c>threshold_lineage = 1</c>: not "measured", but "no bar was chosen to have a lineage". Where WAL
    /// is NOT reported the fact is still emitted, as <c>unavailable = 1</c> with the reason flag (#7457 split them): an
    /// all-NULL window on Aurora is <c>reason_wal_stats_not_reported</c> (§A7: fifty clusters, fourteen days, no
    /// figure on every one); an all-NULL window on a registry major below 14 is <c>reason_pg_stat_wal_absent</c> (the
    /// view does not exist there, with or without rows); zero bytes and records beside checkpoint buffers written is
    /// <c>reason_wal_stats_not_populated</c>; NULL columns with neither cause known (no registry major to tell Aurora or
    /// below 14 apart) is <c>reason_wal_cause_unknown</c>, which claims nothing about checkpoints. Zero bytes and records with nothing else
    /// written is a quiet server, not a gap: the fact is emitted TRACKED at 0 B/s. On a stock PostgreSQL 14+ with no rows
    /// the collector has not run and nothing is emitted — the coverage witness already describes that gap.</para>
    /// </summary>
    private async partial Task CollectWriteFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        if (context.ObservedDurationMs <= 0) return;

        var registry = facts.Find(f => f.Key == PgTargetFactKeys.ServerMajorVersion);
        var isAurora = registry is not null && registry.Metadata.GetValueOrDefault("is_aurora") > 0;
        var major = registry is null ? 0 : (int)registry.Value;

        try
        {
            await using var connection = await _postgres.OpenConnectionAsync(StoreSessionNames.AnalysisFacts, context.CancellationToken);

            var checkpointBuffers = await ReadCheckpointPressureAsync(context, facts, connection, isAurora, major);
            await ReadWalVolumeAsync(context, facts, connection, isAurora, major, checkpointBuffers);
            await ReadWalPressureAsync(context, facts, connection, major);
            await ReadSlruMissAsync(context, facts, connection, major);
        }
        catch (Exception ex) when (!AnalysisShutdown.IsExpectedAbandon(ex, context.CancellationToken))
        {
            /* pg_write_stats arrived in V88; a pre-migration store raises 42P01 here, which the reporter
               classifies quiet. An abandonment is NOT swallowed (#2443). */
            ReportCollectionFailure(ex, context);
        }
    }

    /// <summary>
    /// #12136: the two write-pressure counters the checkpoint fact does not grade, differenced over the window the way
    /// <see cref="PgTargetCheckpointSql"/> differences its families: per-sample <c>LAG</c>, <c>GREATEST(raw, 0)</c>, a
    /// reset stamp guard (<c>wal_stats_reset</c> for the WAL family, <c>bgwriter_stats_reset</c> for the fsync counter, because
    /// <c>pg_stat_reset_shared</c> resets them separately) and the restart guard (<see cref="PostmasterRestart.SpansSql"/>).
    /// A reset or restart interval contributes nothing to any sum here, so a counter rewind can never read as pressure and the
    /// sums are a floor. An interval longer than the gap policy (<c>$4</c>) spans a collector outage and is left out as well.
    ///
    /// <para><c>full_reported</c> and <c>fsync_reported</c> are whether ANY in-window row carried the column: NULL is "this
    /// major has no such column" (<c>wal_buffers_full</c> below 14 and on Aurora, <c>buffers_backend_fsync</c> from 17), never
    /// zero. <c>timing_reported</c> says the same for the WAL write and sync times, which PostgreSQL 18 moved out of
    /// <c>pg_stat_wal</c>. <c>records</c> is the WAL records written over the same intervals the full-buffer count covers.</para>
    /// </summary>
    public const string PgTargetWalPressureSql = $@"
WITH differenced AS (
    SELECT
        collection_time,
        wal_buffers_full      - LAG(wal_buffers_full)      OVER series AS raw_full,
        buffers_backend_fsync - LAG(buffers_backend_fsync) OVER series AS raw_fsync,
        wal_records           - LAG(wal_records)           OVER series AS raw_records,
        wal_sync              - LAG(wal_sync)              OVER series AS raw_sync,
        wal_sync_time_ms      - LAG(wal_sync_time_ms)      OVER series AS raw_sync_ms,
        wal_write_time_ms     - LAG(wal_write_time_ms)     OVER series AS raw_write_ms,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND wal_stats_reset IS DISTINCT FROM LAG(wal_stats_reset) OVER series) AS wal_reset_here,
        (ROW_NUMBER() OVER series > 1
         AND bgwriter_stats_reset IS DISTINCT FROM LAG(bgwriter_stats_reset) OVER series) AS bg_reset_here,
        {PostmasterRestart.SpansSql} AS restart_here
    FROM pg_write_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (ORDER BY collection_time)
),
sampled AS (
    SELECT
        wal_reset_here,
        bg_reset_here,
        restart_here,
        interval_sec <= $4 AS in_gap_policy,
        raw_full, raw_fsync, raw_records, raw_sync, raw_sync_ms, raw_write_ms
    FROM differenced
)
SELECT
    CAST(coalesce(SUM(GREATEST(raw_full, 0)) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here), 0) AS bigint) AS full_total,
    CAST(count(*) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here AND raw_full > 0) AS integer) AS full_intervals,
    CAST(coalesce(SUM(GREATEST(raw_records, 0)) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here), 0) AS bigint) AS records,
    CAST(coalesce(SUM(GREATEST(raw_fsync, 0)) FILTER (WHERE in_gap_policy AND NOT bg_reset_here AND NOT restart_here), 0) AS bigint) AS fsync_total,
    CAST(count(*) FILTER (WHERE in_gap_policy AND NOT bg_reset_here AND NOT restart_here AND raw_fsync > 0) AS integer) AS fsync_intervals,
    CAST(coalesce(SUM(GREATEST(raw_sync, 0)) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here), 0) AS bigint) AS sync_count,
    coalesce(SUM(GREATEST(raw_sync_ms, 0)) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here), 0) AS sync_ms,
    coalesce(SUM(GREATEST(raw_write_ms, 0)) FILTER (WHERE in_gap_policy AND NOT wal_reset_here AND NOT restart_here), 0) AS write_ms,
    coalesce(bool_or(raw_full IS NOT NULL), false)       AS full_reported,
    coalesce(bool_or(raw_fsync IS NOT NULL), false)      AS fsync_reported,
    coalesce(bool_or(raw_sync_ms IS NOT NULL), false)    AS timing_reported,
    CAST(count(*) FILTER (WHERE wal_reset_here) AS integer)  AS wal_reset_count,
    CAST(count(*) FILTER (WHERE bg_reset_here) AS integer)   AS bgwriter_reset_count,
    CAST(count(*) FILTER (WHERE restart_here) AS integer)    AS postmaster_restart_count,
    CAST(count(*) AS integer)                                AS sample_count
FROM sampled";

    /// <summary>
    /// #12136: the server-wide <c>wal_buffers</c> and <c>track_wal_io_timing</c> (the wal-buffers fact), and
    /// <c>checkpoint_completion_target</c>, <c>checkpoint_flush_after</c> and <c>bgwriter_flush_after</c> (the backend-fsync
    /// advice, which gives a line only for a setting that differs), in the newest <c>pg_server_config</c> snapshot
    /// (<c>$1</c> server, <c>$2</c> window end, <c>$3</c> the lower bound <see cref="ConfigSnapshotLowerBounds"/> hands it, #3928).
    /// <c>collection_time</c> is projected so the fact can say how old the snapshot is.
    /// </summary>
    public const string PgTargetWalSettingsSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.collection_time
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('wal_buffers', 'track_wal_io_timing', 'checkpoint_completion_target', 'checkpoint_flush_after', 'bgwriter_flush_after')";

    /// <summary>
    /// #12136: <c>PG_WAL_BUFFERS_FULL</c> and <c>PG_BACKEND_FSYNC</c> from <see cref="PgTargetWalPressureSql"/>. Each is emitted
    /// only when its counter ROSE inside the window: a column the major does not have (NULL on every row) and a counter that
    /// stayed flat both emit nothing, so a PostgreSQL 17+ target never gets a backend-fsync fact and a PostgreSQL below 14
    /// never gets a wal-buffers one. Fewer than two samples emit nothing (a difference needs two rows). The wal-buffers fact also
    /// needs a <c>wal_buffers</c> below the 16 MB auto-tune cap in the config snapshot: at the cap, or with no snapshot value, it is
    /// not emitted, because healthy servers at the cap fill the buffers routinely under heavy WAL and the count tracks WAL volume.
    ///
    /// <para><b>Evidence on <c>PG_WAL_BUFFERS_FULL</c>.</b> The count, the per-hour rate, the WAL records written over the same
    /// intervals (<c>full_per_million_records</c> when any), the intervals it rose in, and the current <c>wal_buffers</c> in bytes
    /// (always present: it is the gate). The sync time per WAL sync is stated only when it is measured: <c>wal_io_timing_off</c> = 1
    /// when <c>track_wal_io_timing</c> is off (the snapshot says so, or the counts moved with every time at zero and the snapshot
    /// is absent), <c>wal_io_timing_in_pg_stat_io</c> = 1 on PostgreSQL 18+ where the times left <c>pg_stat_wal</c>, and
    /// <c>avg_wal_sync_ms</c> only otherwise. Never a number invented where the server did not time the syncs.</para>
    /// </summary>
    private async Task ReadWalPressureAsync(AnalysisContext context, List<Fact> facts, NpgsqlConnection connection, int major)
    {
        using var cmd = new NpgsqlCommand(PgTargetWalPressureSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

        long fullTotal, records, fsyncTotal, syncCount;
        int fullIntervals, fsyncIntervals, walResets, bgResets, restarts, sampleCount;
        double syncMs, writeMs;
        bool fullReported, fsyncReported, timingReported;
        using (var reader = await cmd.ExecuteReaderAsync(context.CancellationToken))
        {
            if (!await reader.ReadAsync(context.CancellationToken)) return;
            fullTotal = ToInt64(reader.GetValue(0));
            fullIntervals = Convert.ToInt32(reader.GetValue(1));
            records = ToInt64(reader.GetValue(2));
            fsyncTotal = ToInt64(reader.GetValue(3));
            fsyncIntervals = Convert.ToInt32(reader.GetValue(4));
            syncCount = ToInt64(reader.GetValue(5));
            syncMs = Convert.ToDouble(reader.GetValue(6));
            writeMs = Convert.ToDouble(reader.GetValue(7));
            fullReported = reader.GetBoolean(8);
            fsyncReported = reader.GetBoolean(9);
            timingReported = reader.GetBoolean(10);
            walResets = Convert.ToInt32(reader.GetValue(11));
            bgResets = Convert.ToInt32(reader.GetValue(12));
            restarts = Convert.ToInt32(reader.GetValue(13));
            sampleCount = Convert.ToInt32(reader.GetValue(14));
        }

        if (sampleCount < 2) return;
        var emitFull = fullReported && fullTotal > 0;
        var emitFsync = fsyncReported && fsyncTotal > 0;
        if (!emitFull && !emitFsync) return;

        var observedHours = context.ObservedDurationMs / 1000.0 / 3600.0;
        var (settings, snapshotAgeMinutes) = await ReadWalSettingsAsync(context, connection);

        /* Only a wal_buffers below the auto-tune cap is graded: at the cap healthy servers fill it routinely under heavy WAL, so
           the fact is not emitted there, nor when the snapshot has no value to compare. */
        double? walBuffersBytes = settings.TryGetValue("wal_buffers", out var walBuffers) && PgSettingValue.ToBytes(walBuffers.Setting, walBuffers.Unit) is { } parsedBytes && parsedBytes > 0
            ? parsedBytes : null;
        if (walBuffersBytes is not { } belowCapBytes || belowCapBytes >= PgTargetScorer.WalBuffersAutoTuneCapBytes) emitFull = false;
        if (!emitFull && !emitFsync) return;

        if (emitFull)
        {
            var fact = new Fact
            {
                Source = PgTargetSources.WriteSource,
                Key = PgTargetFactKeys.WalBuffersFull,
                Value = fullTotal / observedHours,
                ServerId = context.ServerId,
                Metadata =
                {
                    ["wal_buffers_full"] = fullTotal,
                    ["full_per_hour"] = fullTotal / observedHours,
                    ["full_intervals"] = fullIntervals,
                    ["wal_records"] = records,
                    ["wal_reset_count"] = walResets,
                    ["postmaster_restart_count"] = restarts,
                    ["sample_count"] = sampleCount,
                    ["observed_ms"] = context.ObservedDurationMs,
                },
            };
            if (records > 0) fact.Metadata["full_per_million_records"] = fullTotal * 1_000_000.0 / records;

            if (snapshotAgeMinutes is { } fullSnapshotAge) fact.Metadata["snapshot_age_minutes"] = fullSnapshotAge;
            fact.Metadata["wal_buffers_bytes"] = walBuffersBytes!.Value;
            bool? timingOn = settings.TryGetValue("track_wal_io_timing", out var track) && track.Setting is { } trackText
                ? string.Equals(trackText, "on", StringComparison.OrdinalIgnoreCase) : null;

            /* The sync time per WAL sync is evidence only where the server timed it. 18+ moved the times to pg_stat_io. */
            if (major >= 18)
                fact.Metadata["wal_io_timing_in_pg_stat_io"] = 1;
            else if (timingReported && syncCount > 0)
            {
                fact.Metadata["wal_sync_count"] = syncCount;
                if (timingOn == false || (timingOn is null && syncMs <= 0 && writeMs <= 0))
                    fact.Metadata["wal_io_timing_off"] = 1;
                else
                {
                    fact.Metadata["wal_sync_time_ms"] = syncMs;
                    fact.Metadata["avg_wal_sync_ms"] = syncMs / syncCount;
                }
            }
            else if (timingReported && timingOn == false)
                fact.Metadata["wal_io_timing_off"] = 1;

            facts.Add(fact);
        }

        if (emitFsync)
        {
            var fsyncFact = new Fact
            {
                Source = PgTargetSources.WriteSource,
                Key = PgTargetFactKeys.BackendFsync,
                Value = fsyncTotal,
                ServerId = context.ServerId,
                Metadata =
                {
                    ["backend_fsync"] = fsyncTotal,
                    ["fsync_per_hour"] = fsyncTotal / observedHours,
                    ["fsync_intervals"] = fsyncIntervals,
                    ["bgwriter_reset_count"] = bgResets,
                    ["postmaster_restart_count"] = restarts,
                    ["sample_count"] = sampleCount,
                    ["observed_ms"] = context.ObservedDurationMs,
                },
            };

            /* The three flush-spreading settings as the snapshot holds them, so the advice names a line only for one that differs
               from the value it suggests. A setting the snapshot lacks is left off the fact: the advice treats it as unknown. */
            if (snapshotAgeMinutes is { } fsyncSnapshotAge) fsyncFact.Metadata["snapshot_age_minutes"] = fsyncSnapshotAge;
            if (settings.TryGetValue("checkpoint_completion_target", out var completion) && PgSettingValue.ToNumber(completion.Setting) is { } completionTarget)
                fsyncFact.Metadata["checkpoint_completion_target"] = completionTarget;
            if (settings.TryGetValue("checkpoint_flush_after", out var checkpointFlush) && PgSettingValue.ToBytes(checkpointFlush.Setting, checkpointFlush.Unit) is { } checkpointFlushBytes)
                fsyncFact.Metadata["checkpoint_flush_after_bytes"] = checkpointFlushBytes;
            if (settings.TryGetValue("bgwriter_flush_after", out var bgwriterFlush) && PgSettingValue.ToBytes(bgwriterFlush.Setting, bgwriterFlush.Unit) is { } bgwriterFlushBytes)
                fsyncFact.Metadata["bgwriter_flush_after_bytes"] = bgwriterFlushBytes;
            facts.Add(fsyncFact);
        }
    }

    /// <summary>
    /// #12136: the cache-miss share of the SLRU caches (<c>pg_slru_stats</c>, PostgreSQL 13+), differenced per cache over the window the way
    /// <see cref="PgTargetWalPressureSql"/> differences its families: per-sample <c>LAG</c> partitioned by cache name, a guard on the cache's own
    /// <c>stats_reset</c> (<c>pg_stat_reset_slru</c> resets one cache at a time) and on a counter that went down, and the gap policy (<c>$4</c>). An interval a reset
    /// falls in contributes nothing, so a rewound counter can never read as a miss, and the sums are a floor.
    /// </summary>
    public const string PgTargetSlruSql = @"
WITH differenced AS (
    SELECT
        name,
        blks_hit  - LAG(blks_hit)  OVER series AS raw_hit,
        blks_read - LAG(blks_read) OVER series AS raw_read,
        extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS interval_sec,
        (ROW_NUMBER() OVER series > 1
         AND (stats_reset IS DISTINCT FROM LAG(stats_reset) OVER series
              OR blks_hit < LAG(blks_hit) OVER series
              OR blks_read < LAG(blks_read) OVER series)) AS reset_here
    FROM pg_slru_stats
    WHERE server_id = $1
    AND   collection_time >= $2
    AND   collection_time <= $3
    WINDOW series AS (PARTITION BY name ORDER BY collection_time)
)
SELECT
    name,
    CAST(coalesce(SUM(raw_hit)  FILTER (WHERE interval_sec <= $4 AND NOT reset_here), 0) AS bigint) AS hit_total,
    CAST(coalesce(SUM(raw_read) FILTER (WHERE interval_sec <= $4 AND NOT reset_here), 0) AS bigint) AS read_total,
    CAST(count(*) FILTER (WHERE reset_here) AS integer) AS reset_count
FROM differenced
GROUP BY name";

    /// <summary>#12136: the SLRU buffer settings (PostgreSQL 17+) in the newest <c>pg_server_config</c> snapshot, bound as <see cref="PgTargetWalSettingsSql"/> is.</summary>
    public const string PgTargetSlruSettingsSql = @"
SELECT
    c.name,
    c.setting,
    c.unit,
    c.collection_time
FROM pg_server_config AS c
WHERE c.server_id = $1
AND   c.collection_time >= $3
AND   c.collection_time = (
          SELECT MAX(collection_time)
          FROM pg_server_config
          WHERE server_id = $1
          AND   collection_time >= $3
          AND   collection_time <= $2)
AND   coalesce(c.source, '') NOT IN ('client', 'session', 'override')
AND   c.database_name IS NULL
AND   c.role_name IS NULL
AND   c.name IN ('subtransaction_buffers', 'multixact_member_buffers', 'multixact_offset_buffers', 'transaction_buffers', 'commit_timestamp_buffers')";

    /// <summary>The watched caches: the metadata prefix the fact and its advice share, from the name <c>pg_stat_slru</c> reports (letters only, case ignored: the
    /// PostgreSQL 17 names read <c>subtransaction</c>, <c>transaction</c> and <c>commit_timestamp</c> where 13 to 16 read <c>Subtrans</c>, <c>Xact</c> and <c>CommitTs</c>).
    /// Null for a cache the finding does not watch (Notify, Serial, other).</summary>
    internal static string? SlruPrefix(string name)
    {
        var letters = new string(name.Where(char.IsLetter).ToArray()).ToLowerInvariant();
        return letters switch
        {
            "subtrans" or "subtransaction" => "subtrans",
            "multixactmember" => "multixact_member",
            "multixactoffset" => "multixact_offset",
            "xact" or "transaction" => "xact",
            "committs" or "committimestamp" => "committs",
            _ => null,
        };
    }

    /// <summary>
    /// #12136: <c>PG_SLRU_MISS</c> from <see cref="PgTargetSlruSql"/>. A cache is measured only when it saw at least <see cref="PgTargetScorer.SlruMinimumBlocks"/> hit plus
    /// read blocks over the window, so an idle server emits nothing. The fact is emitted when at least one watched cache is measured, with each measured cache's share
    /// beside the worst. A server with no rows (below PostgreSQL 13, or before the first collection) emits nothing: that is no evidence, not a clean bill, and the
    /// MCP read says which of the two applies.
    /// </summary>
    private async Task ReadSlruMissAsync(AnalysisContext context, List<Fact> facts, NpgsqlConnection connection, int major)
    {
        var measured = new List<(string Prefix, double Pct, long Blocks, long Reads)>();
        var resets = 0;
        using (var cmd = new NpgsqlCommand(PgTargetSlruSql, connection) { CommandTimeout = FactCommandTimeoutSeconds })
        {
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                var prefix = reader.IsDBNull(0) ? null : SlruPrefix(reader.GetString(0));
                if (prefix is null) continue;
                var hit = ToInt64(reader.GetValue(1));
                var read = ToInt64(reader.GetValue(2));
                resets += Convert.ToInt32(reader.GetValue(3));
                var blocks = hit + read;
                if (blocks < PgTargetScorer.SlruMinimumBlocks) continue;
                measured.Add((prefix, read * 100.0 / blocks, blocks, read));
            }
        }

        if (measured.Count == 0) return;
        var worst = measured.OrderByDescending(m => m.Pct).First();
        var fact = new Fact
        {
            Source = PgTargetSources.WriteSource,
            Key = PgTargetFactKeys.SlruMiss,
            Value = worst.Pct,
            ServerId = context.ServerId,
            Metadata =
            {
                ["reset_count"] = resets,
                ["pg_major"] = major,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };
        foreach (var m in measured)
        {
            fact.Metadata[m.Prefix + "_read_pct"] = m.Pct;
            fact.Metadata[m.Prefix + "_blocks"] = m.Blocks;
            fact.Metadata[m.Prefix + "_reads"] = m.Reads;
        }

        if (major >= 17)
        {
            var (settings, _) = await ReadWalSettingsAsync(context, connection, PgTargetSlruSettingsSql);
            foreach (var (prefix, setting) in new[] { ("subtrans", "subtransaction_buffers"), ("multixact_member", "multixact_member_buffers"), ("multixact_offset", "multixact_offset_buffers"), ("xact", "transaction_buffers"), ("committs", "commit_timestamp_buffers") })
                if (settings.TryGetValue(setting, out var value) && double.TryParse(value.Setting, NumberStyles.Float, CultureInfo.InvariantCulture, out var buffers))
                    fact.Metadata[prefix + "_buffers_setting"] = buffers;
        }

        facts.Add(fact);
    }

    /// <summary>The WAL and flush-spreading settings of the newest config snapshot and its age in minutes against the window end, the
    /// day first and every retained snapshot only when that found nothing (#3928). Empty and no age when the config collector never ran.
    /// <paramref name="sql"/> is any read with the same four columns and parameters (the autovacuum bases use it, #12154).</summary>
    private async Task<(Dictionary<string, (string? Setting, string? Unit)> Settings, double? AgeMinutes)> ReadWalSettingsAsync(AnalysisContext context, NpgsqlConnection connection, string sql = PgTargetWalSettingsSql)
    {
        var settings = new Dictionary<string, (string? Setting, string? Unit)>(StringComparer.Ordinal);
        DateTime? snapshotTime = null;
        foreach (var lowerBound in ConfigSnapshotLowerBounds(context.TimeRangeEnd))
        {
            using var cmd = new NpgsqlCommand(sql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
            cmd.Parameters.AddWithValue(context.ServerId);
            cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
            cmd.Parameters.AddWithValue(lowerBound);
            using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
            while (await reader.ReadAsync(context.CancellationToken))
            {
                if (reader.IsDBNull(0)) continue;
                settings[reader.GetString(0)] = (reader.IsDBNull(1) ? null : reader.GetString(1), reader.IsDBNull(2) ? null : reader.GetString(2));
                snapshotTime ??= reader.IsDBNull(3) ? null : reader.GetDateTime(3);
            }
            if (settings.Count > 0) break;
        }
        double? ageMinutes = snapshotTime is { } at ? Math.Max(0, (AsNaive(context.TimeRangeEnd) - AsNaive(at)).TotalMinutes) : null;
        return (settings, ageMinutes);
    }

    /// <summary>The checkpoint read and the <c>PG_CHECKPOINT_PRESSURE</c> fact — the body documented on
    /// <see cref="CollectWriteFactsAsync"/>, with the Aurora <c>not_applicable</c> stamp at the end. Returns the
    /// checkpoint-buffer sum the WAL classification used (0 when no fact was emitted), so the WAL-volume read judges
    /// the same window by the same evidence (#7457).</summary>
    private async Task<long> ReadCheckpointPressureAsync(AnalysisContext context, List<Fact> facts, NpgsqlConnection connection, bool isAurora, int major)
    {
        using var cmd = new NpgsqlCommand(PgTargetCheckpointSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));
        cmd.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return 0;

        var sampleCount = reader.IsDBNull(10) ? 0 : Convert.ToInt32(reader.GetValue(10));
        if (sampleCount < 2) return 0;

        var requested = ToInt64(reader.GetValue(0));
        var timed = ToInt64(reader.GetValue(1));
        var total = requested + timed;
        if (total <= 0) return 0;

        var writeMs = Convert.ToDouble(reader.GetValue(2));
        var syncMs = Convert.ToDouble(reader.GetValue(3));
        var buffersWritten = ToInt64(reader.GetValue(4));
        var walBytes = Convert.ToDouble(reader.GetValue(5));
        var walFpi = ToInt64(reader.GetValue(6));
        var checkpointerResets = Convert.ToInt32(reader.GetValue(7));
        var walResets = Convert.ToInt32(reader.GetValue(8));
        var walAnyNonNull = !reader.IsDBNull(9) && reader.GetBoolean(9);
        var walRecords = ToInt64(reader.GetValue(11));
        var walReport = ClassifyWal(walAnyNonNull, walBytes, walRecords, buffersWritten);
        var walTracked = walReport is WalReport.Reported or WalReport.NoneWritten;
        /* #3955: the intervals that spanned a postmaster restart, which the requested, write, sync and checkpoint-buffer
           sums above left out. */
        var postmasterRestarts = Convert.ToInt32(reader.GetValue(12));

        var observedSeconds = context.ObservedDurationMs / 1000.0;
        var observedHours = observedSeconds / 3600.0;

        var fact = new Fact
        {
            Source = PgTargetSources.WriteSource,
            Key = PgTargetFactKeys.CheckpointPressure,
            Value = requested / (double)total,
            ServerId = context.ServerId,
            Metadata =
            {
                ["checkpoints_requested"] = requested,
                ["checkpoints_timed"] = timed,
                ["checkpoints_total"] = total,
                ["requested_share"] = requested / (double)total,
                ["checkpoints_per_hour"] = total / observedHours,
                ["requested_per_hour"] = requested / observedHours,
                ["checkpoint_write_ms"] = writeMs,
                ["checkpoint_sync_ms"] = syncMs,
                ["checkpoint_buffers_written"] = buffersWritten,
                ["checkpointer_reset_count"] = checkpointerResets,
                ["wal_reset_count"] = walResets,
                ["postmaster_restart_count"] = postmasterRestarts,
                ["wal_tracked"] = walTracked ? 1 : 0,
                ["sample_count"] = sampleCount,
                ["observed_ms"] = context.ObservedDurationMs,
            },
        };

        if (walTracked)
        {
            fact.Metadata["wal_bytes"] = walBytes;
            fact.Metadata["wal_fpi"] = walFpi;
            fact.Metadata["wal_bytes_per_sec"] = walBytes / observedSeconds;
            fact.Metadata["wal_bytes_per_checkpoint"] = walBytes / total;
        }

        /* The checkpoint rhythm and the ceiling, off the knob fact emitted a moment ago (emission order:
           Config before Write). Absent when the config snapshot has not been collected — the advice then
           says so rather than assuming 5 min / 1 GB. */
        var maxWalSize = facts.Find(f => f.Key == PgTargetFactKeys.ConfigMaxWalSize);
        if (maxWalSize is not null)
        {
            if (maxWalSize.Metadata.TryGetValue("bytes", out var maxWalBytes))
                fact.Metadata["max_wal_size_bytes"] = maxWalBytes;
            if (maxWalSize.Metadata.TryGetValue("checkpoint_timeout_s", out var timeoutSeconds) && timeoutSeconds > 0)
            {
                fact.Metadata["checkpoint_timeout_s"] = timeoutSeconds;
                fact.Metadata["expected_timed_checkpoints"] = observedSeconds / timeoutSeconds;
            }
        }

        /* #7457: an untracked window says WHY, so the advice names the cause that is true of THIS server instead of
           blaming Aurora for every gap. Aurora already carries its own flags below. */
        if (walReport == WalReport.NotPopulated)
            fact.Metadata["wal_not_populated"] = 1;
        else if (walReport == WalReport.NotReported && !isAurora)
        {
            if (major is > 0 and < 14)
                fact.Metadata["reason_pg_stat_wal_absent"] = 1;
            else
            {
                /* NULL columns with neither cause known: the registry major is missing (Aurora and pre-14 are told apart
                   by it), so the window proves nothing about checkpoints or writes. Its own flag, its own words. */
                fact.Metadata["wal_cause_unknown"] = 1;
            }
        }

        if (isAurora)
        {
            /* #3691 §A4: Aurora storage owns checkpointing; the counters are synthetic (sixty timed an hour,
               requested share 0, on all fifty measured clusters). Stamped, not dropped — the operator sees
               the shape and the reason; the scorer reads the flag and grades nothing. */
            fact.Metadata["not_applicable"] = 1;
            fact.Metadata["not_applicable_on_aurora"] = 1;
            fact.Metadata["reason_aurora_storage_checkpointing"] = 1;
            fact.Metadata["timed_per_hour"] = timed / observedHours;
        }

        facts.Add(fact);
        return buffersWritten;
    }

    /// <summary>The WAL-volume read and the <c>PG_WAL_VOLUME_SHIFT</c> context fact — the body documented on
    /// <see cref="CollectWriteFactsAsync"/>: tracked, or <c>unavailable</c> with the reason flag.</summary>
    private async Task ReadWalVolumeAsync(AnalysisContext context, List<Fact> facts, NpgsqlConnection connection, bool isAurora, int major, long checkpointBuffersWritten)
    {
        using var cmd = new NpgsqlCommand(PgTargetWalVolumeSql, connection) { CommandTimeout = FactCommandTimeoutSeconds };
        cmd.Parameters.AddWithValue(context.ServerId);
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeStart));
        cmd.Parameters.AddWithValue(AsNaive(context.TimeRangeEnd));

        using var reader = await cmd.ExecuteReaderAsync(context.CancellationToken);
        if (!await reader.ReadAsync(context.CancellationToken)) return;

        var sampleCount = reader.IsDBNull(7) ? 0 : Convert.ToInt32(reader.GetValue(7));

        /* No rows on a major without the view: the honest "absent", not a fabricated zero. A known major of 14+
           with no rows is a collector that has not run — the coverage witness describes that; nothing here. */
        if (sampleCount == 0)
        {
            if (major is > 0 and < 14)
                facts.Add(UnavailableWalVolume(context, "reason_pg_stat_wal_absent", sampleCount));
            return;
        }
        if (sampleCount < 2) return;

        var walAnyNonNull = !reader.IsDBNull(6) && reader.GetBoolean(6);
        var walBytes = Convert.ToDouble(reader.GetValue(3));
        var walRecords = ToInt64(reader.GetValue(4));

        /* The one classification (ClassifyWal) - the same inputs the checkpoint read handed it a moment ago, over the
           same window, so the two facts cannot disagree about whether WAL is reported (#7457). */
        var report = ClassifyWal(walAnyNonNull, walBytes, walRecords, checkpointBuffersWritten);
        if (report == WalReport.NotPopulated)
        {
            facts.Add(UnavailableWalVolume(context, "reason_wal_stats_not_populated", sampleCount));
            return;
        }
        if (report == WalReport.NotReported)
        {
            var reason = isAurora ? "reason_wal_stats_not_reported"
                : major is > 0 and < 14 ? "reason_pg_stat_wal_absent"
                : "reason_wal_cause_unknown";
            facts.Add(UnavailableWalVolume(context, reason, sampleCount));
            return;
        }

        var ratedSamples = reader.IsDBNull(2) ? 0 : Convert.ToInt32(reader.GetValue(2));
        if (ratedSamples == 0) return;

        var peak = reader.IsDBNull(0) ? 0.0 : Convert.ToDouble(reader.GetValue(0));
        var mean = reader.IsDBNull(1) ? 0.0 : Convert.ToDouble(reader.GetValue(1));
        var walResets = Convert.ToInt32(reader.GetValue(5));

        facts.Add(new Fact
        {
            Source = PgTargetSources.WriteSource,
            Key = PgTargetFactKeys.WalVolumeShift,
            Value = mean,
            ServerId = context.ServerId,
            Metadata =
            {
                ["wal_tracked"] = 1,
                ["avg_wal_bytes_per_sec"] = mean,
                ["peak_wal_bytes_per_sec"] = peak,
                ["wal_bytes"] = walBytes,
                ["wal_records"] = walRecords,
                ["wal_reset_count"] = walResets,
                ["rated_samples"] = ratedSamples,
                ["sample_count"] = sampleCount,
                ["observed_ms"] = context.ObservedDurationMs,
                /* 1, not 0: no bar was chosen for this fact (it is graded only through its anomaly, against the
                   server's own baseline), so there is no unmeasured number for the flag to disclose. */
                ["threshold_lineage"] = 1,
            },
        });
    }

    /// <summary>What a window's WAL columns say. #7457 split the old two-way "tracked" decision, whose zero rule read an
    /// idle server as a broken counter.</summary>
    public enum WalReport
    {
        /// <summary>Every WAL column is NULL: the flavour or major has no view (Aurora raises 0A000, below 14 it does not exist).</summary>
        NotReported,
        /// <summary>The columns are non-NULL and zero, and nothing else shows writes: the server wrote no WAL in this window.</summary>
        NoneWritten,
        /// <summary>The columns are non-NULL and zero while checkpoints wrote buffers: the counters are not being populated.</summary>
        NotPopulated,
        /// <summary>Bytes or records moved.</summary>
        Reported,
    }

    /// <summary>
    /// Classifies <c>pg_write_stats</c> WAL columns over a window - the one definition, applied by
    /// <see cref="ReadCheckpointPressureAsync"/> (the <c>wal_tracked</c> flag and the per-second / per-checkpoint WAL
    /// figures on <c>PG_CHECKPOINT_PRESSURE</c>) and by <see cref="ReadWalVolumeAsync"/> (the tracked vs
    /// <c>unavailable</c> shape of <c>PG_WAL_VOLUME_SHIFT</c>) alike, so the two facts cannot contradict each other
    /// (#3691 exit check).
    ///
    /// <para><b>The decision (#7457).</b> All-NULL <c>wal_bytes</c> is <see cref="WalReport.NotReported"/> whatever the
    /// sums coalesced to. Bytes or records moving is <see cref="WalReport.Reported"/>. Non-NULL zeros are then split by
    /// other evidence of writing: <paramref name="checkpointBuffersWritten"/> above zero means checkpoints flushed dirty
    /// buffers while the WAL counters stayed at zero (<see cref="WalReport.NotPopulated"/>; an unlogged table writes
    /// buffers without WAL, so the advice words it as "not populated, or the writes were unlogged"). Otherwise it is
    /// <see cref="WalReport.NoneWritten"/>: the old rule read "checkpoints ran" as proof of writes, but PostgreSQL counts
    /// a timed checkpoint it skipped because the server was idle in <c>num_timed</c>, and a skipped one writes no record,
    /// so a quiet stock server over a day showed 288 timed checkpoints, 0 buffers and 0 WAL and was blamed on Aurora.</para>
    /// </summary>
    internal static WalReport ClassifyWal(bool anyNonNull, double walBytes, long walRecords, long checkpointBuffersWritten)
    {
        if (!anyNonNull) return WalReport.NotReported;
        if (walBytes > 0 || walRecords > 0) return WalReport.Reported;
        return checkpointBuffersWritten > 0 ? WalReport.NotPopulated : WalReport.NoneWritten;
    }

    /// <summary>The <c>PG_WAL_VOLUME_SHIFT</c> fact in its <c>unavailable</c> shape: value 0, <c>wal_tracked = 0</c>,
    /// <c>unavailable = 1</c> and exactly one reason flag (<paramref name="reason"/>, a metadata KEY — the
    /// numeric-metadata idiom). The scorer grades nothing off it; the advice reads the reason and says which.</summary>
    private static Fact UnavailableWalVolume(AnalysisContext context, string reason, int sampleCount) =>
        new()
        {
            Source = PgTargetSources.WriteSource,
            Key = PgTargetFactKeys.WalVolumeShift,
            Value = 0,
            ServerId = context.ServerId,
            Metadata =
            {
                ["wal_tracked"] = 0,
                ["unavailable"] = 1,
                [reason] = 1,
                ["sample_count"] = sampleCount,
                ["observed_ms"] = context.ObservedDurationMs,
                ["threshold_lineage"] = 1,
            },
        };
}
