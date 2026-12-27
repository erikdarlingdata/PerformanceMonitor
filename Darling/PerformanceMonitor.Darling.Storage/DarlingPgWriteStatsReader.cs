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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the write-side counters (<c>pg_write_stats</c>, #2544) as a CHANGE OVER THE WINDOW. Differenced on read, not stored as deltas,
/// so a column the major version lacks stays NULL.
/// <para>The checkpointer, bgwriter and WAL reset independently, so each family is differenced only when its own <c>stats_reset</c>
/// is unchanged at every sample and no step crosses to another node (#13421), else NULL. NULL is never coalesced to zero.</para>
/// <para>A clean restart (#3955) leaves the stamps and adds the shutdown checkpoint, so requested count, checkpoint write and sync time,
/// checkpoint buffers and <c>slru_written</c> are NULL (<see cref="PgWriteStatsRow.PostmasterRestartedDuringWindow"/>), found by
/// <see cref="PostmasterRestart.SpansSql"/> over <c>postmaster_start_time</c> (V139). Timed and completed counts stay.</para>
/// <para>Shared by the WPF tab and MCP, one copy of the SQL (#2530).</para>
/// </summary>
public static class DarlingPgWriteStatsReader
{
    /// <param name="CheckpointsTimed">Checkpoints begun on <c>checkpoint_timeout</c> during the window.</param>
    /// <param name="CheckpointsRequested">Checkpoints demanded by WAL volume, the <c>max_wal_size</c>-too-small signal. NULL when the
    /// window holds a postmaster restart, as are the checkpoint write and sync time and buffer counts.</param>
    /// <param name="BuffersBackend">Buffers a backend wrote itself. NULL, not zero, on PostgreSQL 17+ (moved to <c>pg_stat_io</c>).</param>
    /// <param name="WalWriteTimeMs">NULL on PostgreSQL 18+, which removed the WAL timing columns.</param>
    /// <param name="ResetDuringWindow">True when a <c>stats_reset</c> stamp moved between two samples of the window, so that family
    /// reports NULL, or when two samples came from different nodes (<see cref="PostmasterRestart.OtherNodeSql"/>), so every family does.</param>
    /// <param name="PostmasterRestartedDuringWindow">True when two consecutive samples came from different postmasters
    /// (<see cref="PostmasterRestart.SpansSql"/>, #3955), so <paramref name="CheckpointsRequested"/>,
    /// <paramref name="CheckpointWriteTimeMs"/>,
    /// <paramref name="CheckpointSyncTimeMs"/>, <paramref name="BuffersWrittenCheckpoint"/> and <paramref name="SlruWritten"/> are
    /// NULL.</param>
    /// <param name="PostmasterStartTimeUtc">Start time of the postmaster behind the window's LAST sample, UTC. NULL before V139.</param>
    public sealed record PgWriteStatsRow(
        DateTime WindowStartUtc,
        DateTime WindowEndUtc,
        long? CheckpointsTimed,
        long? CheckpointsRequested,
        long? CheckpointsDone,
        long? RestartpointsTimed,
        long? RestartpointsRequested,
        long? RestartpointsDone,
        double? CheckpointWriteTimeMs,
        double? CheckpointSyncTimeMs,
        long? BuffersWrittenCheckpoint,
        long? SlruWritten,
        long? BuffersClean,
        long? MaxwrittenClean,
        long? BuffersAlloc,
        long? BuffersBackend,
        long? BuffersBackendFsync,
        long? WalRecords,
        long? WalFpi,
        decimal? WalBytes,
        long? WalBuffersFull,
        long? WalWrite,
        long? WalSync,
        double? WalWriteTimeMs,
        double? WalSyncTimeMs,
        bool ResetDuringWindow,
        bool PostmasterRestartedDuringWindow,
        DateTime? PostmasterStartTimeUtc);

    /* #13294: a restart of AlloyDB brings a counter back lower with its stamp unmoved, and last minus first then reads low or negative.
       Each figure takes back what its counter fell by, so a fall counts nothing, as in PgCheckpointTrendSql. */
    private static readonly string[] s_differenced =
    [
        "num_timed", "num_requested", "num_done", "restartpoints_timed",
        "restartpoints_req", "restartpoints_done", "checkpoint_write_time_ms", "checkpoint_sync_time_ms",
        "buffers_written_checkpoint", "slru_written", "buffers_clean", "maxwritten_clean",
        "buffers_alloc", "buffers_backend", "buffers_backend_fsync", "wal_records",
        "wal_fpi", "wal_bytes", "wal_buffers_full", "wal_write",
        "wal_sync", "wal_write_time_ms", "wal_sync_time_ms",
    ];

    /* LEAST skips the NULL of the first row and of a column the version lacks. */
    private static readonly string FallStepsSql =
        string.Join(", ", s_differenced.Select(c => $"LEAST({c} - LAG({c}) OVER series, 0) AS fell_{c}"));

    private static readonly string FallTotalsSql = string.Join(", ", s_differenced.Select(c => $"SUM(fell_{c}) AS fell_{c}"));

    /* The step into this row crossed a reset or another node. IS DISTINCT FROM, so NULL on both rows counts as unchanged. */
    private static string MovedSql(string stamp) =>
        $"(LAG(collection_time) OVER series IS NOT NULL AND ({stamp} IS DISTINCT FROM LAG({stamp}) OVER series OR {PostmasterRestart.OtherNodeSql}))";

    /* first_value/last_value over the window, then one subtraction — rather than MAX-MIN, which is wrong the
       moment a reset happens (MIN would come from AFTER the reset and MAX from before it, producing a
       plausible-looking number from two unrelated epochs).

       The frame is spelled out. last_value with the default frame (RANGE BETWEEN UNBOUNDED PRECEDING AND
       CURRENT ROW) returns the CURRENT row, not the last one - the single most common window-function bug in
       this shape, and it would silently make every delta zero on the newest row.

       Each family's stamp is compared at every step (MovedSql), not between the two ends: after a failover and
       back both ends carry the first node's stamp (#13421).

       #3955: restarted_here is the shared restart rule over consecutive rows (it needs the series window, so
       bounded carries one), and edges folds it into one flag. A restart anywhere inside the window blanks every
       column the shutdown checkpoint lands in: the requested count, the write and sync time, and the buffers
       (and SLRU buffers) it flushed. num_timed and num_done do not move on a restart and are kept. */
    public static readonly string PgWriteStatsSql = $$"""
        WITH bounded AS (
            SELECT
                collection_time,
                num_timed, num_requested, num_done,
                restartpoints_timed, restartpoints_req, restartpoints_done,
                checkpoint_write_time_ms, checkpoint_sync_time_ms,
                buffers_written_checkpoint, slru_written, checkpointer_stats_reset,
                buffers_clean, maxwritten_clean, buffers_alloc,
                buffers_backend, buffers_backend_fsync, bgwriter_stats_reset,
                wal_records, wal_fpi, wal_bytes, wal_buffers_full,
                wal_write, wal_sync, wal_write_time_ms, wal_sync_time_ms, wal_stats_reset,
                postmaster_start_time,
                {{PostmasterRestart.SpansSql}} AS restarted_here,
                {{MovedSql("checkpointer_stats_reset")}} AS ck_moved,
                {{MovedSql("bgwriter_stats_reset")}} AS bg_moved,
                {{MovedSql("wal_stats_reset")}} AS wal_moved,
                {{FallStepsSql}}
            FROM pg_write_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (ORDER BY collection_time)
        ),
        edges AS (
            SELECT
                min(collection_time)    AS window_start,
                max(collection_time)    AS window_end,
                count(*)                AS samples,
                bool_or(restarted_here) AS restarted,
                bool_or(ck_moved)       AS ck_moved,
                bool_or(bg_moved)       AS bg_moved,
                bool_or(wal_moved)      AS wal_moved,
                {{FallTotalsSql}}
            FROM bounded
        ),
        firsts AS (
            SELECT b.* FROM bounded AS b JOIN edges AS e ON b.collection_time = e.window_start LIMIT 1
        ),
        lasts AS (
            SELECT b.* FROM bounded AS b JOIN edges AS e ON b.collection_time = e.window_end LIMIT 1
        )
        SELECT
            e.window_start,
            e.window_end,
            /* Checkpointer family: differenced only when its own reset stamp held still. Requested, and the four
               columns below that the shutdown checkpoint's own work lands in, also need the window to hold no
               postmaster restart (#3955). */
            CASE WHEN NOT e.ck_moved THEN l.num_timed - f.num_timed - CAST(e.fell_num_timed AS bigint) END AS checkpoints_timed,
            CASE WHEN NOT e.ck_moved AND NOT e.restarted THEN l.num_requested - f.num_requested - CAST(e.fell_num_requested AS bigint) END AS checkpoints_requested,
            CASE WHEN NOT e.ck_moved THEN l.num_done - f.num_done - CAST(e.fell_num_done AS bigint) END AS checkpoints_done,
            CASE WHEN NOT e.ck_moved THEN l.restartpoints_timed - f.restartpoints_timed - CAST(e.fell_restartpoints_timed AS bigint) END AS restartpoints_timed,
            CASE WHEN NOT e.ck_moved THEN l.restartpoints_req - f.restartpoints_req - CAST(e.fell_restartpoints_req AS bigint) END AS restartpoints_requested,
            CASE WHEN NOT e.ck_moved THEN l.restartpoints_done - f.restartpoints_done - CAST(e.fell_restartpoints_done AS bigint) END AS restartpoints_done,
            /* #3955: the shutdown checkpoint's own work is in these four too, and nothing separates it. */
            CASE WHEN NOT e.ck_moved AND NOT e.restarted THEN l.checkpoint_write_time_ms - f.checkpoint_write_time_ms - CAST(e.fell_checkpoint_write_time_ms AS double precision) END AS checkpoint_write_time_ms,
            CASE WHEN NOT e.ck_moved AND NOT e.restarted THEN l.checkpoint_sync_time_ms - f.checkpoint_sync_time_ms - CAST(e.fell_checkpoint_sync_time_ms AS double precision) END AS checkpoint_sync_time_ms,
            CASE WHEN NOT e.ck_moved AND NOT e.restarted THEN l.buffers_written_checkpoint - f.buffers_written_checkpoint - CAST(e.fell_buffers_written_checkpoint AS bigint) END AS buffers_written_checkpoint,
            CASE WHEN NOT e.ck_moved AND NOT e.restarted THEN l.slru_written - f.slru_written - CAST(e.fell_slru_written AS bigint) END AS slru_written,
            /* Background-writer family. */
            CASE WHEN NOT e.bg_moved THEN l.buffers_clean - f.buffers_clean - CAST(e.fell_buffers_clean AS bigint) END AS buffers_clean,
            CASE WHEN NOT e.bg_moved THEN l.maxwritten_clean - f.maxwritten_clean - CAST(e.fell_maxwritten_clean AS bigint) END AS maxwritten_clean,
            CASE WHEN NOT e.bg_moved THEN l.buffers_alloc - f.buffers_alloc - CAST(e.fell_buffers_alloc AS bigint) END AS buffers_alloc,
            CASE WHEN NOT e.bg_moved THEN l.buffers_backend - f.buffers_backend - CAST(e.fell_buffers_backend AS bigint) END AS buffers_backend,
            CASE WHEN NOT e.bg_moved THEN l.buffers_backend_fsync - f.buffers_backend_fsync - CAST(e.fell_buffers_backend_fsync AS bigint) END AS buffers_backend_fsync,
            /* WAL family. */
            CASE WHEN NOT e.wal_moved THEN l.wal_records - f.wal_records - CAST(e.fell_wal_records AS bigint) END AS wal_records,
            CASE WHEN NOT e.wal_moved THEN l.wal_fpi - f.wal_fpi - CAST(e.fell_wal_fpi AS bigint) END AS wal_fpi,
            CASE WHEN NOT e.wal_moved THEN l.wal_bytes - f.wal_bytes - CAST(e.fell_wal_bytes AS numeric) END AS wal_bytes,
            CASE WHEN NOT e.wal_moved THEN l.wal_buffers_full - f.wal_buffers_full - CAST(e.fell_wal_buffers_full AS bigint) END AS wal_buffers_full,
            CASE WHEN NOT e.wal_moved THEN l.wal_write - f.wal_write - CAST(e.fell_wal_write AS bigint) END AS wal_write,
            CASE WHEN NOT e.wal_moved THEN l.wal_sync - f.wal_sync - CAST(e.fell_wal_sync AS bigint) END AS wal_sync,
            CASE WHEN NOT e.wal_moved THEN l.wal_write_time_ms - f.wal_write_time_ms - CAST(e.fell_wal_write_time_ms AS double precision) END AS wal_write_time_ms,
            CASE WHEN NOT e.wal_moved THEN l.wal_sync_time_ms - f.wal_sync_time_ms - CAST(e.fell_wal_sync_time_ms AS double precision) END AS wal_sync_time_ms,
            (e.ck_moved OR e.bg_moved OR e.wal_moved)                            AS reset_during_window,
            e.restarted                                                          AS postmaster_restarted,
            l.postmaster_start_time                                              AS postmaster_start_time
        FROM edges AS e
        CROSS JOIN firsts AS f
        CROSS JOIN lasts AS l
        /* Two samples are the minimum for a difference to exist at all. One sample would difference a row
           against itself and report a confident zero, which is indistinguishable from a genuinely idle
           server - so the read returns nothing and the caller says it needs another cycle. */
        WHERE e.samples >= 2
        """;

    /// <summary>
    /// #12098: one restart in a window, by the same rule as the <c>postmaster_restarted</c> flag
    /// (<see cref="PostmasterRestart.SpansSql"/>),
    /// so the list and flag agree. <c>TimeUtc</c> is the first sample after it, <c>PreviousSampleUtc</c> the one before.
    /// <c>PreviousStartUtc</c> is null when the earlier row predates V139. The window's first row has no predecessor.
    /// </summary>
    public sealed record PgRestartRow(DateTime TimeUtc, DateTime NewStartUtc, DateTime? PreviousStartUtc, DateTime PreviousSampleUtc);

    /// <summary>The restarts in <c>pg_write_stats</c> between <c>$2</c> and <c>$3</c>, newest first (#12098). <c>$1</c> server_id, <c>$4</c> row cap.</summary>
    public const string PgRestartsSql = $$"""
        SELECT collection_time, postmaster_start_time, previous_start, previous_sample
        FROM (
            SELECT
                collection_time,
                postmaster_start_time,
                LAG(postmaster_start_time) OVER series AS previous_start,
                LAG(collection_time)       OVER series AS previous_sample,
                {{PostmasterRestart.SpansSql}} AS restarted_here
            FROM pg_write_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (ORDER BY collection_time)
        ) AS s
        WHERE s.restarted_here
        ORDER BY s.collection_time DESC
        LIMIT $4
        """;

    /// <summary>
    /// #12276: checkpoints per bucket, from consecutive samples. A negative step or a moved <c>checkpointer_stats_reset</c> takes the new
    /// value whole and flags <c>counter_reset</c>. A negative step with an unmoved stamp counts nothing: the counter came back from a saved
    /// copy (#13294). A step to another node counts nothing and flags <c>counter_reset</c> (#13421). A bucket holding a restart is flagged <c>restart</c> with NULL requested count and write
    /// time (#3955, #12325), and <c>num_timed</c> stays. Columns the version lacks stay NULL.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 bucket minutes, cut as <see cref="DarlingPgTrendReader.ServerTrendSql"/>
    /// does.</para>
    /// </summary>
    public static readonly string PgCheckpointTrendSql = $$"""
        WITH sampled AS (
            SELECT
                collection_time,
                CAST(extract(epoch FROM (collection_time - LAG(collection_time) OVER series)) AS double precision) AS interval_seconds,
                num_timed,
                num_requested,
                checkpoint_write_time_ms,
                num_timed                - LAG(num_timed)                OVER series AS raw_timed,
                num_requested            - LAG(num_requested)            OVER series AS raw_requested,
                restartpoints_done,
                restartpoints_done       - LAG(restartpoints_done)       OVER series AS raw_restartpoints,
                checkpoint_write_time_ms - LAG(checkpoint_write_time_ms) OVER series AS raw_write_ms,
                /* A row with no stamp, or a row before it with none (the first row too), is no evidence of a reset. */
                coalesce(checkpointer_stats_reset <> LAG(checkpointer_stats_reset) OVER series, false) AS reset_here,
                coalesce(checkpointer_stats_reset = LAG(checkpointer_stats_reset) OVER series, false) AS stamp_held,
                ({{PostmasterRestart.OtherNodeByStampSql("checkpointer_stats_reset")}} OR {{PostmasterRestart.OtherNodeSql}}) AS other_node,
                {{PostmasterRestart.SpansSql}} AS restarted_here
            FROM pg_write_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (ORDER BY collection_time)
        )
        SELECT
            GREATEST(date_bin(CAST($4 AS integer) * INTERVAL '1 minute', collection_time, {{TrendBucketSql.OriginSql}}), $2) AS bucket_start,
            CAST(SUM(CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_timed < 0 AND NOT stamp_held) THEN num_timed WHEN raw_timed < 0 THEN 0 ELSE raw_timed END) AS bigint) AS checkpoints_timed,
            /* A bucket holding any restart interval has no requested or write figure: SUM would skip a NULL interval and state the rest as the bucket's. */
            CASE WHEN bool_or(restarted_here) THEN NULL
                 ELSE CAST(SUM(CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_requested < 0 AND NOT stamp_held) THEN num_requested WHEN raw_requested < 0 THEN 0 ELSE raw_requested END) AS bigint)
            END AS checkpoints_requested,
            CASE WHEN bool_or(restarted_here) THEN NULL
                 ELSE CAST(SUM(CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_write_ms < 0 AND NOT stamp_held) THEN checkpoint_write_time_ms WHEN raw_write_ms < 0 THEN 0 ELSE raw_write_ms END) AS double precision)
            END AS write_ms,
            bool_or(other_node OR reset_here OR LEAST(raw_timed, raw_requested, raw_write_ms, raw_restartpoints) < 0) AS counter_reset,
            bool_or(restarted_here) AS restart,
            COUNT(*) AS intervals,
            CAST(SUM(CASE WHEN other_node THEN 0 WHEN reset_here OR (raw_restartpoints < 0 AND NOT stamp_held) THEN restartpoints_done WHEN raw_restartpoints < 0 THEN 0 ELSE raw_restartpoints END) AS bigint) AS restartpoints
        FROM sampled
        WHERE interval_seconds IS NOT NULL
        GROUP BY 1
        ORDER BY 1
        """;

    /// <summary>One bucket of <see cref="PgCheckpointTrendSql"/>.</summary>
    public sealed record PgCheckpointTrendPoint(
        DateTime CollectionTimeUtc, long? CheckpointsTimed, long? CheckpointsRequested, double? WriteMs,
        bool CounterReset, bool Restart, long Intervals, long? Restartpoints = null);

    /// <summary>#12276: the checkpoint trend, one point per bucket (empty when fewer than two samples fall in the window).</summary>
    public static async Task<List<PgCheckpointTrendPoint>> GetPgCheckpointTrendAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int bucketMinutes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var points = new List<PgCheckpointTrendPoint>();
        await using var command = postgres.CreateCommand(PgCheckpointTrendSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(bucketMinutes);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            points.Add(new PgCheckpointTrendPoint(
                reader.GetDateTime(0),
                reader.IsDBNull(1) ? (long?)null : reader.GetInt64(1),
                reader.IsDBNull(2) ? (long?)null : reader.GetInt64(2),
                reader.IsDBNull(3) ? (double?)null : reader.GetDouble(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4),
                !reader.IsDBNull(5) && reader.GetBoolean(5),
                reader.GetInt64(6),
                reader.IsDBNull(7) ? (long?)null : reader.GetInt64(7)));
        }

        return points;
    }

    /// <summary>#12276: how many distinct samples (capped at two) <c>pg_write_stats</c> holds in the window, and whether it holds any at all, so an empty checkpoint trend says too early, unavailable or quiet. The window is half-open, (start, end], like every windowed read (#12325). $1 server_id, $2/$3 window (naive UTC).</summary>
    public const string PgWriteStatsCoverageSql = """
        SELECT
            (SELECT count(*)
             FROM (SELECT DISTINCT collection_time
                   FROM pg_write_stats
                   WHERE server_id = $1
                   AND   collection_time > $2
                   AND   collection_time <= $3
                   LIMIT 2) AS windowed)                               AS samples_in_window,
            EXISTS (SELECT 1 FROM pg_write_stats WHERE server_id = $1) AS ever_collected
        """;

    /// <summary>Runs <see cref="PgWriteStatsCoverageSql"/>.</summary>
    public static async Task<(int SamplesInWindow, bool EverCollected)> GetCoverageAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(PgWriteStatsCoverageSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await reader.ReadAsync(cancellationToken) ? ((int)reader.GetInt64(0), reader.GetBoolean(1)) : (0, false);
    }

    /// <summary>
    /// #12106: one promotion found from the stored samples. <c>TimelineId</c> is the first differing id at or after <c>TimeUtc</c> on the
    /// same postmaster, because <c>pg_control_checkpoint()</c> keeps the old id until the next checkpoint finishes. Null when none has
    /// been seen or the login could not read the function.
    /// </summary>
    public sealed record PgStoredPromotionRow(
        DateTime TimeUtc, DateTime PreviousSampleUtc, int? PreviousTimelineId, int? TimelineId, bool? InRecoveryBefore, bool? InRecoveryAfter);

    /// <summary>
    /// The promotions between <c>$2</c> and <c>$3</c>, newest first (#12106): recovery state true to false on the same postmaster. A
    /// timeline change alone is none (a following standby, a re-pointed server, a rewind). A NULL on either side is no evidence. Not a
    /// restart, so the Instance Restarted alert (<see cref="PgRestartsSql"/>) never fires on it. <c>$1</c> server_id, <c>$4</c> row cap.
    /// </summary>
    public const string PgStoredPromotionsSql = """
        SELECT s.collection_time, s.previous_sample, s.previous_timeline,
               (SELECT n.timeline_id
                FROM pg_write_stats AS n
                WHERE n.server_id = $1
                AND   n.collection_time >= s.collection_time
                AND   n.collection_time <= $3
                AND   n.postmaster_start_time = s.postmaster_start_time
                AND   n.timeline_id IS NOT NULL
                AND   n.timeline_id <> s.previous_timeline
                ORDER BY n.collection_time
                LIMIT 1) AS timeline_id,
               s.previous_in_recovery, s.in_recovery
        FROM (
            SELECT
                collection_time,
                postmaster_start_time,
                in_recovery,
                LAG(timeline_id)            OVER series AS previous_timeline,
                LAG(in_recovery)            OVER series AS previous_in_recovery,
                LAG(collection_time)        OVER series AS previous_sample,
                LAG(postmaster_start_time)  OVER series AS previous_start
            FROM pg_write_stats
            WHERE server_id = $1
            AND   collection_time >= $2
            AND   collection_time <= $3
            WINDOW series AS (ORDER BY collection_time)
        ) AS s
        WHERE s.previous_sample IS NOT NULL
        AND   s.previous_in_recovery IS TRUE
        AND   s.in_recovery IS FALSE
        AND   s.postmaster_start_time = s.previous_start
        ORDER BY s.collection_time DESC
        LIMIT $4
        """;

    /// <summary>The promotions the stored samples of the window hold, newest first, at most <paramref name="limit"/> (#12106).</summary>
    public static async Task<List<PgStoredPromotionRow>> GetPgStoredPromotionsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgStoredPromotionsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        var rows = new List<PgStoredPromotionRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgStoredPromotionRow(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetBoolean(4),
                reader.IsDBNull(5) ? null : reader.GetBoolean(5)));
        }

        return rows;
    }

    /// <summary>The lifecycle log lines (#12098) between <c>$2</c> and <c>$3</c>, oldest first, which name why a restart happened. <c>$1</c> server_id.</summary>
    public const string PgRestartCauseLinesSql = """
        SELECT DISTINCT ON (e.raw_line_hash) e.occurred_at, e.message
        FROM pg_log_events AS e
        WHERE e.server_id = $1
        AND   e.family = 'lifecycle'
        AND   e.occurred_at >= $2
        AND   e.occurred_at <= $3
        AND   e.collection_time >= $2
        ORDER BY e.raw_line_hash, e.collection_time
        """;

    /// <summary>The restarts the window holds, newest first, at most <paramref name="limit"/> (#12098). Empty when none, or when the window holds fewer than two samples.</summary>
    public static async Task<List<PgRestartRow>> GetPgRestartsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgRestartsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        return await ReadPgRestartsAsync(command, serverId, startUtc, endUtc, limit, cancellationToken);
    }

    /// <summary>The same read on a connection the caller already holds, under the caller's own command timeout (#12098). The alert pass reads on the connection it
    /// opened under the alert engine's session name, so it holds no second connection and keeps the pass's deadline. No reader may be open on <paramref name="connection"/>.</summary>
    public static async Task<List<PgRestartRow>> GetPgRestartsAsync(
        NpgsqlConnection connection, int serverId, DateTime startUtc, DateTime endUtc, int limit, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(PgRestartsSql, connection) { CommandTimeout = commandTimeoutSeconds };
        return await ReadPgRestartsAsync(command, serverId, startUtc, endUtc, limit, cancellationToken);
    }

    private static async Task<List<PgRestartRow>> ReadPgRestartsAsync(
        NpgsqlCommand command, int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken)
    {
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(limit);

        var rows = new List<PgRestartRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgRestartRow(
                DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
                reader.IsDBNull(2) ? null : DateTime.SpecifyKind(reader.GetDateTime(2), DateTimeKind.Utc),
                DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)));
        }

        return rows;
    }

    /// <summary>The lifecycle log messages a restart's gap holds, as <c>(occurred_at, message)</c> oldest first (#12098).</summary>
    public static async Task<List<(DateTime OccurredAtUtc, string Message)>> GetPgRestartCauseLinesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgRestartCauseLinesSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        var lines = new List<(DateTime, string)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            lines.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.IsDBNull(1) ? string.Empty : reader.GetString(1)));
        }

        lines.Sort((a, b) => a.Item1.CompareTo(b.Item1));
        return lines;
    }

    /// <summary>
    /// One standby promotion (#12098), found from the log because a promotion does not move <c>postmaster_start_time</c>. <c>RequestedUtc</c> is
    /// the <c>received promote request</c> line, <c>CompletedUtc</c> the first <c>archive recovery complete</c> or <c>database system is ready
    /// to accept connections</c> after it (null while none has been seen), and <c>NewTimelineId</c> the N of <c>selected new timeline ID: N</c>
    /// (null when that line was not kept).
    /// </summary>
    public sealed record PgPromotionRow(DateTime RequestedUtc, DateTime? CompletedUtc, long? NewTimelineId);

    /// <summary>
    /// The promotions the lifecycle lines hold (#12098), oldest first. Each <c>received promote request</c> owns the lines from its own time up to the next request,
    /// so two promotions in one window keep their own timeline ids. Matched on the English text the classifier keeps, so a server whose <c>lc_messages</c> is not English lists none.
    /// </summary>
    public static List<PgPromotionRow> Promotions(IReadOnlyList<(DateTime OccurredAtUtc, string Message)> lines)
    {
        ArgumentNullException.ThrowIfNull(lines);

        var requests = lines
            .Where(l => l.Message.StartsWith("received promote request", StringComparison.Ordinal))
            .Select(l => l.OccurredAtUtc)
            .OrderBy(t => t)
            .ToList();

        var promotions = new List<PgPromotionRow>();
        for (var i = 0; i < requests.Count; i++)
        {
            var from = requests[i];
            var until = i + 1 < requests.Count ? requests[i + 1] : DateTime.MaxValue;
            var owned = lines.Where(l => l.OccurredAtUtc >= from && l.OccurredAtUtc < until).OrderBy(l => l.OccurredAtUtc).ToList();

            long? timeline = null;
            foreach (var line in owned)
            {
                const string Prefix = "selected new timeline ID: ";
                if (line.Message.StartsWith(Prefix, StringComparison.Ordinal)
                    && long.TryParse(line.Message.AsSpan(Prefix.Length), NumberStyles.None, CultureInfo.InvariantCulture, out var id))
                {
                    timeline = id;
                    break;
                }
            }

            DateTime? completed = owned
                .Where(l => l.Message.StartsWith("archive recovery complete", StringComparison.Ordinal)
                         || l.Message.StartsWith("database system is ready to accept connections", StringComparison.Ordinal))
                .Select(l => (DateTime?)l.OccurredAtUtc)
                .FirstOrDefault();

            promotions.Add(new PgPromotionRow(from, completed, timeline));
        }

        return promotions;
    }

    /// <summary>A crash the postmaster survived (#12707). <c>RecoveredUtc</c> is null while no ready line has been seen.</summary>
    public sealed record PgCrashRow(DateTime CrashedUtc, DateTime? RecoveredUtc, string? Cause);

    /// <summary>
    /// The crashes the lifecycle lines hold that moved no <c>postmaster_start_time</c> (#12707), oldest first. A "was terminated by signal" line
    /// counts when a ready or "not properly shut down" line is the next of the lines that can follow it: a child the postmaster replaces on its
    /// own leaves neither, a shutdown request means the ready line is a restart's, and a later signal line takes the crash. A line inside a
    /// listed restart's gap is that restart's own, so it neither is a crash nor confirms one. Matched on English text, so a server whose <c>lc_messages</c> is not English lists none.
    /// </summary>
    public static List<PgCrashRow> SurvivedCrashes(
        IReadOnlyList<(DateTime OccurredAtUtc, string Message)> lines, IReadOnlyList<PgRestartRow> restarts)
    {
        ArgumentNullException.ThrowIfNull(lines);
        ArgumentNullException.ThrowIfNull(restarts);

        static bool IsSignal(string m) => m.Contains("was terminated by signal ", StringComparison.Ordinal);
        static bool IsNotShutDown(string m) => m.StartsWith("database system was not properly shut down", StringComparison.Ordinal);
        static bool IsReady(string m) => m.StartsWith("database system is ready to accept connections", StringComparison.Ordinal)
                                      || m.StartsWith("database system is ready to accept read-only connections", StringComparison.Ordinal);
        static bool IsShutdown(string m) => m.StartsWith("received ", StringComparison.Ordinal) && m.EndsWith(" shutdown request", StringComparison.Ordinal);

        bool InRestartGap(DateTime t) => restarts.Any(r => t >= r.PreviousSampleUtc && t <= r.TimeUtc);

        var ordered = lines.OrderBy(l => l.OccurredAtUtc).ToList();
        var crashes = new List<PgCrashRow>();
        for (var i = 0; i < ordered.Count; i++)
        {
            var (at, message) = ordered[i];
            if (!IsSignal(message) || InRestartGap(at))
            {
                continue;
            }

            var rest = ordered.Skip(i + 1);
            var next = rest.FirstOrDefault(l => IsSignal(l.Message) || IsShutdown(l.Message) || IsNotShutDown(l.Message) || IsReady(l.Message));
            if (next.Message is null || !(IsNotShutDown(next.Message) || IsReady(next.Message)) || InRestartGap(next.OccurredAtUtc))
            {
                continue;
            }

            var recovered = rest.TakeWhile(l => !IsSignal(l.Message) && !IsShutdown(l.Message))
                .Where(l => IsReady(l.Message))
                .Select(l => (DateTime?)l.OccurredAtUtc)
                .FirstOrDefault();
            crashes.Add(new PgCrashRow(at, recovered, RestartCause(new[] { message })));
        }

        return crashes;
    }

    /// <summary>
    /// What the lifecycle log lines in a restart's gap say about why it happened (#12098), or null when there are none. A process killed by a signal comes first
    /// (signal 9 is the Linux out-of-memory killer's), then crash recovery, then an asked-for stop. Matched on the English text the classifier keeps.
    /// </summary>
    public static string? RestartCause(IEnumerable<string> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);

        string? signal = null;
        var crashRecovery = false;
        string? shutdown = null;
        foreach (var message in messages)
        {
            var at = message.IndexOf("was terminated by signal ", StringComparison.Ordinal);
            if (at >= 0)
            {
                var rest = message.AsSpan(at + "was terminated by signal ".Length);
                var digits = 0;
                while (digits < rest.Length && char.IsAsciiDigit(rest[digits]))
                {
                    digits++;
                }

                signal ??= rest[..digits].ToString();
            }
            else if (message.StartsWith("database system was not properly shut down", StringComparison.Ordinal))
            {
                crashRecovery = true;
            }
            else if (message.StartsWith("received ", StringComparison.Ordinal) && message.EndsWith(" shutdown request", StringComparison.Ordinal))
            {
                shutdown ??= message["received ".Length..^" shutdown request".Length];
            }
        }

        if (signal is not null)
        {
            return signal == "9"
                ? "a server process was killed by signal 9, which is the Linux out-of-memory killer's signal"
                : "a server process was terminated by signal " + signal;
        }

        if (crashRecovery)
        {
            return "the server was not shut down cleanly and ran crash recovery";
        }

        return shutdown is null ? null : "a " + shutdown + " shutdown was requested";
    }

    public static async Task<PgWriteStatsRow?> GetPgWriteStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgWriteStatsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* SpecifyKind(Unspecified) at the BIND, same convention as every other PostgreSQL read here: Npgsql
           does not reject Kind=Utc, it infers timestamptz, and PostgreSQL then resolves the comparison
           against these NAIVE timestamp columns at the store session's TimeZone — so east of UTC the window
           slides off the data and the read returns nothing at all. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return new PgWriteStatsRow(
            WindowStartUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
            WindowEndUtc: DateTime.SpecifyKind(reader.GetDateTime(1), DateTimeKind.Utc),
            CheckpointsTimed: Long(reader, 2),
            CheckpointsRequested: Long(reader, 3),
            CheckpointsDone: Long(reader, 4),
            RestartpointsTimed: Long(reader, 5),
            RestartpointsRequested: Long(reader, 6),
            RestartpointsDone: Long(reader, 7),
            CheckpointWriteTimeMs: Double(reader, 8),
            CheckpointSyncTimeMs: Double(reader, 9),
            BuffersWrittenCheckpoint: Long(reader, 10),
            SlruWritten: Long(reader, 11),
            BuffersClean: Long(reader, 12),
            MaxwrittenClean: Long(reader, 13),
            BuffersAlloc: Long(reader, 14),
            BuffersBackend: Long(reader, 15),
            BuffersBackendFsync: Long(reader, 16),
            WalRecords: Long(reader, 17),
            WalFpi: Long(reader, 18),
            WalBytes: reader.IsDBNull(19) ? null : reader.GetDecimal(19),
            WalBuffersFull: Long(reader, 20),
            WalWrite: Long(reader, 21),
            WalSync: Long(reader, 22),
            WalWriteTimeMs: Double(reader, 23),
            WalSyncTimeMs: Double(reader, 24),
            ResetDuringWindow: !reader.IsDBNull(25) && reader.GetBoolean(25),
            PostmasterRestartedDuringWindow: !reader.IsDBNull(26) && reader.GetBoolean(26),
            PostmasterStartTimeUtc: reader.IsDBNull(27) ? null : DateTime.SpecifyKind(reader.GetDateTime(27), DateTimeKind.Utc));

        static long? Long(Npgsql.NpgsqlDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetInt64(ordinal);
        static double? Double(Npgsql.NpgsqlDataReader r, int ordinal) => r.IsDBNull(ordinal) ? null : r.GetDouble(ordinal);
    }

    /// <summary>One SLRU cache's counters over a window (#12136): the figures differenced per cache with a reset guard on its own <c>stats_reset</c>. Hit and read
    /// are NULL-safe sums over the intervals that held no reset, so <c>ReadPct</c> is null when the cache saw no block at all. <c>Samples</c> counts the stored rows inside the window (#12327),
    /// so the base row (#12302) is not in it, and <c>HasBase</c> says the series starts at a stored row before the window. <c>LeftOut</c> says an interval of the window was left out of the sums
    /// because no run was logged in the gap policy before its later row, so a movement in it is not in the figures. <c>FirstSampleUtc</c> is the time of the cache's first series row, its base row when it has one.</summary>
    public sealed record PgSlruRow(
        string Name, long BlksHit, long BlksRead, long BlksZeroed, long BlksWritten, long Flushes, long Truncates, int Samples, bool ResetDuringWindow, bool HasBase = false, bool LeftOut = false,
        DateTime? FirstSampleUtc = null)
    {
        /// <summary>Read share of hit plus read blocks, percent. Null when the window held no block access for this cache.</summary>
        public double? ReadPct => BlksHit + BlksRead > 0 ? BlksRead * 100.0 / (BlksHit + BlksRead) : null;

        /// <summary>True when any counter moved over the window.</summary>
        public bool Moved => BlksHit + BlksRead + BlksZeroed + BlksWritten + Flushes + Truncates > 0;
    }

    /// <summary>
    /// The SLRU caches over the window (#12136, <c>pg_slru_stats</c>): per cache, the counters differenced between consecutive samples, the
    /// first against the newest stored row at or before the window's start (#12302, <see cref="PgSlruStatsTable.DifferencedCtes"/>). An
    /// interval where the cache's <c>stats_reset</c> or the instance's <c>postmaster_start_time</c> moved or a counter went down contributes
    /// nothing, and the row says so. Parameters: <c>$1</c> server, <c>$2</c>/<c>$3</c> window, <c>$4</c> the gap policy in seconds.
    /// </summary>
    public const string PgSlruSql = $"""
WITH {PgSlruStatsTable.DifferencedCtes}
SELECT
    name,
    CAST(coalesce(SUM(raw_hit)      FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(coalesce(SUM(raw_read)     FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(coalesce(SUM(raw_zeroed)   FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(coalesce(SUM(raw_written)  FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(coalesce(SUM(raw_flushes)  FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(coalesce(SUM(raw_truncates) FILTER (WHERE observed AND NOT reset_here), 0) AS bigint),
    CAST(count(*) FILTER (WHERE NOT is_base) AS integer),
    coalesce(bool_or(reset_here), false),
    coalesce(bool_or(is_base), false),
    coalesce(bool_or(interval_sec IS NOT NULL AND NOT observed), false),
    min(sampled_at)
FROM counted
GROUP BY name
ORDER BY name
""";

    /// <summary>True when some cache has two rows in its series, the least that yields one interval (#12136, review): its rows in the window plus its base. One stored row is a row with zero deltas, which is
    /// no answer yet, not an "ok" read.</summary>
    public static bool HasDifferencedSample(IReadOnlyList<PgSlruRow> rows) => rows.Any(r => r.Samples + (r.HasBase ? 1 : 0) >= 2);

    /// <summary>Whether a successful <c>pg_slru_stats</c> run lies in the window's last gap policy span (#12302). A cache stored only when a counter moves has no row in a quiet window, so the run
    /// log is what says the collector looked. A quiet run proves the counters equal the last stored row up to that run, so the window's head and middle are proven by the next run and
    /// only the tail after the newest run is not: a window whose newest run is older than the gap policy was not observed to its end. Parameters: <c>$1</c> server, <c>$2</c>/<c>$3</c> window,
    /// <c>$4</c> the gap policy in seconds.</summary>
    public const string PgSlruCollectorRanSql = """
SELECT EXISTS (
    SELECT 1
    FROM collection_log
    WHERE server_id = $1
    AND   collector_name = 'pg_slru_stats'
    AND   status = 'SUCCESS'
    AND   collection_time > $2
    AND   collection_time <= $3
    AND   collection_time >= $3 - $4 * interval '1 second')
""";

    /// <summary>The <c>slru_status</c> word (#12302). <c>ok</c> when a counter moved. <c>no_change</c> when the collector ran near the window's end, the list is not empty, none moved, and the whole window was
    /// observed: no interval of any cache was left out and no cache had a reset, which is a look that found nothing, not a missing sample. Every listed cache has a stored row, and a successful run
    /// that stored nothing after it proves the counters equal to it (#12327), so a cache needs no base and no second row. A window with an interval left out or a reset keeps the answer samples give,
    /// <c>ok</c>, because the movement may sit in what the figures leave out. <c>no_sample_yet</c> otherwise.</summary>
    public static string SlruStatus(IReadOnlyList<PgSlruRow> rows, bool collectorRan)
    {
        ArgumentNullException.ThrowIfNull(rows);
        if (rows.Any(r => r.Moved)) return "ok";
        var wholeWindowObserved = !rows.Any(r => r.LeftOut || r.ResetDuringWindow);
        if (collectorRan && rows.Count > 0 && wholeWindowObserved) return "no_change";
        return HasDifferencedSample(rows) ? "ok" : "no_sample_yet";
    }

    /// <summary>The time from which a <c>no_change</c> window is observed (#12327): the latest first-row time among the caches with no base, because the part of the window before a cache's first
    /// stored row holds nothing for it. Null when every cache has a base, so the whole window is observed.</summary>
    public static DateTime? SlruObservedFrom(IReadOnlyList<PgSlruRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        return rows.Where(r => !r.HasBase).Select(r => r.FirstSampleUtc).Max();
    }

    public static async Task<bool> GetPgSlruCollectorRanAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgSlruCollectorRanSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);
        return await command.ExecuteScalarAsync(cancellationToken) is true;
    }

    public static async Task<List<PgSlruRow>> GetPgSlruAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        await using var command = postgres.CreateCommand(PgSlruSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(CollectorDeltaCalculator.DefaultMaxGapSeconds);

        var rows = new List<PgSlruRow>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(0)) continue;
            rows.Add(new PgSlruRow(
                reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5), reader.GetInt64(6),
                reader.GetInt32(7), reader.GetBoolean(8), reader.GetBoolean(9), reader.GetBoolean(10),
                reader.IsDBNull(11) ? null : DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc)));
        }

        return rows;
    }
}
