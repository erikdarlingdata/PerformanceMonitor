/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads the stored standby state (<c>pg_standby_stats</c>, #12099): the newest sample, the worst the standby reached across the window, how many samples showed
/// a receiver that was not streaming or a paused replay, and the recovery-conflict cancels that happened inside the window.
///
/// <para><b>Cancels are differenced here, not stored.</b> The stored counters are cumulative sums over every database. Each pair of neighbouring samples is
/// differenced and a negative step (a stats reset, or a dropped database lowering the sum) is dropped, the same clamp the other cumulative reads use, so a
/// reset never reads as a huge negative or a huge positive. A NULL on either side leaves that step NULL. The first sample in the window has no neighbour inside
/// it, so the cancels between the window's start and its first sample are not counted.</para>
/// </summary>
public static class DarlingPgStandbyStatsReader
{
    /// <param name="ApplyDelaySeconds">The newest sample's <c>recovery_min_apply_delay</c> in seconds. NULL when not stored (PostgreSQL 10 and 11, or a row from before it was collected).</param>
    /// <param name="Recent">The newest <see cref="RecentSamples"/> samples in the window, newest first, for a verdict that must hold across consecutive samples.</param>
    /// <param name="Samples">Samples stored in the window.</param>
    /// <param name="SamplesNotStreaming">Samples whose receiver status was anything but <c>streaming</c>, a missing receiver included.</param>
    /// <param name="SamplesPaused">Samples whose replay pause state was <c>paused</c> or <c>pause requested</c>.</param>
    /// <param name="CancelsXxx">Cancels in the window by kind. NULL when no step could be measured, and always NULL for the logical slot kind below PostgreSQL 16.</param>
    public sealed record PgStandbyRow(
        DateTime CapturedAt,
        string? ReceiverStatus,
        string? SenderHost,
        string? SlotName,
        string? WrittenLsn,
        string? FlushedLsn,
        string? ReplayLsn,
        DateTime? LastMsgReceiptTime,
        DateTime? LatestEndTime,
        DateTime? LastReplayTime,
        string? ReplayPauseState,
        long? ReplayLagBytes,
        double? ReplayLagSeconds,
        long? WorstReplayLagBytes,
        double? WorstReplayLagSeconds,
        long Samples,
        long SamplesNotStreaming,
        long SamplesPaused,
        long? CancelsTablespace,
        long? CancelsLock,
        long? CancelsSnapshot,
        long? CancelsBufferpin,
        long? CancelsDeadlock,
        long? CancelsLogicalSlot,
        double? ApplyDelaySeconds,
        IReadOnlyList<PgStandbySample> Recent);

    /// <summary>One stored sample, the fields a stalled verdict reads (#12099).</summary>
    public sealed record PgStandbySample(
        string? ReceiverStatus, string? ReplayPauseState, long? ReplayLagBytes, double? ReplayLagSeconds, double? ApplyDelaySeconds);

    /// <summary>How many of the newest samples <see cref="PgStandbyRow.Recent"/> holds. The stalled verdict needs its condition on every one of them, the
    /// same consecutive-sample count the alert persistence gate uses, so one sample that catches a few bytes of in-flight WAL on an idle primary does not fire it.</summary>
    public const int RecentSamples = PerformanceMonitor.Analysis.PostgresOutagePredictorThresholds.StandbyPersistSamples;

    /* $1 server_id, $2 window start, $3 window end, the same bounds as below. The newest samples, newest first. */
    public const string PgStandbyRecentSql = """
        SELECT receiver_status, replay_pause_state, replay_lag_bytes, replay_lag_seconds, apply_delay_seconds
        FROM pg_standby_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        ORDER BY collection_time DESC
        LIMIT 3
        """;

    /* $1 server_id, $2 window start (exclusive), $3 window end (inclusive). One row, or none when the window holds no sample. The step CASE keeps a
       non-negative difference only: a reset or a dropped database makes the sum fall, and that step is ignored. IS DISTINCT FROM keeps a NULL receiver
       status or pause state from dropping out of the counts. */
    public const string PgStandbyStatsSql = """
        WITH bounded AS (
            SELECT *
            FROM pg_standby_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        stepped AS (
            SELECT confl_tablespace - lag(confl_tablespace) OVER w AS d_tablespace,
                   confl_lock       - lag(confl_lock)       OVER w AS d_lock,
                   confl_snapshot   - lag(confl_snapshot)   OVER w AS d_snapshot,
                   confl_bufferpin  - lag(confl_bufferpin)  OVER w AS d_bufferpin,
                   confl_deadlock   - lag(confl_deadlock)   OVER w AS d_deadlock,
                   confl_logicalslot - lag(confl_logicalslot) OVER w AS d_logicalslot
            FROM bounded
            WINDOW w AS (ORDER BY collection_time)
        ),
        cancels AS (
            SELECT sum(CASE WHEN d_tablespace >= 0 THEN d_tablespace END)::bigint   AS c_tablespace,
                   sum(CASE WHEN d_lock >= 0 THEN d_lock END)::bigint               AS c_lock,
                   sum(CASE WHEN d_snapshot >= 0 THEN d_snapshot END)::bigint       AS c_snapshot,
                   sum(CASE WHEN d_bufferpin >= 0 THEN d_bufferpin END)::bigint     AS c_bufferpin,
                   sum(CASE WHEN d_deadlock >= 0 THEN d_deadlock END)::bigint       AS c_deadlock,
                   sum(CASE WHEN d_logicalslot >= 0 THEN d_logicalslot END)::bigint AS c_logicalslot
            FROM stepped
        ),
        agg AS (
            SELECT count(*)                                                            AS samples,
                   max(replay_lag_bytes)                                               AS worst_bytes,
                   max(replay_lag_seconds)                                             AS worst_seconds,
                   count(*) FILTER (WHERE receiver_status IS DISTINCT FROM 'streaming') AS not_streaming,
                   count(*) FILTER (WHERE replay_pause_state IN ('paused', 'pause requested')) AS paused
            FROM bounded
        ),
        latest AS (
            SELECT *
            FROM bounded
            ORDER BY collection_time DESC
            LIMIT 1
        )
        SELECT l.collection_time, l.receiver_status, l.sender_host, l.slot_name, l.written_lsn, l.flushed_lsn, l.replay_lsn,
               l.last_msg_receipt_time, l.latest_end_time, l.last_replay_time, l.replay_pause_state,
               l.replay_lag_bytes, l.replay_lag_seconds, a.worst_bytes, a.worst_seconds,
               a.samples, a.not_streaming, a.paused,
               c.c_tablespace, c.c_lock, c.c_snapshot, c.c_bufferpin, c.c_deadlock, c.c_logicalslot,
               l.apply_delay_seconds
        FROM latest AS l
        CROSS JOIN agg AS a
        CROSS JOIN cancels AS c
        """;

    public static async Task<PgStandbyRow?> GetPgStandbyStatsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        PgStandbyRow? row;
        await using (var command = postgres.CreateCommand(PgStandbyStatsSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            /* SpecifyKind(Unspecified) at the BIND, the convention of every PostgreSQL read here: the store columns are naive timestamps. */
            command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (!await reader.ReadAsync(cancellationToken))
            {
                return null;
            }

            string? Text(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? Long(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            double? Dbl(int i) => reader.IsDBNull(i) ? null : reader.GetDouble(i);
            DateTime? Time(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);

            row = new PgStandbyRow(
                CapturedAt: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                ReceiverStatus: Text(1), SenderHost: Text(2), SlotName: Text(3), WrittenLsn: Text(4), FlushedLsn: Text(5), ReplayLsn: Text(6),
                LastMsgReceiptTime: Time(7), LatestEndTime: Time(8), LastReplayTime: Time(9), ReplayPauseState: Text(10),
                ReplayLagBytes: Long(11), ReplayLagSeconds: Dbl(12), WorstReplayLagBytes: Long(13), WorstReplayLagSeconds: Dbl(14),
                Samples: reader.GetInt64(15), SamplesNotStreaming: reader.GetInt64(16), SamplesPaused: reader.GetInt64(17),
                CancelsTablespace: Long(18), CancelsLock: Long(19), CancelsSnapshot: Long(20), CancelsBufferpin: Long(21),
                CancelsDeadlock: Long(22), CancelsLogicalSlot: Long(23), ApplyDelaySeconds: Dbl(24), Recent: Array.Empty<PgStandbySample>());
        }

        var recent = new List<PgStandbySample>(RecentSamples);
        await using (var command = postgres.CreateCommand(PgStandbyRecentSql))
        {
            command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                recent.Add(new PgStandbySample(
                    reader.IsDBNull(0) ? null : reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetInt64(2),
                    reader.IsDBNull(3) ? null : reader.GetDouble(3),
                    reader.IsDBNull(4) ? null : reader.GetDouble(4)));
            }
        }

        return row with { Recent = recent };
    }
}
