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
/// #12101: reads the stored logical replication subscriber state (<c>pg_subscription_stats</c>): the newest row of each subscription in the
/// window's newest capture, with the apply and sync errors that accrued across the window. The counters are cumulative since
/// <c>stats_reset</c>, so each interval is the difference from the capture before it, and a counter that went backwards or a changed
/// <c>stats_reset</c> counts the whole new value. A run that finds no subscription stores no row, so the collector's latest SUCCESS in
/// <c>collection_log</c> with <c>rows_collected = 0</c> after the newest capture ends every subscription before it.
/// </summary>
public static class DarlingPgSubscriptionReader
{
    public const string StateStreaming = "streaming";
    public const string StateNoWorker = "no_worker";
    public const string StateDisabled = "disabled";

    /// <summary>The state word for one subscription: disabled by its owner, enabled with no apply worker running, or streaming. A NULL enabled flag counts as enabled.</summary>
    public static string StateOf(bool? enabled, long? applyPid) =>
        enabled == false ? StateDisabled : applyPid is null ? StateNoWorker : StateStreaming;

    /// <param name="ApplyErrorsInWindow">NULL below PostgreSQL 15, which has no error counters.</param>
    /// <param name="SyncSeqErrorsInWindow">The sequence synchronization worker's errors (#12284). NULL below PostgreSQL 19, which has no such worker, so a blank is never read as zero errors.</param>
    /// <param name="ErrorsInNewestCaptures">Apply and sync errors counted in the newest 3 captures of this subscription. NULL without error counters.</param>
    /// <param name="LastErrorAt">The newest capture whose apply or sync error counter had risen. NULL when none did in the window.</param>
    /// <param name="PreviousErrorAt">The one before it. A worker adds one error for each failed attempt, and an attempt repeats the whole table copy or transaction.</param>
    /// <param name="Samples">Captures of this subscription in the window.</param>
    public sealed record PgSubscriptionRow(
        string? DatabaseName, string? SubscriptionName, bool? Enabled, long? ApplyPid, int? SyncWorkerCount,
        string? ReceivedLsn, string? LatestEndLsn, DateTime? LastMsgReceiptTime, DateTime? LatestEndTime, double? LagSeconds,
        long? ApplyErrorsInWindow, long? SyncErrorsInWindow, DateTime? StatsReset, DateTime CapturedAt, long Samples, long? SyncSeqErrorsInWindow = null, long? ErrorsInNewestCaptures = null,
        DateTime? LastErrorAt = null, DateTime? PreviousErrorAt = null)
    {
        public string State => StateOf(Enabled, ApplyPid);
    }

    /* $1 server_id, $2 window start, $3 window end, $4 subscription name or NULL for all. The windowed sums run over every row of the subscription, then the newest row
       of the newest capture is kept. A reset is a counter below the previous one or a different stats_reset.

       The newest capture is the server's, not the named subscription's, so a subscription dropped while others stay is not current under a name filter either.
       #12101: a run that finds no subscription writes no row, so a dropped last subscription stays the newest stored capture. collection_log records that run as a
       SUCCESS with rows_collected = 0 (the same source pg_lock_stats and pg_session_states count their quiet runs from), logged AFTER the data's own capture time,
       so a zero-row run later than the newest stored capture means nothing is subscribed now. A run that stored rows is logged after them and changes nothing. */
    public const string SubscriptionSql = """
        WITH newest AS (
            SELECT max(collection_time) AS at
            FROM pg_subscription_stats
            WHERE server_id = $1
            AND   collection_time > $2
            AND   collection_time <= $3
        ),
        last_run AS (
            SELECT l.collection_time, l.rows_collected
            FROM collection_log AS l
            WHERE l.server_id = $1
            AND   l.collector_name = 'pg_subscription_stats'
            AND   l.status = 'SUCCESS'
            AND   l.collection_time > $2
            AND   l.collection_time <= $3
            ORDER BY l.collection_time DESC
            LIMIT 1
        ),
        current_capture AS (
            SELECT n.at
            FROM newest AS n
            WHERE NOT EXISTS (SELECT 1 FROM last_run AS r WHERE r.rows_collected = 0 AND r.collection_time > n.at)
        )
        SELECT database_name, subscription_name, enabled, apply_pid, sync_worker_count, received_lsn, latest_end_lsn,
               last_msg_receipt_time, latest_end_time, lag_seconds, apply_errors, sync_errors, stats_reset, collection_time, samples, sync_seq_errors, newest_errors,
               last_error_at, previous_error_at
        FROM (
            SELECT database_name, subscription_name, enabled, apply_pid, sync_worker_count, received_lsn, latest_end_lsn,
                   last_msg_receipt_time, latest_end_time, lag_seconds, stats_reset, collection_time,
                   sum(apply_delta) OVER per_sub AS apply_errors,
                   sum(sync_delta) OVER per_sub AS sync_errors,
                   sum(sync_seq_delta) OVER per_sub AS sync_seq_errors,
                   sum(apply_delta + sync_delta) OVER (PARTITION BY database_name, subscription_name
                                                       ORDER BY collection_time ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS newest_errors,
                   max(collection_time) FILTER (WHERE apply_delta + sync_delta > 0) OVER per_sub AS last_error_at,
                   max(earlier_error_at) FILTER (WHERE apply_delta + sync_delta > 0) OVER per_sub AS previous_error_at,
                   count(*) OVER per_sub AS samples,
                   row_number() OVER (PARTITION BY database_name, subscription_name ORDER BY collection_time DESC) AS rn
            FROM (
                SELECT *, max(collection_time) FILTER (WHERE apply_delta + sync_delta > 0)
                              OVER (PARTITION BY database_name, subscription_name ORDER BY collection_time
                                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS earlier_error_at
                FROM (
                SELECT *,
                       CASE WHEN apply_error_count IS NULL THEN NULL
                            WHEN lag(apply_error_count) OVER seq IS NULL THEN 0
                            WHEN apply_error_count < lag(apply_error_count) OVER seq
                              OR stats_reset IS DISTINCT FROM lag(stats_reset) OVER seq THEN apply_error_count
                            ELSE apply_error_count - lag(apply_error_count) OVER seq END AS apply_delta,
                       CASE WHEN sync_error_count IS NULL THEN NULL
                            WHEN lag(sync_error_count) OVER seq IS NULL THEN 0
                            WHEN sync_error_count < lag(sync_error_count) OVER seq
                              OR stats_reset IS DISTINCT FROM lag(stats_reset) OVER seq THEN sync_error_count
                            ELSE sync_error_count - lag(sync_error_count) OVER seq END AS sync_delta,
                       CASE WHEN sync_seq_error_count IS NULL THEN NULL
                            WHEN lag(sync_seq_error_count) OVER seq IS NULL THEN 0
                            WHEN sync_seq_error_count < lag(sync_seq_error_count) OVER seq
                              OR stats_reset IS DISTINCT FROM lag(stats_reset) OVER seq THEN sync_seq_error_count
                            ELSE sync_seq_error_count - lag(sync_seq_error_count) OVER seq END AS sync_seq_delta
                FROM pg_subscription_stats
                WHERE server_id = $1
                AND   collection_time > $2
                AND   collection_time <= $3
                AND   ($4::text IS NULL OR subscription_name = $4)
                WINDOW seq AS (PARTITION BY database_name, subscription_name ORDER BY collection_time)
                ) AS deltas
            ) AS d
            WINDOW per_sub AS (PARTITION BY database_name, subscription_name
                               ORDER BY collection_time ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
        ) AS ranked
        WHERE rn = 1
        AND   collection_time = (SELECT at FROM current_capture)
        ORDER BY database_name, subscription_name
        """;

    public static async Task<List<PgSubscriptionRow>> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string? subscriptionName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(postgres);

        var rows = new List<PgSubscriptionRow>();
        await using var command = postgres.CreateCommand(SubscriptionSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        /* Unspecified at the bind, as every read of a naive timestamp column here does: a Utc kind infers timestamptz and slides the window east of UTC. */
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)subscriptionName ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            string? S(int i) => reader.IsDBNull(i) ? null : reader.GetString(i);
            long? L(int i) => reader.IsDBNull(i) ? null : reader.GetInt64(i);
            DateTime? T(int i) => reader.IsDBNull(i) ? null : DateTime.SpecifyKind(reader.GetDateTime(i), DateTimeKind.Utc);
            rows.Add(new PgSubscriptionRow(
                S(0), S(1), reader.IsDBNull(2) ? null : reader.GetBoolean(2), L(3), reader.IsDBNull(4) ? null : reader.GetInt32(4),
                S(5), S(6), T(7), T(8), reader.IsDBNull(9) ? null : reader.GetDouble(9),
                L(10), L(11), T(12), DateTime.SpecifyKind(reader.GetDateTime(13), DateTimeKind.Utc), reader.GetInt64(14), L(15), L(16), T(17), T(18)));
        }

        return rows;
    }
}
