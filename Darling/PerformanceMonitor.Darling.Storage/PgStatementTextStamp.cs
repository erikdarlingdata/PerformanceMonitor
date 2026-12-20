/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The stamp of the stored statement text rows (#12181), a tenant of the hourly store-maintenance tick. V371 adds
/// <c>collect.pg_statement_text.statement_fingerprint</c> with no backfill and the hourly text fetch stamps only the rows it sees again, so a row
/// of a statement that left the target's view stays NULL for good. This step stamps those rows in batches: a keyset walk by <c>queryid</c> of
/// one server, one short transaction per batch of <see cref="BatchSize"/> rows, bounded by <see cref="TickBudget"/> per tick.
///
/// <para><b>It never waits on a row lock.</b> The text fetch upserts rows of the same table in its own order, so a stamp that waited could deadlock with
/// it. A batch picks its rows <c>FOR UPDATE NOWAIT</c>, and a batch that meets a locked row, or waits a second for a table lock, ends that server's walk for the tick, quietly.</para>
///
/// <para><b>The done key.</b> A walk that reaches the end writes <see cref="PgStatementText.StoredTextStampedStateKey"/> for the server, and a server
/// with the key is not walked again: asking whether any stored text is left costs a pass over every text row. The fingerprint rollup builder opens a
/// server's older hours on this key (see <see cref="PgStatementFingerprintHourlyBuilder"/>). No cursor is stored, so a walk that did not finish restarts
/// from the server's first key on the next tick. Only a server with a stored text row is walked, so a server with none gets no key.</para>
///
/// <para><b>A withheld statement carries no fingerprint.</b> The pick leaves out the placeholder text (<see cref="PgSensitiveStatementFilter.PlaceholderText"/>)
/// and a stored row the live filter (<see cref="PgSensitiveStatementFilter.SensitiveStatementPattern"/>) names. Such a row stays NULL and does not keep a walk from finishing.</para>
/// </summary>
public static class PgStatementTextStamp
{
    /// <summary>Rows stamped per batch transaction.</summary>
    public const int BatchSize = 2000;

    /// <summary>No new batch starts once a tick has run this long; the next tick walks again from the server's first key.</summary>
    public static readonly TimeSpan TickBudget = TimeSpan.FromSeconds(60);

    /// <summary>The server-side statement_timeout of each batch transaction.</summary>
    public const int BatchStatementTimeoutSeconds = 60;

    private const int CommandTimeoutSeconds = BatchStatementTimeoutSeconds + 30;

    /// <summary>
    /// The limits of each batch transaction (#12181): the statement timeout, and a lock timeout of one second so a table lock another session holds
    /// ends the walk for the tick like a locked row does (SQLSTATE 55P03, <see cref="PostgresErrorCodes.LockNotAvailable"/>).
    /// </summary>
    private static readonly string BatchLimitsSql = $"SET LOCAL statement_timeout = '{BatchStatementTimeoutSeconds}s'; SET LOCAL lock_timeout = '1s'";

    /// <summary>The enabled servers that have a stored text row and do not have the done key yet, in server_id order.</summary>
    public static readonly string ServersSql = FormattableString.Invariant($"""
SELECT sv.server_id
FROM collect.servers AS sv
WHERE sv.is_enabled
  AND EXISTS (SELECT 1 FROM collect.pg_statement_text AS t WHERE t.server_id = sv.server_id)
  AND NOT EXISTS (SELECT 1 FROM collect.collector_state AS d
                  WHERE d.server_id = sv.server_id AND d.collector_name = '{PgStatementText.CollectorName}' AND d.state_key = '{PgStatementText.StoredTextStampedStateKey}')
ORDER BY sv.server_id;
""");

    /// <summary>
    /// One batch in one statement: `$1` server_id, `$2` the cursor (the last queryid of the previous batch), `$3` the batch size. The pick locks its rows
    /// with NOWAIT (SQLSTATE 55P03 when a row is locked) and the update stamps exactly those rows. Returns the rows stamped and the last queryid.
    /// </summary>
    public static readonly string BatchSql = FormattableString.Invariant($"""
WITH pick AS (
    SELECT queryid
    FROM collect.pg_statement_text
    WHERE server_id = $1::integer AND queryid > $2::bigint AND statement_fingerprint IS NULL
      AND query_text <> {PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.PlaceholderText)}
      AND query_text !~* {PgSensitiveStatementFilter.SqlLiteral(PgSensitiveStatementFilter.SensitiveStatementPattern)}
    ORDER BY queryid
    LIMIT $3::bigint
    FOR UPDATE NOWAIT
), stamped AS (
    UPDATE collect.pg_statement_text AS t
    SET statement_fingerprint = {PgStatementFingerprint.Expression("t.query_text")}
    FROM pick
    WHERE t.server_id = $1::integer AND t.queryid = pick.queryid
    RETURNING t.queryid
)
SELECT count(*), max(queryid) FROM stamped;
""");

    /// <summary>Writes the done key like <see cref="PgStatementText.MarkerUpsertSql"/>: `$1` server id, `$2` the time text (<see cref="PgStatementText.MarkerFormat"/>), `$3` the same time as updated_at.</summary>
    public static readonly string DoneKeyUpsertSql = FormattableString.Invariant($"""
INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at)
VALUES ($1, '{PgStatementText.CollectorName}', '{PgStatementText.StoredTextStampedStateKey}', $2, $3)
ON CONFLICT (server_id, collector_name, state_key)
DO UPDATE SET state_value = EXCLUDED.state_value, updated_at = EXCLUDED.updated_at;
""");

    /// <summary>What one tick did: rows stamped, servers that got the done key, servers still without it, and servers whose walk failed (a locked row is not a failure).</summary>
    public readonly record struct TickResult(long Stamped, int Finished, int Left, int Failed);

    private enum Walk
    {
        Finished,
        BudgetSpent,
        Locked,
        Failed,
    }

    /// <summary>One tick with the real clock and <see cref="BatchSize"/>.</summary>
    public static Task<TickResult> RunTickAsync(NpgsqlDataSource dataSource, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, logger, () => clock.Elapsed, BatchSize, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, ILogger, CancellationToken)"/> with the elapsed time and the batch size supplied (test seams).</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, ILogger logger, Func<TimeSpan> elapsed, int batchSize, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.PgTextStamp, cancellationToken);
        var servers = new List<int>();
        await using (var list = new NpgsqlCommand(ServersSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        await using (var reader = await list.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add(reader.GetInt32(0));
            }
        }

        long stamped = 0;
        var finished = 0;
        var failed = 0;
        foreach (var serverId in servers)
        {
            var (walk, rows) = await WalkServerAsync(connection, serverId, batchSize, elapsed, logger, cancellationToken);
            stamped += rows;
            if (walk == Walk.Finished)
            {
                finished++;
            }
            else if (walk == Walk.Failed)
            {
                failed++;

                /* A lost connection fails every walk after it, so the tick ends and the servers not walked count as left (one warning, not one per server). */
                if (connection.State != ConnectionState.Open)
                {
                    break;
                }
            }
        }

        var left = servers.Count - finished;
        if (stamped > 0 || left > 0)
        {
            logger.LogInformation("PostgreSQL stored statement text stamp: stamped {Stamped} row(s), finished {Finished} server(s), {Left} server(s) left, failed {Failed}", stamped, finished, left, failed);
        }

        return new TickResult(stamped, finished, left, failed);
    }

    /// <summary>
    /// Walks one server from its first key. Finished means the pick came back short and the done key is written. Locked and Failed leave the server without
    /// the key for the next tick, and BudgetSpent means no batch was started once the budget ran out. The rows are those of the batches that committed.
    /// </summary>
    private static async Task<(Walk Walk, long Stamped)> WalkServerAsync(
        NpgsqlConnection connection, int serverId, int batchSize, Func<TimeSpan> elapsed, ILogger logger, CancellationToken cancellationToken)
    {
        long stamped = 0;
        var cursor = long.MinValue;
        try
        {
            while (true)
            {
                if (elapsed() >= TickBudget)
                {
                    return (Walk.BudgetSpent, stamped);
                }

                var (rows, last) = await StampBatchAsync(connection, serverId, cursor, batchSize, cancellationToken);
                stamped += rows;
                if (rows < batchSize)
                {
                    break;
                }

                cursor = last;
            }

            await WriteDoneKeyAsync(connection, serverId, cancellationToken);
            return (Walk.Finished, stamped);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
        {
            logger.LogDebug("PostgreSQL stored statement text stamp: server {ServerId} has a row or table lock another session holds, so its walk ends for this tick and the next tick retries", serverId);
            return (Walk.Locked, stamped);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "PostgreSQL stored statement text stamp: server {ServerId} failed and is retried next tick: {Message}", serverId, ex.Message);
            return (Walk.Failed, stamped);
        }
    }

    private static async Task<(long Rows, long Last)> StampBatchAsync(
        NpgsqlConnection connection, int serverId, long afterQueryId, int batchSize, CancellationToken cancellationToken)
    {
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var timeout = new NpgsqlCommand(BatchLimitsSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        long rows;
        long last;
        await using (var stamp = new NpgsqlCommand(BatchSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = afterQueryId });
            stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (long)batchSize });
            await using var reader = await stamp.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            rows = reader.GetInt64(0);
            last = reader.IsDBNull(1) ? afterQueryId : reader.GetInt64(1);
        }

        await transaction.CommitAsync(cancellationToken);
        return (rows, last);
    }

    private static async Task WriteDoneKeyAsync(NpgsqlConnection connection, int serverId, CancellationToken cancellationToken)
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using var key = new NpgsqlCommand(DoneKeyUpsertSql, connection) { CommandTimeout = CommandTimeoutSeconds };
        key.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        key.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = now.ToString(PgStatementText.MarkerFormat, CultureInfo.InvariantCulture) });
        key.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
        await key.ExecuteNonQueryAsync(cancellationToken);
    }
}
