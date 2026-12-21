/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V322 (#9863): drops <c>collect.idx_query_stats_host_hourly_hash</c>, the <c>(server_id, query_hash, bucket)</c>
/// index of the hourly host rollup. V287 still creates it, so a fresh store makes the empty index and removes it
/// in the same ladder.
/// <para>Its only reader, the query-tag filter, is served by <c>ux_query_stats_host_hourly</c>. The index costs
/// the hourly build random-leaf writes.</para>
/// <para>A plain <c>DROP INDEX</c> takes <c>ACCESS EXCLUSIVE</c> on the rollup for an instant and cannot be
/// <c>CONCURRENTLY</c> inside the migration's transaction.</para>
/// <para>The service re-asserts the drop on each start (<see cref="ReassertAsync"/>), because a store stamped V322
/// that holds the index again would keep it, and the viewer reads the index's absence as the V322 mark. It reads
/// the catalog first and takes no lock while the index is absent.</para>
/// </summary>
public static class HostHourlyHashIndexDrop
{
    /// <summary>
    /// The store schema version that drops the index. The one place the number is written: the migration, the schema version constant and the
    /// viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 322;

    /// <summary>The name of the dropped index.</summary>
    public const string IndexName = "idx_query_stats_host_hourly_hash";

    /// <summary>The DDL of the rung.</summary>
    public const string DropSql = "DROP INDEX IF EXISTS collect." + IndexName + ";";

    /// <summary>
    /// Whether the index is there. <c>to_regclass</c> resolves the name without locking the table or the index and answers NULL for a
    /// name that does not resolve, a missing <c>collect</c> schema included, so the check costs a catalog read on a store that lacks it.
    /// </summary>
    public const string IndexPresentSql = "SELECT to_regclass('collect." + IndexName + "') IS NOT NULL";

    /// <summary>
    /// The <c>lock_timeout</c> of the re-assert's drop. Its <c>ACCESS EXCLUSIVE</c> queued behind the hourly build would
    /// block every later reader of the rollup, so it gives up at this bound, logs, and the next start retries.
    /// </summary>
    public const int ReassertLockTimeoutSeconds = 5;

    /// <summary>The <c>CommandTimeout</c> of the catalog read and of the drop. The drop's own wait is bounded by <see cref="ReassertLockTimeoutSeconds"/>.</summary>
    private const int ReassertCommandTimeoutSeconds = 30;

    /// <summary>
    /// Drops the index when present, in its own transaction under <see cref="ReassertLockTimeoutSeconds"/>. Returns true
    /// when it dropped it. A failure (lock timeout, owner-only privilege, read-only session) logs a warning with the
    /// statement to run by hand, never fails the start, and rolls back.
    /// </summary>
    public static async Task<bool> ReassertAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using (var probe = new NpgsqlCommand(IndexPresentSql, connection) { CommandTimeout = ReassertCommandTimeoutSeconds })
            {
                if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
                {
                    return false;
                }
            }

            using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            using (var limit = new NpgsqlCommand("SET LOCAL lock_timeout = '" + ReassertLockTimeoutSeconds + "s'", connection, transaction) { CommandTimeout = ReassertCommandTimeoutSeconds })
            {
                await limit.ExecuteNonQueryAsync(cancellationToken);
            }

            using (var drop = new NpgsqlCommand(DropSql, connection, transaction) { CommandTimeout = ReassertCommandTimeoutSeconds })
            {
                await drop.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            logger?.LogInformation(
                "Dropped collect.{Index}, which this store (V{Version} or later) had again. The service drops it on each start.",
                IndexName, Version);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not drop collect.{Index} ({Message}). The viewer reads a store that holds it as one version behind until it is gone, " +
                "and the next start tries again. To drop it now, run as the owner of the table: {Drop}",
                IndexName, ex.Message, DropSql);
            return false;
        }
    }
}
