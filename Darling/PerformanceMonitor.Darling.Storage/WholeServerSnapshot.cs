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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #14066: the snapshots that are stored database by database and read as the server's newest stamp. A run that
/// ends early takes back what it stored, so the part is not read as the whole server. Not here: collectors that run every few minutes,
/// and <c>file_io_stats</c>, whose delta baselines are ahead of rows that are removed.
/// </summary>
public static class WholeServerSnapshot
{
    private static readonly HashSet<string> s_collectors = new(StringComparer.Ordinal)
    {
        IndexObjectStatsCollector.Instance.Name,
        DatabaseScopedConfigCollector.Instance.Name,
        PgExtensionAvailabilityCollector.Instance.Name,
        PgIndexGapsCollector.Instance.Name,
        PgSequenceCapacityCollector.Instance.Name,
        PgWraparoundTablesCollector.Instance.Name,
        QueryStoreHealthCollector.Instance.Name,
        DatabaseSizeStatsCollector.Instance.Name,
        PvsStatsCollector.Instance.Name,
    };

    /// <summary>The whole removal's limit, connection and lock wait included. It runs inside the service's 15 second stop drain.</summary>
    public const int RemoveSeconds = 5;

    /// <summary>
    /// The chain tick's claim, held to the commit. It is taken after the raw delete, so a run that stored nothing does not wait for a tick:
    /// a tick that still sees the raw rows has committed its step once the claim is held.
    /// </summary>
    internal const string ChainLockSql = "SELECT pg_advisory_xact_lock(hashtextextended('object_usage_chain_tick', 0))";

    /// <summary>
    /// Takes the chain's step for one stamp back: the exact reverse of <see cref="ObjectUsageChainBuilder"/>'s step, which needs the stamp's
    /// raw rows for its next comparison. A run the step closed ends at the pair's snapshot before it, looked up once per database and not
    /// once per run. $1 server_id, $2 the stamp.
    /// </summary>
    internal static readonly string[] ChainUndoSql =
    [
        """
        DELETE FROM collect.object_usage_runs AS r
        USING collect.object_usage_snapshots AS s
        WHERE s.server_id = $1
        AND   s.collection_time = $2
        AND   r.server_id = $1
        AND   r.database_name = s.database_name
        AND   r.first_time = $2
        """,
        """
        WITH prior AS MATERIALIZED
        (
            SELECT
                s.database_name,
                (
                    SELECT max(p.collection_time)
                    FROM collect.object_usage_snapshots AS p
                    WHERE p.server_id = $1
                    AND   p.database_name = s.database_name
                    AND   p.collection_time < $2
                ) AS prior_time
            FROM collect.object_usage_snapshots AS s
            WHERE s.server_id = $1
            AND   s.collection_time = $2
        )
        UPDATE collect.object_usage_runs AS r
        SET last_time = NULL
        FROM prior AS b
        WHERE r.server_id = $1
        AND   r.database_name = b.database_name
        AND   r.last_time = b.prior_time
        """,
        "DELETE FROM collect.object_usage_deltas WHERE server_id = $1 AND collection_time = $2",
        "DELETE FROM collect.object_usage_snapshots WHERE server_id = $1 AND collection_time = $2",
    ];

    /// <summary>Whether the newest stamp of this collector is read as the whole server.</summary>
    public static bool IsStoredBy(string collectorName) => s_collectors.Contains(collectorName);

    /// <summary>One run's rows. The time column is bound, so only its chunk is read. $1 server_id, $2 the stamp.</summary>
    internal static string DeleteSql(ICollectorSchemaInfo definition) =>
        $"DELETE FROM {definition.TargetTable} WHERE server_id = $1 AND {definition.PrefixTimeColumnName} = $2";

    /// <summary>
    /// Deletes the rows one run stored, in one transaction on a connection of its own. It takes no token, because the run's own is
    /// already cancelled at a stop, and gives up after <see cref="RemoveSeconds"/>.
    /// </summary>
    public static async Task<int> RemoveAsync(
        NpgsqlDataSource postgres, ICollectorSchemaInfo definition, int serverId, DateTime collectionTime)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        ArgumentNullException.ThrowIfNull(definition);

        var stamp = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified);
        using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(RemoveSeconds));
        await using var connection = await postgres.OpenConnectionAsync(StoreSessionNames.ForCollector(definition.Name), limit.Token);
        await using var transaction = await connection.BeginTransactionAsync(limit.Token);

        var removed = await ExecuteAsync(DeleteSql(definition));
        if (removed > 0 && string.Equals(definition.Name, ObjectUsageChain.SourceCollector, StringComparison.Ordinal))
        {
            await using (var claim = new NpgsqlCommand(ChainLockSql, connection, transaction) { CommandTimeout = RemoveSeconds })
            {
                await claim.ExecuteNonQueryAsync(limit.Token);
            }

            foreach (var statement in ChainUndoSql)
            {
                await ExecuteAsync(statement);
            }
        }

        await transaction.CommitAsync(limit.Token);
        return removed;

        async Task<int> ExecuteAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = RemoveSeconds };
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = stamp });
            return await command.ExecuteNonQueryAsync(limit.Token);
        }
    }
}
