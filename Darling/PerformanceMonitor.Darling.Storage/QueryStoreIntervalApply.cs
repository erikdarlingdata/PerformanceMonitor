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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>The apply steps <see cref="QueryStoreIntervalLatest"/> and <see cref="QueryStoreIntervalWide"/> share, each run with the
/// caller's own statement for its table.</summary>
internal static class QueryStoreIntervalApply
{
    /// <summary>Restarts a server's coverage above <paramref name="lacking"/>, the newest raw batch the table lacks.</summary>
    internal static async Task ResetCoverageAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string resetCoverageSql,
        int serverId,
        DateTime now,
        DateTime lacking,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var reset = new NpgsqlCommand(resetCoverageSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
        reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = lacking });
        await reset.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Stamps a batch as applied through <paramref name="collectionTime"/>.</summary>
    internal static async Task StampAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string stampSql,
        int serverId,
        DateTime collectionTime,
        DateTime now,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        await using var stamp = new NpgsqlCommand(stampSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = collectionTime });
        stamp.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = now });
        await stamp.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>Replays up to <paramref name="maxReplays"/> of a server's pending batches through <paramref name="replay"/>, and deletes each once it applied.</summary>
    internal static async Task ReplayPendingAsync(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string pendingForServerSql,
        string deletePendingSql,
        int maxReplays,
        int serverId,
        Func<DateTime, string, Task> replay,
        int commandTimeoutSeconds,
        CancellationToken cancellationToken)
    {
        var pending = new List<(DateTime CollectionTime, string DatabaseName)>();
        await using (var read = new NpgsqlCommand(pendingForServerSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds })
        {
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            read.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = maxReplays });
            await using var reader = await read.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                pending.Add((reader.GetDateTime(0), reader.GetString(1)));
            }
        }

        foreach (var (pendingTime, databaseName) in pending)
        {
            await replay(pendingTime, databaseName);

            await using var delete = new NpgsqlCommand(deletePendingSql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = pendingTime });
            delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = databaseName });
            await delete.ExecuteNonQueryAsync(cancellationToken);
        }
    }
}
