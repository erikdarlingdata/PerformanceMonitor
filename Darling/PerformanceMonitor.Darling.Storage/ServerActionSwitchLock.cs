/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Lock between an agent's server action and whoever changes that server's switch for it (#5632). It is an advisory lock on
/// (server, action) because <c>config.config_server_actions</c> is SELECT-only except to the owner and PostgreSQL will not row-lock
/// for a role that cannot update.
/// <para>An agent write takes it SHARED in its own transaction before re-reading the switch, held to the end of the write. A switch
/// writer takes it EXCLUSIVE (<see cref="AcquireExclusiveAsync"/>) in the transaction changing the row, so turning a switch off
/// waits for writes in flight, and later writes see the committed switch. Agent writes share the lock.</para>
/// </summary>
public static class ServerActionSwitchLock
{
    private const string KeyExpression = "hashtextextended('server_action:' || $1::text || ':' || $2, 5632)";

    /// <summary>What an agent write runs: <c>pg_advisory_xact_lock_shared</c> on the key for (server, action).</summary>
    public const string SharedSql = "SELECT pg_advisory_xact_lock_shared(" + KeyExpression + ")";

    /// <summary>What a switch writer runs before it changes a switch row: <c>pg_advisory_xact_lock</c> on the same key.</summary>
    public const string ExclusiveSql = "SELECT pg_advisory_xact_lock(" + KeyExpression + ")";

    /// <summary>Takes the shared lock for <paramref name="serverAction"/> on <paramref name="serverId"/>, held until <paramref name="transaction"/> ends.</summary>
    public static Task AcquireSharedAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, string serverAction,
        int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        RunAsync(SharedSql, connection, transaction, serverId, serverAction, commandTimeoutSeconds, cancellationToken);

    /// <summary>Takes the exclusive lock, which waits for every agent write in flight on that (server, action) and holds new ones back until
    /// <paramref name="transaction"/> ends. A switch writer calls it in the same transaction as its write of the switch row.</summary>
    public static Task AcquireExclusiveAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId, string serverAction,
        int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        RunAsync(ExclusiveSql, connection, transaction, serverId, serverAction, commandTimeoutSeconds, cancellationToken);

    private static async Task RunAsync(string sql, NpgsqlConnection connection, NpgsqlTransaction transaction, int serverId,
        string serverAction, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = commandTimeoutSeconds };
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId, NpgsqlDbType = NpgsqlDbType.Integer });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = serverAction, NpgsqlDbType = NpgsqlDbType.Text });
        await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
