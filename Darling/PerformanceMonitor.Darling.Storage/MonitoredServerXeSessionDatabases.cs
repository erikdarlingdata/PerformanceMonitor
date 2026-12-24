/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The one write of a server's "Databases that get Extended Events sessions" list (#7639, V247), beside <see cref="MonitoredServerExclusions"/>.
/// Empty means every database. Same bounds as the excluded databases.
/// </summary>
public static class MonitoredServerXeSessionDatabases
{
    /// <summary>Rewrites just <c>xe_session_databases</c> and stamps <c>modified_at</c>. $1 server_id, $2 text[].</summary>
    public const string SetSql =
        "UPDATE config.config_monitored_servers SET xe_session_databases = $2, modified_at = (now() AT TIME ZONE 'UTC') WHERE server_id = $1";

    /// <summary><see cref="SetSql"/> for an editor that read the list first (#12970): $3 is the list it read. Writes no row when the
    /// stored list is another one.</summary>
    public const string SetIfUnchangedSql = SetSql + " AND xe_session_databases = $3";

    /// <summary>The refusal text for a list that breaks the bounds, or null when it is acceptable.</summary>
    public static string? Refusal(IEnumerable<string>? names) => ExcludedDatabaseNames.Refusal(names, "xe_session_databases", patterns: false);

    /// <summary>The write as a command the caller runs.</summary>
    public static NpgsqlCommand CreateSetCommand(NpgsqlDataSource dataSource, int serverId, IEnumerable<string> names, int commandTimeoutSeconds)
    {
        var command = dataSource.CreateCommand(SetSql);
        command.CommandTimeout = commandTimeoutSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        command.Parameters.Add(new NpgsqlParameter
        {
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
            Value = (names ?? Enumerable.Empty<string>()).ToArray(),
        });
        return command;
    }

    /// <summary>The <see cref="SetIfUnchangedSql"/> write. Zero rows affected means the list changed, or the server is gone.</summary>
    public static NpgsqlCommand CreateSetIfUnchangedCommand(
        NpgsqlDataSource dataSource, int serverId, IEnumerable<string> names, IEnumerable<string> readNames, int commandTimeoutSeconds)
    {
        var command = CreateSetCommand(dataSource, serverId, names, commandTimeoutSeconds);
        command.CommandText = SetIfUnchangedSql;
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text, Value = readNames.ToArray() });
        return command;
    }

    /// <summary>One server's stored list, or null when no such server is registered.</summary>
    public static async Task<IReadOnlyList<string>?> ReadAsync(NpgsqlDataSource dataSource, int serverId, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand("SELECT xe_session_databases FROM config.config_monitored_servers WHERE server_id = $1");
        command.CommandTimeout = 15;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return null;
        }

        return reader.IsDBNull(0) ? Array.Empty<string>() : reader.GetFieldValue<string[]>(0);
    }
}
