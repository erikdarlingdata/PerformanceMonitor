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
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Service.Targets;

/// <summary>
/// The search_path the monitored server's configuration gives the hypothetical-index login. The check's own connection pins search_path, so the
/// value is read on a second, short connection without the pin, and it is used for planning only.
/// </summary>
/// <param name="checkConnectionString">The string <see cref="HypotheticalIndexLogin.Resolve"/> made.</param>
public sealed class HypotheticalIndexServerSearchPath(string checkConnectionString)
{
    /// <summary>Bounds the sign-in and the read, each. The command's lease also has to hold the check itself.</summary>
    private const int TimeoutSeconds = 5;

    /// <summary>True once a read failed, and planning used <see cref="HypotheticalIndexExperiment.DefaultSearchPath"/> instead.</summary>
    public bool Unread { get; private set; }

    /// <summary>What an answer adds when the value could not be read: a space and a sentence, else empty.</summary>
    public string Note => Unread
        ? " The server's own search_path setting could not be read (the check needs a second connection for it), so the statement was planned under "
          + "PostgreSQL's default, " + HypotheticalIndexExperiment.DefaultSearchPath + "."
        : string.Empty;

    /// <summary>The value, or null with <see cref="Unread"/> set when the server refused the connection or the read, such as a login limited to one connection.</summary>
    internal async Task<string?> ReadAsync(CancellationToken cancellationToken)
    {
        try
        {
            var unpinned = new NpgsqlConnectionStringBuilder(checkConnectionString)
            {
                Options = null,
                Timeout = TimeoutSeconds,
                CommandTimeout = TimeoutSeconds,
            };
            await using var connection = PostgresTargetProvider.CreatePinnedConnection(unpinned.ConnectionString);
            await PostgresTargetProvider.OpenTargetAsync(connection, cancellationToken);
            await using var command = new NpgsqlCommand(PgOwnStatement.Mark(PostgresTargetProvider.SearchPathSql), connection)
            {
                CommandTimeout = TimeoutSeconds,
            };
            if (await command.ExecuteScalarAsync(cancellationToken) is string path)
            {
                return path;
            }
        }
        catch (Exception ex) when (ex is NpgsqlException or TimeoutException && !cancellationToken.IsCancellationRequested)
        {
            /* The check goes on under the default path, and Note says so. */
        }

        Unread = true;
        return null;
    }
}
