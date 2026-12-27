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
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #9065: Darling's read behind <see cref="McpDatabaseNameFilter"/>: the stored spellings of a database name on one server, from
/// <c>database_states</c> (SQL Server) or, only when that holds no list, <c>pg_database_stats</c> (PostgreSQL). Lite's twin is
/// <c>McpDatabaseNames</c>.
/// <para>The newest list gives spellings equal to the name ignoring case. If none matches exactly, <see cref="SeenSql"/> checks the hourly
/// lists in the look-back, so history under an earlier letter case stays reachable. Not every list: they arrive up to once a minute and no
/// index holds the name, so a spelling held under an hour can be missed.</para>
/// <para>The server resolves through <see cref="DarlingServerResolver.ResolveOrErrorAsync"/> (<see cref="NameClash.Refuse"/> for a tool
/// that changes state). A server with no list in <see cref="DarlingMcpFindDatabaseTools.LookBack"/> resolves nothing.
/// Every statement has a short timeout.</para>
/// </summary>
internal static class DarlingMcpDatabaseNames
{
    /// <summary>
    /// The names on a SQL Server's newest database list that equal <c>$3</c> ignoring case: no row when the server has no list newer
    /// than <c>$2</c> and up to <c>$4</c>, one row with a NULL name when the list holds no such name. <c>$1</c> server_id. Reads <c>idx_database_states_server_time_cover</c>.
    /// The join side repeats the floor so the planner leaves chunks below it out of the plan (#11556).
    /// </summary>
    public const string CandidatesSql = @"
SELECT d.database_name, n.t
FROM (SELECT MAX(collection_time) AS t
      FROM database_states
      WHERE server_id = $1
      AND   collection_time > $2
      AND   collection_time <= $4) n
LEFT JOIN database_states d
       ON d.server_id = $1
      AND d.collection_time > $2
      AND d.collection_time = n.t
      AND lower(d.database_name) = lower($3)
WHERE n.t IS NOT NULL";

    /// <summary>
    /// <see cref="CandidatesSql"/> for a PostgreSQL target, over its newest <c>pg_database_stats</c> snapshot. The shared-relations row has a NULL name and
    /// matches nothing.
    /// </summary>
    public const string PgCandidatesSql = @"
SELECT d.database_name, n.t
FROM (SELECT MAX(collection_time) AS t
      FROM pg_database_stats
      WHERE server_id = $1
      AND   collection_time > $2
      AND   collection_time <= $4) n
LEFT JOIN pg_database_stats d
       ON d.server_id = $1
      AND d.collection_time > $2
      AND d.collection_time = n.t
      AND lower(d.database_name) = lower($3)
WHERE n.t IS NOT NULL";

    /// <summary>
    /// Whether one of a SQL Server's hourly database lists newer than <c>$2</c> holds the name <c>$3</c> exactly, for server
    /// <c>$1</c>, over <c>$4</c> hourly points from <c>$2</c>. Cost is bounded by the points and one list's size, not the collection rate.
    /// </summary>
    public const string SeenSql = @"
SELECT EXISTS (
    SELECT 1
    FROM (SELECT DISTINCT newest.collection_time
          FROM generate_series(1, $4) AS step(n)
          CROSS JOIN LATERAL (
              SELECT s.collection_time
              FROM database_states s
              WHERE s.server_id = $1
              AND   s.collection_time > $2
              AND   s.collection_time <= $2 + step.n * interval '1 hour'
              ORDER BY s.collection_time DESC
              LIMIT 1) newest) hourly
    JOIN database_states d
      ON  d.server_id = $1
      AND d.collection_time = hourly.collection_time
      AND d.database_name = $3)";

    /// <summary><see cref="SeenSql"/> for a PostgreSQL target, over <c>pg_database_stats</c> and <c>idx_pg_database_stats_time</c>.</summary>
    public const string PgSeenSql = @"
SELECT EXISTS (
    SELECT 1
    FROM (SELECT DISTINCT newest.collection_time
          FROM generate_series(1, $4) AS step(n)
          CROSS JOIN LATERAL (
              SELECT s.collection_time
              FROM pg_database_stats s
              WHERE s.server_id = $1
              AND   s.collection_time > $2
              AND   s.collection_time <= $2 + step.n * interval '1 hour'
              ORDER BY s.collection_time DESC
              LIMIT 1) newest) hourly
    JOIN pg_database_stats d
      ON  d.server_id = $1
      AND d.collection_time = hourly.collection_time
      AND d.database_name = $3)";

    /// <summary>
    /// The hourly points <see cref="SeenSql"/> reads: one for each whole hour inside <see cref="DarlingMcpFindDatabaseTools.LookBack"/>.
    /// The point at its end is left out: the list there is the newest one, which the lookup has already read.
    /// </summary>
    internal static readonly int HourlyLists = (int)DarlingMcpFindDatabaseTools.LookBack.TotalHours - 1;

    /// <summary>
    /// The <see cref="McpDatabaseNameSource"/> the service's host registers: the store is the request's <see cref="NpgsqlDataSource"/>, and
    /// each statement has <see cref="McpDatabaseNameFilter.LookupDeadline"/>.
    /// </summary>
    public static Task<McpDatabaseNameLookup?> CandidatesAsync(
        IServiceProvider? services, string? serverName, string databaseName, bool changesState, CancellationToken cancellationToken) =>
        CandidatesAsync(services, serverName, databaseName, changesState, McpDatabaseNameFilter.LookupDeadline, cancellationToken);

    /// <summary>
    /// The same lookup with each statement given <paramref name="lookupDeadline"/>, the deadline the host's filter gives the whole lookup, so
    /// no statement ends before the filter stops waiting (#10556).
    /// </summary>
    internal static async Task<McpDatabaseNameLookup?> CandidatesAsync(
        IServiceProvider? services, string? serverName, string databaseName, bool changesState, TimeSpan lookupDeadline, CancellationToken cancellationToken)
    {
        if (services?.GetService<NpgsqlDataSource>() is not { } postgres)
        {
            return null;
        }

        var (resolved, error) = await DarlingServerResolver.ResolveOrErrorAsync(
            postgres, serverName, cancellationToken, changesState ? NameClash.Refuse : NameClash.StoredNameWins).ConfigureAwait(false);
        return error is null
            ? await CandidatesAsync(postgres, resolved.ServerId, databaseName, DateTime.UtcNow, cancellationToken, lookupDeadline).ConfigureAwait(false)
            : null;
    }

    /// <summary>
    /// The read for one resolved server as of <paramref name="nowUtc"/>: null for no list, empty for a list without the name, else the newest list's
    /// spellings plus the given spelling when an earlier hourly list holds it. Each statement has
    /// <paramref name="lookupDeadline"/>, <see cref="McpDatabaseNameFilter.LookupDeadline"/> when none is given.
    /// </summary>
    internal static async Task<McpDatabaseNameLookup?> CandidatesAsync(
        NpgsqlDataSource postgres, int serverId, string databaseName, DateTime nowUtc, CancellationToken cancellationToken, TimeSpan? lookupDeadline = null)
    {
        var timeoutSeconds = StatementSeconds(lookupDeadline ?? McpDatabaseNameFilter.LookupDeadline);
        var floor = nowUtc - DarlingMcpFindDatabaseTools.LookBack;
        foreach (var (candidatesSql, seenSql) in new[] { (CandidatesSql, SeenSql), (PgCandidatesSql, PgSeenSql) })
        {
            if (await ReadAsync(postgres, candidatesSql, serverId, floor, nowUtc, databaseName, timeoutSeconds, cancellationToken).ConfigureAwait(false) is not { } list)
            {
                continue;
            }

            var (names, taken) = list;
            if (names.Count > 0 && !names.Contains(databaseName, StringComparer.Ordinal)
                && await SeenAsync(postgres, seenSql, serverId, floor, databaseName, timeoutSeconds, cancellationToken).ConfigureAwait(false))
            {
                names.Add(databaseName);
            }

            return new McpDatabaseNameLookup(names, taken);
        }

        return null;
    }

    /// <summary>A statement's timeout for a lookup given <paramref name="lookupDeadline"/>: whole seconds, rounded up, at least one (Npgsql reads 0 as none).</summary>
    internal static int StatementSeconds(TimeSpan lookupDeadline) => Math.Max(1, (int)Math.Ceiling(lookupDeadline.TotalSeconds));

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime floor, string databaseName, int timeoutSeconds)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, floor);
        DarlingMcpReadParameters.AddText(command, databaseName);
        return command;
    }

    private static async Task<(List<string> Names, DateTime Taken)?> ReadAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime floor, DateTime asOf, string databaseName, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = Command(postgres, sql, serverId, floor, databaseName, timeoutSeconds);
        DarlingMcpReadParameters.AddTimestamp(command, asOf);

        List<string>? names = null;
        var taken = default(DateTime);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            names ??= new List<string>();
            taken = reader.GetDateTime(1);
            if (!reader.IsDBNull(0))
            {
                names.Add(reader.GetString(0));
            }
        }

        return names is null ? null : (names, taken);
    }

    private static async Task<bool> SeenAsync(
        NpgsqlDataSource postgres, string sql, int serverId, DateTime floor, string databaseName, int timeoutSeconds, CancellationToken cancellationToken)
    {
        await using var command = Command(postgres, sql, serverId, floor, databaseName, timeoutSeconds);
        DarlingMcpReadParameters.AddInt(command, HourlyLists);
        return await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true;
    }
}
