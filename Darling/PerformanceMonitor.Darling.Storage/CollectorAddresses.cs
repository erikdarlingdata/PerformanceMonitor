/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The optional addresses stored for one server in <c>config_monitored_servers</c>, and the collectors that run only when theirs is set (#12875).
/// A null instance means the addresses were not read, which makes no claim. A null or blank address means none is set.
/// </summary>
public sealed record CollectorAddresses(string? PatroniUrls, string? PgBouncerAddresses)
{
    /// <summary>The columns <see cref="Read"/> takes, in its order, with <c>config_monitored_servers</c> aliased <c>m</c>.</summary>
    internal const string Columns = "m.patroni_urls, m.pgbouncer_addresses";

    /// <summary>The addresses of every registered server.</summary>
    public const string FleetSql = $"SELECT s.server_id, {Columns} FROM servers AS s LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id";

    private static readonly (string Label, Func<CollectorAddresses, string?> Value, string[] Collectors)[] s_needs =
    [
        ("Patroni", a => a.PatroniUrls, [DarlingPgPatroniReader.ClusterCollector, DarlingPgPatroniReader.HistoryCollector]),
        ("PgBouncer", a => a.PgBouncerAddresses, ["pg_pgbouncer_pools", "pg_pgbouncer_stats", "pg_pgbouncer_clients"]),
    ];

    /// <summary>True for a collector that runs only on a server with an address for it.</summary>
    public static bool IsNeededBy(string collectorName) =>
        s_needs.Any(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal));

    /// <summary>The addresses in <see cref="Columns"/>, the first at <paramref name="ordinal"/>.</summary>
    public static CollectorAddresses Read(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return new(reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal), reader.IsDBNull(ordinal + 1) ? null : reader.GetString(ordinal + 1));
    }

    /// <summary>The addresses of every registered server by server id, in one read (<see cref="FleetSql"/>).</summary>
    public static async Task<Dictionary<int, CollectorAddresses>> ReadFleetAsync(NpgsqlDataSource postgres, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var byServer = new Dictionary<int, CollectorAddresses>();
        await using var command = postgres.CreateCommand(FleetSql);
        command.CommandTimeout = commandTimeoutSeconds;
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            byServer[reader.GetInt32(0)] = Read(reader, 1);
        }

        return byServer;
    }

    /// <summary>The collectors that a PostgreSQL server with these addresses does not run.</summary>
    public static IEnumerable<string> Missing(string? engineKind, CollectorAddresses? addresses) =>
        addresses is null || !MonitoredEngineKind.IsPostgres(engineKind)
            ? []
            : s_needs.Where(n => string.IsNullOrWhiteSpace(n.Value(addresses))).SelectMany(n => n.Collectors);

    /// <summary>The sentence for a collector that <see cref="Missing"/> names, or null for any other.</summary>
    public static string? MissingMessage(string serverName, string? engineKind, string collectorName, CollectorAddresses? addresses) =>
        Missing(engineKind, addresses).Contains(collectorName, StringComparer.Ordinal)
            ? $"No {s_needs.First(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal)).Label} address is set for {serverName}."
            : null;
}
