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
public sealed record CollectorAddresses(string? PatroniUrls, string? PgBouncerAddresses, string? AzureResourceId = null, string? Host = null)
{
    /// <summary>The columns <see cref="Read"/> takes, in its order, with <c>config_monitored_servers</c> aliased <c>m</c>.</summary>
    internal const string Columns = "m.patroni_urls, m.pgbouncer_addresses, m.azure_resource_id, m.host";

    /// <summary>The addresses of every registered server.</summary>
    public const string FleetSql = $"SELECT s.server_id, {Columns} FROM servers AS s LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id";

    private static readonly (string Label, Func<CollectorAddresses, string?> Value, string[] Collectors)[] s_needs =
    [
        ("Patroni", a => a.PatroniUrls, [DarlingPgPatroniReader.ClusterCollector, DarlingPgPatroniReader.HistoryCollector]),
        ("PgBouncer", a => a.PgBouncerAddresses, ["pg_pgbouncer_pools", "pg_pgbouncer_stats", "pg_pgbouncer_clients"]),
    ];

    /// <summary>The collectors that read the log files of an Azure flexible server, which needs its resource id (#13238).</summary>
    private static readonly string[] s_azureLogCollectors = ["pg_deadlocks", "pg_log_events", "pg_plan_capture"];

    /// <summary>True for a collector that runs only on a server with an address for it.</summary>
    public static bool IsNeededBy(string collectorName) =>
        s_azureLogCollectors.Contains(collectorName, StringComparer.Ordinal) || s_needs.Any(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal));

    /// <summary>The addresses in <see cref="Columns"/>, the first at <paramref name="ordinal"/>.</summary>
    public static CollectorAddresses Read(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return new(reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal), reader.IsDBNull(ordinal + 1) ? null : reader.GetString(ordinal + 1),
            reader.IsDBNull(ordinal + 2) ? null : reader.GetString(ordinal + 2), reader.IsDBNull(ordinal + 3) ? null : reader.GetString(ordinal + 3));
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
            : s_needs.Where(n => string.IsNullOrWhiteSpace(n.Value(addresses))).SelectMany(n => n.Collectors)
                .Concat(MonitoredEngineKind.IsAzurePostgres(engineKind) && !AzureLogText.HasLogFiles(addresses.AzureResourceId) ? s_azureLogCollectors : []);

    /// <summary>The sentence for a collector that <see cref="Missing"/> names, or null for any other.</summary>
    public static string? MissingMessage(string serverName, string? engineKind, string collectorName, CollectorAddresses? addresses) =>
        Missing(engineKind, addresses).Contains(collectorName, StringComparer.Ordinal)
            ? s_azureLogCollectors.Contains(collectorName, StringComparer.Ordinal)
                ? AzureResourceSettings.IsHorizonDbId(addresses!.AzureResourceId) || AzureResourceSettings.IsHorizonDbHost(addresses.Host)
                    ? CollectorEngineCapability.HorizonDbServerLogGapMessage(serverName, collectorName)
                    : $"No azure_resource_id is set for {serverName}, so its server log files are not read."
                : $"No {s_needs.First(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal)).Label} address is set for {serverName}."
            : null;
}
