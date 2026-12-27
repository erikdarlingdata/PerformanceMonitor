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
/// On a SQL Server the Azure resource id counts only with an Azure SQL <paramref name="Host"/> (#13243), and the Google resource name only with
/// <paramref name="IsCloudSql"/> (#13241), which is null until a connect reports it. A SQL Server with <paramref name="IsAwsRds"/> needs no address
/// (#13242): its RDS endpoint names it.
/// </summary>
public sealed record CollectorAddresses(
    string? PatroniUrls, string? PgBouncerAddresses, string? GoogleResourceName = null, bool? IsCloudSql = null, string? AzureResourceId = null, string? Host = null,
    bool? IsAwsRds = null)
{
    /// <summary>True for the host of an Azure SQL logical server or managed instance (#13243).</summary>
    public bool IsAzureSql => AzureResourceSettings.IsAzureSqlHost(Host);

    /// <summary>The columns <see cref="Read"/> takes, in its order, with <c>config_monitored_servers</c> aliased <c>m</c> and <c>servers</c> aliased <c>s</c>.</summary>
    public const string Columns = "m.patroni_urls, m.pgbouncer_addresses, m.google_resource_name, s.is_cloud_sql, m.azure_resource_id, m.host, s.is_aws_rds";

    /// <summary>The addresses of every registered server.</summary>
    public const string FleetSql = $"SELECT s.server_id, {Columns} FROM servers AS s LEFT JOIN config_monitored_servers AS m ON m.server_id = s.server_id";

    private static readonly (string Label, Func<CollectorAddresses, string?> Value, string[] Collectors)[] s_needs =
    [
        ("Patroni", a => a.PatroniUrls, [DarlingPgPatroniReader.ClusterCollector, DarlingPgPatroniReader.HistoryCollector]),
        ("PgBouncer", a => a.PgBouncerAddresses, ["pg_pgbouncer_pools", "pg_pgbouncer_stats", "pg_pgbouncer_clients"]),
    ];

    /// <summary>The SQL Server collectors that read a cloud provider's API (#13241).</summary>
    private static readonly string[] s_cloud =
    [
        InstanceCloudMetricsCollector.Instance.Name, InstanceCloudEventsCollector.Instance.Name, InstanceCloudStateCollector.Instance.Name,
    ];

    /// <summary>The collectors that read the log files of an Azure flexible server, which needs its resource id (#13238).</summary>
    private static readonly string[] s_azureLogCollectors = ["pg_deadlocks", "pg_log_events", "pg_plan_capture"];

    /// <summary>The PostgreSQL collectors that run at Google only with a resource name, by their own gate (#13422).</summary>
    private static readonly string[] s_googleNamed =
        [.. NeedResource(MonitoredEngineKind.CloudSqlPostgres, t => t.GoogleResourceName).Union(NeedResource(MonitoredEngineKind.AlloyDbPostgres, t => t.GoogleResourceName))];

    /// <summary>The PostgreSQL collectors that run at Azure only with a resource id, by their own gate (#13422).</summary>
    private static readonly string[] s_azureNamed = [.. NeedResource(MonitoredEngineKind.AzurePostgres, t => t.AzureResourceId)];

    private static IEnumerable<string> NeedResource(string engineKind, Func<CollectorTargetInfo, string?> resource)
    {
        var targets = CollectorEngineCapability.TargetsWithEngineKind(engineKind).ToList();
        return CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.PostgreSql)
            .Where(d => targets.Where(t => CollectorCatalog.AppliesTo(d, t)).ToList() is { Count: > 0 } runs && runs.All(t => !string.IsNullOrEmpty(resource(t))))
            .Select(d => d.Name);
    }

    /// <summary>The collectors that lack this PostgreSQL server's cloud resource.</summary>
    private static string[] WithoutResource(string? engineKind, CollectorAddresses addresses) =>
        MonitoredEngineKind.IsGooglePostgres(engineKind) && string.IsNullOrWhiteSpace(addresses.GoogleResourceName) ? s_googleNamed
            : MonitoredEngineKind.IsAzurePostgres(engineKind) && string.IsNullOrWhiteSpace(addresses.AzureResourceId) ? s_azureNamed : [];

    /// <summary>True for a collector that runs only on a server with an address for it.</summary>
    public static bool IsNeededBy(string collectorName) =>
        s_cloud.Contains(collectorName, StringComparer.Ordinal) || s_azureLogCollectors.Contains(collectorName, StringComparer.Ordinal)
        || s_googleNamed.Contains(collectorName, StringComparer.Ordinal) || s_azureNamed.Contains(collectorName, StringComparer.Ordinal)
        || s_needs.Any(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal));

    /// <summary>The addresses in <see cref="Columns"/>, the first at <paramref name="ordinal"/>.</summary>
    public static CollectorAddresses Read(DbDataReader reader, int ordinal)
    {
        ArgumentNullException.ThrowIfNull(reader);
        return new(reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal), reader.IsDBNull(ordinal + 1) ? null : reader.GetString(ordinal + 1),
            reader.IsDBNull(ordinal + 2) ? null : reader.GetString(ordinal + 2), reader.IsDBNull(ordinal + 3) ? null : reader.GetBoolean(ordinal + 3),
            reader.IsDBNull(ordinal + 4) ? null : reader.GetString(ordinal + 4), reader.IsDBNull(ordinal + 5) ? null : reader.GetString(ordinal + 5),
            reader.IsDBNull(ordinal + 6) ? null : reader.GetBoolean(ordinal + 6));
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

    /// <summary>The collectors that a server with these addresses does not run.</summary>
    public static IEnumerable<string> Missing(string? engineKind, CollectorAddresses? addresses) =>
        addresses is null ? []
            : !MonitoredEngineKind.IsPostgres(engineKind) ? RunsCloud(addresses) ? [] : s_cloud
            : s_needs.Where(n => string.IsNullOrWhiteSpace(n.Value(addresses))).SelectMany(n => n.Collectors)
                .Concat(MonitoredEngineKind.IsAzurePostgres(engineKind) && !AzureLogText.HasLogFiles(addresses.AzureResourceId) ? s_azureLogCollectors : [])
                .Union(WithoutResource(engineKind, addresses));

    /// <summary>The sentence for a collector that <see cref="Missing"/> names, or null for any other.</summary>
    public static string? MissingMessage(string serverName, string? engineKind, string collectorName, CollectorAddresses? addresses) =>
        NotOnCloudMessage(serverName, engineKind, collectorName, addresses) is { } notOnCloud ? notOnCloud
            : !Missing(engineKind, addresses).Contains(collectorName, StringComparer.Ordinal) ? null
            : s_cloud.Contains(collectorName, StringComparer.Ordinal) ? $"No {(addresses!.IsAzureSql ? "Azure resource id" : "Google resource name")} is set for {serverName}."
            : s_azureLogCollectors.Contains(collectorName, StringComparer.Ordinal)
                ? AzureResourceSettings.IsHorizonDbId(addresses!.AzureResourceId) || AzureResourceSettings.IsHorizonDbHost(addresses.Host)
                    ? CollectorEngineCapability.HorizonDbServerLogGapMessage(serverName, collectorName)
                    : $"No azure_resource_id is set for {serverName}, so its server log files are not read."
            : WithoutResource(engineKind, addresses!).Contains(collectorName, StringComparer.Ordinal)
                ? $"No {(MonitoredEngineKind.IsAzurePostgres(engineKind) ? "Azure resource id" : "Google resource name")} is set for {serverName}."
            : $"No {s_needs.First(n => n.Collectors.Contains(collectorName, StringComparer.Ordinal)).Label} address is set for {serverName}.";

    /// <summary>Whether a SQL Server has what the reader of its cloud needs. The host decides before the flags, which are those of the last connect.</summary>
    private static bool RunsCloud(CollectorAddresses addresses) =>
        addresses.IsAzureSql ? !string.IsNullOrWhiteSpace(addresses.AzureResourceId)
            : addresses.IsAwsRds == true || (addresses.IsCloudSql == true && !string.IsNullOrWhiteSpace(addresses.GoogleResourceName));

    /// <summary>The permanent half of <see cref="MissingMessage"/>: a SQL Server on no cloud these collectors read, so no setting would start them.</summary>
    public static string? NotOnCloudMessage(string serverName, string? engineKind, string collectorName, CollectorAddresses? addresses) =>
        addresses is { IsCloudSql: not true, IsAwsRds: not true, IsAzureSql: false } && !MonitoredEngineKind.IsPostgres(engineKind) && s_cloud.Contains(collectorName, StringComparer.Ordinal)
            ? addresses is { IsCloudSql: null, IsAwsRds: null }
                ? $"No connection to {serverName} has worked yet, so it is not known whether it is on Google Cloud SQL, Amazon RDS or Azure SQL. The {collectorName} collector runs only there."
                : $"{serverName} is not on Google Cloud SQL, Amazon RDS or Azure SQL, so the {collectorName} collector does not run there."
            : null;
}
