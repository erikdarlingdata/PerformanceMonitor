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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The not-collected answer for a collector gated on <c>IsAurora || IsAwsRds</c> read by stock PostgreSQL (#12056, #12289).
/// <c>IsAwsRds</c> comes from the endpoint host at connect and is never stored, so a <c>postgres</c> target with no run on record
/// is taken as shut out. The probe is anchored to the window end and bounded by <see cref="DarlingWorker.WatermarkFloorLookback"/>,
/// so the text says "in the last two days", never "never".
/// </summary>
internal static class DarlingPgRdsOnlyStatus
{
    /// <summary>The collector has a log row for the server in the two days before <paramref name="windowEnd"/> (a keyed probe on <c>idx_collection_log_watermark</c>).</summary>
    private static async Task<bool> RanRecentlyAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowEnd, string collectorName, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(
            "SELECT EXISTS (SELECT 1 FROM collection_log WHERE server_id = $1 AND collector_name = $4 AND collection_time >= $2 AND collection_time <= $3)");
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, windowEnd - DarlingWorker.WatermarkFloorLookback);
        DarlingMcpReadParameters.AddTimestamp(command, windowEnd);
        command.Parameters.Add(new NpgsqlParameter { Value = collectorName });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    /// <summary>
    /// #12055: the sentence for one collector of a multi-part read, or null when it makes no claim. A collector gated on the RDS endpoint
    /// (<see cref="CollectorEngineCapability.NeedsAwsRdsEndpoint"/>) with no run in the two days before <paramref name="windowEnd"/> on a stock
    /// PostgreSQL target is shut out, which the kind axis cannot see. The text is <see cref="CollectorEngineCapability.RdsEndpointGapMessage"/>.
    /// </summary>
    internal static async Task<string?> GapMessageAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, string collectorName, CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (CollectorCatalog.Find(collectorName) is not { } definition || !CollectorEngineCapability.NeedsAwsRdsEndpoint(definition, engineKind))
            {
                return null;
            }

            return CollectorEngineCapability.RdsEndpointGapMessage(
                serverName, engineKind, collectorName, await RanRecentlyAsync(postgres, serverId, windowEnd, collectorName, cancellationToken));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// #12299: the words of the <c>precondition</c> answer for an Azure flexible server or HorizonDB cluster that has no Azure resource id stored, so the Azure Monitor collectors never run for it, or
    /// null for every other target (a stored id makes the read an ordinary empty or unavailable one). A failed read makes no claim.
    /// </summary>
    internal static async Task<string?> AzureResourceIdMissingAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken,
        string lacking = "CPU, memory, storage, I/O and connection figures are not read from Azure Monitor", string? alsoNeeds = null)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!MonitoredEngineKind.IsAzurePostgres(engineKind))
            {
                return null;
            }

            await using var command = postgres.CreateCommand(
                "SELECT azure_resource_id IS NOT NULL, host FROM config_monitored_servers WHERE server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            string? host = null;
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken))
                {
                    if (reader.GetBoolean(0))
                    {
                        return null;
                    }

                    host = reader.IsDBNull(1) ? null : reader.GetString(1);
                }
            }

            var service = AzureResourceSettings.IsHorizonDbHost(host) ? "Azure HorizonDB cluster" : "Azure Database for PostgreSQL flexible server";
            return $"{serverName} is an {service} with no Azure resource id stored, so its {lacking}. "
                + "Set the server's azure_resource_id (edit_server, or the Azure resource id field in the add-server dialog) and the collectors read them from the next run. "
                + (alsoNeeds ?? "Nothing else is missing: the engine does support this read.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>
    /// #13213: the twin of <see cref="AzureResourceIdMissingAsync"/> for a Cloud SQL or AlloyDB server with no Google resource name stored. Null for
    /// every other target and with a stored name. A failed read makes no claim.
    /// </summary>
    internal static async Task<string?> GoogleResourceNameMissingAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken,
        string lacking = "CPU, memory, storage, I/O and connection figures are not read from Google Cloud Monitoring")
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!MonitoredEngineKind.IsGooglePostgres(engineKind))
            {
                return null;
            }

            await using var command = postgres.CreateCommand(
                "SELECT google_resource_name IS NOT NULL FROM config_monitored_servers WHERE server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            if (await command.ExecuteScalarAsync(cancellationToken) is true)
            {
                return null;
            }

            return $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)} with no Google resource name stored, so its {lacking}. "
                + "Set the server's google_resource_name (edit_server, or the Google resource name field in the add-server dialog) and the collectors read them from the next run. "
                + "Nothing else is missing: the engine does support this read.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>#13228: the <c>precondition</c> answer of a server-log read for a Google server with no resource name stored, else null.</summary>
    internal static async Task<string?> GoogleLogStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
        => await GoogleResourceNameMissingAsync(postgres, serverId, serverName, cancellationToken, "server log is not read from Google Cloud Logging") is { } missing
            ? McpHelpers.Status("precondition", missing)
            : null;

    /// <summary>
    /// #13238: the answer of a server-log read for an Azure server: <c>not_collected</c> for a HorizonDB cluster, <c>precondition</c> for a flexible
    /// server with no resource id stored, else null. A failed read makes no claim.
    /// </summary>
    internal static async Task<string?> AzureLogStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!MonitoredEngineKind.IsAzurePostgres(engineKind))
            {
                return null;
            }

            await using var command = postgres.CreateCommand("SELECT azure_resource_id, host FROM config_monitored_servers WHERE server_id = $1");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            await using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                if (await reader.ReadAsync(cancellationToken)
                    && (AzureResourceSettings.IsHorizonDbId(reader.IsDBNull(0) ? null : reader.GetString(0))
                        || AzureResourceSettings.IsHorizonDbHost(reader.IsDBNull(1) ? null : reader.GetString(1)))
                    && CollectorEngineCapability.HorizonDbServerLogGapMessage(serverName, collectorName) is { } gap)
                {
                    return McpHelpers.Status("not_collected", gap);
                }
            }

            return await AzureResourceIdMissingAsync(postgres, serverId, serverName, cancellationToken, "server log is not read through Azure",
                "The server parameter logfiles.download_enable must be on too.") is { } missing
                ? McpHelpers.Status("precondition", missing)
                : null;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

    /// <summary>The answer of a server-log read for a Google or Azure server whose log cannot be read as it is set up, else null.</summary>
    internal static async Task<string?> CloudLogStatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, string collectorName, CancellationToken cancellationToken)
        => await GoogleLogStatusAsync(postgres, serverId, serverName, cancellationToken)
            ?? await AzureLogStatusAsync(postgres, serverId, serverName, collectorName, cancellationToken);

    /// <param name="collectorName">The collector whose last run decides.</param>
    /// <param name="sourceClause">What the collector reads and why a stock server lacks it, ending before the sentence that says the service's routing.</param>
    /// <param name="lacking">What this server therefore does not collect, completing "So this server does not collect ...".</param>
    internal static async Task<string?> StatusAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, string collectorName, string sourceClause, string lacking,
        CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!string.Equals(engineKind, MonitoredEngineKind.Postgres, StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            if (await RanRecentlyAsync(postgres, serverId, windowEnd, collectorName, cancellationToken))
            {
                return null;
            }

            var hosts = CollectorCatalog.Find(collectorName) is { } definition ? CollectorEngineCapability.CloudHostsOf(definition) : "an Aurora or Amazon RDS server";
            return McpHelpers.Status(
                "not_collected",
                $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, where the {collectorName} collector runs only on {hosts}. This data has not been collected for it in the last two days. "
                + sourceClause + ", and the service sends it only to a server of those services. So this server does not collect "
                + lacking + ". "
                + "That is an engine capability gap, not a collection outage: checking collection health or enabling a collector cannot change it, with two exceptions."
                + " One is an RDS instance reached through a custom DNS name or a proxy: monitor it by its own RDS endpoint."
                + " The other is an RDS endpoint whose collector stopped more than two days ago: get_collector_schedules and get_collection_log show why."
                + $" The collector is {collectorName}.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }
}
