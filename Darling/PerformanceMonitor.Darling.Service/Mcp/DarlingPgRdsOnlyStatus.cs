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
/// The not-collected answer for a PostgreSQL collector whose gate is <c>IsAurora || IsAwsRds</c> when a stock PostgreSQL server reads it (#12056, #12289).
/// The store holds the first fact (the kind <c>aurora-postgres</c>) but not the second: a PostgreSQL target's <c>IsAwsRds</c> comes from its endpoint
/// host at connect and is never stored (V225 is SQL Server only). So the kind axis alone cannot tell stock PostgreSQL from RDS, and what the store does
/// hold is whether the collector ever ran: the worker dispatches it on an RDS endpoint and never otherwise, so a <c>postgres</c> target with no run of it
/// on record is one the gate shut out. Answered as not collected, naming the engine, never as an empty read.
///
/// <para>The look is anchored to the read's window end (as_of, or now when it is omitted), never the clock, and bounded to
/// <see cref="DarlingWorker.WatermarkFloorLookback"/> (two days) on the server's own rows, a keyed probe on <c>idx_collection_log_watermark</c> with chunk
/// exclusion. A target whose collector last ran longer ago than that answers as not collected too, and the text says "in the last two days", never "never".</para>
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
    /// #12055: the sentence for one collector of a multi-part read (the query detail), or null when it makes no claim. A collector with the RDS-endpoint gate
    /// (<see cref="CollectorEngineCapability.NeedsAwsRdsEndpoint"/>) on a PostgreSQL target of the stock kind that has no run of it in the two days before
    /// <paramref name="windowEnd"/> is shut out of a self-hosted server, which the kind axis cannot see. Reads the registry only for a collector that has the gate.
    /// The text is <see cref="CollectorEngineCapability.RdsEndpointGapMessage"/>, the one the Viewer and collection health print.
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
    /// #12299: the words of the <c>precondition</c> answer for an Azure flexible server that has no Azure resource id stored, so the CPU collector never runs for it, or
    /// null for every other target (a stored id makes the read an ordinary empty or unavailable one). A failed read makes no claim.
    /// </summary>
    internal static async Task<string?> AzureResourceIdMissingAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, CancellationToken cancellationToken)
    {
        try
        {
            var (_, engineKind, _, _) = await DarlingEngineCapability.ReadServerEngineAsync(postgres, serverId, cancellationToken);
            if (!MonitoredEngineKind.IsAzurePostgres(engineKind))
            {
                return null;
            }

            await using var command = postgres.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM config_monitored_servers WHERE server_id = $1 AND azure_resource_id IS NOT NULL)");
            command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
            DarlingMcpReadParameters.AddInt(command, serverId);
            if ((bool)(await command.ExecuteScalarAsync(cancellationToken))!)
            {
                return null;
            }

            return $"{serverName} is an Azure Database for PostgreSQL flexible server with no Azure resource id stored, so its CPU and memory are not read from Azure Monitor. "
                + "Set the server's azure_resource_id (edit_server, or the Azure resource id field in the add-server dialog) and the collector reads them from the next run. "
                + "Nothing else is missing: the engine does support this read.";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }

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

            return McpHelpers.Status(
                "not_collected",
                $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, and the {collectorName} collector has not run for it in the last two days. "
                + sourceClause + ", and the service sends it only to a "
                + "target whose connection host is an Aurora or RDS endpoint. So this server does not collect "
                + lacking + ". "
                + "That is an engine capability gap, not a collection outage: checking collection health or enabling a collector cannot change it, with two exceptions."
                + " One is an RDS instance reached through a custom DNS name or a proxy: monitor it by its own RDS endpoint."
                + " The other is an RDS endpoint whose collector stopped more than two days ago: get_collector_schedules and get_collection_log show why.");
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return null;
        }
    }
}
