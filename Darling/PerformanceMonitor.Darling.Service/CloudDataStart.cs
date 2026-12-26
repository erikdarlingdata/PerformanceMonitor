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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// #13303: where the data of the cloud panels starts. One reply answers for three collectors with their own runs, and a first run reads
/// back as far as the provider allows, so each panel has a start of its own. A run that could not ask the provider starts nothing.
/// </summary>
internal static class CloudDataStart
{
    internal const string Read = "get_instance_events";
    internal const string PostgresRead = "get_pg_instance_events";

    /// <summary>The panel whose start is the reply's own (<c>effective_start</c>).</summary>
    internal const string Events = "events";

    /// <summary>The block of the web reply with the start of each other panel, under the key of its rows. The page names it in <c>floorKey</c>.</summary>
    internal const string PanelStartsField = "panel_starts";

    private const string Signals = "instance_signals";
    private const string Members = "cluster_members";
    private const string Maintenance = "pending_maintenance";

    internal static bool Serves(string tool) => tool is Read or PostgresRead;

    /// <summary>Each panel's part of the run log. A first read asks AWS for all the events it keeps, and Azure and Google for a day.</summary>
    private static List<DataWindowFloor.FirstLook> Looks(bool isSqlServer, bool isAws, bool isAzure)
    {
        var events = isSqlServer ? "instance_cloud_events" : "pg_instance_events";
        var metrics = isSqlServer ? "instance_cloud_metrics" : "pg_instance_metrics";
        var state = isSqlServer ? "instance_cloud_state" : "pg_instance_cluster";
        var eventsBack = isAws ? CollectorWatchRules.MaxCatchup(events) : null;
        var looks = new List<DataWindowFloor.FirstLook>
        {
            new(Events, events, eventsBack ?? RdsEventsReader.MaxLookback),
            new(Signals, metrics, isSqlServer && isAws ? RdsCloudWatchReader.BackfillLimit : TimeSpan.Zero),
            new(Members, state, TimeSpan.Zero),
        };

        if (!isAzure)
        {
            looks.Add(new(Maintenance, state, TimeSpan.Zero, WholeRun: true));
        }

        return looks;
    }

    /// <summary>The start of every panel of <paramref name="tool"/>'s reply. A panel that nothing has read is absent.</summary>
    internal static async Task<IReadOnlyDictionary<string, DateTime>> ReadAsync(
        NpgsqlDataSource postgres, string tool, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        /* The provider comes from the stored server, because a short reply does not name it (#13314). */
        var isSqlServer = tool == Read;
        var facts = await DarlingEngineCapability.ReadServerEngineGateFactsAsync(postgres, serverId, cancellationToken);
        var isAzure = isSqlServer ? facts.Addresses?.IsAzureSql == true : MonitoredEngineKind.IsAzurePostgres(facts.EngineKind);
        var isAws = !isAzure && (isSqlServer ? facts.Addresses?.IsAwsRds == true : !MonitoredEngineKind.IsGooglePostgres(facts.EngineKind));
        return await DataWindowFloor.FirstLookStartsAsync(
            postgres, Looks(isSqlServer, isAws, isAzure), serverId, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
    }

    /// <summary>The events' start for the tool's own keys. Without a good run it is the coverage probe's answer, because the tool must not call such a window covered.</summary>
    internal static async Task<DateTime?> ProbeEventsAsync(
        NpgsqlDataSource postgres, bool isSqlServer, bool isAws, int serverId, string serverName, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        var looks = Looks(isSqlServer, isAws, isAzure: false).GetRange(0, 1);
        if (DarlingMcpWindowNotice.TestOnlyProbe is null
            && (await DataWindowFloor.FirstLookStartsAsync(postgres, looks, serverId, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken))
                .TryGetValue(Events, out var first))
        {
            return first;
        }

        return await DarlingMcpWindowNotice.Probe(postgres, looks[0].Table, serverName, start, end, cancellationToken);
    }
}
