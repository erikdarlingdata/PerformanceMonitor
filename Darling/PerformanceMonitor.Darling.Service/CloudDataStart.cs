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

    private static string EventsTable(bool isSqlServer) => isSqlServer ? "instance_cloud_events" : "pg_instance_events";

    private static async Task<TimeSpan> EventsBackAsync(NpgsqlDataSource postgres, bool isSqlServer, bool isAws, int serverId, CancellationToken cancellationToken) =>
        (await CloudEventsFirstLook.ReadAsync(postgres, serverId, EventsTable(isSqlServer), isAws, StorageCommandDeadlines.McpReadSeconds, cancellationToken))?.LookBack
        ?? CloudEventsFirstLook.ShortLook;

    internal static bool Serves(string tool) => tool is Read or PostgresRead;

    /// <summary>Each panel's part of the run log. <paramref name="eventsBack"/> is how far back the first events read asked.</summary>
    private static List<DataWindowFloor.FirstLook> Looks(bool isSqlServer, bool isAws, bool isAzure, TimeSpan eventsBack)
    {
        var events = EventsTable(isSqlServer);
        var metrics = isSqlServer ? "instance_cloud_metrics" : "pg_instance_metrics";
        var state = isSqlServer ? "instance_cloud_state" : "pg_instance_cluster";
        var looks = new List<DataWindowFloor.FirstLook>
        {
            new(Events, events, eventsBack),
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
        var (isAws, isAzure) = await CloudEventsFirstLook.ProviderAsync(postgres, serverId, isSqlServer, StorageCommandDeadlines.McpReadSeconds, cancellationToken);
        var eventsBack = await EventsBackAsync(postgres, isSqlServer, isAws, serverId, cancellationToken);
        var starts = new Dictionary<string, DateTime>(await DataWindowFloor.FirstLookStartsAsync(
            postgres, Looks(isSqlServer, isAws, isAzure, eventsBack), serverId, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken), StringComparer.Ordinal);
        /* #13345: the provider's answer is shared, so a row can be read before the run that stored it. */
        if (starts.TryGetValue(Members, out var members) && members > start
            && await FirstObservedAsync(postgres, isSqlServer, serverId, cancellationToken) is { } observed && observed < members)
        {
            starts[Members] = observed;
        }

        return starts;
    }

    /// <summary>When the provider was asked for the oldest stored snapshot, or null when none is stored.</summary>
    private static async Task<DateTime?> FirstObservedAsync(NpgsqlDataSource postgres, bool isSqlServer, int serverId, CancellationToken cancellationToken)
    {
        /* The names come from the collector definitions, never from a caller. */
        var table = "collect." + (isSqlServer ? InstanceCloudStateCollector.Instance.TargetTable : PgInstanceClusterCollector.Instance.TargetTable);
        await using var command = postgres.CreateCommand($"""
            SELECT MIN(observed_time) FROM {table}
            WHERE server_id = $1 AND collection_time = (SELECT collection_time FROM {table} WHERE server_id = $1 ORDER BY collection_time LIMIT 1)
            """);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        return await command.ExecuteScalarAsync(cancellationToken) is DateTime at ? DateTime.SpecifyKind(at, DateTimeKind.Utc) : null;
    }

    /// <summary>The events' start for the tool's own keys. Without a good run it is the coverage probe's answer, because the tool must not call such a window covered.</summary>
    internal static async Task<DateTime?> ProbeEventsAsync(
        NpgsqlDataSource postgres, bool isSqlServer, bool isAws, int serverId, string serverName, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        if (DarlingMcpWindowNotice.TestOnlyProbe is null
            && (await DataWindowFloor.FirstLookStartsAsync(
                    postgres, [new(Events, EventsTable(isSqlServer), await EventsBackAsync(postgres, isSqlServer, isAws, serverId, cancellationToken))], serverId, start, end, StorageCommandDeadlines.McpReadSeconds, cancellationToken))
                .TryGetValue(Events, out var first))
        {
            return first;
        }

        return await DarlingMcpWindowNotice.Probe(postgres, EventsTable(isSqlServer), serverName, start, end, cancellationToken);
    }
}
