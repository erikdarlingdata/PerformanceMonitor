/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The engine edition that Lite applies the Azure SQL Database master scope (<see cref="AzureMasterScope"/>, #4894)
/// by. The alert sweep, analysis, the overview card, the daily summary and the MCP reads all ask this one class.
///
/// <para>A live connection status that reports an edition wins and is remembered. Without one, the last known edition
/// is used: a live one from this run, else the stored one loaded by <see cref="Seed"/> (#2511). With neither, the
/// server stays unscoped. The first alert sweep after a start runs before the first connection check, and a failed
/// check writes a blank status, so the live edition alone left a master target unscoped in those sweeps.</para>
///
/// <para>Keyed by the storage server id (<see cref="StorageId"/>).</para>
/// </summary>
internal sealed class KnownEngineEditions
{
    /// <summary>
    /// How long the startup seed waits for the stored editions. Collection, the alert engine, the MCP server and the
    /// server list all start after the seed, so a read that stalls must not hold them up for longer than this.
    /// </summary>
    public static readonly TimeSpan StartupSeedLimit = TimeSpan.FromSeconds(10);

    private const string LogSource = "MasterScope";

    private readonly ConcurrentDictionary<int, int> _editions = new();

    /// <summary>
    /// Loads the stored editions, keyed by storage server id. An unknown stored edition is skipped, and an edition
    /// that a live status already reported is kept.
    /// </summary>
    public void Seed(IReadOnlyDictionary<int, int> storedEditions)
    {
        foreach (var (serverId, edition) in storedEditions)
        {
            if (edition != CollectorEngineCapability.UnknownEngineEdition)
            {
                _editions.TryAdd(serverId, edition);
            }
        }
    }

    /// <summary>
    /// Seeds the editions that <paramref name="readStoredEditions"/> returns, waiting at most <paramref name="limit"/>.
    /// True when the read answered within the limit.
    ///
    /// <para>Never throws, because a scope seed must not stop the start. A read that fails or runs past the limit is
    /// logged as a warning. A late read still seeds, because <see cref="Seed"/> never replaces an edition a live status
    /// reported. A late failure is logged too, so its exception is observed.</para>
    /// </summary>
    public async Task<bool> SeedFromStoreAsync(Func<Task<IReadOnlyDictionary<int, int>>> readStoredEditions, TimeSpan limit)
    {
        var clock = Stopwatch.StartNew();
        Task<IReadOnlyDictionary<int, int>> read;
        try
        {
            read = readStoredEditions();
        }
        catch (Exception ex)
        {
            AppLogger.Warn(LogSource, ReadFailedMessage(clock, ex));
            return false;
        }

        if (await Task.WhenAny(read, Task.Delay(limit)) == read)
        {
            return SeedFromRead(read, clock, afterTheLimit: false);
        }

        AppLogger.Warn(
            LogSource,
            $"The stored engine editions were not read within {limit.TotalSeconds.ToString("0.###", CultureInfo.InvariantCulture)} s, so the start goes on "
            + "without them. Until a connection check reads a server's edition, an Azure SQL Database master target is not scoped.");
        _ = read.ContinueWith(
            finished => SeedFromRead(finished, clock, afterTheLimit: true),
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
        return false;
    }

    /* Seeds a finished read, or logs why it failed. Reading the exception observes it, so a read that fails after the
       limit never surfaces as an unobserved task exception. */
    private bool SeedFromRead(Task<IReadOnlyDictionary<int, int>> read, Stopwatch clock, bool afterTheLimit)
    {
        if (!read.IsCompletedSuccessfully)
        {
            AppLogger.Warn(LogSource, ReadFailedMessage(clock, read.Exception?.GetBaseException()));
            return false;
        }

        Seed(read.Result);
        AppLogger.Info(
            LogSource,
            $"Read the stored engine edition of {read.Result.Count} server(s) {(afterTheLimit ? "after the limit, " : "")}in {clock.ElapsedMilliseconds} ms");
        return true;
    }

    private static string ReadFailedMessage(Stopwatch clock, Exception? ex) =>
        $"Could not read the stored engine editions after {clock.ElapsedMilliseconds} ms. Until a connection check reads a "
        + $"server's edition, an Azure SQL Database master target is not scoped: {ex?.Message ?? "the read was canceled"}";

    /// <summary>
    /// The edition to judge the server by. A known <paramref name="liveEdition"/> wins and is remembered. An unknown
    /// one (0) answers the remembered edition, or unknown when there is none.
    /// </summary>
    public int Resolve(int serverId, int liveEdition)
    {
        if (liveEdition != CollectorEngineCapability.UnknownEngineEdition)
        {
            _editions[serverId] = liveEdition;
            return liveEdition;
        }

        return _editions.TryGetValue(serverId, out var known) ? known : CollectorEngineCapability.UnknownEngineEdition;
    }

    /// <summary>Whether the configured server is an Azure SQL Database, by <see cref="Resolve"/>.</summary>
    public bool IsAzureSqlDatabase(ServerConnection server, int liveEdition) =>
        Resolve(StorageId(server), liveEdition) == CollectorEngineCapability.AzureSqlDatabaseEngineEdition;

    /// <summary>
    /// The databases whose blocking and deadlock events the configured server skips
    /// (<see cref="AzureMasterScope.SeparatelyMonitoredDatabases"/>). Self is identified by its configuration id.
    /// </summary>
    public IReadOnlyList<string> SeparatelyMonitoredDatabases(
        ServerConnection self, int liveEdition, IEnumerable<ServerConnection> servers) =>
        SeparatelyMonitoredDatabases(IsAzureSqlDatabase(self, liveEdition), self, servers);

    /// <summary>
    /// <see cref="AzureMasterScope.SeparatelyMonitoredDatabases"/> for a server whose edition the caller already knows.
    /// The long-query trace calls this so the trace and the alerts skip the same databases.
    /// </summary>
    public static IReadOnlyList<string> SeparatelyMonitoredDatabases(
        bool isAzureSqlDatabase, ServerConnection self, IEnumerable<ServerConnection> servers) =>
        AzureMasterScope.SeparatelyMonitoredDatabases(
            isAzureSqlDatabase,
            self.Id, self.ServerName, self.DatabaseName,
            AlertTargets(servers));

    /// <summary>
    /// The databases monitored as their own servers on an Azure SQL Database logical server: the same list for every
    /// registration of it. The long-query trace uses it to tell which databases a registration keeps its session in
    /// (<see cref="LongQueryTraceDatabases.KeptElsewhere"/>). The empty self id leaves none out.
    /// </summary>
    public static IReadOnlyList<string> SeparatelyMonitoredDatabasesOnServer(string host, IEnumerable<ServerConnection> servers) =>
        AzureMasterScope.SeparatelyMonitoredDatabases(
            isAzureSqlDb: true, selfId: string.Empty, host, database: null, AlertTargets(servers));

    private static IEnumerable<AlertTargetIdentity> AlertTargets(IEnumerable<ServerConnection> servers) =>
        servers.Select(t => new AlertTargetIdentity(t.Id, t.ServerName, t.DatabaseName, t.IsEnabled, t.ReadOnlyIntent));

    /// <summary>
    /// The analysis provider's answer for a storage server id: <see cref="SeparatelyMonitoredDatabases"/> for the
    /// configured server with that id, using <paramref name="liveEditionOf"/> (called with the configuration id).
    /// Null when no server has the id or the list is empty.
    /// </summary>
    public IReadOnlyList<string>? SeparatelyMonitoredDatabasesOrNull(
        int serverId, IReadOnlyList<ServerConnection> servers, Func<string, int> liveEditionOf)
    {
        var self = servers.FirstOrDefault(t => StorageId(t) == serverId);
        if (self is null) return null;
        var list = SeparatelyMonitoredDatabases(self, liveEditionOf(self.Id), servers);
        return list.Count > 0 ? list : null;
    }

    /// <summary>The storage server id of a configured server: the id the collector stores its rows under.</summary>
    public static int StorageId(ServerConnection server) =>
        RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
}
