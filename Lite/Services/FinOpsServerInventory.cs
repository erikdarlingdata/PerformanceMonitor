/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Builds the FinOps Server Inventory rows: live, or else the newest collected <c>server_properties</c> row (marked
/// <see cref="ServerPropertyRow.IsLastKnown"/>), plus the collected overlay. A failed overlay is logged and marks the rows
/// <see cref="ServerPropertyRow.OverlayReadFailed"/>, so an empty cell reads "Could not read", never "Not collected".
/// Rows come from the monitor's own list, so a removed server with unpurged rows never appears.
/// </summary>
internal static class FinOpsServerInventory
{
    /// <summary>
    /// What the grid says when it is empty. With no server listed, nothing was collected. Otherwise every listed server's live read
    /// failed and no collected row stood in: the store holds none, or for <paramref name="unreadableServers"/> of them the collected
    /// read threw, which the sentence says.
    /// </summary>
    internal static string EmptyText(int listedServers, int unreadableServers)
    {
        if (listedServers == 0) return "No server property data collected yet";

        var servers = CountText.Plural(listedServers, "server");
        if (unreadableServers == 0)
            return $"{servers} could not be reached and {(listedServers == 1 ? "has" : "have")} no collected properties yet";
        if (unreadableServers >= listedServers)
            return $"{servers} could not be reached and {(listedServers == 1 ? "its" : "their")} collected properties could not be read";

        var none = listedServers - unreadableServers;
        return $"{servers} could not be reached: the collected properties of {unreadableServers} could not be read and {none} {(none == 1 ? "has" : "have")} none yet";
    }

    /// <summary>A listed server and every saved setting its connection string is built from. The password is not in servers.json, so a
    /// change of it alone is not seen.</summary>
    internal sealed record ListedConnection(
        string Id, string ServerName, string? DatabaseName, bool ReadOnlyIntent, bool MultiSubnetFailover, string EncryptMode,
        bool TrustServerCertificate, string AuthenticationType, string? AzureClientId, string? ManagedIdentityClientId, string? CredentialProfileId, bool HostConfirmed);

    internal static HashSet<ListedConnection> ConnectionsOf(IEnumerable<ServerConnection> servers, Func<ServerConnection, bool> hostConfirmed) =>
        servers.Select(s => new ListedConnection(
            s.Id, s.ServerName, s.DatabaseName, s.ReadOnlyIntent, s.MultiSubnetFailover, s.EncryptMode,
            s.TrustServerCertificate, s.AuthenticationType, s.AzureClientId, s.ManagedIdentityClientId, s.CredentialProfileId, hostConfirmed(s))).ToHashSet();

    /// <summary>
    /// Takes the rows of servers that are not in <paramref name="servers"/> out of <paramref name="rows"/>, and gives the others the name and
    /// cost of the list. True when that changed something. It adds no row: a new server's needs a read.
    /// </summary>
    internal static bool FollowServerList(List<ServerPropertyRow> rows, IReadOnlyCollection<ServerConnection> servers)
    {
        var names = SharedNamesOf(servers);
        var listed = servers.ToLookup(RemoteCollectorService.GetServerId);
        /* A hand-edited servers.json can list one server twice. It has as many rows as entries. */
        var entries = listed.ToDictionary(server => server.Key, server => server.Count());
        var changed = rows.RemoveAll(row => !entries.TryGetValue(row.StorageServerId, out var left) || (entries[row.StorageServerId] = left - 1) < 0) > 0;
        foreach (var row in rows)
        {
            if (listed[row.StorageServerId].ToList() is not [var server]) continue;
            var before = (row.ServerName, row.MonthlyCost);
            row.ServerName = names.LabelOf(row.StorageServerId, server.DisplayName);
            row.MonthlyCost = server.MonthlyCostUsd;
            changed |= before != (row.ServerName, row.MonthlyCost);
        }

        return changed;
    }

    /// <summary>The names the rows show: the display name, with the address when another listed server has that name (#14157).</summary>
    private static SharedServerNames SharedNamesOf(IEnumerable<ServerConnection> servers) => ServerConnection.SharedNames(servers, s => s.DisplayName);

    /// <summary>What <see cref="BuildAsync"/> produced: the rows, and the counts behind the sentence an empty grid shows.</summary>
    /// <param name="Rows">One row per server that answered live or had a collected row, in list order.</param>
    /// <param name="ListedServers">The servers the monitor lists.</param>
    /// <param name="UnreadableIds">The ids of the servers left out because their collected read threw after the live read failed.</param>
    /// <param name="OverlayReadFailed">True when the fleet-wide overlay read threw, which marks every row
    /// <see cref="ServerPropertyRow.OverlayReadFailed"/>.</param>
    internal sealed record InventoryBuild(List<ServerPropertyRow> Rows, int ListedServers, HashSet<string> UnreadableIds, bool OverlayReadFailed = false)
    {
        public int UnreadableServers => UnreadableIds.Count;

        /// <summary>The sentence under the grid when it has no row, or null when it has rows.</summary>
        public string? EmptyText => Rows.Count == 0 ? FinOpsServerInventory.EmptyText(ListedServers, UnreadableServers) : null;
    }

    /// <summary>
    /// The inventory rows for <paramref name="servers"/>, in list order, with the counts behind the empty sentence. A server with
    /// neither a live read nor a collected row is left out. A failing overlay marks its rows. The overlay read and the servers' reads
    /// start together (#14010), and the rows are put together when all of them have ended.
    /// </summary>
    /// <param name="servers">The servers the monitor lists. Only these can produce a row.</param>
    /// <param name="readLive">One server's live properties (a network call to the monitored server).</param>
    /// <param name="readCollected">One server's newest collected <c>server_properties</c> row, or null when the store holds none.</param>
    /// <param name="readCollectedMetrics">The fleet-wide collected overlay, keyed by the storage-name hash id.</param>
    /// <param name="readClock">One server's own clock for Last Updated in Server Time. Null leaves a live row without one and a
    /// last-known row with the clock its collected row recorded.</param>
    /// <param name="readStatus">One server's connection status, logged with a server left out for want of a collected row (#9769).
    /// Null logs the live read's failure alone.</param>
    public static async Task<InventoryBuild> BuildAsync(
        IReadOnlyCollection<ServerConnection> servers,
        Func<ServerConnection, Task<ServerPropertyRow>> readLive,
        Func<ServerConnection, Task<ServerPropertiesRow?>> readCollected,
        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> readCollectedMetrics,
        Func<ServerConnection, Task<ServerClock>>? readClock = null,
        Func<ServerConnection, ServerConnectionStatus?>? readStatus = null)
    {
        var names = SharedNamesOf(servers);
        var overlayRead = TryReadCollectedMetricsAsync(readCollectedMetrics);

        var serverReads = Task.WhenAll(servers.Select(async server =>
        {
            ServerPropertyRow? item;
            try
            {
                item = await readLive(server);
            }
            catch (Exception ex) when (!ReadScope.IsCancelled)
            {
                AppLogger.Error("FinOps", $"Failed to query {server.DisplayName}: {ex.Message}", ex);
                var (lastKnown, readFailed) = await ReadLastKnownAsync(server, readCollected, ex, readStatus?.Invoke(server));
                if (lastKnown == null) return (Server: server, Row: (ServerPropertyRow?)null, UnreadableId: readFailed ? server.Id : null);
                item = lastKnown;
            }

            item.StorageServerId = RemoteCollectorService.GetServerId(server);
            item.ServerName = names.LabelOf(item.StorageServerId, server.DisplayName);
            item.MonthlyCost = server.MonthlyCostUsd;

            /* The row's own server's clock, guarded on its own (see StampClockAsync), so a failed read costs the row nothing else. */
            if (readClock != null) await StampClockAsync(item, server, readClock);

            return (Server: server, Row: item, UnreadableId: (string?)null);
        }));

        /* Waits for both also when one throws, so a stopped page leaves no read whose failure nobody sees. */
        await Task.WhenAll(overlayRead, serverReads);
        var (fleetMetrics, overlayReadFailed) = await overlayRead;
        var results = await serverReads;

        foreach (var (server, item, _) in results)
        {
            if (item == null) continue;

            /* Step 2: lay this server's collected metrics from the fleet-wide read on top. Guarded on its
               own (see ApplyCollectedMetrics), so it cannot cost the row above its place. The row keeps the storage
               total its own read brought beside the overlay's, for a re-read whose overlay has none (see
               ReapplyCollectedMetrics). */
            item.OwnStorageTotalGb = item.StorageTotalGb;
            item.OverlayReadFailed = overlayReadFailed;
            ApplyCollectedMetrics(item, server, fleetMetrics);
        }

        return new InventoryBuild(
            results.Where(r => r.Row != null).Select(r => r.Row!).ToList(),
            ListedServers: results.Length,
            UnreadableIds: results.Where(r => r.UnreadableId != null).Select(r => r.UnreadableId!).ToHashSet(),
            OverlayReadFailed: overlayReadFailed);
    }

    /// <summary>
    /// The last-known row for a server whose live read failed: its newest collected properties, or no row when the store holds none
    /// (<c>ReadFailed</c> false) or the read throws (<c>ReadFailed</c> true). The throw never propagates. The log says why a left-out
    /// server has no row (<see cref="NoCollectedPropertiesReason"/>, #9769).
    /// </summary>
    internal static async Task<(ServerPropertyRow? Row, bool ReadFailed)> ReadLastKnownAsync(
        ServerConnection server,
        Func<ServerConnection, Task<ServerPropertiesRow?>> readCollected,
        Exception? liveFailure = null,
        ServerConnectionStatus? status = null)
    {
        try
        {
            var collected = await readCollected(server);
            if (collected == null)
            {
                AppLogger.Warn("FinOps", $"{server.DisplayName} has no collected server properties to show in its place, so it is left out of the Server Inventory. {NoCollectedPropertiesReason(liveFailure, status)}".TrimEnd());
                return (null, false);
            }
            return (FromCollected(collected), false);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Error("FinOps", $"Failed to read the collected server properties for {server.DisplayName}, so it is left out of the Server Inventory: {ex.Message}", ex);
            return (null, true);
        }
    }

    /// <summary>
    /// Why a server whose live read failed has no collected properties either (#9769), in the connection log's words. An unconfirmed
    /// host gives the live refusal (<see cref="ServerHostNotConfirmedException"/>). A server the check found down gives
    /// <see cref="ServerConnectionStatus.UnreachableReason"/>. One found online says nothing is stored yet. Otherwise the live
    /// failure. Empty when neither is known.
    /// </summary>
    internal static string NoCollectedPropertiesReason(Exception? liveFailure, ServerConnectionStatus? status)
    {
        if (status?.IsOnline == true)
        {
            return liveFailure == null
                ? "Lite has connected to it but has not collected its server properties yet."
                : $"Lite has connected to it but has not collected its server properties yet. Its live read failed: {liveFailure.Message}";
        }

        var lastError = liveFailure is ServerHostNotConfirmedException
            ? liveFailure.Message
            : status?.IsOnline == false
                ? status.UnreachableReason ?? status.ErrorMessage
                : null;
        lastError ??= liveFailure?.Message;

        return string.IsNullOrWhiteSpace(lastError) ? "" : $"Lite is not connected to it: {lastError}";
    }

    /// <summary>
    /// A last-known inventory row from a collected <c>server_properties</c> row. The collector stores no host OS or start time, and
    /// the role comes from the overlay's newest snapshot, so those start blank, and a 0 socket or core count reads blank. A row with no CPU count and no memory was stored
    /// when the login was denied the hardware read, so it carries <see cref="LocalDataService.HardwareUnavailableNote"/>. Last Updated
    /// is the collection time in UTC, read in the collected row's recorded clock (none when it has no UTC offset).
    /// </summary>
    internal static ServerPropertyRow FromCollected(ServerPropertiesRow collected)
    {
        var level = string.IsNullOrEmpty(collected.ProductUpdateLevel) ? collected.ProductLevel : collected.ProductUpdateLevel;
        var hardwareDenied = collected.CpuCount == 0 && collected.PhysicalMemoryMb == 0;
        return new ServerPropertyRow
        {
            HardwareUnavailableReason = hardwareDenied ? LocalDataService.HardwareUnavailableNote : null,
            Edition = collected.Edition,
            ProductVersion = string.IsNullOrEmpty(collected.ProductVersion) || string.IsNullOrEmpty(level)
                ? collected.ProductVersion
                : $"{collected.ProductVersion} - {level}",
            ProductLevel = collected.ProductLevel,
            ProductUpdateLevel = collected.ProductUpdateLevel,
            EngineEdition = collected.EngineEdition,
            CpuCount = collected.CpuCount,
            PhysicalMemoryMb = collected.PhysicalMemoryMb,
            SocketCount = collected.SocketCount == 0 ? null : collected.SocketCount,
            CoresPerSocket = collected.CoresPerSocket == 0 ? null : collected.CoresPerSocket,
            IsHadrEnabled = collected.IsHadrEnabled,
            IsClustered = collected.IsClustered,
            AgReplicaRole = "",
            IsLastKnown = true,
            LastUpdated = DateTime.SpecifyKind(collected.CollectionTime, DateTimeKind.Utc),
            Clock = collected.UtcOffsetMinutes.HasValue ? ServerClock.Resolve(collected.TimeZoneId, collected.UtcOffsetMinutes) : null,
        };
    }

    /// <summary>
    /// Gives <paramref name="item"/> its server's clock from <paramref name="readClock"/>. A read that throws is logged and never
    /// propagates: the row keeps the clock it has, and with none its Last Updated reads the active tab's clock.
    /// </summary>
    internal static async Task StampClockAsync(ServerPropertyRow item, ServerConnection server, Func<ServerConnection, Task<ServerClock>> readClock)
    {
        try
        {
            item.Clock = await readClock(server);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Error("FinOps", $"Failed to read the clock of {server.DisplayName}, so its Last Updated is not shown on its own clock: {ex.Message}", ex);
        }
    }

    /// <summary>
    /// The fleet-wide collected overlay, or an empty one when the read throws (an unreadable or
    /// not-yet-populated store). The throw is logged, never swallowed silently and never propagated.
    /// </summary>
    internal static async Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>> ReadCollectedMetricsAsync(
        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> readCollectedMetrics) =>
        (await TryReadCollectedMetricsAsync(readCollectedMetrics)).Overlay;

    /// <summary>
    /// The fleet-wide collected overlay and whether its read failed: an empty overlay and true when the read throws, which is
    /// logged and never propagated. The caller marks its rows with the flag, so an empty cell says the read failed.
    /// </summary>
    internal static async Task<(IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow> Overlay, bool Failed)> TryReadCollectedMetricsAsync(
        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> readCollectedMetrics)
    {
        try
        {
            return (await readCollectedMetrics(), false);
        }
        catch (Exception ex) when (!ReadScope.IsCancelled)
        {
            AppLogger.Error("FinOps", $"Failed to read collected server metrics; the Server Inventory overlay stays blank: {ex.Message}", ex);
            return (new Dictionary<int, LocalDataService.ServerMetricsRow>(), true);
        }
    }

    /// <summary>
    /// Lays a newer fleet overlay onto built rows, matched by <see cref="ServerPropertyRow.StorageServerId"/>, marking each with
    /// <paramref name="readFailed"/>. After a good read the entry's values replace the row's, missing ones included, but the storage
    /// total falls back to <see cref="ServerPropertyRow.OwnStorageTotalGb"/>. After a failed read no value is taken off a row.
    /// </summary>
    internal static void ReapplyCollectedMetrics(
        IEnumerable<ServerPropertyRow> rows,
        IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow> fleetMetrics,
        bool readFailed = false)
    {
        foreach (var item in rows)
        {
            item.OverlayReadFailed = readFailed;
            if (readFailed) continue;

            /* A server with no entry gets the empty one: every value null. */
            fleetMetrics.TryGetValue(item.StorageServerId, out var row);

            item.AvgCpuPct = row.AvgCpuPct;
            item.StorageTotalGb = row.StorageTotalGb ?? item.OwnStorageTotalGb;
            item.IdleDbCount = row.IdleDbCount;
            item.ProvisioningStatus = row.ProvisioningStatus;
            item.HealthScore = row.HealthScore;
            ApplyNewerAgRole(item, row);
        }
    }

    /// <summary>A row's own read says the role of its time, so only a later snapshot replaces it (#13616). A verdict that
    /// went by the other role is not shown beside it.</summary>
    private static void ApplyNewerAgRole(ServerPropertyRow item, LocalDataService.ServerMetricsRow row)
    {
        if (row.AgRole is { Role: { } role, AtUtc: var at } && at >= item.LastUpdated) item.AgReplicaRole = role;

        /* #13748: the row's own read has the role in the local group only. A link snapshot of the hour before it says the rest. */
        if (row.ForwarderAtUtc is { } linkAt && linkAt >= item.LastUpdated?.AddHours(-1)
            && string.Equals(item.AgReplicaRole, "Primary", StringComparison.OrdinalIgnoreCase))
        {
            item.AgReplicaRole = DistributedGroupRole.SecondaryRole;
        }

        /* The row's own read is newer than the stored role after a failover, until the next snapshot is stored. A row with no role says nothing. */
        if (item.ProvisioningStatus is not (null or ProvisioningVerdict.NotApplicable)
            && !string.IsNullOrEmpty(item.AgReplicaRole)
            && row.VerdictRole is { } judgedAs
            && ProvisioningVerdict.IsSecondaryReplicaRole(judgedAs) != ProvisioningVerdict.IsSecondaryReplicaRole(item.AgReplicaRole))
        {
            item.ProvisioningStatus = ProvisioningVerdict.NotJudgedRoleChanged;
        }
    }

    /// <summary>
    /// Lays one server's collected metrics onto its row. A server with no entry keeps the row. Every lookup finishes before the first
    /// assignment, so a failure leaves the overlay unapplied, never half applied. It is logged, marks the row
    /// <see cref="ServerPropertyRow.OverlayReadFailed"/> and never propagates.
    /// </summary>
    internal static void ApplyCollectedMetrics(
        ServerPropertyRow item,
        ServerConnection server,
        IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow> fleetMetrics)
    {
        try
        {
            var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
            if (!fleetMetrics.TryGetValue(serverId, out var row)) return;

            if (row.AvgCpuPct.HasValue) item.AvgCpuPct = row.AvgCpuPct;
            if (row.StorageTotalGb.HasValue) item.StorageTotalGb = row.StorageTotalGb;
            if (row.IdleDbCount.HasValue) item.IdleDbCount = row.IdleDbCount;
            if (row.ProvisioningStatus != null) item.ProvisioningStatus = row.ProvisioningStatus;
            if (row.HealthScore.HasValue) item.HealthScore = row.HealthScore;
            ApplyNewerAgRole(item, row);
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to overlay collected metrics for {server.DisplayName}: {ex.Message}", ex);
            item.OverlayReadFailed = true;
        }
    }
}
