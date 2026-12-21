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
/// Assembles the FinOps Server Inventory rows: one per listed server, read live or, when that fails, built from the newest
/// collected <c>server_properties</c> row (marked <see cref="ServerPropertyRow.IsLastKnown"/>), with the collected overlay on top.
/// A server with neither a live answer nor a collected row is left out, and <see cref="EmptyText"/> says so when the grid empties.
/// The overlay read and merge are guarded: a failure is logged, the rows still come back marked
/// <see cref="ServerPropertyRow.OverlayReadFailed"/>, and an empty cell reads "Could not read", never "Not collected".
/// Rows come from the monitor's own list, so a removed server whose rows retention has not purged never appears.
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

    /// <summary>What <see cref="BuildAsync"/> produced: the rows, and the counts behind the sentence an empty grid shows.</summary>
    /// <param name="Rows">One row per server that answered live or had a collected row, in list order.</param>
    /// <param name="ListedServers">The servers the monitor lists.</param>
    /// <param name="UnreadableServers">The servers left out because their collected read threw after the live read failed.</param>
    /// <param name="OverlayReadFailed">True when the fleet-wide overlay read threw, which marks every row
    /// <see cref="ServerPropertyRow.OverlayReadFailed"/>.</param>
    internal sealed record InventoryBuild(List<ServerPropertyRow> Rows, int ListedServers, int UnreadableServers, bool OverlayReadFailed = false)
    {
        /// <summary>The sentence under the grid when it has no row, or null when it has rows.</summary>
        public string? EmptyText => Rows.Count == 0 ? FinOpsServerInventory.EmptyText(ListedServers, UnreadableServers) : null;
    }

    /// <summary>
    /// The inventory rows for <paramref name="servers"/>, in list order, with the counts behind the empty sentence. A failed live read
    /// falls back to the collected row, marked last known. No collected row, or a throwing read, leaves the server out. A failing
    /// overlay read or merge is logged and marks the rows it failed for.
    /// </summary>
    /// <param name="servers">The servers the monitor lists. Only these can produce a row.</param>
    /// <param name="readLive">One server's live properties (a network call to the monitored server).</param>
    /// <param name="readCollected">One server's newest collected <c>server_properties</c> row, or null when the store holds none.</param>
    /// <param name="readCollectedMetrics">The fleet-wide collected overlay, keyed by the storage-name hash id.</param>
    /// <param name="readClock">One server's own clock, which its Last Updated cell reads in Server Time. Null leaves a live row
    /// without one and a last-known row with the clock its collected row recorded.</param>
    /// <param name="readStatus">One server's connection status, as the sidebar shows it. A server left out for want of a collected
    /// row is logged with it (#9769). Null logs the live read's own failure alone.</param>
    public static async Task<InventoryBuild> BuildAsync(
        IEnumerable<ServerConnection> servers,
        Func<ServerConnection, Task<ServerPropertyRow>> readLive,
        Func<ServerConnection, Task<ServerPropertiesRow?>> readCollected,
        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> readCollectedMetrics,
        Func<ServerConnection, Task<ServerClock>>? readClock = null,
        Func<ServerConnection, ServerConnectionStatus?>? readStatus = null)
    {
        var (fleetMetrics, overlayReadFailed) = await TryReadCollectedMetricsAsync(readCollectedMetrics);

        var tasks = servers.Select(async server =>
        {
            ServerPropertyRow? item;
            try
            {
                item = await readLive(server);
            }
            catch (Exception ex)
            {
                AppLogger.Error("FinOps", $"Failed to query {server.DisplayName}: {ex.Message}", ex);
                var (lastKnown, readFailed) = await ReadLastKnownAsync(server, readCollected, ex, readStatus?.Invoke(server));
                if (lastKnown == null) return (Row: (ServerPropertyRow?)null, ReadFailed: readFailed);
                item = lastKnown;
            }

            item.ServerName = server.DisplayName;
            item.MonthlyCost = server.MonthlyCostUsd;
            item.StorageServerId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

            /* The row's own server's clock, guarded on its own (see StampClockAsync), so a failed read costs the row nothing else. */
            if (readClock != null) await StampClockAsync(item, server, readClock);

            /* Step 2: lay this server's collected metrics from the fleet-wide read on top. Guarded on its
               own (see ApplyCollectedMetrics), so it cannot cost the row above its place. The row keeps the storage
               total its own read brought beside the overlay's, for a re-read whose overlay has none (see
               ReapplyCollectedMetrics). */
            item.OwnStorageTotalGb = item.StorageTotalGb;
            item.OverlayReadFailed = overlayReadFailed;
            ApplyCollectedMetrics(item, server, fleetMetrics);

            return (Row: item, ReadFailed: false);
        });

        var results = await Task.WhenAll(tasks);
        return new InventoryBuild(
            results.Where(r => r.Row != null).Select(r => r.Row!).ToList(),
            ListedServers: results.Length,
            UnreadableServers: results.Count(r => r.ReadFailed),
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
        catch (Exception ex)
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
    /// A last-known inventory row from a collected <c>server_properties</c> row. The collector stores no host OS, start time or AG
    /// replica role, so those stay blank, and a 0 socket or core count reads blank. A row with no CPU count and no memory was stored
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
        catch (Exception ex)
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
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to read collected server metrics; the Server Inventory overlay stays blank: {ex.Message}", ex);
            return (new Dictionary<int, LocalDataService.ServerMetricsRow>(), true);
        }
    }

    /// <summary>
    /// Lays a newer fleet overlay onto rows already built, each found by its <see cref="ServerPropertyRow.StorageServerId"/>. It reads
    /// nothing itself, and every row is marked with <paramref name="readFailed"/>.
    /// After a good read the entry's average CPU, idle database count, verdict and score replace the row's, a missing one included.
    /// The storage total is the entry's, or <see cref="ServerPropertyRow.OwnStorageTotalGb"/> when the entry has none. A server with
    /// no entry is laid as one whose entry holds nothing.
    /// After a failed read the overlay is empty, so no value is taken off a row and a cell with no value reads "Could not read".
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
        }
        catch (Exception ex)
        {
            AppLogger.Error("FinOps", $"Failed to overlay collected metrics for {server.DisplayName}: {ex.Message}", ex);
            item.OverlayReadFailed = true;
        }
    }
}
