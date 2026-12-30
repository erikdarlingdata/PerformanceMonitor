/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The FinOps Server Inventory's collected overlay is an optional extra that had never run on a real store
/// (its read was driven from a table nothing fills), so it must never be able to cost the grid a row or break
/// the tab. These pin that through the same assembly path the tab uses, with a failure planted at each place
/// the overlay can fail: its read, and its per-server merge.
///
/// <para>They also pin which servers can appear at all: the inventory is built from the monitor's own list, so
/// a server that was removed from the monitor — whose collected rows stay in the store until retention purges
/// them, and so stay in the overlay's read — never shows up.</para>
///
/// <para>And they pin what a server the live read cannot reach gets: its newest collected <c>server_properties</c>
/// row, marked last known with that row's collection time and carrying its overlay, or no row at all when the
/// store holds nothing for it. The sentence under an empty grid says which of those emptied it.</para>
///
/// <para>Collection <c>app-logger-statics</c>: the log assertions drain the process-wide buffer, which the
/// other tests that do the same share.</para>
/// </summary>
[Collection("app-logger-statics")]
[Trait("Stage", "Guard")]
public sealed class FinOpsServerInventoryTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteFinOpsInv_" + Guid.NewGuid().ToString("N")[..8]);

    public FinOpsServerInventoryTests() => Directory.CreateDirectory(_tempDir);

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); } catch { }
    }

    private static ServerConnection Server(string name) => new()
    {
        Id = Guid.NewGuid().ToString(),
        ServerName = name,
        DisplayName = name + " (display)",
        MonthlyCostUsd = 100m,
    };

    private static int IdOf(ServerConnection server) =>
        RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

    private static Task<ServerPropertyRow> Live(ServerConnection server) =>
        Task.FromResult(new ServerPropertyRow { Edition = "Enterprise Edition", CpuCount = 8 });

    /// <summary>A store with no collected row for any server.</summary>
    private static Task<ServerPropertiesRow?> NoCollected(ServerConnection server) =>
        Task.FromResult<ServerPropertiesRow?>(null);

    private static readonly DateTime CollectedAtUtc = new(2026, 11, 7, 9, 30, 0, DateTimeKind.Utc);

    /// <summary>A collected row as <c>GetLatestServerPropertiesAsync</c> returns one, with every inventory column filled.</summary>
    private static ServerPropertiesRow Collected() => new()
    {
        Edition = "Standard Edition (64-bit)",
        ProductVersion = "15.0.4345.5",
        ProductLevel = "RTM",
        ProductUpdateLevel = "CU25",
        EngineEdition = 2,
        CpuCount = 4,
        PhysicalMemoryMb = 32768,
        SocketCount = 1,
        CoresPerSocket = 4,
        IsHadrEnabled = true,
        IsClustered = false,
        CollectionTime = CollectedAtUtc,
    };

    private static void AssertOverlayBlank(ServerPropertyRow row)
    {
        Assert.Null(row.AvgCpuPct);
        Assert.Null(row.StorageTotalGb);
        Assert.Null(row.IdleDbCount);
        Assert.Null(row.ProvisioningStatus);
    }

    /// <summary>A server with no monthly cost has empty cost cells, and a server with one keeps both figures.</summary>
    /// <summary>#14157: two servers with one display name each show their address, after a load and after a list change.</summary>
    [Fact]
    public async Task ServersThatShareADisplayName_ShowTheirAddress_AndAnUnchangedListChangesNothing()
    {
        var a = Server("sql-a.example.com");
        var b = Server("sql-b.example.com");
        var billing = Server("sql-c.example.com");
        a.DisplayName = b.DisplayName = "Sales Reporting";
        billing.DisplayName = "Billing";

        var rows = (await FinOpsServerInventory.BuildAsync(new[] { a, b, billing }, Live, NoCollected, () => Overlay(new()))).Rows;

        Assert.Contains("sql-a.example.com", rows[0].ServerName);
        Assert.Contains("sql-b.example.com", rows[1].ServerName);
        Assert.Equal("Billing", rows[2].ServerName);

        Assert.False(FinOpsServerInventory.FollowServerList(rows, new[] { a, b, billing }));
        Assert.True(FinOpsServerInventory.FollowServerList(rows, new[] { a, billing }));
        Assert.Equal(new[] { "Sales Reporting", "Billing" }, rows.Select(r => r.ServerName));
    }

    [Fact]
    public void InventoryCost_WithNoMonthlyCostSet_IsEmpty()
    {
        var unset = new ServerPropertyRow { MonthlyCost = 0m };
        Assert.Equal((decimal?)null, unset.MonthlyCost);
        Assert.Equal((decimal?)null, unset.AnnualCost);

        var set = new ServerPropertyRow { MonthlyCost = 100m };
        Assert.Equal(100m, set.MonthlyCost);
        Assert.Equal(1200m, set.AnnualCost);
    }

    /// <summary>A planted throw in the overlay's read - thrown before the read returns a task, and from a
    /// faulted task - leaves every server's overlay blank, logs it, and still returns every live row.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailingOverlayRead_LeavesTheOverlayBlank_AndEveryLiveRowStillComesBack(bool faultsTheTask)
    {
        var first = Server("inv-read-first");
        var second = Server("inv-read-second");

        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> failingRead = faultsTheTask
            ? () => Task.FromException<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(new InvalidOperationException("planted overlay read failure"))
            : () => throw new InvalidOperationException("planted overlay read failure");

        AppLogger.DrainBufferedLines();
        var build = await FinOpsServerInventory.BuildAsync(new[] { first, second }, Live, NoCollected, failingRead);
        var rows = build.Rows;
        var log = AppLogger.DrainBufferedLines();

        Assert.Equal(new[] { first.DisplayName, second.DisplayName }, rows.Select(r => r.ServerName));
        Assert.All(rows, AssertOverlayBlank);
        /* The read failed, so the cell cannot say the server was not collected: the store may hold a verdict. */
        Assert.All(rows, r => Assert.Equal("Could not read", r.ProvisioningDisplay));
        Assert.All(rows, r => Assert.Equal(100m, r.MonthlyCost));
        Assert.Contains(log, l => l.Contains("[FinOps]", StringComparison.Ordinal)
            && l.Contains("planted overlay read failure", StringComparison.Ordinal)
            && l.Contains("overlay stays blank", StringComparison.Ordinal));
    }

    /// <summary>#14010: the servers are asked while the store read still runs, the last-known and clock reads included. The rows wait for that
    /// read, keep the list's order and take its figures, or its failure.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheServersAreAsked_WhileTheOverlayReadRuns(bool overlayFails)
    {
        var offline = Server("inv-side-offline");
        var healthy = Server("inv-side-healthy");
        var overlay = new TaskCompletionSource<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>();
        var asked = new List<string>();

        var build = FinOpsServerInventory.BuildAsync(
            new[] { offline, healthy },
            server =>
            {
                asked.Add("live " + server.ServerName);
                return server == offline ? throw new InvalidOperationException("planted live failure") : Live(server);
            },
            server =>
            {
                asked.Add("collected " + server.ServerName);
                return Task.FromResult<ServerPropertiesRow?>(Collected());
            },
            () => overlay.Task,
            server =>
            {
                asked.Add("clock " + server.ServerName);
                return Task.FromResult(ServerClock.Resolve(null, 60));
            });

        Assert.Equal(
            ["live inv-side-offline", "collected inv-side-offline", "clock inv-side-offline", "live inv-side-healthy", "clock inv-side-healthy"],
            asked);
        Assert.False(build.IsCompleted);

        if (overlayFails)
        {
            overlay.SetException(new InvalidOperationException("planted overlay read failure"));
        }
        else
        {
            overlay.SetResult(new Dictionary<int, LocalDataService.ServerMetricsRow>
            {
                [IdOf(offline)] = new(AvgCpuPct: 11m, StorageTotalGb: 1m, IdleDbCount: 1, ProvisioningStatus: "right_sized"),
                [IdOf(healthy)] = new(AvgCpuPct: 22m, StorageTotalGb: 2m, IdleDbCount: 2, ProvisioningStatus: "right_sized"),
            });
        }

        var result = await build;
        Assert.Equal(new[] { offline.DisplayName, healthy.DisplayName }, result.Rows.Select(r => r.ServerName));
        Assert.Equal(overlayFails, result.OverlayReadFailed);
        Assert.All(result.Rows, r => Assert.Equal(overlayFails, r.OverlayReadFailed));
        Assert.Equal(overlayFails ? new decimal?[] { null, null } : new decimal?[] { 11m, 22m }, result.Rows.Select(r => r.AvgCpuPct));
    }

    /// <summary>A planted throw in the per-server merge leaves that overlay blank and logs it. The merge used
    /// to share the live read's catch, where the same throw dropped the whole server from the grid.</summary>
    [Fact]
    public async Task AFailingMerge_LeavesTheOverlayBlank_AndTheServerKeepsItsLiveRow()
    {
        var first = Server("inv-merge-first");
        var second = Server("inv-merge-second");

        AppLogger.DrainBufferedLines();
        var build = await FinOpsServerInventory.BuildAsync(
            new[] { first, second },
            Live,
            NoCollected,
            () => Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(new MetricsThatThrowWhenLookedUp()));
        var rows = build.Rows;
        var log = AppLogger.DrainBufferedLines();

        Assert.Equal(new[] { first.DisplayName, second.DisplayName }, rows.Select(r => r.ServerName));
        Assert.All(rows, AssertOverlayBlank);
        Assert.All(rows, r => Assert.Equal("Could not read", r.ProvisioningDisplay));
        Assert.All(rows, r => Assert.Equal("Enterprise Edition", r.Edition));
        Assert.Contains(log, l => l.Contains("Failed to overlay collected metrics for " + first.DisplayName, StringComparison.Ordinal)
            && l.Contains("planted merge failure", StringComparison.Ordinal));
        Assert.Contains(log, l => l.Contains("Failed to overlay collected metrics for " + second.DisplayName, StringComparison.Ordinal));
    }

    /// <summary>The overlay lands on the right server by its storage-name id, and a server whose live read fails
    /// with nothing collected for it is left out and logged while the others keep their overlay.</summary>
    [Fact]
    public async Task TheOverlayLandsByStorageNameId_AndAServerWhoseLiveReadFailsWithNothingCollectedIsLeftOut()
    {
        var healthy = Server("inv-healthy");
        var unreachable = Server("inv-unreachable");

        var metrics = new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(healthy)] = new(AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: "right_sized"),
            [IdOf(unreachable)] = new(AvgCpuPct: 99m, StorageTotalGb: 1m, IdleDbCount: 0, ProvisioningStatus: "over_provisioned"),
        };

        AppLogger.DrainBufferedLines();
        var build = await FinOpsServerInventory.BuildAsync(
            new[] { healthy, unreachable },
            server => server == unreachable
                ? throw new InvalidOperationException("planted live failure")
                : Live(server),
            NoCollected,
            () => Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(metrics));
        var rows = build.Rows;
        var log = AppLogger.DrainBufferedLines();

        var only = Assert.Single(rows);
        Assert.Equal(healthy.DisplayName, only.ServerName);
        Assert.Equal(42m, only.AvgCpuPct);
        Assert.Equal(7m, only.StorageTotalGb);
        Assert.Equal(3, only.IdleDbCount);
        Assert.Equal("right_sized", only.ProvisioningStatus);
        Assert.Contains(log, l => l.Contains("Failed to query " + unreachable.DisplayName, StringComparison.Ordinal));
        Assert.Contains(log, l => l.Contains(unreachable.DisplayName + " has no collected server properties", StringComparison.Ordinal));
    }

    /// <summary>
    /// A server whose live read fails keeps its place: its row is built from its collected properties, marked last known
    /// with the collection time on the machine's clock, costed from the server's configuration, and given its own overlay,
    /// while the reachable server's row is live as before.
    /// </summary>
    [Fact]
    public async Task AServerWhoseLiveReadFails_IsBuiltFromItsCollectedRow_MarkedLastKnown_WithItsOverlay()
    {
        var healthy = Server("inv-live");
        var offline = Server("inv-offline");

        var metrics = new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(healthy)] = new(AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: "right_sized"),
            [IdOf(offline)] = new(AvgCpuPct: 99m, StorageTotalGb: 1m, IdleDbCount: 0, ProvisioningStatus: "over_provisioned", HealthScore: 61),
        };

        AppLogger.DrainBufferedLines();
        var build = await FinOpsServerInventory.BuildAsync(
            new[] { healthy, offline },
            server => server == offline
                ? throw new InvalidOperationException("planted live failure")
                : Live(server),
            server => Task.FromResult<ServerPropertiesRow?>(server == offline ? Collected() : null),
            () => Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(metrics));
        var rows = build.Rows;
        var log = AppLogger.DrainBufferedLines();

        Assert.Equal(new[] { healthy.DisplayName, offline.DisplayName }, rows.Select(r => r.ServerName));

        var live = rows[0];
        Assert.False(live.IsLastKnown);
        Assert.Equal("Enterprise Edition", live.Edition);
        Assert.Equal(42m, live.AvgCpuPct);
        Assert.Equal($"{live.LastUpdated:yyyy-MM-dd HH:mm}", live.LastUpdatedDisplay);

        var lastKnown = rows[1];
        Assert.True(lastKnown.IsLastKnown);
        Assert.Equal("Standard Edition (64-bit)", lastKnown.Edition);
        Assert.Equal("15.0.4345.5 - CU25", lastKnown.ProductVersion);
        Assert.Equal(2, lastKnown.EngineEdition);
        Assert.Equal(4, lastKnown.CpuCount);
        Assert.Equal(32768L, lastKnown.PhysicalMemoryMb);
        Assert.Equal(1, lastKnown.SocketCount);
        Assert.Equal(4, lastKnown.CoresPerSocket);
        Assert.True(lastKnown.IsHadrEnabled);
        Assert.False(lastKnown.IsClustered);
        Assert.Equal("", lastKnown.HostOsVersion);
        Assert.Null(lastKnown.SqlServerStartTime);
        /* The row keeps the collection instant in UTC. The collected row carries no UTC offset, so the cell reads it on the
           selected time display with the active tab's clock. */
        Assert.Equal(CollectedAtUtc, lastKnown.LastUpdated);
        var mode = ServerTimeHelper.CurrentDisplayMode;
        var clock = ServerTimeHelper.ActiveServerClock;
        Assert.Equal(
            "last known, " + ServerTimeHelper.FormatInstant(CollectedAtUtc, ServerTimeHelper.DisplayZoneFor(mode, clock), "yyyy-MM-dd HH:mm")
                + (mode == PerformanceMonitor.Ui.TimeDisplayMode.ServerTime ? " (" + ServerTimeHelper.GetTimezoneLabel(mode, clock, CollectedAtUtc) + ")" : ""),
            lastKnown.LastUpdatedDisplay);
        Assert.Equal(100m, lastKnown.MonthlyCost);
        Assert.Equal(99m, lastKnown.AvgCpuPct);
        Assert.Equal(1m, lastKnown.StorageTotalGb);
        Assert.Equal(0, lastKnown.IdleDbCount);
        Assert.Equal("over_provisioned", lastKnown.ProvisioningStatus);
        Assert.Equal(61, lastKnown.HealthScore);
        Assert.Contains(log, l => l.Contains("Failed to query " + offline.DisplayName, StringComparison.Ordinal)
            && l.Contains("planted live failure", StringComparison.Ordinal));
    }

    /// <summary>A collected row stored without a socket or core count reads as blank in those cells, as a live row whose
    /// hardware read gave none does, and a version stored without a level reads as the version alone.</summary>
    [Fact]
    public void ACollectedRowWithoutHardwareCountsOrALevel_ReadsBlankThere()
    {
        var row = FinOpsServerInventory.FromCollected(new ServerPropertiesRow
        {
            Edition = "Developer Edition (64-bit)", ProductVersion = "16.0.4150.1", CpuCount = 8, PhysicalMemoryMb = 16384, CollectionTime = CollectedAtUtc,
        });

        Assert.True(row.IsLastKnown);
        Assert.Equal("16.0.4150.1", row.ProductVersion);
        Assert.Null(row.SocketCount);
        Assert.Null(row.CoresPerSocket);
        Assert.Equal("", row.AgReplicaRoleDisplay);
    }

    /// <summary>A collected row stored with no CPU count and no memory is one the collector wrote when the monitoring login was
    /// denied the hardware read, so the last-known row carries the Hardware Note a live row gets for that denial rather than
    /// reading as a server with 0 CPUs and 0 MB. A row with hardware figures carries no note.</summary>
    [Fact]
    public void ACollectedRowStoredWithoutHardware_CarriesTheDeniedHardwareNote()
    {
        var denied = FinOpsServerInventory.FromCollected(new ServerPropertiesRow
        {
            Edition = "Standard Edition (64-bit)", ProductVersion = "16.0.4150.1", ProductLevel = "RTM", EngineEdition = 3, CpuCount = 0, PhysicalMemoryMb = 0, CollectionTime = CollectedAtUtc,
        });
        Assert.Equal("Hardware inventory (CPU, memory, sockets) unavailable - the monitoring login likely lacks VIEW DATABASE STATE on this database.", denied.HardwareUnavailableReason);

        Assert.Null(FinOpsServerInventory.FromCollected(Collected()).HardwareUnavailableReason);
    }

    /// <summary>A collected read that throws leaves that server out and is logged, and costs no other server its row.</summary>
    [Fact]
    public async Task AFailingCollectedRead_LeavesThatServerOut_AndLogsIt()
    {
        var healthy = Server("inv-live-beside-a-failing-store-read");
        var offline = Server("inv-offline-failing-store-read");

        AppLogger.DrainBufferedLines();
        var build = await FinOpsServerInventory.BuildAsync(
            new[] { healthy, offline },
            server => server == offline
                ? throw new InvalidOperationException("planted live failure")
                : Live(server),
            server => throw new InvalidOperationException("planted collected read failure"),
            () => Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(new Dictionary<int, LocalDataService.ServerMetricsRow>()));
        var rows = build.Rows;
        var log = AppLogger.DrainBufferedLines();

        var only = Assert.Single(rows);
        Assert.Equal(healthy.DisplayName, only.ServerName);
        Assert.Equal(2, build.ListedServers);
        Assert.Equal(1, build.UnreadableServers);
        Assert.Null(build.EmptyText);
        Assert.Contains(log, l => l.Contains("Failed to read the collected server properties for " + offline.DisplayName, StringComparison.Ordinal)
            && l.Contains("planted collected read failure", StringComparison.Ordinal));
    }

    /// <summary>The sentence under an empty grid: nothing collected when no server is listed; the listed servers could not be
    /// reached and have nothing collected when every one was left out for that reason; and that their collected properties
    /// could not be read, for as many as that is true of, when a collected read threw.</summary>
    [Fact]
    public void TheEmptySentence_SaysNothingWasCollected_OnlyWhenNoServerIsListed_AndSaysWhenTheStoreCouldNotBeRead()
    {
        Assert.Contains("No server property data", FinOpsServerInventory.EmptyText(0, 0));
        Assert.Contains("1 server ", FinOpsServerInventory.EmptyText(1, 0));
        Assert.Contains("no collected properties", FinOpsServerInventory.EmptyText(1, 0));
        Assert.Contains("3 servers", FinOpsServerInventory.EmptyText(3, 0));
        Assert.Contains("no collected properties", FinOpsServerInventory.EmptyText(3, 0));
        Assert.Contains("1 server ", FinOpsServerInventory.EmptyText(1, 1));
        Assert.Contains("could not be read", FinOpsServerInventory.EmptyText(1, 1));
        Assert.Contains("2 servers", FinOpsServerInventory.EmptyText(2, 2));
        Assert.Contains("could not be read", FinOpsServerInventory.EmptyText(2, 2));
        Assert.Contains("3 servers", FinOpsServerInventory.EmptyText(3, 1));
        Assert.Contains("of 1 could not be read", FinOpsServerInventory.EmptyText(3, 1));
        Assert.Contains("2 have none", FinOpsServerInventory.EmptyText(3, 1));
        Assert.Contains("3 servers", FinOpsServerInventory.EmptyText(3, 2));
        Assert.Contains("of 2 could not be read", FinOpsServerInventory.EmptyText(3, 2));
        Assert.Contains("1 has none", FinOpsServerInventory.EmptyText(3, 2));
    }

    /// <summary>Built with every live read failing and every collected read throwing, the result has no row and its empty
    /// sentence says the collected properties could not be read; a build with rows has no empty sentence.</summary>
    [Fact]
    public async Task ABuildWhoseCollectedReadsThrow_HasNoRows_AndAnEmptySentenceThatSaysSo()
    {
        var first = Server("inv-unreadable-first");
        var second = Server("inv-unreadable-second");
        Func<Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>> noMetrics =
            () => Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(new Dictionary<int, LocalDataService.ServerMetricsRow>());

        AppLogger.DrainBufferedLines();
        var unreadable = await FinOpsServerInventory.BuildAsync(
            new[] { first, second },
            server => throw new InvalidOperationException("planted live failure"),
            server => throw new InvalidOperationException("planted collected read failure"),
            noMetrics);
        AppLogger.DrainBufferedLines();

        Assert.Empty(unreadable.Rows);
        Assert.Equal(2, unreadable.ListedServers);
        Assert.Equal(2, unreadable.UnreadableServers);
        Assert.Equal("2 servers could not be reached and their collected properties could not be read", unreadable.EmptyText);

        var withRows = await FinOpsServerInventory.BuildAsync(new[] { first }, Live, NoCollected, noMetrics);
        Assert.Single(withRows.Rows);
        Assert.Null(withRows.EmptyText);
    }

    /// <summary>
    /// Through the real store read: a server with two collected rows and a failing live read is built from the newer row,
    /// found in the hot table, while the server with none stays out and the sentence for an empty grid is not the one
    /// shown over this grid.
    /// </summary>
    [Fact]
    public async Task AServerWhoseLiveReadFails_IsBuiltFromTheStoresNewestRowForIt()
    {
        using var initializer = new DuckDbInitializer(Path.Combine(_tempDir, "inventory-last-known.duckdb"));
        await initializer.InitializeFromTemplateAsync();

        var offline = Server("inv-offline-two-rows");
        var neverCollected = Server("inv-offline-no-rows");
        var older = CollectedAtUtc.AddDays(-1);

        using (var conn = new DuckDBConnection($"Data Source={Path.Combine(_tempDir, "inventory-last-known.duckdb")}"))
        {
            await conn.OpenAsync();
            long nextId = -1;
            foreach (var (at, cpu, edition) in new[] { (older, 8, "Standard Edition"), (CollectedAtUtc, 16, "Enterprise Edition") })
            {
                Exec(conn, @"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name,
                              edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb)
                             VALUES ($1,$2,$3,$4,$5,'16.0.4150.1','RTM',3,$6,1,65536)",
                    nextId--, at, IdOf(offline), offline.ServerName, edition, cpu);
            }
        }

        var service = new LocalDataService(initializer);

        var build = await FinOpsServerInventory.BuildAsync(
            new[] { offline, neverCollected },
            server => throw new InvalidOperationException("planted live failure"),
            server => service.GetLatestServerPropertiesAsync(IdOf(server)),
            async () => await service.GetServerMetricsAsync());
        var rows = build.Rows;

        var only = Assert.Single(rows);
        Assert.Equal(offline.DisplayName, only.ServerName);
        Assert.True(only.IsLastKnown);
        Assert.Equal("Enterprise Edition", only.Edition);
        Assert.Equal(16, only.CpuCount);
        Assert.Equal("16.0.4150.1 - RTM", only.ProductVersion);
        Assert.Equal(CollectedAtUtc, only.LastUpdated);
    }

    /// <summary>
    /// A server removed from the monitor keeps its <c>server_properties</c> rows until retention purges them,
    /// so the overlay's read still returns an entry for it. The inventory is built from the monitor's list, so
    /// that entry is never read: the removed server does not appear, and the listed one gets its own figures.
    /// </summary>
    [Fact]
    public async Task ACollectedServerThatIsNoLongerListed_NeverAppearsInTheInventory()
    {
        using var initializer = new DuckDbInitializer(Path.Combine(_tempDir, "inventory.duckdb"));
        await initializer.InitializeFromTemplateAsync();

        var listed = Server("inv-still-listed");
        var removed = Server("inv-removed-from-monitor");
        var now = DateTime.UtcNow;

        using (var conn = new DuckDBConnection($"Data Source={Path.Combine(_tempDir, "inventory.duckdb")}"))
        {
            await conn.OpenAsync();
            long nextId = -1;
            foreach (var (server, cpu) in new[] { (listed, 35), (removed, 80) })
            {
                Exec(conn, @"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name,
                              edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb)
                             VALUES ($1,$2,$3,$4,'Test Edition','16.0.4150.1','RTM',3,8,1,16384)",
                    nextId--, now, IdOf(server), server.ServerName);
                Exec(conn, @"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
                             VALUES ($1,$2,$3,$4,$2,$5,5)",
                    nextId--, now, IdOf(server), server.ServerName, cpu);
            }
        }

        var service = new LocalDataService(initializer);

        /* Not vacuous: the overlay's read really does carry the removed server. */
        var collected = await service.GetServerMetricsAsync();
        Assert.True(collected.ContainsKey(IdOf(removed)));
        Assert.Equal(80m, collected[IdOf(removed)].AvgCpuPct);

        var build = await FinOpsServerInventory.BuildAsync(
            new[] { listed },
            Live,
            NoCollected,
            async () => await service.GetServerMetricsAsync());
        var rows = build.Rows;

        var only = Assert.Single(rows);
        Assert.Equal(listed.DisplayName, only.ServerName);
        Assert.Equal(35m, only.AvgCpuPct);
        Assert.DoesNotContain(rows, r => r.ServerName == removed.DisplayName);
    }

    private static Task<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>> Overlay(Dictionary<int, LocalDataService.ServerMetricsRow> metrics) =>
        Task.FromResult<IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>>(metrics);

    /// <summary>A live row whose own read brought a storage total, as the live inventory read does.</summary>
    private static Task<ServerPropertyRow> LiveWithStorage(ServerConnection server) =>
        Task.FromResult(new ServerPropertyRow { Edition = "Enterprise Edition", CpuCount = 8, StorageTotalGb = 500m, LastUpdated = DateTime.UtcNow });

    /// <summary>What a row shows from the collected overlay: its five values, and the words and tooltips of its Status and Health cells.</summary>
    private static string OverlayCells(ServerPropertyRow row) =>
        $"{row.ServerName}: cpu={row.AvgCpuPct?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "(none)"}"
        + $", storage={row.StorageTotalGb?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "(none)"}"
        + $", idle={row.IdleDbCount?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "(none)"}"
        + $", status=\"{row.ProvisioningDisplay}\" ({row.ProvisioningNote ?? "no tooltip"})"
        + $", health=\"{row.HealthDisplay}\" ({row.HealthScoreNote ?? "no tooltip"}), role={row.AgReplicaRoleDisplay}";

    /// <summary>A row with a verdict and a score, then a good re-read whose entry for the server has neither (its last CPU sample
    /// left the 24-hour window): the Status and Health cells read "Not collected", and the average CPU is gone with them.</summary>
    [Fact]
    public async Task AGoodReRead_WhoseEntryHasNoStatusOrScore_ReadsNotCollected()
    {
        var server = Server("inv-reread-aged-out");
        var rows = (await FinOpsServerInventory.BuildAsync(new[] { server }, Live, NoCollected, () => Overlay(new()
        {
            [IdOf(server)] = new(AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: ProvisioningVerdict.RightSized, HealthScore: 88),
        }))).Rows;
        var row = Assert.Single(rows);
        Assert.Equal(ProvisioningVerdict.StatusLabel(ProvisioningVerdict.RightSized), row.ProvisioningDisplay);
        Assert.Equal("88", row.HealthDisplay);

        FinOpsServerInventory.ReapplyCollectedMetrics(rows, new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(server)] = new(AvgCpuPct: null, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: null, HealthScore: null),
        });

        Assert.Equal("Not collected", row.ProvisioningDisplay);
        Assert.Equal("Not collected", row.HealthDisplay);
        Assert.Null(row.ProvisioningStatus);
        Assert.Null(row.HealthScore);
        Assert.Null(row.AvgCpuPct);
        Assert.Equal(7m, row.StorageTotalGb);
        Assert.Equal(3, row.IdleDbCount);
        Assert.False(row.OverlayReadFailed);
    }

    /// <summary>A good re-read with no entry at all for a server lays its row as a load does: none of the overlay's values, and
    /// Status and Health cells that read "Not collected".</summary>
    [Fact]
    public async Task AGoodReRead_WithNoEntryForTheServer_ReadsNotCollected()
    {
        var server = Server("inv-reread-no-entry");
        var rows = (await FinOpsServerInventory.BuildAsync(new[] { server }, Live, NoCollected, () => Overlay(new()
        {
            [IdOf(server)] = new(AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: ProvisioningVerdict.RightSized, HealthScore: 88),
        }))).Rows;
        var row = Assert.Single(rows);

        FinOpsServerInventory.ReapplyCollectedMetrics(rows, new Dictionary<int, LocalDataService.ServerMetricsRow>());

        Assert.Equal("Not collected", row.ProvisioningDisplay);
        Assert.Equal("Not collected", row.HealthDisplay);
        AssertOverlayBlank(row);
        Assert.Null(row.HealthScore);
        Assert.False(row.OverlayReadFailed);
    }

    /// <summary>After a good re-read every row shows what a load over the same overlay shows it. Four servers, each with every
    /// value at first: one whose newer entry holds nothing, one with no newer entry, one built from the store whose newer entry
    /// has a verdict and no score or storage total, and one whose newer entry changes every value. A live row whose newer entry
    /// has no storage total reads the total its own read brought, as a load shows it.</summary>
    [Fact]
    public async Task AGoodReRead_ShowsEachRowWhatALoadOverTheSameOverlayShows()
    {
        var emptied = Server("inv-reread-emptied");
        var dropped = Server("inv-reread-dropped");
        var offline = Server("inv-reread-offline");
        var changed = Server("inv-reread-changed");
        var servers = new[] { emptied, dropped, offline, changed };

        Task<ServerPropertyRow> ReadLive(ServerConnection server) =>
            server == offline ? throw new InvalidOperationException("planted live failure") : LiveWithStorage(server);
        Task<ServerPropertiesRow?> ReadCollected(ServerConnection server) =>
            Task.FromResult<ServerPropertiesRow?>(server == offline ? Collected() : null);

        var earlier = servers.ToDictionary(IdOf, _ => new LocalDataService.ServerMetricsRow(
            AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: ProvisioningVerdict.RightSized, HealthScore: 88));
        var newer = new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(emptied)] = new(AvgCpuPct: null, StorageTotalGb: null, IdleDbCount: null, ProvisioningStatus: null),
            [IdOf(offline)] = new(AvgCpuPct: 12m, StorageTotalGb: null, IdleDbCount: 1, ProvisioningStatus: ProvisioningVerdict.OverProvisioned),
            [IdOf(changed)] = new(AvgCpuPct: 55m, StorageTotalGb: 9m, IdleDbCount: 0, ProvisioningStatus: ProvisioningVerdict.OverProvisioned, HealthScore: 61)
            {
                AgRole = ("Secondary", DateTime.UtcNow.AddMinutes(5)),
            },
        };
        newer[IdOf(offline)] = newer[IdOf(offline)] with { AgRole = ("Secondary", CollectedAtUtc.AddHours(1)) };
        newer[IdOf(emptied)] = newer[IdOf(emptied)] with { AgRole = ("Secondary", DateTime.UtcNow.AddHours(-1)) };

        var reRead = (await FinOpsServerInventory.BuildAsync(servers, ReadLive, ReadCollected, () => Overlay(earlier))).Rows;
        Assert.All(reRead, r => Assert.Equal(7m, r.StorageTotalGb));
        FinOpsServerInventory.ReapplyCollectedMetrics(reRead, newer);

        var loaded = (await FinOpsServerInventory.BuildAsync(servers, ReadLive, ReadCollected, () => Overlay(newer))).Rows;

        Assert.Equal(loaded.Select(OverlayCells), reRead.Select(OverlayCells));
        Assert.All(reRead, r => Assert.False(r.OverlayReadFailed));

        /* What the load shows, said once in the test's own words, so the comparison above cannot pass on two wrong rows. */
        Assert.Equal(500m, reRead[0].StorageTotalGb);
        Assert.Equal("Not collected", reRead[0].ProvisioningDisplay);
        Assert.Equal(500m, reRead[1].StorageTotalGb);
        Assert.Equal("Not collected", reRead[1].HealthDisplay);
        Assert.Null(reRead[2].StorageTotalGb);
        Assert.Equal("No memory sample", reRead[2].HealthDisplay);
        Assert.Equal(9m, reRead[3].StorageTotalGb);
        Assert.Equal("61", reRead[3].HealthDisplay);

        /* A role taken before the row's own read says nothing newer. */
        Assert.Equal(new[] { "Secondary", "Secondary" }, new[] { reRead[2].AgReplicaRoleDisplay, reRead[3].AgReplicaRoleDisplay });
        Assert.NotEqual("Secondary", reRead[0].AgReplicaRoleDisplay);
    }

    /// <summary>#13616: a live role newer than the stored one, as between a failover and the next snapshot, takes the verdict of the other role away. A row
    /// with no role, as one of the last known properties, keeps it.</summary>
    [Theory]
    [InlineData("Primary", "Secondary", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("Secondary", "Primary", ProvisioningVerdict.OverProvisioned, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("Primary", "Standalone", ProvisioningVerdict.OverProvisioned, ProvisioningVerdict.OverProvisioned)]
    [InlineData("Secondary", "Primary", null, null)]
    [InlineData("", "Secondary", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    public async Task ALiveRoleNewerThanTheStoredOne_TakesTheOtherRolesVerdictAway(string live, string stored, string? verdict, string? shown)
    {
        var server = Server("inv-live-role-newer");
        var overlay = new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(server)] = new(AvgCpuPct: 5m, StorageTotalGb: 7m, IdleDbCount: 0, ProvisioningStatus: verdict)
            {
                AgRole = (stored == "Standalone" ? null : stored, DateTime.UtcNow.AddMinutes(-3)),
                VerdictRole = stored,
            },
        };

        var rows = (await FinOpsServerInventory.BuildAsync(new[] { server },
            _ => Task.FromResult(new ServerPropertyRow { Edition = "Enterprise Edition", CpuCount = 8, AgReplicaRole = live, LastUpdated = DateTime.UtcNow }),
            NoCollected, () => Overlay(overlay))).Rows;
        Assert.Equal((live, shown), (rows[0].AgReplicaRole, rows[0].ProvisioningStatus));

        FinOpsServerInventory.ReapplyCollectedMetrics(rows, overlay);
        Assert.Equal((live, shown), (rows[0].AgReplicaRole, rows[0].ProvisioningStatus));
    }

    /// <summary>A failed re-read says nothing about any server: a row keeps the values it has, a cell with no value reads "Could
    /// not read", and the next good re-read puts "Not collected" back.</summary>
    [Fact]
    public async Task AFailedReRead_KeepsTheValuesTheRowsHave_AndACellWithNoneReadsCouldNotRead()
    {
        var sampled = Server("inv-reread-failed-sampled");
        var unsampled = Server("inv-reread-failed-unsampled");
        var metrics = new Dictionary<int, LocalDataService.ServerMetricsRow>
        {
            [IdOf(sampled)] = new(AvgCpuPct: 42m, StorageTotalGb: 7m, IdleDbCount: 3, ProvisioningStatus: ProvisioningVerdict.RightSized, HealthScore: 88),
        };
        var rows = (await FinOpsServerInventory.BuildAsync(new[] { sampled, unsampled }, Live, NoCollected, () => Overlay(metrics))).Rows;
        var before = OverlayCells(rows[0]);

        AppLogger.DrainBufferedLines();
        var (overlay, readFailed) = await FinOpsServerInventory.TryReadCollectedMetricsAsync(() => throw new InvalidOperationException("planted overlay failure"));
        AppLogger.DrainBufferedLines();
        Assert.True(readFailed);
        FinOpsServerInventory.ReapplyCollectedMetrics(rows, overlay, readFailed);

        Assert.Equal(before, OverlayCells(rows[0]));
        Assert.Equal(88, rows[0].HealthScore);
        Assert.Equal(ProvisioningVerdict.RightSized, rows[0].ProvisioningStatus);
        Assert.All(rows, r => Assert.True(r.OverlayReadFailed));
        Assert.Equal("Could not read", rows[1].ProvisioningDisplay);
        Assert.Equal("Could not read", rows[1].HealthDisplay);

        FinOpsServerInventory.ReapplyCollectedMetrics(rows, metrics);

        Assert.Equal(before, OverlayCells(rows[0]));
        Assert.All(rows, r => Assert.False(r.OverlayReadFailed));
        Assert.Equal("Not collected", rows[1].ProvisioningDisplay);
        Assert.Equal("Not collected", rows[1].HealthDisplay);
    }

    private static void Exec(DuckDBConnection conn, string sql, params object[] values)
    {
        using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var value in values) cmd.Parameters.Add(new DuckDBParameter { Value = value });
        cmd.ExecuteNonQuery();
    }

    /// <summary>An overlay whose every lookup throws: the merge's failure, planted where the merge reads.</summary>
    private sealed class MetricsThatThrowWhenLookedUp : IReadOnlyDictionary<int, LocalDataService.ServerMetricsRow>
    {
        private static InvalidOperationException Planted() => new("planted merge failure");

        public LocalDataService.ServerMetricsRow this[int key] => throw Planted();
        public IEnumerable<int> Keys => throw Planted();
        public IEnumerable<LocalDataService.ServerMetricsRow> Values => throw Planted();
        public int Count => 1;
        public bool ContainsKey(int key) => throw Planted();
        public bool TryGetValue(int key, out LocalDataService.ServerMetricsRow value) => throw Planted();
        public IEnumerator<KeyValuePair<int, LocalDataService.ServerMetricsRow>> GetEnumerator() => throw Planted();
        IEnumerator IEnumerable.GetEnumerator() => throw Planted();
    }
}
