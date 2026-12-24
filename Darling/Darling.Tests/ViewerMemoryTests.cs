/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

using PerformanceMonitor.Ui;

namespace Darling.Tests;

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the six NEW Memory-tab reads: the Overview latest-snapshot
/// (MB-as-double + the two state strings, newest by collection_time), the grant overlay (granted-MB SUM
/// per collection), the clerk ranking (by total memory descending), the batched clerk trend (dynamic IN +
/// per-type grouping + MB-as-double), the grant chart aggregation (per-pool sizing MB-as-double + the
/// load-bearing bigint count SUMs), and the pressure samples (windowed on sample_time). The reused
/// GetMemoryTrendAsync is already covered by ViewerOverviewLanesTests. Shares the serialized
/// "live-postgres" collection; uses negative sentinel server_ids and cleans up in finally.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerMemoryLivePostgresTests
{
    private const int StatsServerId = -930001;
    private const string StatsServerName = "viewer-memory-stats-e2e";

    private const int GrantTrendServerId = -930002;
    private const string GrantTrendServerName = "viewer-memory-granttrend-e2e";

    private const int ClerkServerId = -930003;
    private const string ClerkServerName = "viewer-memory-clerks-e2e";

    private const int GrantChartServerId = -930004;
    private const string GrantChartServerName = "viewer-memory-grantchart-e2e";

    private const int GrantChartMergedServerId = -930009;
    private const string GrantChartMergedServerName = "viewer-memory-grantchart-merged-e2e";

    private const int PressureServerId = -930005;
    private const string PressureServerName = "viewer-memory-pressure-e2e";

    private const int ClerkBudgetServerId = -930006;
    private const int ClerkSingletonServerId = -930007;
    private const int ClerkPickerServerId = -930008;

    /// <summary>#4234 ruling items 2/6: a 7-day window at the real 1-minute memory_clerks cadence used to
    /// return every collection — now capped to <see cref="TrendBudget.Chart"/>'s point budget PER SERIES
    /// (clerk type). Bulk-seeded server-side (generate_series) rather than one round trip per minute.</summary>
    [Fact]
    public async Task MemoryClerkTrend_SevenDayWindow_ReturnsAtMostBudgetTimesSeriesRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-clerk budget-cap test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_clerks", ClerkBudgetServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var end = new DateTime(2026, 3, 10, 0, 0, 0);
            var start = end.AddDays(-7);
            var clerkTypes = new List<string> { "MEMORYCLERK_SQLBUFFERPOOL", "MEMORYCLERK_SQLGENERAL" };
            var baseId = CollectionIdGenerator.Next() * 1_000_000L;
            foreach (var clerkType in clerkTypes)
            {
                await BulkSeedMemoryClerkAsync(connection, TestContext.Current.CancellationToken, baseId, start, end, clerkType);
                baseId += 20_000;
            }

            var trends = await viewer.GetMemoryClerkTrendsByTypesAsync(ClerkBudgetServerId, clerkTypes, start, end);

            var totalRows = trends.Values.Sum(list => list.Count);
            var budget = TrendBudget.Chart.AutoPoints * clerkTypes.Count;
            Assert.True(totalRows > 0 && totalRows <= budget, $"{totalRows} rows over a {clerkTypes.Count}-series budget of {budget}");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_clerks", ClerkBudgetServerId, cleanupCt));
        }
    }

    /// <summary>#4234 ruling item 3/6: when the budget covers every collection in the window, the clerk trend
    /// returns the raw points unchanged, stamped at their own raw collection time — proven off the minute
    /// grid (:37 seconds), which the pre-#4234 date_bin-always-floors code would have lost.</summary>
    [Fact]
    public async Task MemoryClerkTrend_BudgetCoversEveryCollection_ReturnsRawTimestampsAndAverageUnchanged()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-clerk singleton-bucket test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_clerks", ClerkSingletonServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var baseTime = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-30));
            var t1 = baseTime.AddSeconds(37 - baseTime.Second);
            var t2 = t1.AddMinutes(5);
            var t3 = t2.AddMinutes(5);

            await InsertMemoryClerkAtServerAsync(connection, ClerkSingletonServerId, t1, "MEMORYCLERK_SQLBUFFERPOOL", 500.00m);
            await InsertMemoryClerkAtServerAsync(connection, ClerkSingletonServerId, t2, "MEMORYCLERK_SQLBUFFERPOOL", 520.00m);
            await InsertMemoryClerkAtServerAsync(connection, ClerkSingletonServerId, t3, "MEMORYCLERK_SQLBUFFERPOOL", 540.00m);

            var trends = await viewer.GetMemoryClerkTrendsByTypesAsync(
                ClerkSingletonServerId, new List<string> { "MEMORYCLERK_SQLBUFFERPOOL" }, t1.AddMinutes(-1), t3.AddMinutes(1));

            var points = trends["MEMORYCLERK_SQLBUFFERPOOL"];
            Assert.Equal(new[] { t1, t2, t3 }, points.Select(p => p.CollectionTime).ToArray());
            Assert.Equal(new[] { 500.00, 520.00, 540.00 }, points.Select(p => p.MemoryMb).ToArray());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_clerks", ClerkSingletonServerId, cleanupCt));
        }
    }

    /// <summary>#4234 ruling items 4/6: the clerk picker (<c>GetDistinctMemoryClerkTypesAsync</c>) is cached
    /// per (server, window length) for <see cref="ViewerNameListCache.Ttl"/> — a second call inside 15 minutes
    /// returns the stale list without re-running the DISTINCT (proven by mutating the store between calls and
    /// observing the new type is invisible until the cache is bypassed), and a window whose END has moved past
    /// the TTL misses even though the wall clock hasn't.</summary>
    [Fact]
    public async Task MemoryClerkPicker_SecondCallWithinTtl_ReturnsStaleList_WindowEndPastTtl_Misses()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-clerk picker cache test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_clerks", ClerkPickerServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var now = new DateTime(2026, 3, 10, 12, 0, 0);
            var start = now.AddHours(-1);

            await InsertMemoryClerkAtServerAsync(connection, ClerkPickerServerId, now.AddMinutes(-30), "MEMORYCLERK_SQLBUFFERPOOL", 500.00m);

            var first = await viewer.GetDistinctMemoryClerkTypesAsync(ClerkPickerServerId, start, now, now);
            Assert.Equal(new[] { "MEMORYCLERK_SQLBUFFERPOOL" }, first);

            /* A new clerk type lands in the store, but a call 14 minutes later, same window end, still
               answers from the cache — proof no DISTINCT ran. */
            await InsertMemoryClerkAtServerAsync(connection, ClerkPickerServerId, now.AddMinutes(-20), "MEMORYCLERK_XTP", 999.00m);
            var stillCached = await viewer.GetDistinctMemoryClerkTypesAsync(ClerkPickerServerId, start, now, now.AddMinutes(14));
            Assert.Equal(new[] { "MEMORYCLERK_SQLBUFFERPOOL" }, stillCached);

            /* The window END moves forward past the TTL (a live auto-refresh), even though the wall clock
               above hadn't reached 15 minutes yet on its own — this is a MISS, and the fresh DISTINCT sees
               the new type. */
            var movedEnd = now.AddMinutes(20);
            var afterWindowMoved = await viewer.GetDistinctMemoryClerkTypesAsync(ClerkPickerServerId, start.AddMinutes(20), movedEnd, now.AddMinutes(14));
            Assert.Equal(new[] { "MEMORYCLERK_XTP", "MEMORYCLERK_SQLBUFFERPOOL" }, afterWindowMoved);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_clerks", ClerkPickerServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task LatestMemoryStats_ReturnsNewestSnapshot_MbAsDouble_StateStrings_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-stats test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_stats", StatsServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var older = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-20));
            var newer = older.AddMinutes(10);

            await InsertMemoryStatsAsync(connection, older,
                totalPhys: 111.00m, availPhys: 22.00m, totalPage: 200.00m, availPage: 40.00m,
                state: "Steady", model: "CONVENTIONAL", target: 90.00m, total: 88.00m, buffer: 70.00m, plan: 5.00m);
            await InsertMemoryStatsAsync(connection, newer,
                totalPhys: 8192.00m, availPhys: 1024.50m, totalPage: 16384.00m, availPage: 4096.25m,
                state: "Available physical memory is high", model: "LOCK_PAGES", target: 6000.00m, total: 5800.75m, buffer: 5000.00m, plan: 250.50m);

            var stats = await viewer.GetLatestMemoryStatsAsync(StatsServerId);

            Assert.NotNull(stats);
            /* Newest snapshot wins (ORDER BY collection_time DESC LIMIT 1). */
            Assert.Equal(newer.Ticks, stats!.CollectionTime.Ticks);
            Assert.Equal(8192.00, stats.TotalPhysicalMemoryMb, precision: 2);
            Assert.Equal(1024.50, stats.AvailablePhysicalMemoryMb, precision: 2);
            Assert.Equal(16384.00, stats.TotalPageFileMb, precision: 2);
            Assert.Equal(4096.25, stats.AvailablePageFileMb, precision: 2);
            Assert.Equal(6000.00, stats.TargetServerMemoryMb, precision: 2);
            Assert.Equal(5800.75, stats.TotalServerMemoryMb, precision: 2);
            Assert.Equal(5000.00, stats.BufferPoolMb, precision: 2);
            Assert.Equal(250.50, stats.PlanCacheMb, precision: 2);
            Assert.Equal("Available physical memory is high", stats.SystemMemoryState);
            Assert.Equal("LOCK_PAGES", stats.SqlMemoryModel);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_stats", StatsServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task MemoryGrantTrend_SumsGrantedMbPerCollection_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live grant-trend test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_grant_stats", GrantTrendServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            var t2 = t1.AddMinutes(5);

            /* t1 has two pools (100 + 25 = 125 granted); t2 has one pool (300). */
            await InsertMemoryGrantAsync(connection, GrantTrendServerId, GrantTrendServerName, t1, poolId: 1,
                availMb: 900m, grantedMb: 100m, usedMb: 80m, grantee: 2, waiter: 0, timeoutDelta: 0, forcedDelta: 0);
            await InsertMemoryGrantAsync(connection, GrantTrendServerId, GrantTrendServerName, t1, poolId: 2,
                availMb: 400m, grantedMb: 25m, usedMb: 20m, grantee: 1, waiter: 0, timeoutDelta: 0, forcedDelta: 0);
            await InsertMemoryGrantAsync(connection, GrantTrendServerId, GrantTrendServerName, t2, poolId: 1,
                availMb: 700m, grantedMb: 300m, usedMb: 250m, grantee: 5, waiter: 1, timeoutDelta: 0, forcedDelta: 0);

            var trend = await viewer.GetMemoryGrantTrendAsync(GrantTrendServerId, t1.AddMinutes(-1), t2.AddMinutes(1));

            Assert.Equal(2, trend.Count);
            Assert.Equal(t1.Ticks, trend[0].CollectionTime.Ticks);
            Assert.Equal(125.0, trend[0].TotalGrantedMb, precision: 2);
            Assert.Equal(t2.Ticks, trend[1].CollectionTime.Ticks);
            Assert.Equal(300.0, trend[1].TotalGrantedMb, precision: 2);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_grant_stats", GrantTrendServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task MemoryClerks_RankByTotalMemory_AndBatchedTrendByType_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live memory-clerks test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_clerks", ClerkServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            var t2 = t1.AddMinutes(5);

            /* BUFFERPOOL total = 500 + 520 = 1020; GENERAL total = 30 + 40 = 70 → BUFFERPOOL ranks first.
               THIRD is a type NOT requested in the batched trend, to prove the IN filter excludes it. */
            await InsertMemoryClerkAsync(connection, t1, "MEMORYCLERK_SQLBUFFERPOOL", 500.00m);
            await InsertMemoryClerkAsync(connection, t2, "MEMORYCLERK_SQLBUFFERPOOL", 520.00m);
            await InsertMemoryClerkAsync(connection, t1, "MEMORYCLERK_SQLGENERAL", 30.00m);
            await InsertMemoryClerkAsync(connection, t2, "MEMORYCLERK_SQLGENERAL", 40.00m);
            await InsertMemoryClerkAsync(connection, t2, "MEMORYCLERK_XTP", 999.00m);

            var window = (t1.AddMinutes(-1), t2.AddMinutes(1));

            var ranked = await viewer.GetDistinctMemoryClerkTypesAsync(ClerkServerId, window.Item1, window.Item2);
            /* Ranked by SUM(memory_mb) DESC: BUFFERPOOL's two rows total 1020, XTP's single row is 999,
               GENERAL totals 70 — so BUFFERPOOL leads despite XTP's larger single value (proves the
               ranking sums across collections, not per-row). */
            Assert.Equal(new[] { "MEMORYCLERK_SQLBUFFERPOOL", "MEMORYCLERK_XTP", "MEMORYCLERK_SQLGENERAL" }, ranked);

            var trends = await viewer.GetMemoryClerkTrendsByTypesAsync(
                ClerkServerId, new List<string> { "MEMORYCLERK_SQLBUFFERPOOL", "MEMORYCLERK_SQLGENERAL" },
                window.Item1, window.Item2);

            Assert.True(trends.ContainsKey("MEMORYCLERK_SQLBUFFERPOOL"));
            Assert.True(trends.ContainsKey("MEMORYCLERK_SQLGENERAL"));
            Assert.False(trends.ContainsKey("MEMORYCLERK_XTP"));   // excluded by the IN filter

            var bp = trends["MEMORYCLERK_SQLBUFFERPOOL"];
            Assert.Equal(2, bp.Count);
            Assert.Equal(t1.Ticks, bp[0].CollectionTime.Ticks);
            Assert.Equal(500.00, bp[0].MemoryMb, precision: 2);
            Assert.Equal(520.00, bp[1].MemoryMb, precision: 2);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_clerks", ClerkServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task MemoryClerkTrends_EmptySelection_ReturnsEmpty_WithoutTouchingStore()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live empty-clerk-selection test.");

        await using var viewer = new ViewerDataService(connectionString!);

        var trends = await viewer.GetMemoryClerkTrendsByTypesAsync(
            ClerkServerId, new List<string>(), DateTime.UtcNow.AddHours(-1), DateTime.UtcNow);

        Assert.Empty(trends);
    }

    [Fact]
    public async Task MemoryGrantChart_AggregatesPerPool_MbAsDouble_BigintCounts_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live grant-chart test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_grant_stats", GrantChartServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));

            /* Pool 1 at t1 has TWO resource semaphores that must SUM together; pool 2 is a second group.
               forcedDelta on pool 1 deliberately exceeds int.MaxValue so a GetInt32 reader would throw —
               the load-bearing bigint check for the delta counts. */
            const long bigForced = 5_000_000_000L;
            await InsertMemoryGrantAsync(connection, GrantChartServerId, GrantChartServerName, t1, poolId: 1,
                availMb: 600.00m, grantedMb: 100.00m, usedMb: 90.00m, grantee: 2, waiter: 1, timeoutDelta: 3, forcedDelta: bigForced);
            await InsertMemoryGrantAsync(connection, GrantChartServerId, GrantChartServerName, t1, poolId: 1,
                availMb: 400.00m, grantedMb: 50.00m, usedMb: 40.00m, grantee: 1, waiter: 0, timeoutDelta: 4, forcedDelta: 1);
            await InsertMemoryGrantAsync(connection, GrantChartServerId, GrantChartServerName, t1, poolId: 2,
                availMb: 200.00m, grantedMb: 20.00m, usedMb: 10.00m, grantee: 3, waiter: 2, timeoutDelta: 0, forcedDelta: 0);

            var rows = await viewer.GetMemoryGrantChartDataAsync(GrantChartServerId, t1.AddMinutes(-1), t1.AddMinutes(1));

            /* Two groups: (t1, pool 1) and (t1, pool 2), ordered by collection_time, pool_id. */
            Assert.Equal(2, rows.Count);

            var pool1 = rows[0];
            Assert.Equal(1, pool1.PoolId);
            Assert.Equal(1000.00, pool1.AvailableMemoryMb, precision: 2);   // 600 + 400
            Assert.Equal(150.00, pool1.GrantedMemoryMb, precision: 2);      // 100 + 50
            Assert.Equal(130.00, pool1.UsedMemoryMb, precision: 2);         // 90 + 40
            Assert.Equal(3, pool1.GranteeCount);                            // 2 + 1
            Assert.Equal(1, pool1.WaiterCount);                            // 1 + 0
            Assert.Equal(7L, pool1.TimeoutErrorCountDelta);                 // 3 + 4
            Assert.Equal(bigForced + 1L, pool1.ForcedGrantCountDelta);      // bigint SUM

            var pool2 = rows[1];
            Assert.Equal(2, pool2.PoolId);
            Assert.Equal(20.00, pool2.GrantedMemoryMb, precision: 2);
            Assert.Equal(3, pool2.GranteeCount);
            Assert.Equal(2, pool2.WaiterCount);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_grant_stats", GrantChartServerId, cleanupCt));
        }
    }

    /// <summary>#4364: two DISTINCT collections that the outer date_bin bucket merges together (a wide
    /// enough window forces the auto-bucket width past the 10-minute gap between them). The sizing MB is a
    /// GAUGE — the bucket AVERAGES the two collections' totals. The activity-count deltas are TRUE
    /// accumulating counters — the bucket must SUM them, or two real timeout/forced-grant events silently
    /// vanish into a rounded average. Before #4364 this bucket reported AVG(3,4)=3.5 -> CAST to bigint = 4;
    /// after, it reports the true 7.</summary>
    [Fact]
    public async Task MemoryGrantChart_MergedBucket_SumsDeltas_AveragesGauges_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live grant-chart merged-bucket test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_grant_stats", GrantChartMergedServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            /* #4364 fix: a 7-day window auto-buckets to a WIDE grid (tens of minutes), not the fixed
               10-minute width the old comment assumed — two collections 6 days apart do NOT land in the
               same bucket at that width. Put both collections inside the SAME minute instead (floored to
               the minute so a 30s offset can never spill into the next one), so date_bin's grid merges
               them regardless of the auto-chosen width for the (now short) window this call requests. */
            var nowFloor = DateTime.UtcNow;
            var t1 = new DateTime(nowFloor.Year, nowFloor.Month, nowFloor.Day, nowFloor.Hour, nowFloor.Minute, 0, DateTimeKind.Utc);
            var t2 = t1.AddSeconds(30);

            await InsertMemoryGrantAsync(connection, GrantChartMergedServerId, GrantChartMergedServerName, t1, poolId: 1,
                availMb: 10.00m, grantedMb: 10.00m, usedMb: 10.00m, grantee: 1, waiter: 0, timeoutDelta: 3, forcedDelta: 3);
            await InsertMemoryGrantAsync(connection, GrantChartMergedServerId, GrantChartMergedServerName, t2, poolId: 1,
                availMb: 20.00m, grantedMb: 20.00m, usedMb: 20.00m, grantee: 1, waiter: 0, timeoutDelta: 4, forcedDelta: 4);

            var rows = await viewer.GetMemoryGrantChartDataAsync(GrantChartMergedServerId, t1.AddMinutes(-1), t2.AddMinutes(1));

            /* Both collections merge into ONE bucket for pool 1. */
            var merged = Assert.Single(rows);
            Assert.Equal(1, merged.PoolId);

            /* Gauges: AVERAGED across the merged bucket's two collections. */
            Assert.Equal(15.00, merged.GrantedMemoryMb, precision: 2);
            Assert.Equal(15.00, merged.AvailableMemoryMb, precision: 2);
            Assert.Equal(15.00, merged.UsedMemoryMb, precision: 2);

            /* True deltas: SUMMED across the merged bucket's two collections — 3 + 4 = 7, never
               AVG(3, 4) = 3.5 rounded to a confident-but-wrong 4. */
            Assert.Equal(7L, merged.TimeoutErrorCountDelta);
            Assert.Equal(7L, merged.ForcedGrantCountDelta);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_grant_stats", GrantChartMergedServerId, cleanupCt));
        }
    }

    [Fact]
    public async Task MemoryPressureEvents_WindowedOnSampleTime_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live pressure-events test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteRowsAsync(connection, "memory_pressure_events", PressureServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var collUtc = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-30));
            var inWindowOld = collUtc.AddMinutes(1);
            var inWindowNew = collUtc.AddMinutes(9);
            var beforeWindow = collUtc.AddMinutes(-120);   // outside the [start, end] sample_time filter

            await InsertMemoryPressureAsync(connection, collUtc, inWindowNew, "RESOURCE_MEMPHYSICAL_LOW", process: 3, system: 2);
            await InsertMemoryPressureAsync(connection, collUtc, inWindowOld, "RESOURCE_MEMPHYSICAL_LOW", process: 2, system: 0);
            await InsertMemoryPressureAsync(connection, collUtc, beforeWindow, "RESOURCE_MEMPHYSICAL_HIGH", process: 0, system: 0);

            var events = await viewer.GetMemoryPressureEventsAsync(
                PressureServerId, collUtc, collUtc.AddMinutes(10));

            /* Only the two in-window samples survive the sample_time window; ordered by sample_time. */
            Assert.Equal(2, events.Count);
            Assert.Equal(inWindowOld.Ticks, events[0].SampleTime.Ticks);
            Assert.Equal(2, events[0].MemoryIndicatorsProcess);
            Assert.Equal(0, events[0].MemoryIndicatorsSystem);
            Assert.Equal(inWindowNew.Ticks, events[1].SampleTime.Ticks);
            Assert.Equal(3, events[1].MemoryIndicatorsProcess);
            Assert.Equal(2, events[1].MemoryIndicatorsSystem);
            Assert.Equal("RESOURCE_MEMPHYSICAL_LOW", events[1].MemoryNotification);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, "memory_pressure_events", PressureServerId, cleanupCt));
        }
    }

    private static async Task InsertMemoryStatsAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc,
        decimal totalPhys, decimal availPhys, decimal totalPage, decimal availPage,
        string state, string model, decimal target, decimal total, decimal buffer, decimal plan)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name,
     total_physical_memory_mb, available_physical_memory_mb, total_page_file_mb, available_page_file_mb,
     system_memory_state, sql_memory_model,
     target_server_memory_mb, total_server_memory_mb, buffer_pool_mb, plan_cache_mb)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(StatsServerId);
        command.Parameters.AddWithValue(StatsServerName);
        command.Parameters.AddWithValue(totalPhys);
        command.Parameters.AddWithValue(availPhys);
        command.Parameters.AddWithValue(totalPage);
        command.Parameters.AddWithValue(availPage);
        command.Parameters.AddWithValue(state);
        command.Parameters.AddWithValue(model);
        command.Parameters.AddWithValue(target);
        command.Parameters.AddWithValue(total);
        command.Parameters.AddWithValue(buffer);
        command.Parameters.AddWithValue(plan);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertMemoryClerkAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, string clerkType, decimal memoryMb)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_clerks
    (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
VALUES ($1, $2, $3, $4, $5, $6)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ClerkServerId);
        command.Parameters.AddWithValue(ClerkServerName);
        command.Parameters.AddWithValue(clerkType);
        command.Parameters.AddWithValue(memoryMb);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>#4234 test helper: <see cref="InsertMemoryClerkAsync"/> hardcodes <see cref="ClerkServerId"/>;
    /// the budget/singleton/picker live tests each need their own server id so they cannot race each other's
    /// row churn under the shared "live-postgres" collection.</summary>
    private static async Task InsertMemoryClerkAtServerAsync(
        NpgsqlConnection connection, int serverId, DateTime collectionTimeUtc, string clerkType, decimal memoryMb)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_clerks
    (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
VALUES ($1, $2, $3, $4, $5, $6)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ClerkServerName);
        command.Parameters.AddWithValue(clerkType);
        command.Parameters.AddWithValue(memoryMb);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>One row per minute from <paramref name="start"/> to <paramref name="end"/> inclusive,
    /// generated server-side (the real memory_clerks cadence) — the #4234 budget-cap live test's seed,
    /// avoiding a round trip per minute over a 7-day window. Mirrors
    /// <c>ViewerTrendBucketingReviewTests.BulkSeedWaitAsync</c>.</summary>
    private static async Task BulkSeedMemoryClerkAsync(
        NpgsqlConnection connection, System.Threading.CancellationToken ct, long baseId, DateTime start, DateTime end, string clerkType)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_clerks
    (collection_id, collection_time, server_id, server_name, clerk_type, memory_mb)
SELECT $1 + row_number() OVER (), g, $2, $3, $4, 500.00
FROM generate_series($5::timestamp, $6::timestamp, interval '1 minute') AS g", connection);
        command.Parameters.AddWithValue(baseId);
        command.Parameters.AddWithValue(ClerkBudgetServerId);
        command.Parameters.AddWithValue(ClerkServerName);
        command.Parameters.AddWithValue(clerkType);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task InsertMemoryGrantAsync(
        NpgsqlConnection connection, int serverId, string serverName, DateTime collectionTimeUtc, int poolId,
        decimal availMb, decimal grantedMb, decimal usedMb, int grantee, int waiter, long timeoutDelta, long forcedDelta)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_grant_stats
    (collection_id, collection_time, server_id, server_name, pool_id,
     available_memory_mb, granted_memory_mb, used_memory_mb,
     grantee_count, waiter_count, timeout_error_count_delta, forced_grant_count_delta)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(serverName);
        command.Parameters.AddWithValue(poolId);
        command.Parameters.AddWithValue(availMb);
        command.Parameters.AddWithValue(grantedMb);
        command.Parameters.AddWithValue(usedMb);
        command.Parameters.AddWithValue(grantee);
        command.Parameters.AddWithValue(waiter);
        command.Parameters.AddWithValue(timeoutDelta);
        command.Parameters.AddWithValue(forcedDelta);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static async Task InsertMemoryPressureAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, DateTime sampleTimeUtc,
        string notification, int process, int system)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO memory_pressure_events
    (collection_id, collection_time, server_id, server_name,
     sample_time, memory_notification, memory_indicators_process, memory_indicators_system)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(PressureServerId);
        command.Parameters.AddWithValue(PressureServerName);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(sampleTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(notification);
        command.Parameters.AddWithValue(process);
        command.Parameters.AddWithValue(system);
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, string table, int serverId, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM {table} WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
