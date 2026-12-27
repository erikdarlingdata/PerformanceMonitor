/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins the Plan Cache sub-tab's two reads against the Darling store contract (no live Postgres): the
/// size trend (single-use vs multi-use MB, summed across every cacheobjtype/objtype group per collection,
/// the Dashboard's single-use bloat shape) and the latest-snapshot composition read (the most recent
/// collection in the window, per group, top by size). Both run on the <c>v_plan_cache_stats</c>
/// passthrough view.
/// </summary>
public sealed class ViewerPlanCacheSqlTests
{
    [Fact]
    public void PlanCacheSnapshotSql_LatestCollection_Composition_OrderedBySize_CapAt30()
    {
        var sql = ViewerDataService.PlanCacheSnapshotSql;

        Assert.Contains("FROM v_plan_cache_stats", sql, StringComparison.Ordinal);
        Assert.Contains("SELECT MAX(collection_time) AS mx", sql, StringComparison.Ordinal);
        Assert.Contains("collection_time = (SELECT mx FROM latest)", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY total_size_mb DESC, total_plans DESC", sql, StringComparison.Ordinal);
        Assert.Contains("LIMIT 30", sql, StringComparison.Ordinal);

        /* The composition + stability columns the grid + summary render. */
        foreach (var column in new[]
        {
            "cacheobjtype", "objtype", "total_plans", "single_use_plans", "single_use_size_mb",
            "multi_use_plans", "multi_use_size_mb", "avg_use_count", "avg_size_kb", "oldest_plan_create_time",
        })
        {
            Assert.Contains(column, sql, StringComparison.Ordinal);
        }
    }
}

/// <summary>
/// Pins the derived single-use plan-cache bloat badge (<see cref="ViewerDataService.ClassifyPlanCacheBloat"/>), the
/// shared <c>PlanCacheBloatRule</c> over the summary strip's figures (#7445): the ratio is over compiled plans only
/// (&gt; 50 CRITICAL / &gt; 30 HIGH / &gt; 20 MEDIUM / else NORMAL), single-use plans under 100 MB are never bloat, and
/// the recommendation above the floor names optimize for ad hoc workloads before Forced Parameterization.
/// </summary>
public sealed class ViewerPlanCacheBloatTests
{
    private static PlanCacheSummary Summary(long compiled, long singleUse, long singleUseMb) =>
        new(compiled, singleUse, null, null, TotalSizeMb: 900, CompiledPlans: compiled, CompiledSingleUsePlans: singleUse, CompiledSingleUseSizeMb: singleUseMb, AdHocSingleUseSizeMb: singleUseMb);

    [Theory]
    [InlineData(100, 60, "CRITICAL")]   // 60% > 50
    [InlineData(100, 51, "CRITICAL")]
    [InlineData(100, 50, "HIGH")]       // exactly 50 is NOT > 50 -> HIGH
    [InlineData(100, 40, "HIGH")]       // 40% > 30
    [InlineData(100, 31, "HIGH")]
    [InlineData(100, 30, "MEDIUM")]     // exactly 30 -> MEDIUM
    [InlineData(100, 25, "MEDIUM")]     // 25% > 20
    [InlineData(100, 21, "MEDIUM")]
    [InlineData(100, 20, "NORMAL")]     // exactly 20 -> NORMAL
    [InlineData(100, 5, "NORMAL")]
    [InlineData(0, 0, "NORMAL")]        // empty cache -> no divide-by-zero, NORMAL
    public void ClassifyPlanCacheBloat_BandsOnCompiledSingleUsePercent_AboveTheFloor(long compiled, long singleUse, string expectedLevel)
        => Assert.Equal(expectedLevel, ViewerDataService.ClassifyPlanCacheBloat(Summary(compiled, singleUse, 100)).Level);

    [Theory]
    [InlineData(100, 25, true)]         // > 20% -> ad hoc workloads first, then forced parameterization
    [InlineData(100, 21, true)]
    [InlineData(100, 20, false)]        // <= 20% -> healthy
    [InlineData(100, 0, false)]
    public void ClassifyPlanCacheBloat_RecommendationFlipsAtTwentyPercent(long compiled, long singleUse, bool expectAdvice)
    {
        var rec = ViewerDataService.ClassifyPlanCacheBloat(Summary(compiled, singleUse, 100)).Recommendation;
        if (expectAdvice)
        {
            Assert.StartsWith("Optimize for ad hoc workloads", rec, StringComparison.Ordinal);
            Assert.Contains("Forced Parameterization", rec, StringComparison.Ordinal);
        }
        else
        {
            Assert.Equal("Plan cache composition is healthy", rec);
        }
    }

    /// <summary>#7445: a 49-plan, 11 MB cache that is 20% single use read MEDIUM and recommended Forced Parameterization.</summary>
    [Fact]
    public void ClassifyPlanCacheBloat_ASmallCache_IsNormalAndSaysSo_WhateverTheRatio()
    {
        var bloat = ViewerDataService.ClassifyPlanCacheBloat(
            new PlanCacheSummary(49, 10, null, null, TotalSizeMb: 11, CompiledPlans: 10, CompiledSingleUsePlans: 8, CompiledSingleUseSizeMb: 6));
        Assert.Equal("NORMAL", bloat.Level);
        Assert.Contains("too small to judge", bloat.Recommendation, StringComparison.Ordinal);
        Assert.DoesNotContain("Forced Parameterization", bloat.Recommendation, StringComparison.Ordinal);
    }

    /// <summary>#7445: 20,000 compiled plans in 3,000 MB with 50 MB single use is a well-parameterized server, not a small cache.</summary>
    [Fact]
    public void ClassifyPlanCacheBloat_ALargeCacheUnderTheFloor_IsNotCalledTooSmallToJudge()
    {
        var bloat = ViewerDataService.ClassifyPlanCacheBloat(
            new PlanCacheSummary(20000, 1000, null, null, TotalSizeMb: 3000, CompiledPlans: 20000, CompiledSingleUsePlans: 1000, CompiledSingleUseSizeMb: 50));
        Assert.Equal("NORMAL", bloat.Level);
        Assert.DoesNotContain("too small", bloat.Recommendation, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("50 MB", bloat.Recommendation, StringComparison.Ordinal);
        Assert.Contains("3,000 MB", bloat.Recommendation, StringComparison.Ordinal);
        Assert.Contains("no action is needed", bloat.Recommendation, StringComparison.Ordinal);
    }
}

/// <summary>
/// Gated (DARLING_TEST_PG) live round-trips for the Plan Cache reads: the trend SUMs single/multi-use MB
/// across the per-collection groups, and the snapshot takes the latest collection's composition ordered by
/// size (with oldest_plan_create_time round-tripped for the summary). Shares the serialized "live-postgres"
/// collection; uses a negative sentinel server_id and cleans up in finally.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerPlanCacheLivePostgresTests
{
    private const int ServerId = -940004;
    private const int SummaryServerId = -940005;
    private const string ServerName = "viewer-plancache-e2e";

    [Fact]
    public async Task Trend_SumsAcrossGroups_AndSnapshot_TakesLatestCompositionBySize_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-cache test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteAsync(connection, ServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            var oldest = t1.AddDays(-2);

            /* Two groups at the same collection: single-use MB 40 + 10 = 50; multi-use 100 + 200 = 300. */
            await InsertAsync(connection, t1, "Compiled Plan", "Proc",
                totalPlans: 5, totalSizeMb: 140, singlePlans: 1, singleMb: 40, multiPlans: 4, multiMb: 100, oldest: oldest);
            await InsertAsync(connection, t1, "Compiled Plan", "Adhoc",
                totalPlans: 30, totalSizeMb: 210, singlePlans: 25, singleMb: 10, multiPlans: 5, multiMb: 200, oldest: oldest);

            var trend = await viewer.GetPlanCacheTrendAsync(ServerId, t1.AddMinutes(-1), t1.AddMinutes(1));
            Assert.Single(trend);
            Assert.Equal(50.0, trend[0].SingleUseSizeMb, precision: 3);
            Assert.Equal(300.0, trend[0].MultiUseSizeMb, precision: 3);

            var snapshot = await viewer.GetPlanCacheSnapshotAsync(ServerId, t1.AddMinutes(-1), t1.AddMinutes(1));
            Assert.Equal(2, snapshot.Count);
            /* Ordered by total_size_mb DESC → the Adhoc group (210) first. */
            Assert.Equal("Adhoc", snapshot[0].Objtype);
            Assert.Equal(210, snapshot[0].TotalSizeMb);
            Assert.Equal(oldest.Ticks, snapshot[0].OldestPlanCreateTime!.Value.Ticks);

            /* Summary sums total_plans across BOTH groups (5 + 30 = 35, uncapped) and takes MIN(oldest). */
            var summary = await viewer.GetPlanCacheSummaryAsync(ServerId, t1.AddMinutes(-1), t1.AddMinutes(1));
            Assert.Equal(35L, summary.TotalPlans);
            Assert.Equal(oldest.Ticks, summary.OldestPlanCreateTime!.Value.Ticks);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, ServerId, cleanupCt));
        }
    }

    /// <summary>#7445: the summary's compiled-only figures leave out parse trees and extended procedures, which the
    /// whole-cache totals keep.</summary>
    [Fact]
    public async Task Summary_CompiledFigures_LeaveOutParseTreesAndExtendedProcs_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-cache test.");

        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        await PgMigrations.MigrateAsync(connection, TestContext.Current.CancellationToken);
        await DeleteAsync(connection, SummaryServerId, TestContext.Current.CancellationToken);

        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            await InsertAsync(connection, t1, "Compiled Plan", "Adhoc",
                totalPlans: 10, totalSizeMb: 9, singlePlans: 8, singleMb: 6, multiPlans: 2, multiMb: 3, oldest: t1, serverId: SummaryServerId);
            await InsertAsync(connection, t1, "Parse Tree", "View",
                totalPlans: 38, totalSizeMb: 1, singlePlans: 2, singleMb: 1, multiPlans: 36, multiMb: 0, oldest: t1, serverId: SummaryServerId);
            await InsertAsync(connection, t1, "Extended Proc", "Proc",
                totalPlans: 1, totalSizeMb: 1, singlePlans: 1, singleMb: 1, multiPlans: 0, multiMb: 0, oldest: t1, serverId: SummaryServerId);

            var summary = await viewer.GetPlanCacheSummaryAsync(SummaryServerId, t1.AddMinutes(-1), t1.AddMinutes(1));
            Assert.Equal(49L, summary.TotalPlans);
            Assert.Equal(11L, summary.TotalSizeMb);
            Assert.Equal(10L, summary.CompiledPlans);
            Assert.Equal(8L, summary.CompiledSingleUsePlans);
            Assert.Equal(6L, summary.CompiledSingleUseSizeMb);
            Assert.Equal("NORMAL", ViewerDataService.ClassifyPlanCacheBloat(summary).Level);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, SummaryServerId, cleanupCt));
        }
    }

    /// <summary>#13736: the badge's advice is for the plan type that holds most of the single-use memory, here prepared plans.</summary>
    [Fact]
    public async Task Badge_OfMostlyPreparedPlans_AdvisesOnParameters_AgainstDevPostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live plan-cache test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteAsync(connection, SummaryServerId, ct);
        await using var viewer = new ViewerDataService(connectionString!);

        var bodySucceeded = false;
        try
        {
            var t1 = TruncateToSeconds(DateTime.UtcNow.AddMinutes(-10));
            await InsertAsync(connection, t1, "Compiled Plan", "Prepared",
                totalPlans: 100, totalSizeMb: 500, singlePlans: 80, singleMb: 400, multiPlans: 20, multiMb: 100, oldest: t1, serverId: SummaryServerId);
            await InsertAsync(connection, t1, "Compiled Plan", "Adhoc",
                totalPlans: 100, totalSizeMb: 120, singlePlans: 90, singleMb: 100, multiPlans: 10, multiMb: 20, oldest: t1, serverId: SummaryServerId);

            var bloat = ViewerDataService.ClassifyPlanCacheBloat(
                await viewer.GetPlanCacheSummaryAsync(SummaryServerId, t1.AddMinutes(-1), t1.AddMinutes(1), ct));
            Assert.Equal("CRITICAL", bloat.Level);
            Assert.Contains("parameter types or lengths", bloat.Recommendation, StringComparison.Ordinal);
            Assert.DoesNotContain("first step", bloat.Recommendation, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteAsync(cleanup, SummaryServerId, cleanupCt));
        }
    }

    private static async Task InsertAsync(
        NpgsqlConnection connection, DateTime collectionTimeUtc, string cacheobjtype, string objtype,
        int totalPlans, int totalSizeMb, int singlePlans, int singleMb, int multiPlans, int multiMb, DateTime oldest, int serverId = ServerId)
    {
        using var command = new NpgsqlCommand(@"
INSERT INTO plan_cache_stats
    (collection_id, collection_time, server_id, server_name, cacheobjtype, objtype,
     total_plans, total_size_mb, single_use_plans, single_use_size_mb,
     multi_use_plans, multi_use_size_mb, avg_use_count, avg_size_kb, oldest_plan_create_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, 1.5, 64, $13)", connection);
        command.Parameters.AddWithValue(1L);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(cacheobjtype);
        command.Parameters.AddWithValue(objtype);
        command.Parameters.AddWithValue(totalPlans);
        command.Parameters.AddWithValue(totalSizeMb);
        command.Parameters.AddWithValue(singlePlans);
        command.Parameters.AddWithValue(singleMb);
        command.Parameters.AddWithValue(multiPlans);
        command.Parameters.AddWithValue(multiMb);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(oldest, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static DateTime TruncateToSeconds(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static async Task DeleteAsync(NpgsqlConnection connection, int serverId, System.Threading.CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand($"DELETE FROM plan_cache_stats WHERE server_id = {serverId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
