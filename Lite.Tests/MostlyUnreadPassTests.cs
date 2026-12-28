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
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #13879, Lite's twin of <c>Darling.Tests.MostlyUnreadPassLiveTests</c>: a pass that could not read more than half of its fact families
/// ends no stored finding. The unread families are real: every collector table but the waits is dropped, in a store of this class alone.
/// </summary>
public sealed class MostlyUnreadPassTests : IAsyncLifetime
{
    private const string StandingKey = "FILE_GROWTH";

    private readonly SharedDuckDbFixture _fixture = new();

    public ValueTask InitializeAsync() => _fixture.InitializeAsync();

    public ValueTask DisposeAsync() => _fixture.DisposeAsync();

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMostlyUnreadPass_LeavesTheStoredBatch_WhetherItFiresOrNot(bool fires)
    {
        var duckDb = _fixture.DuckDb;
        using var seeder = new TestDataSeeder(duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedWaitStatsAsync(fires
            ? new() { ["LCK_M_X"] = (9_000_000, 200_000, 50_000) }
            : new() { ["SOS_SCHEDULER_YIELD"] = (1_600, 1_600, 0) });
        await DropTheOtherCollectorTablesAsync(duckDb);
        var context = TestDataSeeder.CreateTestContext();
        var store = new FindingStore(duckDb);
        var standing = await store.FilterMutedFindingsAsync(
            [new AnalysisStory { Severity = 1.0, Confidence = 1.0, Category = "config", StoryPath = StandingKey, StoryPathHash = "l13879", StoryText = "", RootFactKey = StandingKey }],
            context);
        standing[0].AnalysisTime = context.TimeRangeEnd.AddMinutes(-30);
        await store.InsertFindingsAsync(standing, context);
        var service = new AnalysisService(duckDb) { MinimumDataHours = 0 };

        var findings = await service.AnalyzeAsync(context);

        Assert.Equal(fires, findings.Count > 0);
        var unread = service.LastCollectionFailures.Where(f => f.IsUnread).Select(f => f.Family).Distinct().Count();
        Assert.True(unread * 2 > service.LastCollectionFamilyCount, $"{unread} of {service.LastCollectionFamilyCount} families unread");
        var reader = new PerformanceMonitorLite.Analysis.Recommendations.LiteRecommendationsReader(store);
        Assert.Single(await reader.GetRecommendationsAsync(context.ServerId, "server", hoursBack: 48));
        Assert.Equal([StandingKey], (await store.GetLatestFindingsAsync(context.ServerId)).Select(f => f.RootFactKey));
        /* The page has a reason to show in place of an all-clear. */
        Assert.False(string.IsNullOrEmpty(store.LastQuietPass(context.ServerId)?.Note));
    }

    private static async Task DropTheOtherCollectorTablesAsync(DuckDbInitializer duckDb)
    {
        using var writeLock = duckDb.AcquireWriteLock();
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        var tables = new List<string>();
        using (var list = connection.CreateCommand())
        {
            list.CommandText = @"
SELECT DISTINCT table_name FROM duckdb_columns()
WHERE column_name = 'collection_time' AND table_name IN (SELECT table_name FROM duckdb_tables())
AND   table_name <> 'wait_stats'";
            using var reader = await list.ExecuteReaderAsync();
            while (await reader.ReadAsync())
                tables.Add(reader.GetString(0));
        }

        foreach (var table in tables)
        {
            using var drop = connection.CreateCommand();
            drop.CommandText = $"DROP TABLE {table} CASCADE";
            await drop.ExecuteNonQueryAsync();
        }
    }
}
