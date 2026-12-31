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
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #13879, Lite's twin of <c>Darling.Tests.MostlyUnreadPassLiveTests</c>: a pass that could not read more than half of its fact families
/// ends no stored finding.
/// </summary>
public sealed class MostlyUnreadPassTests : IAsyncLifetime
{
    private const string StandingKey = "FILE_GROWTH";

    private readonly SharedDuckDbFixture _fixture = new();

    public ValueTask InitializeAsync() => _fixture.InitializeAsync();

    public ValueTask DisposeAsync() => _fixture.DisposeAsync();

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task OnlyAMostlyUnreadPass_LeavesTheStoredBatch(bool fires, bool overHalf)
    {
        var duckDb = _fixture.DuckDb;
        using var seeder = new TestDataSeeder(duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedWaitStatsAsync(fires
            ? new() { ["LCK_M_X"] = (9_000_000, 200_000, 50_000) }
            : new() { ["SOS_SCHEDULER_YIELD"] = (1_600, 1_600, 0) });
        var context = TestDataSeeder.CreateTestContext();
        var store = new FindingStore(duckDb);
        var standing = await store.FilterMutedFindingsAsync(
            [new AnalysisStory { Severity = 1.0, Confidence = 1.0, Category = "config", StoryPath = StandingKey, StoryPathHash = "l13879", StoryText = "", RootFactKey = StandingKey }],
            context);
        standing[0].AnalysisTime = context.TimeRangeEnd.AddMinutes(-30);
        await store.InsertFindingsAsync(standing, context);
        var service = new AnalysisService(duckDb) { MinimumDataHours = 0 };
        service.CollectorForTests.CollectorFinishedForTests = (pass, collector) =>
        {
            if (collector != "CollectBadActorFactsAsync")
                return;
            for (var family = 0; family < pass.CollectionFamilyCount / 2 + (overHalf ? 1 : 0); family++)
                pass.CollectionFailures.Add(new CollectionFailure("unread_" + family, "read", CollectionFailureOutcome.Error, "DuckDBException"));
        };

        var findings = await service.AnalyzeAsync(context);

        Assert.Equal(fires, findings.Count > 0);
        Assert.False(service.LastPassFaulted);
        var reader = new PerformanceMonitorLite.Analysis.Recommendations.LiteRecommendationsReader(store);
        var latest = (await store.GetLatestFindingsAsync(context.ServerId)).Select(f => f.RootFactKey).ToList();
        if (!overHalf)
        {
            Assert.DoesNotContain(StandingKey, latest);
            return;
        }

        Assert.Equal([StandingKey], latest);
        Assert.Single(await reader.GetRecommendationsAsync(context.ServerId, "server", hoursBack: 48));
        /* The page has a reason to show in place of an all-clear. */
        Assert.False(string.IsNullOrEmpty(store.LastQuietPass(context.ServerId)?.UnreadNote));
    }
}
