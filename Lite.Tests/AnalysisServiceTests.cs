using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Tests for AnalysisService — the full orchestration pipeline.
/// </summary>
public class AnalysisServiceTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;

    public AnalysisServiceTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public async Task AnalyzeAsync_MemoryStarved_ProducesFindings()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var service = CreateTestService();
        var context = TestDataSeeder.CreateTestContext();
        var findings = await service.AnalyzeAsync(context);

        Assert.NotEmpty(findings);
        Assert.Contains(findings, f => f.RootFactKey.StartsWith("PAGEIOLATCH"));

        // Output for inspection
        var output = TestContext.Current.TestOutputHelper!;
        output.WriteLine($"=== AnalysisService: {findings.Count} findings ===");
        foreach (var f in findings)
        {
            output.WriteLine($"[{f.Severity:F2}] {f.StoryPath}");
            output.WriteLine(f.StoryText);
            output.WriteLine("");
        }
    }

    [Fact]
    public async Task AnalyzeAsync_CleanServer_ProducesNoFindings()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedCleanServerAsync();

        var service = CreateTestService();
        var context = TestDataSeeder.CreateTestContext();
        var findings = await service.AnalyzeAsync(context);

        // Absolution stories are not persisted (severity 0)
        Assert.Empty(findings);
    }

    [Fact]
    public async Task AnalyzeAsync_SetsLastAnalysisTime()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedCleanServerAsync();

        var service = CreateTestService();
        Assert.Null(service.LastAnalysisTime);

        await service.AnalyzeAsync(TestDataSeeder.CreateTestContext());

        Assert.NotNull(service.LastAnalysisTime);
    }

    [Fact]
    public async Task AnalyzeAsync_RaisesAnalysisCompletedEvent()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        var service = CreateTestService();
        AnalysisCompletedEventArgs? eventArgs = null;
        service.AnalysisCompleted += (_, args) => eventArgs = args;

        var context = TestDataSeeder.CreateTestContext();
        await service.AnalyzeAsync(context);

        Assert.NotNull(eventArgs);
        Assert.Equal(context.ServerId, eventArgs.ServerId);
        Assert.NotEmpty(eventArgs.Findings);
    }

    [Fact]
    public async Task GetLatestFindings_ReturnsPersistedResults()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedLockContentionServerAsync();

        var service = CreateTestService();
        var context = TestDataSeeder.CreateTestContext();

        // Run analysis to persist findings
        var findings = await service.AnalyzeAsync(context);
        Assert.NotEmpty(findings);

        // Retrieve without re-running
        var retrieved = await service.GetLatestFindingsAsync(context.ServerId);
        Assert.Equal(findings.Count, retrieved.Count);
    }

    /// <summary>
    /// #13771: the tab drops a stored finding after a pass that found nothing on a window collected to its end. Samples every 15 minutes allow a tail of
    /// 30 and not of 45. A window shorter than the tab's own ends nothing, and neither does any pass a finding stored after its window.
    /// </summary>
    [Theory]
    [InlineData(240, 4, -30, 0)]
    [InlineData(210, 4, -30, 0)]
    [InlineData(195, 4, -30, 1)]
    [InlineData(60, 4, -30, 1)]
    [InlineData(240, 1, -30, 1)]
    [InlineData(240, 4, 1, 1)]
    public async Task APassThatFoundNothing_EndsTheStoredBatch_UnlessCollectionHadStopped(int coveredMinutes, int hours, int storedMinutesAfterWindow, int cards)
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.ClearTestDataAsync();
        await seeder.SeedTestServerAsync();
        await seeder.SeedWaitStatsAsync(new() { ["SOS_SCHEDULER_YIELD"] = (1_600, 1_600, 0) }, coveredMinutes);
        var context = TestDataSeeder.CreateTestContext();
        context.TimeRangeStart = context.TimeRangeEnd.AddHours(-hours);
        /* The class shares one store, and its other passes end at the same instant. */
        QuietPasses.For(_duckDb).Record(context.ServerId, DateTime.MinValue, null);
        var store = new FindingStore(_duckDb);
        var stored = await store.FilterMutedFindingsAsync(
            [new AnalysisStory { Severity = 1.0, Confidence = 1.0, Category = "config", StoryPath = "FILE_GROWTH", StoryPathHash = "l13771", StoryText = "", RootFactKey = "FILE_GROWTH", FactCount = 1 }],
            context);
        stored[0].AnalysisTime = context.TimeRangeEnd.AddMinutes(storedMinutesAfterWindow);
        await store.InsertFindingsAsync(stored, context);
        var reader = new PerformanceMonitorLite.Analysis.Recommendations.LiteRecommendationsReader(store);
        Assert.Single(await reader.GetRecommendationsAsync(context.ServerId, "server", hoursBack: 48));

        Assert.Empty(await CreateTestService().AnalyzeAsync(context));

        Assert.Equal(cards, (await reader.GetRecommendationsAsync(context.ServerId, "server", hoursBack: 48)).Count);
    }

    [Fact]
    public async Task MuteFinding_ExcludesFromNextRun()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedLogWritePressureServerAsync();

        var service = CreateTestService();
        var context = TestDataSeeder.CreateTestContext();

        // First run
        var findings1 = await service.AnalyzeAsync(context);
        var writelogFinding = findings1.FirstOrDefault(f => f.RootFactKey == "WRITELOG");
        Assert.NotNull(writelogFinding);

        // Mute the WRITELOG finding
        await service.MuteFindingAsync(writelogFinding);

        // Re-seed and re-run — WRITELOG should be excluded
        await seeder.SeedLogWritePressureServerAsync();
        var findings2 = await service.AnalyzeAsync(context);

        Assert.DoesNotContain(findings2, f => f.RootFactKey == "WRITELOG");
    }

    [Fact]
    public async Task AnalyzeAsync_InsufficientData_ReturnsEmptyWithMessage()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedMemoryStarvedServerAsync();

        // Set 72h minimum — test data is only 4h, so this should be rejected
        var service = new AnalysisService(_duckDb) { MinimumDataHours = 72 };
        var context = TestDataSeeder.CreateTestContext();
        var findings = await service.AnalyzeAsync(context);

        Assert.Empty(findings);
        Assert.NotNull(service.InsufficientDataMessage);
        Assert.Contains("Not enough data", service.InsufficientDataMessage);
    }

    [Fact]
    public async Task AnalyzeAsync_BlockingScenario_IncludesBlockingFindings()
    {
        using var seeder = new TestDataSeeder(_duckDb);
        await seeder.SeedBlockingThreadExhaustionServerAsync();

        var service = CreateTestService();
        var findings = await service.AnalyzeAsync(TestDataSeeder.CreateTestContext());

        Assert.NotEmpty(findings);

        // Should have blocking events in findings
        Assert.Contains(findings, f =>
            f.RootFactKey == "BLOCKING_EVENTS" || f.StoryPath.Contains("BLOCKING_EVENTS"));

        var output = TestContext.Current.TestOutputHelper!;
        output.WriteLine($"=== Blocking Thread Exhaustion: {findings.Count} findings ===");
        foreach (var f in findings)
        {
            output.WriteLine($"[{f.Severity:F2}] {f.StoryPath}");
            output.WriteLine(f.StoryText);
            output.WriteLine("");
        }
    }

    /// <summary>
    /// Creates an AnalysisService with MinimumDataHours=0 for testing.
    /// Test scenarios use a 4-hour window which is below the production 72h minimum.
    /// </summary>
    private AnalysisService CreateTestService()
    {
        return new AnalysisService(_duckDb) { MinimumDataHours = 0 };
    }
}
