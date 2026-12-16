using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

public sealed partial class PlanRegressionReducedSourceTests
{
    /// <summary>
    /// A store with a day in each of three archive files and the costly plans in the hot table, as <see cref="StoreWithADayInEachFileAsync"/> has, with the
    /// costly plans' cost a parameter so a store can hold no regression. The third file's ids lie far above every id the candidates' texts have.
    /// </summary>
    private async Task<DuckDbInitializer> StoreForTheFinalHoldAsync(long costly)
    {
        var store = await NewStoreAsync();
        var queries = new List<Row>();
        queries.AddRange(Query(1, costly: costly));
        queries.AddRange(Query(2, costly: costly));
        queries.AddRange(Query(3, "Db2", costly));
        var hot = queries.Where(r => r.Interval > 10).Select(r => r with { First = Now.AddDays(-6) }).ToList();
        var first = true;
        foreach (var (interval, back, name) in new[] { (1L, 9, "20260101"), (2L, 8, "20260102") })
        {
            var batch = queries.Where(r => r.Interval == interval).Select(r => r with { First = Now.AddDays(-back) }).ToList();
            if (first) batch.AddRange(hot);
            first = false;
            Publish(store, batch);
            await RefreshAsync(store);
            await ArchiveBeforeAsync(store, Now.AddDays(-1), name + "_000000_query_store_stats.parquet");
        }

        _nextId += 1_000_000;
        var third = queries.Where(r => r.Interval == 1).Select(r => r with { Id = _nextId++, Interval = 3, First = Now.AddDays(-7), CollectionTime = r.CollectionTime.AddHours(2), LastExecution = r.LastExecution.AddHours(2) }).ToList();
        Publish(store, third);
        await RefreshAsync(store);
        await ArchiveBeforeAsync(store, Now.AddDays(-1), "20260103_000000_query_store_stats.parquet");
        await ReconcileAsync(store);
        return store;
    }

    /// <summary>
    /// #11484: the read by day's final step reads the candidates' texts by id from the archive files whose footer range can hold an id, as the keyed
    /// read does, and returns the keyed read's rows. The store has three archive files and the third holds no id a candidate's text has. A final step
    /// that reads the whole archive view reads all three and never looks the ids up, which the lookup's one hold tells apart.
    /// </summary>
    [Fact]
    public async Task TheFinalHold_ReadsTheTextsOnlyFromTheFilesThatHoldTheCandidatesIds_AndReturnsTheKeyedReadsRows()
    {
        var store = await StoreForTheFinalHoldAsync(200_000);
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);

        Assert.True(returned.Count > 0, "no window returned a row, so the equality proves nothing");
        var lookup = byDays.LastPlanRegressionTextLookupForTests;
        Assert.NotNull(lookup);
        Assert.Equal(1, lookup.Holds);
        Assert.True(lookup.Ids > 0, "the final step looked up no id");
        Assert.True(lookup.FilesKept > 1, "the plan kept no archive file for the texts");
        Assert.True(lookup.FilesRead < lookup.FilesKept, $"the final step read {lookup.FilesRead} of {lookup.FilesKept} files for {lookup.Ids} ids");
    }

    /// <summary>
    /// #11246: a one-window read that no compare ran before also opens only the files that can hold its candidates' ids: it reads the footer ranges
    /// itself. Without them every archive file is opened inside the final hold.
    /// </summary>
    [Fact]
    public async Task AOneWindowReadWithNoCompareBefore_ReadsTheTextsOnlyFromTheFilesThatHoldTheCandidatesIds()
    {
        var store = await StoreForTheFinalHoldAsync(200_000);
        var oneWindow = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var context = Context(Now);
        var plan = await store.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-15), PruneFiles: true));

        var (rows, _) = await oneWindow.ReadPlanRegressionCostAsync(context, plan);

        Assert.NotEmpty(rows);
        var lookup = oneWindow.LastPlanRegressionTextLookupForTests;
        Assert.NotNull(lookup);
        Assert.Equal(1, lookup.Holds);
        Assert.True(lookup.FilesKept > 1, "the plan kept no archive file for the texts");
        Assert.True(lookup.FilesRead < lookup.FilesKept, $"the final step read {lookup.FilesRead} of {lookup.FilesKept} files for {lookup.Ids} ids");
    }

    /// <summary>#11484: a read with no candidate reads no archive file for texts, and its answer is empty.</summary>
    [Fact]
    public async Task TheFinalHold_WithNoCandidate_ReadsNoArchiveFile_AndAnswersEmpty()
    {
        var store = await StoreForTheFinalHoldAsync(20_000);
        var byDays = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep() };
        var keyed = new DuckDbFactCollector(store) { CostKeep = new PlanRegressionCostKeep(), PlanRegressionByDaysOffForTests = true };

        var (returned, _) = await AssertTheDaysReadEqualsTheKeyedReadAsync(store, byDays, keyed);

        Assert.Empty(returned);
        var lookup = byDays.LastPlanRegressionTextLookupForTests;
        Assert.NotNull(lookup);
        Assert.Equal(1, lookup.Holds);
        Assert.Equal(0, lookup.Ids);
        Assert.Equal(0, lookup.FilesRead);
        Assert.True(lookup.FilesKept > 0, "the plan kept no archive file, so a read of none proves nothing");
    }

    /// <summary>
    /// #11484: a read cancelled inside its final hold writes the one line that names the hold it was in, with its kind and how long it had held the lock,
    /// and the cancellation still reaches the caller.
    /// </summary>
    [Fact]
    public async Task ACancelledRead_LogsTheHoldItWasIn_AndTheCancellationStillReachesTheCaller()
    {
        var store = await StoreForTheFinalHoldAsync(200_000);
        using var cancel = new CancellationTokenSource();
        var byDays = new DuckDbFactCollector(store)
        {
            CostKeep = new PlanRegressionCostKeep(),
            PlanRegressionTextsAfterCandidatesForTests = _ => cancel.Cancel(),
        };

        AnalysisContext Cancellable(DateTime end) => new()
        {
            ServerId = ServerId,
            ServerName = "SRV",
            TimeRangeStart = end.AddHours(-4),
            TimeRangeEnd = end,
            CancellationToken = cancel.Token,
        };

        AppLogger.DrainBufferedLines();
        await Assert.ThrowsAnyAsync<Exception>(() => byDays.ReadPlanRegressionCostForBothAsync(Cancellable(Now.AddHours(-2)), Cancellable(Now)));

        var lines = AppLogger.DrainBufferedLines().Where(l => l.Contains($"by-day read for server {ServerId}", StringComparison.Ordinal)).ToList();
        var line = Assert.Single(lines);
        Assert.Contains("abandoned in the ranking and texts hold, held ", line, StringComparison.Ordinal);
    }
}
