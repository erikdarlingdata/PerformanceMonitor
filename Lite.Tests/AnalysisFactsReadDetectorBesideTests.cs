/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11908: <c>get_analysis_facts</c> ran the anomaly detector after its fact pass, so the read paid both. It now starts the detector
/// beside the collectors, as <c>analyze_server</c> does (#11246), and the answer must be the one the serial read gave: the same facts in
/// the same order, scored the same, with the same collection failures.
/// </summary>
public sealed class AnalysisFactsReadDetectorBesideTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = TestDataSeeder.TestServerId;
    private const string ServerName = TestDataSeeder.TestServerName;

    private readonly DuckDbInitializer _duckDb;

    public AnalysisFactsReadDetectorBesideTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private async Task SeedAsync()
    {
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        /* A history behind the window with a spike inside it, so the detectors have baselines and something to say. */
        await AnalyzeServerAsOfPhaseTests.SeedHistoryAsync(_duckDb, ServerId, ServerName, TestDataSeeder.TestPeriodEnd, 10, 0);
    }

    private AnalysisService NewService() => new(_duckDb) { MinimumDataHours = 0 };

    /// <summary>Fails two collectors on purpose, as a collector's own catch records a read that could not run, so the failure list is not empty.</summary>
    private static void FailTwoCollectors(AnalysisContext context, string collector)
    {
        if (collector == "CollectBlockingFactsAsync")
            context.RecordCollectionFailure("test_early", collector, CollectionFailureOutcome.Error, new InvalidOperationException("early"));
        else if (collector == "CollectProcedureStatsFactsAsync")
            context.RecordCollectionFailure("test_late", collector, CollectionFailureOutcome.Cancelled, new OperationCanceledException("late"));
    }

    /// <summary>One fact: its source, key, value, severity and each metadata entry by name.</summary>
    private static string Describe(Fact f) => string.Create(CultureInfo.InvariantCulture,
        $"{f.Source}|{f.Key}|{f.Value:R}|{f.Severity:R}|{f.ServerId}|{string.Join(",", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => $"{m.Key}={m.Value:R}"))}");

    /// <summary>
    /// The facts in the order the read returns them, one entry per run of facts that share a source: the run's facts, sorted. A collector's
    /// statement has no ORDER BY, so two serial reads can return one collector's rows in a different order and the order inside a run is not
    /// what this compares. The order of the runs is, which is what a merge that put the detector's facts ahead of a collector's would change.
    /// The bad actor collector keeps the top rows of a read whose seeded rows tie, so which of them it keeps is the store's to pick: its run
    /// is compared by its length.
    /// </summary>
    private static List<string> InRunOrder(IEnumerable<Fact> facts)
    {
        var runs = new List<List<Fact>>();
        foreach (var fact in facts)
        {
            if (runs.Count > 0 && runs[^1][0].Source == fact.Source)
                runs[^1].Add(fact);
            else
                runs.Add([fact]);
        }

        return [.. runs.Select(run => run[0].Source == "bad_actor"
            ? $"bad_actor: {run.Count} facts"
            : $"{run[0].Source}: {string.Join(" ; ", run.Select(Describe).Order(StringComparer.Ordinal))}")];
    }

    /// <summary>
    /// The read's first collector to start is held until a detector has started. A read that runs the detector after its fact pass never
    /// starts one while the collector is held, so the wait ends at its limit and the detector is seen to start after the collector ended.
    /// A read that runs the collectors one after another starts none of them through this hook, so it holds nothing either.
    /// </summary>
    [Fact(Timeout = 300_000)]
    public async Task TheFactsRead_StartsTheDetectorBeforeTheFactPassHasEnded()
    {
        await SeedAsync();

        var service = NewService();
        using var detectorStarted = new ManualResetEventSlim(false);
        var collectorHeld = 0;
        var detectorStartedWhileCollectorHeld = false;
        service.AnomalyDetectorForTests.DetectorStartedForTests = _ => detectorStarted.Set();
        service.CollectorForTests.CollectorStartedForTests = (_, _) =>
        {
            if (Interlocked.Increment(ref collectorHeld) != 1)
                return;

            /* The wait ends when a detector has started. The limit only ends a read whose detector cannot start beside the collectors. */
            detectorStartedWhileCollectorHeld = detectorStarted.Wait(TimeSpan.FromSeconds(60));
        };

        var (facts, coverage, _) = await service.CollectAndScoreFactsAsync(
            ServerId, ServerName, 4, TestDataSeeder.TestPeriodEnd, TestContext.Current.CancellationToken);

        Assert.True(Volatile.Read(ref collectorHeld) > 0, "no collector started through the beside-each-other path: the read ran its collectors one after another");
        Assert.True(detectorStartedWhileCollectorHeld, "no detector started while a collector was still running: the read ran the detector after its fact pass");
        Assert.NotNull(coverage);
        Assert.Contains(facts, f => f.Source == "anomaly");
    }

    /// <summary>
    /// The read returns what the serial read returned: the collectors' facts in their order, then the detectors', scored the same, with
    /// the same collection failures. The reference is the collector and the detector run one after another on a context at width 1, then
    /// scored, which is what the read did before the detector started beside the collectors.
    /// </summary>
    [Fact]
    public async Task TheFactsRead_ReturnsTheSerialReadsFactsFailuresAndScores()
    {
        await SeedAsync();

        var reference = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = TestDataSeeder.TestPeriodStart,
            TimeRangeEnd = TestDataSeeder.TestPeriodEnd,
            AsOfUtc = TestDataSeeder.TestPeriodEnd,
            WindowEndsAtClock = false
        };
        var expected = await new DuckDbFactCollector(_duckDb) { CollectorFinishedForTests = FailTwoCollectors }.CollectFactsAsync(reference);
        Assert.True(reference.ObservedDurationMs > 0);
        expected.AddRange(await new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb)).DetectAnomaliesAsync(reference));
        new FactScorer().ScoreAll(expected);

        var service = NewService();
        service.CollectorForTests.CollectorFinishedForTests = FailTwoCollectors;
        var (facts, _, caveats) = await service.CollectAndScoreFactsAsync(ServerId, ServerName, 4, TestDataSeeder.TestPeriodEnd);

        var expectedRuns = InRunOrder(expected);
        Assert.True(expectedRuns.Count >= 6, $"the order is only compared across sources that raise facts, saw {expectedRuns.Count} runs");
        Assert.Contains(expected, f => f.Source == "anomaly");
        Assert.Equal(expectedRuns, InRunOrder(facts));
        Assert.Equal(
            reference.CollectionFailures.Select(f => f.Family + "|" + f.Read + "|" + f.Outcome),
            caveats.Failures.Select(f => f.Family + "|" + f.Read + "|" + f.Outcome));
        Assert.Equal(reference.CollectionFamilyCount, caveats.FamiliesTotal);
    }

    /// <summary>
    /// A detector that ends in an exception ends the read as it did when the detector ran after the fact pass: the read logs the fault and
    /// returns no facts and no coverage, with the caveat state of the context, and no read is left running behind it.
    /// </summary>
    [Fact]
    public async Task ADetectorThatThrows_EndsTheFactsReadWithNoFacts_AndLeavesNoReadRunning()
    {
        await SeedAsync();

        var service = NewService();
        var started = 0;
        var finished = 0;
        service.AnomalyDetectorForTests.DetectorStartedForTests = _ =>
        {
            if (Interlocked.Increment(ref started) == 1)
                throw new InvalidOperationException("detector failed");
        };
        service.AnomalyDetectorForTests.DetectorFinishedForTests = _ => Interlocked.Increment(ref finished);

        var (facts, coverage, caveats) = await service.CollectAndScoreFactsAsync(ServerId, ServerName, 4, TestDataSeeder.TestPeriodEnd);

        Assert.True(Volatile.Read(ref started) > 0, "the detector never started");
        /* Every detector that started and did not throw has ended by the time the read returns. */
        Assert.Equal(Volatile.Read(ref started) - 1, Volatile.Read(ref finished));
        Assert.Empty(facts);
        Assert.Null(coverage);
        Assert.NotNull(caveats);
    }
}
