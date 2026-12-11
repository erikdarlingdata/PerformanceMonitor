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
/// #11246: an on-demand <c>analyze_server</c> pass ran its 31 fact collectors and its nine anomaly detectors one after another, so
/// a first call over an archived store paid the sum of every cold read. With <see cref="AnalysisContext.FamilyParallelism"/> and
/// <see cref="AnalysisContext.DetectorParallelism"/> above 1 (what the tool sets, as Darling's does) they run beside each other, and
/// the pass must still return the serial pass's facts. These tests hold both: the reads overlap, and the
/// answer is the same.
/// </summary>
public sealed class AnalyzeServerBesideEachOtherTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = TestDataSeeder.TestServerId;
    private const string ServerName = TestDataSeeder.TestServerName;

    private readonly DuckDbInitializer _duckDb;

    public AnalyzeServerBesideEachOtherTests(SharedDuckDbFixture fixture)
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

    private static AnalysisContext Window(int familyParallelism, int detectorParallelism) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = TestDataSeeder.TestPeriodStart,
        TimeRangeEnd = TestDataSeeder.TestPeriodEnd,
        AsOfUtc = TestDataSeeder.TestPeriodEnd,
        WindowEndsAtClock = false,
        FamilyParallelism = familyParallelism,
        DetectorParallelism = detectorParallelism
    };

    /// <summary>The bad actor collector keeps the top rows of a read whose seeded rows tie on the ranking value, and which of the tied rows
    /// it keeps is the store's to pick, so two serial passes already name different ones. Those facts are compared by count.</summary>
    private static bool IsBadActor(Fact fact) => fact.Key.StartsWith("BAD_ACTOR_", StringComparison.Ordinal);

    /// <summary>Every fact: its source, key, value and each metadata entry by name, sorted. A collector's own statement has no ORDER BY, so
    /// two serial passes can already return one collector's rows in a different order, and the order is not what this compares.</summary>
    private static List<string> Describe(IEnumerable<Fact> facts) => [.. facts.Where(f => !IsBadActor(f)).Select(f => string.Create(CultureInfo.InvariantCulture,
        $"{f.Source}|{f.Key}|{f.Value:R}|{f.ServerId}|{string.Join(",", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => $"{m.Key}={m.Value:R}"))}"))
        .Order(StringComparer.Ordinal)];

    /// <summary>A hook for a pass's start event: the first part to start waits for a second to start, and the answer says whether one did.
    /// A pass that runs its parts one after another never starts a second while the first waits, so the wait ends at its limit.</summary>
    private sealed class Overlap
    {
        private readonly ManualResetEventSlim _second = new(false);
        private int _started;
        private int _overlapped;

        internal bool Happened => Volatile.Read(ref _overlapped) == 1;

        internal void Started()
        {
            if (Interlocked.Increment(ref _started) == 1)
            {
                if (_second.Wait(TimeSpan.FromSeconds(10)))
                    Volatile.Write(ref _overlapped, 1);
            }
            else
            {
                _second.Set();
            }
        }
    }

    [Fact]
    public async Task TheFactCollectors_RunBesideEachOther_AndReturnTheSerialPassesFacts()
    {
        await SeedAsync();

        var serialContext = Window(familyParallelism: 1, detectorParallelism: 1);
        var serial = await new DuckDbFactCollector(_duckDb).CollectFactsAsync(serialContext);

        var overlap = new Overlap();
        var parallelContext = Window(familyParallelism: DuckDbFactCollector.MaxFamilyParallelism, detectorParallelism: 1);
        var parallel = await new DuckDbFactCollector(_duckDb) { CollectorStartedForTests = (_, _) => overlap.Started() }.CollectFactsAsync(parallelContext);

        Assert.True(overlap.Happened, "no second collector started while the first was running: the pass ran its collectors one after another");
        Assert.True(serial.Count > 10, $"the seeded store should raise facts, saw {serial.Count}");
        Assert.Equal(Describe(serial), Describe(parallel));
        Assert.Equal(serial.Count(IsBadActor), parallel.Count(IsBadActor));
        Assert.Equal(
            serialContext.CollectionFailures.Select(f => f.Family + "|" + f.Read + "|" + f.Outcome),
            parallelContext.CollectionFailures.Select(f => f.Family + "|" + f.Read + "|" + f.Outcome));
    }

    [Fact]
    public async Task TheAnomalyDetectors_RunBesideEachOther_AndReturnTheSerialPassesFacts()
    {
        await SeedAsync();

        /* A provider each, so neither run answers from the other's baselines. */
        var serial = await new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb))
            .DetectAnomaliesAsync(Window(familyParallelism: 1, detectorParallelism: 1));

        var overlap = new Overlap();
        var parallel = await new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb)) { DetectorStartedForTests = _ => overlap.Started() }
            .DetectAnomaliesAsync(Window(familyParallelism: 1, detectorParallelism: AnomalyDetector.MaxDetectorParallelism));

        Assert.True(overlap.Happened, "no second detector started while the first was running: the pass ran its detectors one after another");
        Assert.NotEmpty(serial);
        Assert.Equal(Describe(serial), Describe(parallel));
    }
}
