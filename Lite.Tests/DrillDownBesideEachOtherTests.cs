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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: an on-demand drill-down enriched its findings one after another, so its time was the sum of every enricher's. With
/// <see cref="AnalysisContext.FamilyParallelism"/> above 1 (what analyze_server sets) it enriches up to
/// <see cref="DrillDownCollector.MaxEnricherParallelism"/> findings at once, and each finding's drill-down must stay what the serial
/// pass builds. The overlap tests hold fake enrichers on gates, so they check that findings are in flight together and never read a clock.
/// </summary>
public sealed class DrillDownBesideEachOtherTests : IClassFixture<SharedDuckDbFixture>
{
    /// <summary>A bound on a wait that only fails a test (a pass that never overlaps would otherwise wait forever). It is never a threshold a passing run depends on.</summary>
    private static readonly TimeSpan Stuck = TimeSpan.FromSeconds(30);

    private readonly DuckDbInitializer _duckDb;

    public DrillDownBesideEachOtherTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static AnalysisContext Window(int familyParallelism, CancellationToken cancellationToken = default) => new()
    {
        ServerId = TestDataSeeder.TestServerId,
        ServerName = TestDataSeeder.TestServerName,
        TimeRangeStart = TestDataSeeder.TestPeriodStart,
        TimeRangeEnd = TestDataSeeder.TestPeriodEnd,
        AsOfUtc = TestDataSeeder.TestPeriodEnd,
        WindowEndsAtClock = false,
        FamilyParallelism = familyParallelism,
        CancellationToken = cancellationToken
    };

    private static AnalysisFinding Finding(string key) =>
        new() { RootFactKey = key, StoryPath = key, PathKeys = [key], Severity = 1.0 };

    [Fact]
    public async Task TwoFindingsEnrichBesideEachOther_NotOneAfterTheOther()
    {
        var entered = 0;
        var bothIn = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var collector = new DrillDownCollector(_duckDb)
        {
            /* Each fake holds until the other has started. A pass that runs them one after another never starts the second, so the
               first waits out the guard and the test fails. */
            FindingEnrichmentForTests = async (_, _) =>
            {
                if (Interlocked.Increment(ref entered) == 2) bothIn.TrySetResult();
                await bothIn.Task.WaitAsync(Stuck);
            }
        };

        await collector.EnrichFindingsAsync([Finding("A"), Finding("B")], Window(DuckDbFactCollector.MaxFamilyParallelism));

        Assert.Equal(2, entered);
    }

    [Fact]
    public async Task TheDrillDownNeverRunsMoreFindingsThanTheFactPassReadsAtOnce()
    {
        var running = 0;
        var peak = 0;
        var started = 0;
        var width = DrillDownCollector.MaxEnricherParallelism;
        var fullHouse = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var collector = new DrillDownCollector(_duckDb)
        {
            FindingEnrichmentForTests = async (_, _) =>
            {
                var now = Interlocked.Increment(ref running);
                int seen;
                while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen) { }
                if (Interlocked.Increment(ref started) == width) fullHouse.TrySetResult();
                await release.Task.WaitAsync(Stuck);
                Interlocked.Decrement(ref running);
            }
        };

        var findings = Enumerable.Range(0, width + 3).Select(i => Finding($"F{i}")).ToList();
        var run = collector.EnrichFindingsAsync(findings, Window(width * 4));

        /* The first `width` findings are in at once, and the rest wait behind them until one ends. */
        await fullHouse.Task.WaitAsync(Stuck);
        release.SetResult();
        await run.WaitAsync(Stuck);

        Assert.Equal(width, Volatile.Read(ref peak));
        Assert.Equal(width + 3, Volatile.Read(ref started));
    }

    [Fact]
    public async Task AContextWithNoParallelism_EnrichesOneFindingAtATimeInTheListsOrder()
    {
        var order = new List<string>();
        var running = 0;
        var peak = 0;
        var collector = new DrillDownCollector(_duckDb)
        {
            FindingEnrichmentForTests = async (finding, _) =>
            {
                peak = Math.Max(peak, Interlocked.Increment(ref running));
                await Task.Yield();
                lock (order) order.Add(finding.RootFactKey);
                Interlocked.Decrement(ref running);
            }
        };

        await collector.EnrichFindingsAsync([Finding("A"), Finding("B"), Finding("C")], Window(1));

        Assert.Equal(1, peak);
        Assert.Equal(["A", "B", "C"], order);
    }

    [Fact]
    public async Task ACancelledPass_ThrowsTheCancellationAndLeavesNoFindingRunning()
    {
        using var cts = new CancellationTokenSource();
        var running = 0;
        var bothRunning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var collector = new DrillDownCollector(_duckDb)
        {
            FindingEnrichmentForTests = async (_, _) =>
            {
                if (Interlocked.Increment(ref running) == 2) bothRunning.TrySetResult();
                try { await Task.Delay(Stuck, cts.Token); }
                finally { Interlocked.Decrement(ref running); }
            }
        };
        var context = Window(DuckDbFactCollector.MaxFamilyParallelism, cts.Token);

        var run = collector.EnrichFindingsAsync([Finding("A"), Finding("B")], context);
        await bothRunning.Task.WaitAsync(Stuck);
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(Stuck));
        Assert.Equal(0, Volatile.Read(ref running));
    }

    /// <summary>
    /// The real enrichers over the seeded store: the pass at the on-demand width returns each finding's drill-down as the serial pass does
    /// (same keys in the same order, same rows), and the findings stay in the list's order.
    /// </summary>
    [Fact]
    public async Task TheDrillDownOfEachFinding_IsTheSerialPassesAtTheOnDemandWidth()
    {
        using (var seeder = new TestDataSeeder(_duckDb))
            await seeder.SeedEverythingOnFireServerAsync();

        /* No spill or bad actor finding: those statements order by a score the seeded rows tie on, so even two serial passes may keep different tied rows. */
        static List<AnalysisFinding> Findings() =>
        [
            Finding("DEADLOCKS"), Finding("BLOCKING_EVENTS"), Finding("DB_CONFIG"), Finding("MEMORY_GRANT_PENDING"),
            Finding("TEMPDB_USAGE"), Finding("IO_READ_LATENCY_MS"), Finding("LCK_M_S")
        ];

        /* The deadlock and blocking reads order by a time the seeded rows tie on, so two serial passes may keep different tied rows: those
           two are compared by their keys, in order, and the number of rows under each. Every other finding is compared whole. */
        static string Render(List<AnalysisFinding> findings) =>
            string.Join("\n", findings.Select(f => f.RootFactKey is "DEADLOCKS" or "BLOCKING_EVENTS"
                ? $"{f.RootFactKey}={string.Join(",", (f.DrillDown ?? []).Select(d => $"{d.Key}:{(d.Value is System.Collections.ICollection c ? c.Count : -1)}"))}"
                : $"{f.RootFactKey}={JsonSerializer.Serialize(f.DrillDown)}"));

        var serial = Findings();
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync(serial, Window(1));
        var beside = Findings();
        await new DrillDownCollector(_duckDb).EnrichFindingsAsync(beside, Window(DuckDbFactCollector.MaxFamilyParallelism));

        Assert.Contains(serial, f => f.DrillDown is { Count: > 0 });
        Assert.Equal(serial.Select(f => f.RootFactKey), beside.Select(f => f.RootFactKey));
        Assert.Equal(Render(serial), Render(beside));
    }
}
