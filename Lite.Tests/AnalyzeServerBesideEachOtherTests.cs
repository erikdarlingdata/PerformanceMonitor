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
using System.Runtime.CompilerServices;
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
/// the pass must still return the serial pass's facts in the serial pass's order. The detectors also run beside the collectors, and the
/// two share one limit. These tests hold all of it: the reads overlap, the limit holds, and the answer is the same.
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

    /// <summary>One fact: its source, key, value and each metadata entry by name.</summary>
    private static string Describe(Fact f) => string.Create(CultureInfo.InvariantCulture,
        $"{f.Source}|{f.Key}|{f.Value:R}|{f.ServerId}|{string.Join(",", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => $"{m.Key}={m.Value:R}"))}");

    /// <summary>The bad actor collector keeps the top rows of a read whose seeded rows tie on the ranking value (its statement orders by
    /// the score alone before LIMIT 5), so which of the tied rows it keeps is the store's to pick and two serial passes already name
    /// different ones. Its run is compared by its length and by every key being a bad actor key, at the position the run holds.</summary>
    private static bool IsBadActor(Fact fact) => fact.Source == "bad_actor";

    /// <summary>
    /// The facts in the order a pass returns them, one entry per run of facts that share <paramref name="runOf"/>: the run's name and its
    /// facts, sorted. A collector's own statement has no ORDER BY, so two serial passes can return one collector's rows in a different
    /// order, and the order inside a run is not what this compares. The order of the runs is: a merge that puts one collector's facts
    /// ahead of an earlier collector's changes the list, which is the defect a sorted comparison could not see.
    /// </summary>
    private static List<string> InRunOrder(IEnumerable<Fact> facts, Func<Fact, string> runOf)
    {
        var runs = new List<List<Fact>>();
        foreach (var fact in facts)
        {
            if (runs.Count > 0 && runOf(runs[^1][0]) == runOf(fact))
                runs[^1].Add(fact);
            else
                runs.Add([fact]);
        }

        return [.. runs.Select(run => IsBadActor(run[0])
            ? $"{runOf(run[0])}: {run.Count} bad actor facts, keys {(run.All(f => f.Key.StartsWith("BAD_ACTOR_", StringComparison.Ordinal)) ? "ok" : "wrong")}"
            : $"{runOf(run[0])}: {string.Join(" ; ", run.Select(Describe).Order(StringComparer.Ordinal))}")];
    }

    private static List<string> FailureLines(AnalysisContext context) =>
        [.. context.CollectionFailures.Select(f => f.Family + "|" + f.Read + "|" + f.Outcome)];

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

    /// <summary>
    /// Fails two collectors on purpose, one before the plan regression collector and one after it, the way a collector's own catch
    /// records a read that could not run. The hook runs on the collector's own flow after the collector, in the serial pass and in the
    /// pass that runs them beside each other, so each pass puts the failure in the list where its collector sits.
    /// </summary>
    private static void FailTwoCollectors(AnalysisContext context, string collector)
    {
        if (collector == "CollectBlockingFactsAsync")
            context.RecordCollectionFailure("test_early", collector, CollectionFailureOutcome.Error, new InvalidOperationException("early"));
        else if (collector == "CollectProcedureStatsFactsAsync")
            context.RecordCollectionFailure("test_late", collector, CollectionFailureOutcome.Cancelled, new OperationCanceledException("late"));
    }

    [Fact]
    public async Task TheFactCollectors_RunBesideEachOther_AndReturnTheSerialPassesFactsInTheSerialOrder()
    {
        await SeedAsync();

        var serialContext = Window(familyParallelism: 1, detectorParallelism: 1);
        var serial = await new DuckDbFactCollector(_duckDb) { CollectorFinishedForTests = FailTwoCollectors }.CollectFactsAsync(serialContext);

        var overlap = new Overlap();
        var parallelContext = Window(familyParallelism: DuckDbFactCollector.MaxFamilyParallelism, detectorParallelism: 1);
        var parallel = await new DuckDbFactCollector(_duckDb)
        {
            CollectorStartedForTests = (_, _) => overlap.Started(),
            CollectorFinishedForTests = FailTwoCollectors
        }.CollectFactsAsync(parallelContext);

        Assert.True(overlap.Happened, "no second collector started while the first was running: the pass ran its collectors one after another");
        Assert.True(serial.Count > 10, $"the seeded store should raise facts, saw {serial.Count}");
        var serialRuns = InRunOrder(serial, f => f.Source);
        Assert.True(serialRuns.Count >= 4, $"the order is only compared across collectors that raise facts, saw {serialRuns.Count} runs");
        Assert.Equal(serialRuns, InRunOrder(parallel, f => f.Source));

        /* The failure list is not empty, so its merge order is compared: the two failures come out in the collectors' order. */
        Assert.Equal(["test_early|CollectBlockingFactsAsync|Error", "test_late|CollectProcedureStatsFactsAsync|Cancelled"], FailureLines(serialContext));
        Assert.Equal(FailureLines(serialContext), FailureLines(parallelContext));
    }

    /// <summary>
    /// #11246: the plan regression collector is the pass's longest, so it asks for a slot first and the pass does not wait the other collectors'
    /// time before it starts. With two slots the collectors that start first are the ones that asked first. In the collectors' order the
    /// plan regression collector is the fifteenth of thirty-one to ask, so it starts after fourteen others have run in two slots.
    /// </summary>
    [Fact]
    public async Task ThePlanRegressionCollector_StartsAmongTheFirstOfAnOnDemandPass()
    {
        await SeedAsync();

        var started = new List<string>();
        var facts = await new DuckDbFactCollector(_duckDb)
        {
            CollectorStartedForTests = (_, name) => { lock (started) started.Add(name); }
        }.CollectFactsAsync(Window(familyParallelism: 2, detectorParallelism: 1));

        var position = started.IndexOf(nameof(DuckDbFactCollector.CollectPlanRegressionFactsAsync));
        Assert.True(position >= 0, "the plan regression collector never started");
        Assert.True(position < 4, $"the plan regression collector started {position + 1}th of {started.Count}, behind collectors it need not wait for");
        Assert.NotEmpty(facts);
    }

    [Fact]
    public async Task TheAnomalyDetectors_RunBesideEachOther_AndReturnTheSerialPassesFactsInTheSerialOrder()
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
        /* Each detector raises its own keys, so a run of one key is one detector's facts. */
        var serialRuns = InRunOrder(serial, f => f.Key);
        Assert.True(serialRuns.Count >= 3, $"the order is only compared across detectors that raise facts, saw {serialRuns.Count} runs");
        Assert.Equal(serialRuns, InRunOrder(parallel, f => f.Key));
    }

    /// <summary>
    /// The detectors run beside the collectors (#11246, #11370), and the two share one limit. The anomaly read takes one slot of the gate
    /// before any collector queues, and its worker 0 runs on that slot. Workers 1 to 3 queue for slots beside the collectors, so the gate
    /// may give every free slot to them. The test therefore lets the read's detectors start only once <c>MaxFamilyParallelism - 1</c>
    /// collectors are held. The free slots then belong to collectors, the read's worker 0 is the held detector, and the pass reaches its
    /// limit with one detector and three collectors in every schedule. It checks that no more than the limit is ever held, and that a
    /// detector and a collector are held together at one moment, before the test lets any part go. A pass that runs the read after the
    /// collectors reaches the limit with collectors alone, and the second assertion fails.
    ///
    /// <para>#11745: how long the pass takes to reach the limit is not part of what it guarantees. Before the read's first detector
    /// starts, the read takes the store's read lock twice (the baseline gate and the archive read plan), and that lock is one per process
    /// that waits behind every writer without a bound (an archive or a compaction, or another test class in this process). A stall there
    /// leaves three collectors held and no detector entered, however long it lasts, and the gate is not idle: its four slots are the
    /// read's and the three collectors'. The test therefore waits for the limit with no deadline of its own. It ends the wait when the
    /// pass ends without reaching the limit, which no schedule allows, and a hung pass is ended by the test's timeout.</para>
    /// </summary>
    [Fact(Timeout = 300_000)]
    public async Task TheDetectorsRunBesideTheCollectors_AndTheyShareTheCollectorsLimit()
    {
        await SeedAsync();

        var running = 0;
        var peak = 0;
        var detectorsEntered = 0;
        var heldDetectors = 0;
        var heldCollectors = 0;
        var startedCollectors = new System.Collections.Concurrent.ConcurrentDictionary<string, bool>();
        using var release = new ManualResetEventSlim(false);
        var atTheLimit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enoughCollectorsHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        /* A held part waits at its start until the test lets it go. A part that is not held still counts as running until it ends, so the
           limit is checked against every part that holds a slot. */
        void Entered(bool holds, bool isDetector)
        {
            var now = Interlocked.Increment(ref running);
            int seen;
            while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen)
            {
            }

            if (!holds)
                return;

            if (isDetector)
                Interlocked.Increment(ref heldDetectors);
            else if (Interlocked.Increment(ref heldCollectors) >= DuckDbFactCollector.MaxFamilyParallelism - 1)
                enoughCollectorsHeld.TrySetResult();

            if (Volatile.Read(ref heldDetectors) + Volatile.Read(ref heldCollectors) >= DuckDbFactCollector.MaxFamilyParallelism)
                atTheLimit.TrySetResult();
            /* No timeout of its own: the test lets every held part go in its finally, and a held part that let itself go early would
               end the hold the limit is measured through on a pass that is slow to reach it (#11246). */
            release.Wait();
        }

        var context = Window(DuckDbFactCollector.MaxFamilyParallelism, AnomalyDetector.MaxDetectorParallelism);
        var detector = new AnomalyDetector(_duckDb, new BaselineProvider(_duckDb))
        {
            DetectorStartedForTests = _ =>
                Entered(holds: Interlocked.Increment(ref detectorsEntered) < DuckDbFactCollector.MaxFamilyParallelism, isDetector: true),
            DetectorFinishedForTests = _ => Interlocked.Decrement(ref running)
        };
        /* The read's detectors start once enough collectors are held, so the free slots cannot all go to detectors (#11370). */
        context.AnomalyReadBesideFamilies = new AnomalyReadBesideFamilies(async readContext =>
        {
            /* Waits for the collectors, however long they take to be held: the test's finally ends the wait, and its one deadline (the
               limit assertion below) reports a pass whose collectors never held. */
            await enoughCollectorsHeld.Task;

            return await detector.DetectAnomaliesAsync(readContext);
        });
        var collector = new DuckDbFactCollector(_duckDb)
        {
            CollectorStartedForTests = (_, name) =>
            {
                startedCollectors[name] = true;
                Entered(holds: true, isDetector: false);
            },
            /* The finished hook also runs for the collectors that run ahead of the others, which have no start hook. */
            CollectorFinishedForTests = (_, name) =>
            {
                if (!startedCollectors.TryRemove(name, out var wasStarted))
                    return;
                Interlocked.Decrement(ref running);
            }
        };

        try
        {
            var pass = Task.Run(() => collector.CollectFactsAsync(context));
            /* No deadline: the read's first detector waits for the store's process-wide lock, which has none (#11745). The wait ends when
               the limit is held, or when the pass ends, which only a pass that cannot reach its limit does while a part is held. */
            if (await Task.WhenAny(atTheLimit.Task, pass) == pass)
                await pass;
            Assert.True(atTheLimit.Task.IsCompleted,
                $"the pass ended without its limit of parts held at once: {Volatile.Read(ref heldDetectors)} detectors and {Volatile.Read(ref heldCollectors)} collectors held, {Volatile.Read(ref detectorsEntered)} detectors entered");

            /* Beside each other, measured while every held part is still held. The read holds a slot from the start of the pass and
               its first detector is held, so a pass that runs the read beside the collectors reaches its limit with a detector and a
               collector held. A pass that runs the read after the collectors reaches it with collectors alone. */
            var detectorsHeld = Volatile.Read(ref heldDetectors);
            var collectorsHeld = Volatile.Read(ref heldCollectors);
            Assert.True(detectorsHeld > 0 && collectorsHeld > 0,
                $"the limit was reached with {detectorsHeld} detectors and {collectorsHeld} collectors held: the detectors did not run beside the collectors");

            /* The shared limit: a part that started beyond it would be counted by now, because a free slot starts one at once. */
            await Task.Delay(300, TestContext.Current.CancellationToken);
            Assert.Equal(DuckDbFactCollector.MaxFamilyParallelism, Volatile.Read(ref heldDetectors) + Volatile.Read(ref heldCollectors));
            Assert.True(Volatile.Read(ref running) <= DuckDbFactCollector.MaxFamilyParallelism, $"{Volatile.Read(ref running)} parts running at once");
            release.Set();

            var facts = await pass;
            var anomalies = await context.AnomalyReadBesideFamilies.Run!;
            Assert.Equal(DuckDbFactCollector.MaxFamilyParallelism, Volatile.Read(ref peak));
            Assert.NotEmpty(facts);
            Assert.NotEmpty(anomalies);
            Assert.DoesNotContain(facts, f => f.Source == "anomaly");
        }
        finally
        {
            enoughCollectorsHeld.TrySetResult();
            release.Set();
        }
    }

    /// <summary>
    /// A collector that ends in an exception rethrows it from the pass, and the task that waits for the collectors carries the same
    /// fault. It is observed, so the unobserved task handler (<c>App.OnUnobservedTaskException</c>, which logs an Error) does not log
    /// the fault a second time at the next collection.
    /// </summary>
    [Fact]
    public async Task ACollectorThatThrows_IsReportedOnceByThePass_AndNotAgainAsAnUnobservedTask()
    {
        await SeedAsync();

        var marker = "unobserved-probe-" + Guid.NewGuid().ToString("N");
        var unobserved = new List<string>();

        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            foreach (var inner in e.Exception.Flatten().InnerExceptions)
            {
                if (inner.Message.Contains(marker, StringComparison.Ordinal))
                    lock (unobserved) unobserved.Add(inner.Message);
            }
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            var thrown = await RunFailingPassAsync(marker);
            Assert.Contains(marker, thrown);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        lock (unobserved)
            Assert.Empty(unobserved);
    }

    /// <summary>Runs one pass whose collector throws, and returns the message the pass threw. Not inlined, so the pass's tasks are out of
    /// reach of every local when the caller collects.</summary>
    [MethodImpl(MethodImplOptions.NoInlining)]
    private async Task<string> RunFailingPassAsync(string marker)
    {
        var collector = new DuckDbFactCollector(_duckDb)
        {
            CollectorStartedForTests = (_, name) =>
            {
                if (name == "CollectServerConfigFactsAsync")
                    throw new InvalidOperationException(marker);
            }
        };
        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(
            () => collector.CollectFactsAsync(Window(DuckDbFactCollector.MaxFamilyParallelism, 1)));
        return thrown.Message;
    }
}
