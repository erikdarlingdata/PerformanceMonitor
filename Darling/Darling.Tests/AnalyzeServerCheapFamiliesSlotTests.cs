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
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11977: under the on-demand family deadline one of the gate's slots is kept for the cheap families, so core and long
/// reads that hold every other slot cannot keep the cheap families from starting, and the snapshot reads go before the ones
/// that read the window's history. The families carry the real collect method names (the start tier is looked up by name).
/// The deadline is a token the test fires by hand once the held reads fill the slots, so no test waits on a clock.
/// </summary>
public sealed class AnalyzeServerCheapFamiliesSlotTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private int _heldStarted;
    private int _heldTarget;
    private bool _holdHistoryReads;
    private int _barrier;
    private int _barrierArrived;
    private int _running;
    private int _peak;
    private int _quickRuns;
    private readonly TaskCompletionSource _heldReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _barrierReached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task Held(AnalysisContext context)
    {
        CountRunning();
        if (Interlocked.Increment(ref _heldStarted) == _heldTarget)
            _heldReached.TrySetResult();
        await Task.Delay(Timeout.Infinite, context.CancellationToken);
    }

    private async Task Quick(List<Fact> facts, string key)
    {
        CountRunning();
        try
        {
            if (_barrier > 0)
            {
                if (Interlocked.Increment(ref _barrierArrived) == _barrier)
                    _barrierReached.TrySetResult();
                await _release.Task;
            }
            else
            {
                await Task.Yield();
            }

            Interlocked.Increment(ref _quickRuns);
            facts.Add(new Fact { Source = "test", Key = key });
        }
        finally
        {
            Interlocked.Decrement(ref _running);
        }
    }

    private void CountRunning()
    {
        var now = Interlocked.Increment(ref _running);
        int seen;
        while (now > (seen = Volatile.Read(ref _peak)) && Interlocked.CompareExchange(ref _peak, now, seen) != seen)
        {
        }
    }

    /* The core tier. */
    private Task WaitStatsAndGroupStepAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "waits");
    private Task CollectProcedureStatsFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "procedure_stats");
    private Task CollectQueryStatsFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "query_stats");
    private Task CollectBadActorFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "bad_actor");

    /* The long and heavy tiers. */
    private Task CollectParameterSensitivityFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "parameter_sensitivity");
    private Task CollectPlanRegressionFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "plan_regression");
    private Task CollectPlanAdvisoryFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "plan_advisory");
    private Task CollectPerfmonFactsAsync(AnalysisContext context, List<Fact> facts) => HeldCore(context, facts, "perfmon");

    /* The cheap tier: snapshot reads first, then the reads of the window's history. */
    private Task CollectServerConfigFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "server_config");
    private Task CollectTraceFlagFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "trace_flag");
    private Task CollectServerPropertiesFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "server_properties");
    private Task CollectIoLatencyFactsAsync(AnalysisContext context, List<Fact> facts) => _holdHistoryReads ? Held(context) : Quick(facts, "io_latency");
    private Task CollectTempDbFactsAsync(AnalysisContext context, List<Fact> facts) => _holdHistoryReads ? Held(context) : Quick(facts, "temp_db");
    private Task CollectBlockingFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "blocking");

    /* The core, long and heavy families hold their slot until the deadline, unless the test counts every family. */
    private Task HeldCore(AnalysisContext context, List<Fact> facts, string key) => _barrier > 0 ? Quick(facts, key) : Held(context);

    private static string Name(string method) => CollectionFailure.FamilyOf(method);

    [Fact]
    public async Task HeldCoreAndLongFamilies_DoNotKeepEveryCheapFamilyFromFinishing_AndTheKeptSlotThenServesTheWaitingLongOne()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = PgFactCollector.MaxFamilyParallelism, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();

        /* Four core reads and the first long one take five slots, and the kept slot is the sixth. Once the cheap families end
           it goes back to the queue, so the second long read starts: six held reads in all, the third long one and the heavy
           one never start. */
        _heldTarget = 6;
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            WaitStatsAndGroupStepAsync,
            CollectServerConfigFactsAsync, CollectTraceFlagFactsAsync, CollectIoLatencyFactsAsync, CollectBlockingFactsAsync,
            CollectQueryStatsFactsAsync,
            CollectParameterSensitivityFactsAsync, CollectPlanRegressionFactsAsync,
            CollectBadActorFactsAsync,
            CollectPerfmonFactsAsync,
            CollectProcedureStatsFactsAsync,
            CollectPlanAdvisoryFactsAsync,
            CollectServerPropertiesFactsAsync
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families);
        await _heldReached.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(new[] { "server_config", "trace_flag", "io_latency", "blocking", "server_properties" }, facts.Select(f => f.Key));
        Assert.Equal(
            new[]
            {
                Name(nameof(WaitStatsAndGroupStepAsync)), Name(nameof(CollectQueryStatsFactsAsync)),
                Name(nameof(CollectParameterSensitivityFactsAsync)), Name(nameof(CollectPlanRegressionFactsAsync)),
                Name(nameof(CollectBadActorFactsAsync)), Name(nameof(CollectPerfmonFactsAsync)),
                Name(nameof(CollectProcedureStatsFactsAsync)), Name(nameof(CollectPlanAdvisoryFactsAsync))
            },
            context.FamiliesLeftOutForTime);
        Assert.Empty(context.CollectionFailures);
    }

    [Fact]
    public async Task SlowHistoryReadsInTheCheapTier_DoNotKeepTheSnapshotReadsFromRunning_AndTheCoreFamiliesAllStart()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = PgFactCollector.MaxFamilyParallelism, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();

        /* The two slow history reads are listed ahead of the snapshot reads. The four core reads hold four slots, the two
           history reads hold the other two, so only the snapshot reads that went first have run. */
        _holdHistoryReads = true;
        _heldTarget = 6;
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            CollectIoLatencyFactsAsync, CollectTempDbFactsAsync, CollectBlockingFactsAsync,
            WaitStatsAndGroupStepAsync, CollectQueryStatsFactsAsync, CollectBadActorFactsAsync, CollectProcedureStatsFactsAsync,
            CollectServerConfigFactsAsync, CollectTraceFlagFactsAsync, CollectServerPropertiesFactsAsync
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families);
        await _heldReached.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(new[] { "server_config", "trace_flag", "server_properties" }, facts.Select(f => f.Key));
        Assert.Equal(
            new[]
            {
                Name(nameof(CollectIoLatencyFactsAsync)), Name(nameof(CollectTempDbFactsAsync)), Name(nameof(CollectBlockingFactsAsync)),
                Name(nameof(WaitStatsAndGroupStepAsync)), Name(nameof(CollectQueryStatsFactsAsync)),
                Name(nameof(CollectBadActorFactsAsync)), Name(nameof(CollectProcedureStatsFactsAsync))
            },
            context.FamiliesLeftOutForTime);
        Assert.Empty(context.CollectionFailures);
    }

    [Fact]
    public async Task EveryFamilyRunsOnce_AndNeverMoreThanTheGateWidthRunAtOnce_WithTheKeptSlotInUse()
    {
        /* A deadline that is never fired, so every family reads to its end. Six reads are held at once, then released. */
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = PgFactCollector.MaxFamilyParallelism, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();
        _barrier = PgFactCollector.MaxFamilyParallelism;
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            WaitStatsAndGroupStepAsync, CollectQueryStatsFactsAsync, CollectBadActorFactsAsync, CollectProcedureStatsFactsAsync,
            CollectParameterSensitivityFactsAsync, CollectPlanRegressionFactsAsync, CollectPlanAdvisoryFactsAsync,
            CollectServerConfigFactsAsync, CollectTraceFlagFactsAsync, CollectServerPropertiesFactsAsync,
            CollectIoLatencyFactsAsync, CollectTempDbFactsAsync, CollectBlockingFactsAsync, CollectPerfmonFactsAsync
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families);
        await _barrierReached.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        _release.TrySetResult();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(families.Length, _quickRuns);
        Assert.Equal(families.Length, facts.Select(f => f.Key).Distinct().Count());
        Assert.Equal(PgFactCollector.MaxFamilyParallelism, _peak);
        Assert.Empty(context.FamiliesLeftOutForTime);
    }

    [Fact]
    public void ALeftOutFamilyThatStarted_SaysWhenItStartedAndHowLongItHadRun_AndOneThatNeverStartedSaysOnlyThat()
    {
        var timeline = new ReadTimeline(AnalysisPassClock.Start().StartTimestamp);
        timeline.Register(ReadTimeline.FamilyStage, ["stopped", "waiting"]);
        timeline.Started(ReadTimeline.FamilyStage, "stopped");
        timeline.Finished(ReadTimeline.FamilyStage, "stopped", stoppedAtDeadline: true);

        var reply = (JsonObject)FamilyTimeBudget.Attach(new JsonObject(), ["stopped", "waiting"], TimeSpan.FromSeconds(3), new JsonSerializerOptions(), timeline);

        var entries = reply["families_left_out"]!.AsArray();
        Assert.True(entries[0]!["started"]!.GetValue<bool>());
        Assert.True(entries[0]!["start_ms"]!.GetValue<long>() >= 0);
        Assert.True(entries[0]!["elapsed_ms"]!.GetValue<long>() >= 0);
        Assert.False(entries[1]!["started"]!.GetValue<bool>());
        Assert.Null(entries[1]!["start_ms"]);
        Assert.Null(entries[1]!["elapsed_ms"]);
    }
}
