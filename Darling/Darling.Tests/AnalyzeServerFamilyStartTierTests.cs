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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11356: under the on-demand family deadline the families the scorer needs first (waits, procedure statistics, query
/// statistics, bad actors) start before any other, so slow cheap-tier and late-tier reads that fill every slot cannot keep
/// them from running, and the long families (plan regression, plan advisory, parameter sensitivity) start right after them,
/// ahead of the cheap tier, so a slow cheap read cannot leave them to start at 2.6 s of a 3 s deadline. The families here carry the real collect method names, because the start tier is looked up by name.
/// The deadline is a token the test fires by hand once five slow reads hold the five slots, so no test waits on a clock.
/// </summary>
public sealed class AnalyzeServerFamilyStartTierTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private int _slowStarted;
    private int _planRegressionStarted;
    private int _planCacheStarted;
    private int _parameterSensitivityStarted;
    private int _planAdvisoryStarted;
    private readonly TaskCompletionSource _fiveSlowReadsHoldASlot = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task HoldASlotUntilTheDeadline(AnalysisContext context)
    {
        if (Interlocked.Increment(ref _slowStarted) == 5)
            _fiveSlowReadsHoldASlot.TrySetResult();
        await Task.Delay(Timeout.Infinite, context.CancellationToken);
    }

    private static Task Quick(List<Fact> facts, string key)
    {
        facts.Add(new Fact { Source = "test", Key = key });
        return Task.CompletedTask;
    }

    /* The core tier. */
    private Task WaitStatsAndGroupStepAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "waits");
    private Task CollectProcedureStatsFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "procedure_stats");
    private Task CollectQueryStatsFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "query_stats");
    private Task CollectBadActorFactsAsync(AnalysisContext context, List<Fact> facts) => Quick(facts, "bad_actor");

    /* Slow reads of the cheap tier and the heavy tier. */
    private Task CollectIoLatencyFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectTempDbFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectMemoryGrantFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectPerfmonFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);

    private Task CollectPlanCacheFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        Interlocked.Increment(ref _planCacheStarted);
        return HoldASlotUntilTheDeadline(context);
    }

    /* The long tier: it starts right after the core one, ahead of the cheap and heavy reads above. */
    private Task CollectParameterSensitivityFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        Interlocked.Increment(ref _parameterSensitivityStarted);
        return HoldASlotUntilTheDeadline(context);
    }

    private Task CollectPlanAdvisoryFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        Interlocked.Increment(ref _planAdvisoryStarted);
        return HoldASlotUntilTheDeadline(context);
    }

    private Task CollectMemoryClerkFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);

    private Task CollectPlanRegressionFactsAsync(AnalysisContext context, List<Fact> facts)
    {
        Interlocked.Increment(ref _planRegressionStarted);
        return HoldASlotUntilTheDeadline(context);
    }

    private static string Name(string method) => CollectionFailure.FamilyOf(method);

    [Fact]
    public async Task AtWidthFive_SlowFamiliesInFrontOfTheCoreOnes_DoNotKeepTheCoreOnesFromRunning_AndThePlanRegressionStartsBeforeTheCheapOnes()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = 5, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();

        /* The order the collector lists them in, so the slow reads sit ahead of procedure statistics as they do in the field. */
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            WaitStatsAndGroupStepAsync,
            CollectIoLatencyFactsAsync, CollectTempDbFactsAsync, CollectMemoryGrantFactsAsync,
            CollectQueryStatsFactsAsync,
            CollectPlanRegressionFactsAsync,
            CollectBadActorFactsAsync,
            CollectPerfmonFactsAsync, CollectPlanCacheFactsAsync,
            CollectProcedureStatsFactsAsync
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families);
        await _fiveSlowReadsHoldASlot.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        /* The core families finished, and the reply keeps list order. */
        Assert.Equal(new[] { "waits", "query_stats", "bad_actor", "procedure_stats" }, facts.Select(f => f.Key));

        /* The five slots went to the plan regression (the long tier, listed after three cheap reads and started ahead of them) and the
           first four slow reads of the cheap and heavy tiers, so the plan cache never started and every slow read is named. */
        Assert.Equal(1, _planRegressionStarted);
        Assert.Equal(0, _planCacheStarted);
        Assert.Equal(
            new[]
            {
                Name(nameof(CollectIoLatencyFactsAsync)), Name(nameof(CollectTempDbFactsAsync)), Name(nameof(CollectMemoryGrantFactsAsync)),
                Name(nameof(CollectPlanRegressionFactsAsync)), Name(nameof(CollectPerfmonFactsAsync)), Name(nameof(CollectPlanCacheFactsAsync))
            },
            context.FamiliesLeftOutForTime);
        Assert.Empty(context.CollectionFailures);
    }

    [Fact]
    public async Task AtWidthFive_ThePlanAdvisoryAndTheParameterSensitivity_StartAheadOfTheCheapReadsListedBeforeThem()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = 5, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();

        /* Four slow cheap reads listed ahead of the two long ones: the five slots cannot hold all six, and the cheap tier started
           first would take four of them. The long families start right after the core ones, so each holds a slot and the last
           cheap read in start order is the one left waiting. */
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            WaitStatsAndGroupStepAsync,
            CollectIoLatencyFactsAsync, CollectTempDbFactsAsync, CollectMemoryGrantFactsAsync, CollectMemoryClerkFactsAsync,
            CollectQueryStatsFactsAsync,
            CollectParameterSensitivityFactsAsync, CollectPlanAdvisoryFactsAsync,
            CollectBadActorFactsAsync,
            CollectProcedureStatsFactsAsync
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families);
        await _fiveSlowReadsHoldASlot.Task.WaitAsync(Limit, TestContext.Current.CancellationToken);
        deadline.Cancel();
        await pass.WaitAsync(Limit, TestContext.Current.CancellationToken);

        Assert.Equal(1, _parameterSensitivityStarted);
        Assert.Equal(1, _planAdvisoryStarted);
        Assert.Equal(new[] { "waits", "query_stats", "bad_actor", "procedure_stats" }, facts.Select(f => f.Key));
        Assert.Equal(
            new[]
            {
                Name(nameof(CollectIoLatencyFactsAsync)), Name(nameof(CollectTempDbFactsAsync)), Name(nameof(CollectMemoryGrantFactsAsync)),
                Name(nameof(CollectMemoryClerkFactsAsync)), Name(nameof(CollectParameterSensitivityFactsAsync)), Name(nameof(CollectPlanAdvisoryFactsAsync))
            },
            context.FamiliesLeftOutForTime);
        Assert.Empty(context.CollectionFailures);
    }
}
