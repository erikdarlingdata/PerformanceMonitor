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
/// #9879: under the on-demand family deadline the light families reach the gate before the heavy ones, so slow reads that
/// hold every slot until the deadline cannot keep a cheap family from starting. The deadline here is a token the test
/// fires by hand, once the light families have finished or every heavy family holds a slot: no test waits on a clock.
/// </summary>
public sealed class AnalyzeServerLightFamiliesFirstTests
{
    private int _heavyStarted;
    private int _lightFinished;
    private readonly TaskCompletionSource _everyHeavyStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _everyLightFinished = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task HoldASlotUntilTheDeadline(AnalysisContext context)
    {
        if (Interlocked.Increment(ref _heavyStarted) == 4)
            _everyHeavyStarted.TrySetResult();
        await Task.Delay(Timeout.Infinite, context.CancellationToken);
    }

    private Task CollectHeavyOneFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectHeavyTwoFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectHeavyThreeFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);
    private Task CollectHeavyFourFactsAsync(AnalysisContext context, List<Fact> facts) => HoldASlotUntilTheDeadline(context);

    private Func<AnalysisContext, List<Fact>, Task> Light(string key) =>
        (context, facts) =>
        {
            facts.Add(new Fact { Source = "test", Key = key });
            if (Interlocked.Increment(ref _lightFinished) == 5)
                _everyLightFinished.TrySetResult();
            return Task.CompletedTask;
        };

    private PgFactCollector.FamilyStartTier TierOf(Func<AnalysisContext, List<Fact>, Task> family) =>
        family.Target == this ? PgFactCollector.FamilyStartTier.Heavy : PgFactCollector.FamilyStartTier.Cheap;

    [Fact]
    public async Task LightFamiliesListedAfterSlowOnes_StartFirst_AndOnlyTheSlowOnesAreLeftOut()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { FamilyParallelism = 4, FamilyDeadline = deadline.Token };
        var facts = new List<Fact>();
        Func<AnalysisContext, List<Fact>, Task>[] families =
        [
            CollectHeavyOneFactsAsync, CollectHeavyTwoFactsAsync, CollectHeavyThreeFactsAsync, CollectHeavyFourFactsAsync,
            Light("A"), Light("B"), Light("C"), Light("D"), Light("E")
        ];

        var pass = PgFactCollector.RunFamiliesAsync(context, facts, families, underDeadline: null, startTier: TierOf);
        await Task.WhenAny(_everyLightFinished.Task, _everyHeavyStarted.Task).WaitAsync(TestContext.Current.CancellationToken);
        deadline.Cancel();

        /* The bound only turns a stage that ignores the deadline into a failure, where it would otherwise never return. */
        await pass.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        Assert.Equal(new[] { "A", "B", "C", "D", "E" }, facts.Select(f => f.Key));
        Assert.Equal(
            new[]
            {
                CollectionFailure.FamilyOf(nameof(CollectHeavyOneFactsAsync)),
                CollectionFailure.FamilyOf(nameof(CollectHeavyTwoFactsAsync)),
                CollectionFailure.FamilyOf(nameof(CollectHeavyThreeFactsAsync)),
                CollectionFailure.FamilyOf(nameof(CollectHeavyFourFactsAsync))
            },
            context.FamiliesLeftOutForTime);
        Assert.Empty(context.CollectionFailures);
    }
}
