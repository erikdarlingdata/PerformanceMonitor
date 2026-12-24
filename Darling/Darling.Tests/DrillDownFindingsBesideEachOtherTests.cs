/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11353: an on-demand pass drills into findings beside each other, as many as its <see cref="AnalysisContext.FamilyParallelism"/>
/// and no more than <see cref="PgFactCollector.MaxFamilyParallelism"/>. The scheduled pass, at width 1, drills one after another.
/// The enrichers are planted, so no store is read.
/// </summary>
public sealed class DrillDownFindingsBesideEachOtherTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(30);

    private static AnalysisFinding Finding(string rootFactKey) => new() { RootFactKey = rootFactKey, StoryPath = rootFactKey };

    private static TaskCompletionSource Hook() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Theory]
    [InlineData(1, 1)]
    [InlineData(3, 3)]
    [InlineData(100, PgFactCollector.MaxFamilyParallelism)]
    public async Task FindingsRunAtTheContextsWidth_NoWiderThanTheCeiling(int familyParallelism, int expectedPeak)
    {
        var context = new AnalysisContext { FamilyParallelism = familyParallelism };
        var findings = Enumerable.Range(0, PgFactCollector.MaxFamilyParallelism + 4).Select(i => Finding("F" + i)).ToList();
        var running = 0;
        var peak = 0;
        var arrived = 0;
        var width = Hook();

        await PgDrillDownCollector.EnrichEachAsync(findings, context, async (finding, _) =>
        {
            var now = Interlocked.Increment(ref running);
            int seen;
            while (now > (seen = Volatile.Read(ref peak)) && Interlocked.CompareExchange(ref peak, now, seen) != seen) { }
            /* The first expectedPeak findings wait for each other, so the width is reached. A pass wider than allowed would
               have a further finding start while those wait. */
            if (Interlocked.Increment(ref arrived) == expectedPeak)
                width.TrySetResult();
            if (arrived <= expectedPeak)
                await width.Task;
            else
                await Task.Yield();
            Interlocked.Decrement(ref running);
            finding.DrillDown = new Dictionary<string, object> { ["rows"] = 1 };
        }).WaitAsync(Limit);

        Assert.Equal(expectedPeak, peak);
        Assert.All(findings, finding => Assert.NotNull(finding.DrillDown));
    }

    [Fact]
    public async Task ADeadlineCut_NamesTheFindingsItStoppedAndTheOnesNotStarted_InFindingOrder()
    {
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { DrillDownDeadline = deadline.Token, FamilyParallelism = 2, DrillDownBudget = TimeSpan.FromSeconds(4.5) };
        var findings = new List<AnalysisFinding>
        {
            Finding("OK1"), Finding("OK2"), Finding("HELD1"), Finding("HELD2"), Finding("NEVER1"), Finding("NEVER2"),
        };
        var held = new CountdownEvent(2);
        var started = new ConcurrentBag<string>();

        var run = PgDrillDownCollector.EnrichEachAsync(findings, context, async (finding, ctx) =>
        {
            started.Add(finding.RootFactKey);
            finding.DrillDown = new Dictionary<string, object> { ["rows"] = 1 };
            if (!finding.RootFactKey.StartsWith("HELD", StringComparison.Ordinal))
                return;
            held.Signal();
            await Task.Delay(Timeout.InfiniteTimeSpan, ctx.CancellationToken);
        });

        /* Both workers are in a held finding, so the two after them have no worker until the deadline fires. */
        Assert.True(await Task.Run(() => held.Wait(Limit)));
        deadline.Cancel();
        await run.WaitAsync(Limit);

        Assert.Equal(new[] { "HELD1", "HELD2", "NEVER1", "NEVER2" }, context.DrillDownsLeftOutForTime);
        Assert.Equal(new[] { "HELD1", "HELD2", "OK1", "OK2" }, started.OrderBy(k => k, StringComparer.Ordinal));
        Assert.NotNull(findings[0].DrillDown);
        Assert.NotNull(findings[1].DrillDown);
        Assert.All(findings.Skip(2), finding => Assert.Null(finding.DrillDown));
    }

    [Fact]
    public async Task AStopFromThePassToken_GetsOutOfAPassRunningBeside_AndIsNotABudgetCut()
    {
        using var pass = new CancellationTokenSource();
        using var deadline = new CancellationTokenSource();
        var context = new AnalysisContext { CancellationToken = pass.Token, DrillDownDeadline = deadline.Token, FamilyParallelism = 2 };
        var findings = new List<AnalysisFinding> { Finding("HELD1"), Finding("HELD2"), Finding("NEVER") };
        var held = new CountdownEvent(2);

        var run = PgDrillDownCollector.EnrichEachAsync(findings, context, async (_, ctx) =>
        {
            held.Signal();
            await Task.Delay(Timeout.InfiniteTimeSpan, ctx.CancellationToken);
        });
        Assert.True(await Task.Run(() => held.Wait(Limit)));
        pass.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => run.WaitAsync(Limit));
        Assert.Empty(context.DrillDownsLeftOutForTime);
    }

    [Fact]
    public async Task EachFindingsEnrichersStayInOrder_AndWriteOnlyItsOwnDrillDown()
    {
        var context = new AnalysisContext { FamilyParallelism = 4 };
        var findings = Enumerable.Range(0, 12).Select(i => Finding("F" + i)).ToList();

        await PgDrillDownCollector.EnrichEachAsync(findings, context, async (finding, _) =>
        {
            var steps = new List<string>();
            finding.DrillDown = new Dictionary<string, object> { ["steps"] = steps };
            foreach (var step in new[] { "one", "two", "three" })
            {
                await Task.Yield();
                steps.Add(finding.RootFactKey + ":" + step);
            }
        }).WaitAsync(Limit);

        for (var i = 0; i < findings.Count; i++)
        {
            Assert.Equal(
                new[] { $"F{i}:one", $"F{i}:two", $"F{i}:three" },
                Assert.IsType<List<string>>(findings[i].DrillDown!["steps"]));
        }
    }
}
