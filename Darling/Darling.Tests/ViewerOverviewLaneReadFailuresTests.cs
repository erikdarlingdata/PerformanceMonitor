/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// What the Overview says when one of its ten lane reads fails. Each lane is drawn from its own read, so one failure costs one
/// lane, and the tab's status line names the reads that failed instead of saying the tab refreshed. A failed baseline read alone is
/// not a failed refresh: the lane drew and only its band is missing. Pure logic over the finished tasks, so no store and no WPF
/// object is needed.
/// </summary>
public sealed class ViewerOverviewLaneReadFailuresTests
{
    private static Task Done() => Task.FromResult(0);

    private static Task Failed(string message) => Task.FromException(new TimeoutException(message));

    [Fact]
    public void EveryReadCompleted_IsNoFailure()
    {
        Assert.Null(OverviewLaneReadFailures.Summary([("CPU %", Done()), ("Wait ms/sec", Done()), ("CPU baseline", Done())]));
    }

    [Fact]
    public void OneFailedRead_IsNamed_WithItsMessage()
    {
        var summary = OverviewLaneReadFailures.Summary([("CPU %", Done()), ("Wait ms/sec", Failed("the read missed its deadline")), ("Buffer Pool MB", Done())]);

        Assert.Contains("Wait ms/sec", summary);
        Assert.Contains("the read missed its deadline", summary);
        Assert.DoesNotContain("CPU %", summary);
        Assert.DoesNotContain("Buffer Pool MB", summary);
    }

    [Fact]
    public void SeveralFailedReads_AreNamedInLaneOrder_AndTheFirstMessageIsGiven()
    {
        var summary = OverviewLaneReadFailures.Summary(
            [("CPU %", Failed("first")), ("Wait ms/sec", Done()), ("I/O ms", Failed("second")), ("I/O baseline", Failed("third"))]);

        Assert.Contains("CPU %, I/O ms, I/O baseline", summary);
        Assert.Contains("first", summary);
        Assert.DoesNotContain("second", summary);
        Assert.DoesNotContain("Wait ms/sec", summary);
    }

    [Fact]
    public void ACancelledRead_IsNamed_WithoutAMessage()
    {
        var summary = OverviewLaneReadFailures.Summary([("CPU %", Task.FromCanceled(new CancellationToken(canceled: true))), ("Wait ms/sec", Done())]);

        Assert.EndsWith("CPU %", summary);
    }

    [Fact]
    public void AFailedBaselineReadAlone_IsNotAFailedRefresh()
    {
        var status = OverviewLaneReadFailures.Status(
            laneReads: [("CPU %", Done()), ("Wait ms/sec", Done()), ("Buffer Pool MB", Done())],
            baselineReads: [("CPU baseline", Failed("the baseline read missed its deadline")), ("Wait baseline", Done())]);

        Assert.Null(status);
    }

    [Fact]
    public void EveryFailedBaselineRead_IsNamedForTheLog()
    {
        var logged = OverviewLaneReadFailures.Summary([("CPU baseline", Failed("first")), ("Wait baseline", Done()), ("I/O baseline", Failed("second"))]);

        Assert.Contains("CPU baseline, I/O baseline", logged);
        Assert.Contains("first", logged);
        Assert.DoesNotContain("Wait baseline", logged);
    }

    [Fact]
    public void AFailedLaneRead_IsAFailedRefresh_AndEveryFailedReadIsNamed()
    {
        var status = OverviewLaneReadFailures.Status(
            laneReads: [("CPU %", Done()), ("Wait ms/sec", Failed("first")), ("Buffer Pool MB", Done())],
            baselineReads: [("CPU baseline", Done()), ("Wait baseline", Failed("second"))]);

        Assert.Contains("Wait ms/sec, Wait baseline", status);
        Assert.Contains("first", status);
        Assert.DoesNotContain("CPU", status);
    }
}
