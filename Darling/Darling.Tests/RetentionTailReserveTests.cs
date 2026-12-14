/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10609: the hourly retention pass keeps a tail reserve for the coverage sweep, the raw purge trigger and the epoch relaunch.
/// The seam repair and the rebuilt rollup refill get the smaller of their own budget and what the pass has left after that reserve.
/// These tests walk the pass's steps in order with the real budgets and the helper the pass calls, each step spending its whole
/// budget, which is the worst case the issue describes.
/// </summary>
public sealed class RetentionTailReserveTests
{
    /// <summary>
    /// The copy's batch budget is the pass budget less its reserve (its finish budget, the seam repair's budget and the tail reserve),
    /// the same arithmetic the pass hands the copy.
    /// </summary>
    private static TimeSpan CopyBatchBudget() =>
        DarlingWorker.RetentionPassBudget - DarlingWorker.RetentionCopyReserve;

    private static TimeSpan Cap(TimeSpan stepBudget, TimeSpan elapsed) =>
        DarlingWorker.CapRetentionStep(stepBudget, elapsed);

    [Fact]
    public void CopyAndSeamRepairAtTheirFullBudgets_LeaveTheRefillNothing_AndItIsSkipped()
    {
        var finish = TimescaleSupport.QueryStoreDailyCopyFinishBudget;

        /* The copy spends its whole batch budget and its whole finish budget. */
        var elapsed = CopyBatchBudget() + finish;

        /* The seam repair takes the whole of its capped budget. */
        var seam = Cap(DarlingWorker.RetentionSeamRepairBudget, elapsed);
        Assert.True(seam > TimeSpan.Zero);
        elapsed += seam;

        /* What is left is exactly the step reserve (the tail reserve and the cleanup allowance, #10635), so the refill's capped budget is
           zero and the pass skips it. */
        var refill = Cap(DarlingWorker.RetentionRefillBudget, elapsed);
        Assert.True(refill <= TimeSpan.Zero, $"the refill got {refill} with {elapsed} spent");
        Assert.Equal(DarlingWorker.RetentionStepReserve, DarlingWorker.RetentionPassBudget - elapsed);
    }

    /// <summary>
    /// #10635: after a step capped by the pass, its cleanup (the seam repair's re-read, the refill's width write and floor read) takes its
    /// whole allowance, and the tail still has its whole reserve. The step spends its whole capped budget, as the worst case does.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(45)]
    [InlineData(120)]
    [InlineData(150)]
    [InlineData(175)]
    [InlineData(200)]
    public void ACappedStepPlusItsFullCleanup_LeavesTheTailItsWholeReserve(int copySeconds)
    {
        var elapsed = TimeSpan.FromSeconds(copySeconds);

        var seam = Cap(DarlingWorker.RetentionSeamRepairBudget, elapsed);
        if (seam > TimeSpan.Zero)
        {
            elapsed += seam + DarlingWorker.RetentionCleanupAllowance;
        }

        Assert.True(
            DarlingWorker.RetentionPassBudget - elapsed >= DarlingWorker.RetentionTailReserve,
            $"after the seam repair and its cleanup {DarlingWorker.RetentionPassBudget - elapsed} is left for the tail, under {DarlingWorker.RetentionTailReserve}");

        var refill = Cap(DarlingWorker.RetentionRefillBudget, elapsed);
        if (refill > TimeSpan.Zero)
        {
            elapsed += refill + DarlingWorker.RetentionCleanupAllowance;
        }

        Assert.True(
            DarlingWorker.RetentionPassBudget - elapsed >= DarlingWorker.RetentionTailReserve,
            $"after the refill and its cleanup {DarlingWorker.RetentionPassBudget - elapsed} is left for the tail, under {DarlingWorker.RetentionTailReserve}");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(10)]
    [InlineData(45)]
    [InlineData(90)]
    [InlineData(120)]
    [InlineData(150)]
    [InlineData(200)]
    public void WhateverTheCopySpent_TheStepsNeverEatIntoTheTailReserve(int copySeconds)
    {
        var elapsed = TimeSpan.FromSeconds(copySeconds);
        var limit = DarlingWorker.RetentionPassBudget - DarlingWorker.RetentionTailReserve;

        var seam = Cap(DarlingWorker.RetentionSeamRepairBudget, elapsed);
        if (seam > TimeSpan.Zero)
        {
            elapsed += seam;
        }
        Assert.True(elapsed <= limit, $"after the seam repair {elapsed} is past {limit}");

        var refill = Cap(DarlingWorker.RetentionRefillBudget, elapsed);
        if (refill > TimeSpan.Zero)
        {
            elapsed += refill;
        }
        Assert.True(elapsed <= limit, $"after the refill {elapsed} is past {limit}");
    }

    [Fact]
    public void ACappedBudget_IsNeverMoreThanTheStepsOwnBudget()
    {
        var own = TimeSpan.FromMinutes(2);
        Assert.Equal(own, DarlingWorker.CapRetentionStepBudget(own, TimeSpan.FromMinutes(5), TimeSpan.Zero, TimeSpan.FromMinutes(1), TimeSpan.Zero));
        Assert.Equal(TimeSpan.FromSeconds(30), DarlingWorker.CapRetentionStepBudget(own, TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(210), TimeSpan.FromMinutes(1), TimeSpan.Zero));
    }

    /// <summary>
    /// A capped budget under the minimum is zero, so the step is skipped instead of starting and pausing at once. Exactly the
    /// minimum still runs. A 5-minute pass, a 1-minute reserve and a 2-minute step leave 300 s less the elapsed time less 60 s.
    /// </summary>
    [Theory]
    [InlineData(239.5, 0)]
    [InlineData(231, 0)]
    [InlineData(230, 10)]
    [InlineData(180, 60)]
    public void ACappedBudgetUnderTheMinimum_IsZero_AndExactlyTheMinimumRuns(double elapsedSeconds, double expectedSeconds)
    {
        var capped = DarlingWorker.CapRetentionStepBudget(
            TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5), TimeSpan.FromSeconds(elapsedSeconds), TimeSpan.FromMinutes(1),
            TimeSpan.FromSeconds(10));
        Assert.Equal(TimeSpan.FromSeconds(expectedSeconds), capped);
    }

    /// <summary>
    /// #10645: one cut step is followed, in sequence, by the corrected daily copy lock's release, the step's own cleanup (the seam
    /// repair's re-read or the refill's after-cut writes, whichever step it was) and the pass connection reopen, each taking its whole
    /// bound. The bounds are read from the code that applies them, not from the allowance, so a bound the allowance leaves out shows
    /// here. After all three the tail still has its whole reserve.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(45)]
    [InlineData(120)]
    [InlineData(150)]
    [InlineData(175)]
    [InlineData(200)]
    public void ACappedStepPlusItsLockReleaseItsCleanupAndItsReopen_LeavesTheTailItsWholeReserve(int copySeconds)
    {
        var rereadOrAfterCut = TimeSpan.FromTicks(Math.Max(
            DarlingWorker.RetentionSeamRereadBudget.Ticks, TimescaleSupport.RebuiltRollupRefillAfterCutTimeout.Ticks));
        var afterCut = RollupBackfill.CopyLockReleaseTimeout + rereadOrAfterCut + DarlingWorker.RetentionReopenTimeout;
        var elapsed = TimeSpan.FromSeconds(copySeconds);

        var seam = Cap(DarlingWorker.RetentionSeamRepairBudget, elapsed);
        if (seam > TimeSpan.Zero)
        {
            elapsed += seam + afterCut;
        }

        Assert.True(
            DarlingWorker.RetentionPassBudget - elapsed >= DarlingWorker.RetentionTailReserve,
            $"after the seam repair and its cleanup {DarlingWorker.RetentionPassBudget - elapsed} is left for the tail, under {DarlingWorker.RetentionTailReserve}");

        var refill = Cap(DarlingWorker.RetentionRefillBudget, elapsed);
        if (refill > TimeSpan.Zero)
        {
            elapsed += refill + afterCut;
        }

        Assert.True(
            DarlingWorker.RetentionPassBudget - elapsed >= DarlingWorker.RetentionTailReserve,
            $"after the refill and its cleanup {DarlingWorker.RetentionPassBudget - elapsed} is left for the tail, under {DarlingWorker.RetentionTailReserve}");
    }
}
