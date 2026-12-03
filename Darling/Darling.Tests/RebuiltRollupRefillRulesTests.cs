/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10320: the pure rules of the rebuilt-rollup refill. The verb's disk preflight on the refill's plan, the slice width rules, which
/// slices run plain, and the once-per-UTC-day WARNING.
/// </summary>
public sealed class RebuiltRollupRefillRulesTests
{
    private const long GiB = 1024L * 1024 * 1024;

    [Fact]
    public void DiskRefusal_WithNoRoom_RefusesAndNamesTheShortfall()
    {
        var estimate = 4 * GiB;
        var free = 12 * GiB;
        var required = RollupBackfill.RequiredBytes(estimate);
        Assert.True(required > free);

        var refusal = TimescaleSupport.RebuiltRollupRefillDiskRefusal(estimate, free, null);

        Assert.NotNull(refusal);
        Assert.Contains("short by " + RollupBackfillPlan.FormatBytes(required - free), refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void DiskRefusal_WithRoom_Passes()
    {
        var estimate = 4 * GiB;
        Assert.Null(TimescaleSupport.RebuiltRollupRefillDiskRefusal(estimate, RollupBackfill.RequiredBytes(estimate), null));
    }

    [Fact]
    public void DiskRefusal_WhenTheFreeSpaceIsUnknown_Refuses()
    {
        var refusal = TimescaleSupport.RebuiltRollupRefillDiskRefusal(1, 500 * GiB, "the store is on another host");
        Assert.NotNull(refusal);
        Assert.Contains("the store is on another host", refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void Width_HourlyTakesUpToADay_DailyOneBucket()
    {
        Assert.Equal(24, TimescaleSupport.RebuiltRollupRefillMaxWidthBuckets(TimeSpan.FromHours(1)));
        Assert.Equal(1, TimescaleSupport.RebuiltRollupRefillMaxWidthBuckets(TimeSpan.FromDays(1)));
    }

    [Fact]
    public void Width_DoublesUnderAQuarterOfTheBudget_UpToTheMax_AndHoldsOtherwise()
    {
        var budget = TimeSpan.FromMinutes(1);
        Assert.Equal(12, TimescaleSupport.RebuiltRollupRefillWidthAfterSlice(6, TimeSpan.FromSeconds(14), budget, 24));
        Assert.Equal(24, TimescaleSupport.RebuiltRollupRefillWidthAfterSlice(16, TimeSpan.FromSeconds(1), budget, 24));
        Assert.Equal(6, TimescaleSupport.RebuiltRollupRefillWidthAfterSlice(6, TimeSpan.FromSeconds(15), budget, 24));
    }

    [Fact]
    public void Width_HalvesAfterACut_NeverUnderOne()
    {
        Assert.Equal(3, TimescaleSupport.RebuiltRollupRefillWidthAfterCut(6));
        Assert.Equal(1, TimescaleSupport.RebuiltRollupRefillWidthAfterCut(3));
        Assert.Equal(1, TimescaleSupport.RebuiltRollupRefillWidthAfterCut(1));
    }

    [Fact]
    public void ACut_BlamesTheWidth_OnlyAfterAQuarterOfTheBudgetOfItsOwnRun()
    {
        var budget = TimeSpan.FromSeconds(60);
        Assert.True(TimescaleSupport.RebuiltRollupRefillCutBlamesWidth(TimeSpan.FromSeconds(15), budget));
        Assert.True(TimescaleSupport.RebuiltRollupRefillCutBlamesWidth(TimeSpan.FromSeconds(59), budget));
        Assert.False(TimescaleSupport.RebuiltRollupRefillCutBlamesWidth(TimeSpan.FromSeconds(14.9), budget));
        Assert.False(TimescaleSupport.RebuiltRollupRefillCutBlamesWidth(TimeSpan.Zero, budget));
    }

    [Fact]
    public void PendingOverWholeWindow_OnlyWhenTheLogCoversAllOfIt()
    {
        var from = new DateTime(2026, 11, 20, 6, 0, 0);
        var to = from.AddHours(6);
        var a = RollupBackfill.ToInternalMicroseconds(from);
        var b = RollupBackfill.ToInternalMicroseconds(to);
        var middle = RollupBackfill.ToInternalMicroseconds(from.AddHours(3));

        /* Creation's [-infinity, +infinity] entry, and two entries that meet. */
        Assert.True(TimescaleSupport.PendingOverWholeWindow(new (long, long)[] { (long.MinValue, long.MaxValue) }, from, to));
        Assert.True(TimescaleSupport.PendingOverWholeWindow(new (long, long)[] { (middle, b + 5), (a - 5, middle - 1) }, from, to));

        /* A refresh cut after it consumed the top of the window leaves [-infinity, middle): not all of it. */
        Assert.False(TimescaleSupport.PendingOverWholeWindow(new (long, long)[] { (long.MinValue, middle - 1) }, from, to));
        Assert.False(TimescaleSupport.PendingOverWholeWindow(new (long, long)[] { (a, middle - 1), (middle + 1, b) }, from, to));
        Assert.False(TimescaleSupport.PendingOverWholeWindow(new List<(long, long)>(), from, to));
    }

    [Fact]
    public void Warnings_OncePerUtcDayPerRollupAndKind()
    {
        var now = new DateTime(2026, 12, 3, 6, 0, 0, DateTimeKind.Utc);
        var warnings = new RebuiltRollupRefillWarnings(() => now);

        Assert.True(warnings.ShouldWarn("v", "disk"));
        Assert.False(warnings.ShouldWarn("v", "disk"));
        Assert.True(warnings.ShouldWarn("v", "stalled"));
        Assert.True(warnings.ShouldWarn("w", "disk"));

        now = now.AddHours(17);
        Assert.False(warnings.ShouldWarn("v", "disk"));
        now = now.AddHours(1);
        Assert.True(warnings.ShouldWarn("v", "disk"));
    }
}
