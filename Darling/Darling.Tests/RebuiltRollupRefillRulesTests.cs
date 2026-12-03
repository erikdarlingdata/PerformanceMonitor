/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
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

        var refusal = TimescaleSupport.RebuiltRollupRefillDiskRefusal(estimate, free);

        Assert.NotNull(refusal);
        Assert.Contains("short by " + RollupBackfillPlan.FormatBytes(required - free), refusal, StringComparison.Ordinal);
    }

    [Fact]
    public void DiskRefusal_WithRoom_Passes()
    {
        var estimate = 4 * GiB;
        Assert.Null(TimescaleSupport.RebuiltRollupRefillDiskRefusal(estimate, RollupBackfill.RequiredBytes(estimate)));
    }

    /// <summary>A rollup whose span has holes is calibrated over the buckets it holds, the way the verb's distinct count does it, never
    /// over the span: 50 real hourly buckets of 1,000 bytes over a 100-bucket span, all inside the sample window.</summary>
    [Fact]
    public void Calibration_OverAGappySpan_MatchesTheDistinctCount_NotTheSpan()
    {
        var sourceOldest = new DateTime(2026, 11, 1);
        var floor = new DateTime(2026, 11, 20);
        const long Real = 50;
        const long Span = 100;
        const long Bytes = Real * 1000;
        var probe = TimescaleSupport.RebuiltRollupRefillCalibrate(sourceOldest, floor, sampleBuckets: Real, sampleRows: Real, materializedRows: Real, materializedBytes: Bytes);

        long Estimate(long buckets, long bytes) =>
            RollupBackfill.Plan("view", sourceOldest, floor, buckets, bytes, rawBytes: 0, TimeSpan.FromHours(1)).EstimatedBytes;
        var refill = Estimate(probe.MaterializedBuckets, probe.MaterializedBytes);
        Assert.True(refill == Estimate(Real, Bytes) && refill > Estimate(Span, Bytes),
            $"the refill's estimate must match the distinct count's {Estimate(Real, Bytes)} and exceed the span's {Estimate(Span, Bytes)}; it is {refill}");
    }

    /// <summary>The sample's share of the bytes is by rows: a sample of a tenth of the rollup's rows carries a tenth of its bytes, and with
    /// no row statistics every byte is charged to it.</summary>
    [Fact]
    public void Calibration_TakesTheSamplesShareOfTheBytesByRows()
    {
        var shared = TimescaleSupport.RebuiltRollupRefillCalibrate(null, null, sampleBuckets: 168, sampleRows: 1000, materializedRows: 10_000, materializedBytes: 10 * GiB);
        Assert.Equal((168L, GiB), (shared.MaterializedBuckets, shared.MaterializedBytes));
        var unanalyzed = TimescaleSupport.RebuiltRollupRefillCalibrate(null, null, sampleBuckets: 168, sampleRows: 1000, materializedRows: 0, materializedBytes: 10 * GiB);
        Assert.Equal((168L, 10 * GiB), (unanalyzed.MaterializedBuckets, unanalyzed.MaterializedBytes));
    }

    /// <summary>A fleet that shrank: the newest week holds a third of the rows per bucket the week before it did, so the sample alone
    /// would charge each bucket half of what the whole span holds per bucket. The span's density is taken, the one that does not
    /// under-estimate.</summary>
    [Fact]
    public void Calibration_WhereOlderDaysHeldMoreRowsPerBucket_TakesTheSpansDensity()
    {
        var newest = new DateTime(2026, 3, 14, 23, 0, 0, DateTimeKind.Unspecified);
        var oldest = newest.AddHours(-335);
        var probe = TimescaleSupport.RebuiltRollupRefillCalibrate(
            null, oldest, sampleBuckets: 168, sampleRows: 1000, materializedRows: 4000, materializedBytes: 4 * GiB, newest, TimeSpan.FromHours(1));
        Assert.Equal((336L, 4 * GiB), (probe.MaterializedBuckets, probe.MaterializedBytes));

        var steady = TimescaleSupport.RebuiltRollupRefillCalibrate(
            null, oldest, sampleBuckets: 168, sampleRows: 2000, materializedRows: 4000, materializedBytes: 4 * GiB, newest, TimeSpan.FromHours(1));
        Assert.Equal((168L, 2 * GiB), (steady.MaterializedBuckets, steady.MaterializedBytes));
    }

    /// <summary>The marker read the trend and the fleet summary ride on answers false on a store it cannot reach, so the disclosure never
    /// fails the read: nothing listens on port 1.</summary>
    [Fact]
    public async Task ThePendingRead_OnAStoreItCannotReach_AnswersFalse()
    {
        await using var unreachable = NpgsqlDataSource.Create("Host=127.0.0.1;Port=1;Username=refill;Timeout=5;Pooling=false");
        Assert.False(await TimescaleSupport.RebuiltRollupRefillPendingAsync(unreachable, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, default));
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
