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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>#10525: behaviour of the PerfCast storage engine on seeded daily series. The as-of instant is passed in,
/// so nothing reads the clock.</summary>
public sealed class StorageHeadroomProjectionTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    /// <summary>One sample a day for <paramref name="days"/> days ending <paramref name="endDay"/> days from the as-of
    /// instant, used size from <paramref name="usedAt"/> (day 0 is today, negative days are the past), allocated
    /// <paramref name="allocatedOverUsedMb"/> above used, growing by <paramref name="autoGrowthMb"/> a step.</summary>
    private static StorageFileSeries Series(
        string type, int fileId, int days, Func<int, decimal> usedAt, decimal maxSizeMb, decimal volumeFreeMb,
        string database = "SalesDb", int endDay = 0, decimal allocatedOverUsedMb = 0m, decimal? autoGrowthMb = 64m)
    {
        var samples = Enumerable.Range(0, days)
            .Select(i => endDay - (days - 1) + i)
            .Select(d => new StorageFileSample(
                AsOf.AddDays(d), usedAt(d), usedAt(d) + allocatedOverUsedMb, maxSizeMb, volumeFreeMb, autoGrowthMb))
            .ToList();
        return new StorageFileSeries(database, fileId, $"file{fileId}", type, "D:\\", samples);
    }

    [Theory]
    [InlineData(0.95, 1, 12.706)]
    [InlineData(0.95, 2, 4.303)]
    [InlineData(0.95, 12, 2.179)]
    [InlineData(0.95, 30, 2.042)]
    [InlineData(0.80, 2, 1.886)]
    [InlineData(0.80, 12, 1.356)]
    public void StudentT_TwoSidedQuantile_MatchesTheTable(double confidence, int degreesOfFreedom, double expected)
    {
        Assert.Equal(expected, StudentT.TwoSidedQuantile(confidence, degreesOfFreedom), 3);
    }

    [Fact]
    public void Band_IsTheTPredictionInterval_ForAKnownFit()
    {
        /* Four samples at days -12, -8, -4 and 0 on the line 1000 + 10 (d + 12), off it by +1, -1, -1, +1. The slope is
           exactly 10 MB a day, the residual standard error sqrt(4 / 2), 2 degrees of freedom. At 30 days out
           sqrt(1 + 1/4 + 36^2 / 80) = sqrt(17.45), so the 95% half width is 4.3027 x 1.41421 x 4.17732 = 25.418 MB and
           the 80% one 1.8856 x the same = 11.140 MB. The normal 1.96 and 1.2816 would give 11.579 and 7.571. */
        var offsets = new Dictionary<int, decimal> { [-12] = 1m, [-8] = -1m, [-4] = -1m, [0] = 1m };
        var samples = offsets
            .Select(o => new StorageFileSample(AsOf.AddDays(o.Key), 1120m + 10m * o.Key + o.Value, 1120m + 10m * o.Key + o.Value, -1m, 100000m, 64m))
            .ToList();
        var file = new StorageFileSeries("SalesDb", 1, "file1", "ROWS", "D:\\", samples);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 30, 1m).Files);

        Assert.Equal(10.0, p.Slope14dMbPerDay!.Value, 6);
        Assert.Equal(25.418, p.Band95MbAtLookahead!.Value, 2);
        Assert.Equal(11.140, p.Band80MbAtLookahead!.Value, 2);
        /* Projected from the latest reading, 1121 MB today, at 10 MB a day for 30 days. */
        Assert.Equal(1421.0, p.ProjectedUsedMbAtLookahead!.Value, 6);
    }

    [Fact]
    public void AgreementFloor_OnePercentOfTheRoom_LetsSmallMissesAgree()
    {
        /* The uneven shape (flat, then 20 MB a day for 14 days) on a volume with 10 TB free. The 14-day line has no
           residual spread, so its band is 0, and the two lines differ by about 1,700 MB at the lookahead's end: well
           inside 1% of 10 TB, so the lines agree and the answer is no limit inside the lookahead. */
        var file = Series("ROWS", 1, 60, d => d <= -14 ? 1000m : 1000m + 20m * (d + 14), -1m, 10485760m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotFullWithinLookahead, p.Status);
        Assert.Equal(0.0, p.Band95MbAtLookahead!.Value, 6);
    }

    [Fact]
    public void ShrinkingFile_IsNotGrowing_AndGetsNoDate()
    {
        var file = Series("ROWS", 1, 60, d => 1000m - 2m * d, -1m, 500m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotGrowing, p.Status);
        Assert.Null(p.FullByUtc);
    }

    [Fact]
    public void EngineCap_IsTheFirstLimit_WhenTheVolumeHasMoreRoom()
    {
        /* 16,770,000 MB used and 100 MB a day, 100 TB free on the volume: the 16 TB cap (16,777,216 MB) is 7,216 MB
           away, about 72 days out. */
        var file = Series("ROWS", 1, 60, d => 16770000m + 100m * d, -1m, 104857600m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageLimitKind.EngineCap, p.FirstLimit.Kind);
        Assert.Equal(7216m, p.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.InRange((p.FullByUtc!.Value - AsOf).TotalDays, 71.0, 73.0);
    }

    [Fact]
    public void MaxSizeZero_StopsAtTheAllocatedSize_NotTheVolume()
    {
        /* max_size 0 is "no growth allowed": the file is allocated 50 MB above used and cannot grow, so it fills in
           5 days at 10 MB a day, long before the 100 GB free on the volume. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, 0m, 102400m, allocatedOverUsedMb: 50m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageLimitKind.AllocatedSize, p.FirstLimit.Kind);
        Assert.Equal(50m, p.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.InRange((p.FullByUtc!.Value - AsOf).TotalDays, 4.9, 5.1);
    }

    [Fact]
    public void AutogrowOff_StopsAtTheAllocatedSize_NotTheVolume()
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 102400m, allocatedOverUsedMb: 50m, autoGrowthMb: 0m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageLimitKind.AllocatedSize, p.FirstLimit.Kind);
        Assert.Equal(50m, p.HeadroomMb);
    }

    [Fact]
    public void StaleFile_LastSampled25DaysBeforeAsOf_IsNotProjected_AndIsNamed()
    {
        var current = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var dropped = Series("ROWS", 3, 35, d => 900m + 10m * d, -1m, 5m, database: "OldDb", endDay: -25);

        var result = StorageHeadroomProjection.Project(new[] { current, dropped }, AsOf, 90, 1m);

        Assert.Equal(1, Assert.Single(result.Files).FileId);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(("OldDb", 3), (left.DatabaseName, left.FileId));
        Assert.StartsWith("No recent sample", left.Reason);
    }

    [Fact]
    public void Tempdb_IsNotProjected_AndIsNamed_WhileMsdbIs()
    {
        var tempdb = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m, database: "tempdb");
        var msdb = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m, database: "msdb");

        var result = StorageHeadroomProjection.Project(new[] { tempdb, msdb }, AsOf, 90, 1m);

        Assert.Equal("msdb", Assert.Single(result.Files).DatabaseName);
        Assert.Equal("tempdb", Assert.Single(result.LeftOut).DatabaseName);
    }

    [Fact]
    public void FilestreamFile_IsNotProjected_AndIsNamed()
    {
        var data = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var filestream = Series("FILESTREAM", 65537, 60, d => 1000m + 10m * d, -1m, 500m);

        var result = StorageHeadroomProjection.Project(new[] { data, filestream }, AsOf, 90, 1m);

        Assert.Equal(1, Assert.Single(result.Files).FileId);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(65537, left.FileId);
        Assert.StartsWith("FILESTREAM", left.Reason);
    }

    [Fact]
    public void SteadyLine_GetsAFullByDate_AtTheFirstLimit()
    {
        /* 10 MB a day with a small alternating wobble, no max size, 500 MB free on the volume: the volume is the first
           limit and the line reaches it about 50 days out. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d + (d % 2 == 0 ? 1m : -1m), -1m, 500m);

        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m);

        var p = Assert.Single(result.Files);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        Assert.NotNull(p.FullByUtc);
        Assert.InRange((p.FullByUtc!.Value - AsOf).TotalDays, 49.0, 51.0);
        Assert.Equal(500m, p.HeadroomMb);
        Assert.Contains(StorageHeadroomProjection.PlanChangesAssumption, result.Assumptions);
    }

    [Fact]
    public void SteadyLine_PastTheLookahead_GetsNoDate()
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotFullWithinLookahead, p.Status);
        Assert.Null(p.FullByUtc);
    }

    [Fact]
    public void UnevenFile_LinesDisagree_GetsGrowthUnevenAndNoDate()
    {
        /* Flat at 1000 MB for 46 days, then 20 MB a day for the last 14: the 14-day line reaches the volume in about 50
           days, the 60-day line is far flatter. */
        var file = Series("ROWS", 1, 60, d => d <= -14 ? 1000m : 1000m + 20m * (d + 14), -1m, 1000m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.GrowthUneven, p.Status);
        Assert.Null(p.FullByUtc);
        Assert.True(p.Slope14dMbPerDay > 2 * p.Slope60dMbPerDay);
    }

    [Fact]
    public void ShortHistory_HasNoSixtyDayLine_GetsNoDate()
    {
        var file = Series("ROWS", 1, 14, d => 1000m + 10m * d, -1m, 200m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.TooLittleHistory, p.Status);
        Assert.Null(p.FullByUtc);
        Assert.NotNull(p.Slope14dMbPerDay);
        Assert.Null(p.Slope60dMbPerDay);
    }

    [Fact]
    public void CappedFile_StopsAtItsMaxSize_BeforeTheVolume()
    {
        /* 5 MB a day, a 1200 MB max size and 100 GB free on the volume: the max size is reached first, 40 days out. */
        var file = Series("ROWS", 1, 60, d => 1000m + 5m * d, 1200m, 102400m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageLimitKind.MaxSize, p.FirstLimit.Kind);
        Assert.Equal(200m, p.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.InRange((p.FullByUtc!.Value - AsOf).TotalDays, 39.0, 41.0);
        Assert.Contains(p.Limits, l => l.Kind == StorageLimitKind.VolumeFree && l.HeadroomMb == 102400m);
    }

    [Fact]
    public void LogFile_IsNotProjected_AndIsNamedAsLeftOut()
    {
        var data = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var log = Series("LOG", 2, 60, d => 200m + 30m * d, 2097152m, 500m);

        var result = StorageHeadroomProjection.Project(new[] { data, log }, AsOf, 90, 1m);

        Assert.Single(result.Files);
        Assert.DoesNotContain(result.Files, f => f.FileId == 2);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(2, left.FileId);
    }

    [Fact]
    public void DataMultiplier_ScalesUsedSize_AndMovesTheHeadroom()
    {
        /* 1000 MB used, 500 MB free on the volume: the first limit is at 1500 MB used, so the file fills at 1.5x data. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);
        var at12 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1.2m).Files);
        var at15 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1.5m).Files);

        Assert.Equal(1.5m, at1.HeadroomMultiplier);
        Assert.Equal(1.5m, at12.HeadroomMultiplier);
        Assert.Equal(500m, at1.HeadroomMb);
        Assert.Equal(1200m, at12.ScaledUsedMb);
        Assert.Equal(300m, at12.HeadroomMb);
        Assert.True(at12.FullByUtc < at1.FullByUtc);
        Assert.Equal(0m, at15.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.AtLimit, at15.Status);
    }

    [Fact]
    public void Lookahead_PastNinetyDays_IsRefused()
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            StorageHeadroomProjection.Project(new List<StorageFileSeries> { file }, AsOf, 91, 1m));
    }
}
