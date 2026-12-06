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

    /// <summary>One sample a day for <paramref name="days"/> days ending at the as-of instant, used size from
    /// <paramref name="usedAt"/> (day 0 is today, negative days are the past), allocated equal to used.</summary>
    private static StorageFileSeries Series(
        string type, int fileId, int days, Func<int, decimal> usedAt, decimal maxSizeMb, decimal volumeFreeMb)
    {
        var samples = Enumerable.Range(0, days)
            .Select(i => -(days - 1) + i)
            .Select(d => new StorageFileSample(AsOf.AddDays(d), usedAt(d), usedAt(d), maxSizeMb, volumeFreeMb))
            .ToList();
        return new StorageFileSeries("SalesDb", fileId, $"file{fileId}", type, "D:\\", samples);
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
