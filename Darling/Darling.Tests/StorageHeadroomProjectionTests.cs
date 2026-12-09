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
        string database = "SalesDb", int endDay = 0, decimal allocatedOverUsedMb = 0m, decimal? autoGrowthMb = 64m,
        int? growthPct = null)
    {
        var samples = Enumerable.Range(0, days)
            .Select(i => endDay - (days - 1) + i)
            .Select(d => new StorageFileSample(
                AsOf.AddDays(d), usedAt(d), usedAt(d) + allocatedOverUsedMb, maxSizeMb, volumeFreeMb, autoGrowthMb, growthPct))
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
        /* Projected from the latest reading, 1121 MB today, at 10 MB a day for 30 days. The band's center is the fitted
           line there, 1120 + 300, and that is exposed beside the projection. */
        Assert.Equal(1421.0, p.ProjectedUsedMbAtLookahead!.Value, 6);
        Assert.Equal(1420.0, p.FittedUsedMbAtLookahead!.Value, 6);
    }

    [Theory]
    [InlineData(6, StorageProjectionStatus.NotFullWithinLookahead)]
    [InlineData(3, StorageProjectionStatus.GrowthUneven)]
    public void AgreementTolerance_IsThe95PercentBand(int olderSlopeMbPerDay, StorageProjectionStatus expected)
    {
        /* The last 14 days grow 10 MB a day with an alternating +/- 40 MB wobble, so the 14-day line (slope 11.23) has
           a wide band: at the 90-day check point its 80% half width is 377 MB and its 95% one 605 MB. The older days grow
           more slowly. At 6 MB a day the 60-day line misses by 461 MB, inside the 95% band but outside the 80% one, so
           the lines agree. At 3 MB a day it misses by 719 MB, outside the 95% band. 5,000 MB free makes the 1% floor 50 MB,
           far under both misses, so only the band can decide. */
        var file = Series("ROWS", 1, 60,
            d => d >= -13 ? 1000m + 10m * d + (d % 2 == 0 ? 40m : -40m) : 870m + olderSlopeMbPerDay * (d + 13), -1m, 5000m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(expected, p.Status);
    }

    [Fact]
    public void ThreeSamplesAWeekApart_GetNoDate_WhileSevenInTheFortnightDo()
    {
        /* Weekly samples leave 3 in the 14-day line (days -13, -6 and 0): 1 degree of freedom, too few for a date. Samples
           every other day leave 7 (days -12 to 0), enough. Both grow 10 MB a day toward 500 MB free, about 50 days out. */
        var weekly = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        weekly = weekly with { Samples = weekly.Samples.Where(s => (int)(AsOf - s.CollectionTimeUtc).TotalDays % 7 == 6 || s.CollectionTimeUtc == AsOf).ToList() };
        var everyOtherDay = Series("ROWS", 2, 60, d => 1000m + 10m * d, -1m, 500m);
        everyOtherDay = everyOtherDay with { Samples = everyOtherDay.Samples.Where(s => (int)(AsOf - s.CollectionTimeUtc).TotalDays % 2 == 0).ToList() };

        var files = StorageHeadroomProjection.Project(new[] { weekly, everyOtherDay }, AsOf, 90, 1m).Files;

        var thin = files.Single(f => f.FileId == 1);
        Assert.Equal(StorageProjectionStatus.TooLittleHistory, thin.Status);
        Assert.Null(thin.FullByUtc);
        Assert.Contains("a date needs 7", thin.Summary);
        Assert.True(thin.LowConfidence);
        Assert.Equal(PerfCastHeadroomState.NoDate, thin.Headroom.State);
        Assert.Null(thin.Headroom.ReachedAtMultiplier);
        Assert.Null(thin.Headroom.ReachedAtUtc);
        var enough = files.Single(f => f.FileId == 2);
        Assert.Equal(StorageProjectionStatus.FullBy, enough.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, enough.Headroom.State);
        Assert.Equal(enough.FullByUtc, enough.Headroom.ReachedAtUtc);
        Assert.True(enough.Headroom.ReachedAtMultiplier <= 1.0);
    }

    [Fact]
    public void FlatFile_WithATinyPositiveSlope_IsNotGrowing()
    {
        /* 0.00000001 MB a day, far under the flat bound: not growth, whatever the sign of the noise. */
        var file = Series("ROWS", 1, 60, d => 1000m + 0.00000001m * (d + 59), -1m, 500m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotGrowing, p.Status);
        /* The multiplier scales today's used size, so the 1500 MB limit is reached at 1500 / 1000 = 1.5x data. */
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, p.Headroom.State);
        Assert.Equal(1.5, p.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Null(p.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void BlankFileType_IsLeftOut_AsAnUnknownType()
    {
        var file = Series("", 7, 60, d => 1000m + 10m * d, -1m, 500m);

        var left = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).LeftOut);

        Assert.Equal(StorageLeftOutKind.NotDataFile, left.Kind);
        Assert.StartsWith("Unknown type file", left.Reason);
    }

    [Fact]
    public void LeftOutFiles_CollapseToOneEntryPerReason_WithACountAndTheFirstFive()
    {
        var files = new List<StorageFileSeries> { Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m) };
        files.AddRange(Enumerable.Range(1, 12).Select(i => Series("LOG", 2, 60, d => 50m, -1m, 500m, database: $"Db{i:00}")));
        files.AddRange(Enumerable.Range(1, 2).Select(i => Series("FULLTEXT", 65536 + i, 60, d => 1m, -1m, 500m)));
        files.Add(Series("ROWS", 1, 60, d => 1000m, -1m, 500m, database: "tempdb"));
        files.Add(Series("ROWS", 2, 60, d => 1000m, -1m, 500m, database: "tempdb"));

        var result = StorageHeadroomProjection.Project(files, AsOf, 90, 1m);

        Assert.Single(result.Files);
        Assert.Equal(new[] { StorageLeftOutKind.Log, StorageLeftOutKind.NotDataFile, StorageLeftOutKind.Tempdb }, result.LeftOut.Select(l => l.Kind).ToArray());
        var logs = result.LeftOut[0];
        Assert.Equal(12, logs.Count);
        Assert.Equal(new[] { "Db01", "Db02", "Db03", "Db04", "Db05" }, logs.FirstFiles.Select(f => f.DatabaseName).ToArray());
        Assert.Equal(2, result.LeftOut[1].Count);
        Assert.StartsWith("FULLTEXT", result.LeftOut[1].Reason);
        Assert.Equal(2, result.LeftOut[2].Count);
    }

    [Fact]
    public void PercentGrowth_Grows_WhilePercentGrowthZero_StopsAtTheAllocatedSize()
    {
        var percent = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 102400m, allocatedOverUsedMb: 50m, autoGrowthMb: null, growthPct: 10);
        var percentOff = Series("ROWS", 2, 60, d => 1000m + 10m * d, -1m, 102400m, allocatedOverUsedMb: 50m, autoGrowthMb: null, growthPct: 0);

        var files = StorageHeadroomProjection.Project(new[] { percent, percentOff }, AsOf, 90, 1m).Files;

        Assert.Equal(StorageLimitKind.VolumeFree, files.Single(f => f.FileId == 1).FirstLimit.Kind);
        Assert.Equal(StorageLimitKind.AllocatedSize, files.Single(f => f.FileId == 2).FirstLimit.Kind);
        Assert.Equal(50m, files.Single(f => f.FileId == 2).HeadroomMb);
    }

    [Fact]
    public void RecencyBound_ExactlyThreeDaysIsKept_AndAMinuteMoreIsLeftOut()
    {
        var kept = Series("ROWS", 1, 50, d => 1000m + 10m * d, -1m, 500m, endDay: -3);
        var dropped = Series("ROWS", 2, 50, d => 1000m + 10m * d, -1m, 500m, endDay: -3);
        dropped = dropped with { Samples = dropped.Samples.Select(s => s with { CollectionTimeUtc = s.CollectionTimeUtc.AddMinutes(-1) }).ToList() };

        var result = StorageHeadroomProjection.Project(new[] { kept, dropped }, AsOf, 90, 1m);

        Assert.Equal(1, Assert.Single(result.Files).FileId);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(StorageLeftOutKind.NoRecentSample, left.Kind);
        Assert.Equal(2, Assert.Single(left.FirstFiles).FileId);
    }

    [Fact]
    public void FileMissingFromTheLatestCollection_IsLeftOut_WhenTheCallerKnowsIt()
    {
        /* The database's latest collection is the as-of instant, where file 1 was last seen. File 2 of the same database
           was last seen a day earlier, so it is not in it: dropped a day ago, inside the 3-day recency bound. */
        var latest = AsOf;
        var present = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m) with { LastSeenUtc = latest };
        var gone = Series("ROWS", 2, 60, d => 1000m + 10m * d, -1m, 500m, endDay: -1) with { LastSeenUtc = latest.AddDays(-1) };

        var known = StorageHeadroomProjection.Project(
            new[] { present with { DatabaseLatestUtc = latest }, gone with { DatabaseLatestUtc = latest } }, AsOf, 90, 1m);
        var unknown = StorageHeadroomProjection.Project(new[] { present, gone }, AsOf, 90, 1m);

        Assert.Equal(1, Assert.Single(known.Files).FileId);
        var left = Assert.Single(known.LeftOut);
        Assert.Equal(StorageLeftOutKind.NotInLatestCollection, left.Kind);
        Assert.Equal(2, Assert.Single(left.FirstFiles).FileId);
        Assert.Equal(2, unknown.Files.Count);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("1000.01")]
    [InlineData("10000000000000000000000000000")]
    public void DataMultiplier_OutsideZeroToAThousand_IsRefused(string multiplier)
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var m = decimal.Parse(multiplier, System.Globalization.CultureInfo.InvariantCulture);

        Assert.Throws<ArgumentOutOfRangeException>(() => StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, m));
    }

    [Fact]
    public void DataMultiplier_OfAThousand_AndALookaheadOfOneDay_AreTaken_AndZeroDaysIsRefused()
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        Assert.Equal(StorageProjectionStatus.AtLimit, Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 1, 1000m).Files).Status);
        Assert.Throws<ArgumentOutOfRangeException>(() => StorageHeadroomProjection.Project(new[] { file }, AsOf, 0, 1m));
    }

    [Theory]
    [InlineData(1, "1 day")]
    [InlineData(2, "2 days")]
    [InlineData(90, "90 days")]
    public void TheLookaheadInTheSentences_IsSingularForOneDay(int lookaheadDays, string words)
    {
        // #11116: lookahead_days 1 read "No limit reached within 1 days" while the CPU sentence said "within 1 day".
        var roomy = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 10485760m);
        var notFull = Assert.Single(StorageHeadroomProjection.Project(new[] { roomy }, AsOf, lookaheadDays, 1m).Files);
        Assert.StartsWith($"No limit reached within {words}, ", notFull.Summary, StringComparison.Ordinal);
        Assert.Contains($"is not reached within {words} at up to ", notFull.Headroom.Sentence, StringComparison.Ordinal);

        var shrinking = Series("ROWS", 1, 60, d => 1000m - 2m * d, -1m, 500m);
        var reached = Assert.Single(StorageHeadroomProjection.Project(new[] { shrinking }, AsOf, lookaheadDays, 1m).Files);
        Assert.Contains($"is reached within {words} at 1.5x data", reached.Headroom.Sentence, StringComparison.Ordinal);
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
        /* The projection's highest point is today's 1000 MB, so the 1500 MB limit is reached at 1.5x data. */
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, p.Headroom.State);
        Assert.Equal(1.5, p.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Null(p.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void AnAzureFileWithNoPositiveMaxSize_GetsNoEngineCap_AndKeepsItsVolumeLimit()
    {
        /* The same file as below with max_size_mb -1 on an Azure SQL Database or managed instance: the 16 TB cap is boxed SQL
           Server's, so the volume's free space is its first limit. */
        var file = Series("ROWS", 1, 60, d => 16770000m + 100m * d, -1m, 104857600m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m, boxedSqlServer: false).Files);

        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        Assert.DoesNotContain(p.Limits, l => l.Kind == StorageLimitKind.EngineCap);

        /* With no volume free space collected either, no limit applies, and the file is left out and named, never given the cap. */
        var bare = new StorageFileSeries("SalesDb", 2, "file2", "ROWS", "", Enumerable.Range(0, 20)
            .Select(i => new StorageFileSample(AsOf.AddDays(i - 19), 1000m + i, 1000m + i, -1m, null, 64m, null)).ToList());
        var result = StorageHeadroomProjection.Project(new[] { bare }, AsOf, 90, 1m, boxedSqlServer: false);
        Assert.Empty(result.Files);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(StorageLeftOutKind.NoLimit, left.Kind);
        Assert.Equal(1, left.Count);

        /* Boxed SQL Server keeps the cap for the same bare file. */
        Assert.Equal(StorageLimitKind.EngineCap, Assert.Single(StorageHeadroomProjection.Project(new[] { bare }, AsOf, 90, 1m).Files).FirstLimit.Kind);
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
        var named = Assert.Single(left.FirstFiles);
        Assert.Equal(("OldDb", 3), (named.DatabaseName, named.FileId));
        Assert.StartsWith("No recent sample", left.Reason);
    }

    [Fact]
    public void Tempdb_IsNotProjected_AndIsNamed_WhileMsdbIs()
    {
        var tempdb = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m, database: "tempdb");
        var msdb = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m, database: "msdb");

        var result = StorageHeadroomProjection.Project(new[] { tempdb, msdb }, AsOf, 90, 1m);

        Assert.Equal("msdb", Assert.Single(result.Files).DatabaseName);
        Assert.Equal("tempdb", Assert.Single(Assert.Single(result.LeftOut).FirstFiles).DatabaseName);
    }

    [Fact]
    public void FilestreamFile_IsNotProjected_AndIsNamed()
    {
        var data = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var filestream = Series("FILESTREAM", 65537, 60, d => 1000m + 10m * d, -1m, 500m);

        var result = StorageHeadroomProjection.Project(new[] { data, filestream }, AsOf, 90, 1m);

        Assert.Equal(1, Assert.Single(result.Files).FileId);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(65537, Assert.Single(left.FirstFiles).FileId);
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
        Assert.Contains(result.Assumptions, a => a.Key == "plan_changes" && a.Sentence == StorageHeadroomProjection.PlanChangesAssumption);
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
    public void AddedDatabases_LowerTheVolumeFreeLimit_ByWhatTheyHoldAtTheLookaheadsEnd()
    {
        /* #10528: 10 MB a day and 500 MB free on the volume. Added databases of 100 MB growing 2.5 MB a day hold
           100 + 2.5 x 90 = 325 MB by the 90-day lookahead's end, so the volume limit has 175 MB of room, reached about
           17.5 days out instead of 50. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d + (d % 2 == 0 ? 1m : -1m), -1m, 500m);

        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m, addedOnVolume: new StorageVolumeAddition(100m, 2.5));

        var p = Assert.Single(result.Files);
        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        Assert.Equal(175m, p.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.FullBy, p.Status);
        Assert.InRange((p.FullByUtc!.Value - AsOf).TotalDays, 16.5, 18.5);
        Assert.Contains(result.Assumptions, a => a.Key == "added_databases");
    }

    [Fact]
    public void AddedDatabasesPastTheVolumesFree_PutTheFileAtItsLimit_AndNameTheShortfall()
    {
        /* #10787: used 50,000 MB, allocated 100,000 MB, 10,000 MB free on the volume, and added databases of 200,000 MB, so the
           volume is 190,000 MB short and the file is at its limit now. */
        var file = Series("ROWS", 1, 60, _ => 50_000m, -1m, 10_000m, allocatedOverUsedMb: 50_000m);

        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 30, 1m, addedOnVolume: new StorageVolumeAddition(200_000m, 0));

        var p = Assert.Single(result.Files);
        Assert.Equal(StorageProjectionStatus.AtLimit, p.Status);
        Assert.Equal(StorageLimitKind.VolumeFree, p.FirstLimit.Kind);
        Assert.Contains("190,000", p.Limit.Basis, StringComparison.Ordinal);
        Assert.Contains("190,000", p.Summary, StringComparison.Ordinal);
        Assert.Equal(1, result.FilesMovedByAddition);
    }

    /// <summary>#11040: 10 MB a day and 500 MB free on the volume, and added databases of 100 MB growing 3.333 MB a day, which hold
    /// 100 + 3.333 x 90 = 399.97 MB by the 90-day lookahead's end.</summary>
    private static StorageHeadroomResult ProjectWithAdded(int databases)
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d + (d % 2 == 0 ? 1m : -1m), -1m, 500m);
        return StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m, addedOnVolume: new StorageVolumeAddition(100m, 3.333) { Databases = databases });
    }

    [Fact]
    public void OneAddedDatabase_IsNamedInTheSingular_InTheAssumptionAndTheLimitBasis()
    {
        var result = ProjectWithAdded(1);

        Assert.Equal(
            "The added database grows no existing file, so it lowers each volume's free space by the 400 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and 3.33 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.",
            result.Assumptions.Single(a => a.Key == "added_databases").Sentence);
        Assert.EndsWith(" free, less the 400 MB the added database holds by the lookahead's end.", Assert.Single(result.Files).Limit.Basis, StringComparison.Ordinal);
    }

    [Fact]
    public void TwoAddedDatabases_AreNamedInThePlural_InTheAssumptionAndTheLimitBasis()
    {
        var result = ProjectWithAdded(2);

        Assert.Equal(
            "The added databases grow no existing file, so they lower each volume's free space by the 400 MB they hold by the lookahead's end (100 MB now, allocated with their log files, and 3.33 MB a day), taken at as_of and as if they landed on each file's volume, so a date against volume free space comes no later than one with their growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.",
            result.Assumptions.Single(a => a.Key == "added_databases").Sentence);
        Assert.EndsWith(" free, less the 400 MB the added databases hold by the lookahead's end.", Assert.Single(result.Files).Limit.Basis, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, "The added database holds 200,000 MB by the lookahead's end and the volume has 10,000 MB free, 190,000 MB short, so the volume is full now and the file is at its limit at its used 50,000 MB.", " The added database needs 190,000 MB more than the volume's 10,000 MB free.")]
    [InlineData(2, "The added databases hold 200,000 MB by the lookahead's end and the volume has 10,000 MB free, 190,000 MB short, so the volume is full now and the file is at its limit at its used 50,000 MB.", " The added databases need 190,000 MB more than the volume's 10,000 MB free.")]
    public void AddedDatabasesPastTheVolumesFree_FollowTheCount_InTheBasisAndTheShortfall(int databases, string basis, string shortfall)
    {
        // #11040: the shortfall case of AddedDatabasesPastTheVolumesFree_PutTheFileAtItsLimit_AndNameTheShortfall, for 1 and 2 databases.
        var file = Series("ROWS", 1, 60, _ => 50_000m, -1m, 10_000m, allocatedOverUsedMb: 50_000m);

        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 30, 1m, addedOnVolume: new StorageVolumeAddition(200_000m, 0) { Databases = databases });

        var p = Assert.Single(result.Files);
        Assert.Equal(basis, p.Limit.Basis);
        Assert.EndsWith(shortfall, p.Summary, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedDatabases_MoveNoFile_WhenNoVolumeFreeWasCollected()
    {
        var file = Series("ROWS", 1, 60, _ => 50_000m, -1m, 10_000m, allocatedOverUsedMb: 50_000m);
        var noVolume = file with { Samples = file.Samples.Select(s => s with { VolumeFreeMb = null }).ToList() };

        var result = StorageHeadroomProjection.Project(new[] { noVolume }, AsOf, 30, 1m, addedOnVolume: new StorageVolumeAddition(200_000m, 0));

        Assert.Equal(0, result.FilesMovedByAddition);
        Assert.NotEqual(StorageLimitKind.VolumeFree, Assert.Single(result.Files).FirstLimit.Kind);
    }

    [Fact]
    public void AddedSchemas_FillAFileThatCannotGrow_WhereTheSameSizeOnTheVolumeDoesNot()
    {
        /* #10539: a 5,000 MB used file allocated at 6,000 MB with autogrow off, and 100,000 MB free on the volume. Schemas of 2,000 MB
           added to its database fill its allocated size now. Databases of the same size on the volume leave its 1,000 MB of room. */
        var file = Series("ROWS", 1, 60, _ => 5_000m, -1m, 100_000m, allocatedOverUsedMb: 1_000m, autoGrowthMb: 0m);

        var onVolume = StorageHeadroomProjection.Project(new[] { file }, AsOf, 30, 1m, addedOnVolume: new StorageVolumeAddition(2_000m, 0));
        var inDatabase = StorageHeadroomProjection.Project(new[] { file }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 2_000m, 0));

        var v = Assert.Single(onVolume.Files);
        Assert.Equal(StorageLimitKind.AllocatedSize, v.FirstLimit.Kind);
        Assert.Equal(1_000m, v.HeadroomMb);
        Assert.Equal(0, onVolume.FilesMovedByAddition);

        var d = Assert.Single(inDatabase.Files);
        Assert.Equal(StorageLimitKind.AllocatedSize, d.FirstLimit.Kind);
        Assert.Equal(7_000m, d.CurrentUsedMb);
        Assert.Equal(-1_000m, d.HeadroomMb);
        Assert.Equal(StorageProjectionStatus.AtLimit, d.Status);
        Assert.Equal(1_000m, d.WithoutAddition!.HeadroomMb);
        Assert.Equal(1, inDatabase.FilesMovedByAddition);
        Assert.Equal(1, inDatabase.FilesTakingDatabaseAddition);
        Assert.Contains(inDatabase.Assumptions, a => a.Key == "added_to_database");
    }

    /// <summary>A data file of SalesDb that can grow, has no max size and no volume free space collected: no limit applies to it off
    /// boxed SQL Server, so it is left out of the projection.</summary>
    private static StorageFileSeries NoLimitFile(int fileId, decimal usedMb) =>
        new("SalesDb", fileId, $"file{fileId}", "ROWS", "D:\\", Enumerable.Range(0, 60)
            .Select(i => new StorageFileSample(AsOf.AddDays(i - 59), usedMb, usedMb, -1m, null, 64m, null))
            .ToList());

    [Fact]
    public void AddedSchemas_SkipAHostFileWithNoLimit_AndSpreadOnlyOnTheFilesWithOne()
    {
        /* #10539: 1,000 MB used with a limit, and 3,000 MB used with none. The file with no limit is not projected, so all 400 MB go on the
           file with a limit, which is the one file taking the addition. */
        var limited = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var unlimited = NoLimitFile(2, 3_000m);

        var result = StorageHeadroomProjection.Project(new[] { limited, unlimited }, AsOf, 30, 1m, boxedSqlServer: false, addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 0));

        var a = Assert.Single(result.Files);
        Assert.Equal(1, a.FileId);
        Assert.Equal(1_400m, a.CurrentUsedMb);
        Assert.Equal(1, result.FilesTakingDatabaseAddition);
        Assert.Contains("on its 1 projected data file", result.Assumptions.Single(x => x.Key == "added_to_database").Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedSchemas_WhenNoHostFileHasALimit_SayTheAdditionWasNotProjected()
    {
        var result = StorageHeadroomProjection.Project(new[] { NoLimitFile(1, 1_000m), NoLimitFile(2, 3_000m) }, AsOf, 30, 1m, boxedSqlServer: false,
            addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 0));

        Assert.Empty(result.Files);
        Assert.Equal(0, result.FilesTakingDatabaseAddition);
        var sentence = result.Assumptions.Single(x => x.Key == "added_to_database").Sentence;
        Assert.Contains("were not projected", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("projected data file", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedSchemas_SpreadOnTheirDatabasesFiles_InProportionToUsedSize()
    {
        /* #10539: 3,000 MB used growing 10 MB a day and 1,000 MB used flat, so 400 MB of schemas growing 4 MB a day put 300 MB and 3 MB a
           day on the first and 100 MB and 1 MB a day on the second. A file of another database takes none. */
        var first = Series("ROWS", 1, 60, d => 3_000m + 10m * d + (d % 2 == 0 ? 0m : 1m), -1m, 100_000m);
        var second = Series("ROWS", 3, 60, _ => 1_000m, -1m, 100_000m);
        var other = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "OtherDb");

        var result = StorageHeadroomProjection.Project(new[] { first, second, other }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 4));

        var a = result.Files.Single(f => f.DatabaseName == "SalesDb" && f.FileId == 1);
        var b = result.Files.Single(f => f.DatabaseName == "SalesDb" && f.FileId == 3);
        var c = result.Files.Single(f => f.DatabaseName == "OtherDb");
        Assert.Equal(3_300m, a.CurrentUsedMb);
        Assert.Equal(1_100m, b.CurrentUsedMb);
        Assert.Equal(13.0, a.Slope14dMbPerDay!.Value, 1);
        Assert.Equal(1.0, b.Slope14dMbPerDay!.Value, 6);
        Assert.Equal(1_000m, c.CurrentUsedMb);
        Assert.Null(c.WithoutAddition);
        Assert.Equal(2, result.FilesTakingDatabaseAddition);
    }

    [Fact]
    public void AddedSchemas_GoOnlyOnTheHostNamedExactly_NotOnADatabaseWhoseNameDiffersOnlyInCase()
    {
        /* #10942: on a case-sensitive instance SalesDb and SALESDB are two databases. The addition names SalesDb as collected, so all
           400 MB go on its file and none on SALESDB's. */
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var twin = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "SALESDB");

        var result = StorageHeadroomProjection.Project(new[] { host, twin }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 0));

        Assert.Equal(1_400m, result.Files.Single(f => f.DatabaseName == "SalesDb").CurrentUsedMb);
        Assert.Equal(1_000m, result.Files.Single(f => f.DatabaseName == "SALESDB").CurrentUsedMb);
        Assert.Equal(1, result.FilesTakingDatabaseAddition);
    }

    [Fact]
    public void AddedSchemas_GoOnAUserDatabaseTempdb_WhileTempdbStaysLeftOut()
    {
        /* #11019: on a case-sensitive instance Tempdb is a user database that can host tenant schemas, and tempdb the system one. Both
           have measured files. Tempdb is projected and takes all 400 MB, and tempdb is left out as tempdb. */
        var user = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "Tempdb");
        var system = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "tempdb");

        var result = StorageHeadroomProjection.Project(new[] { user, system }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("Tempdb", 400m, 0));

        Assert.Equal(1_400m, Assert.Single(result.Files, f => f.DatabaseName == "Tempdb").CurrentUsedMb);
        Assert.DoesNotContain(result.Files, f => f.DatabaseName == "tempdb");
        Assert.Equal(1, result.FilesTakingDatabaseAddition);
        var left = Assert.Single(result.LeftOut);
        Assert.Equal(StorageLeftOutKind.Tempdb, left.Kind);
        Assert.Equal("tempdb", Assert.Single(left.FirstFiles).DatabaseName);
    }

    [Fact]
    public void AddedSchemas_WithNoFileOfTheHostNamedExactly_GoOnNoDatabaseWhoseNameDiffersOnlyInCase()
    {
        /* #10967: on a case-sensitive instance App holds the tenant schemas and has no file rows, and APP is another database with a
           file that can take 400 MB. The engine names the host App as collected, so APP takes none of it, and added_to_database names
           APP as matching only without case. */
        var other = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "APP");

        var result = StorageHeadroomProjection.Project(new[] { other }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("App", 400m, 2));

        var file = Assert.Single(result.Files);
        Assert.Equal("APP", file.DatabaseName);
        Assert.Equal(1_000m, file.CurrentUsedMb);
        Assert.Null(file.WithoutAddition);
        Assert.Equal(0, result.FilesTakingDatabaseAddition);
        Assert.Equal(0, result.FilesMovedByAddition);
        var sentence = result.Assumptions.Single(a => a.Key == "added_to_database").Sentence;
        Assert.Contains("which no collected data file names exactly, and 1 database matches it only without case (APP)", sentence, StringComparison.Ordinal);
        Assert.Contains("were not projected on it.", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedSchemas_WithNoExactHost_GoOnNoneOfTwoNamesEqualWithoutCase()
    {
        /* #10942: no file names salesdb exactly. With SALESDB and SalesDb neither takes the addition, and added_to_database names both. */
        var upper = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "SALESDB");
        var mixed = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var two = StorageHeadroomProjection.Project(new[] { upper, mixed }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("salesdb", 400m, 0));
        Assert.All(two.Files, f => Assert.Equal(1_000m, f.CurrentUsedMb));
        Assert.Equal(0, two.FilesTakingDatabaseAddition);
        Assert.Contains("2 databases match it only without case (SALESDB, SalesDb)", two.Assumptions.Single(a => a.Key == "added_to_database").Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedSchemas_WithNoSizeAndNoGrowth_AreTakenByNoFile()
    {
        // #10942: empty schemas add nothing, so no file counts as taking them.
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var result = StorageHeadroomProjection.Project(new[] { host }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 0m, 0));

        Assert.Equal(0, result.FilesTakingDatabaseAddition);
        Assert.Equal(1_000m, result.Files.Single().CurrentUsedMb);
        Assert.Contains("add no size and no growth", result.Assumptions.Single(a => a.Key == "added_to_database").Sentence, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, "The added schema lives in SalesDb, so its 400 MB now and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(2, "The added schemas live in SalesDb, so their 400 MB now and 2.5 MB a day are spread on its 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    public void AddedSchemasOnTheirHostsFile_FollowTheCount(int schemas, string expected)
    {
        // #11040: one added schema is named in the singular, 2 in the plural.
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var result = StorageHeadroomProjection.Project(new[] { host }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 2.5) { Schemas = schemas });

        Assert.Equal(1, result.FilesTakingDatabaseAddition);
        Assert.Equal(expected, result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    [Theory]
    [InlineData(1, "The added schema lives in SalesDb and adds no size and no growth, so no data file takes it.")]
    [InlineData(2, "The added schemas live in SalesDb and add no size and no growth, so no data file takes them.")]
    public void AddedSchemasWithNoSizeAndNoGrowth_FollowTheCount(int schemas, string expected)
    {
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var result = StorageHeadroomProjection.Project(new[] { host }, AsOf, 30, 1m, addedToDatabase: new StorageDatabaseAddition("SalesDb", 0m, 0) { Schemas = schemas });

        Assert.Equal(expected, result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    [Theory]
    [InlineData(1, "The added schema lives in SalesDb, whose data files have no limit (they can grow, have no max size and no volume free space was collected), so its 400 MB now and 0 MB a day were not projected.")]
    [InlineData(2, "The added schemas live in SalesDb, whose data files have no limit (they can grow, have no max size and no volume free space was collected), so their 400 MB now and 0 MB a day were not projected.")]
    public void AddedSchemasOnHostFilesWithNoLimit_FollowTheCount(int schemas, string expected)
    {
        var result = StorageHeadroomProjection.Project(new[] { NoLimitFile(1, 1_000m) }, AsOf, 30, 1m, boxedSqlServer: false,
            addedToDatabase: new StorageDatabaseAddition("SalesDb", 400m, 0) { Schemas = schemas });

        Assert.Equal(expected, result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    private const double BytesPerMb = 1048576.0;

    /// <summary>#11051: the tenant storage growth for 1 tenant with the size and growth given in MB, null for not measured, the same at
    /// the band's upper edge, so each builder reads its own pair alike. <paramref name="host"/> set makes it the schema unit.</summary>
    private static PerformanceMonitor.Analysis.PerfCast.TenantStorageGrowth TenantStorage(double? sizeMb, double? growthMbPerDay, string? host = null)
    {
        long? size = sizeMb is double s ? (long)(s * BytesPerMb) : null;
        double? growth = growthMbPerDay is double g ? g * BytesPerMb : null;
        return new(size, size, growth, growth, [], [], "") { TenantsAdded = 1, HostDatabase = host };
    }

    private static StorageVolumeAddition VolumeAddition(PerformanceMonitor.Analysis.PerfCast.TenantStorageGrowth storage, bool upper) =>
        (upper
            ? PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperAddition(storage)
            : PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.Addition(storage))!;

    private static StorageDatabaseAddition SchemaAddition(PerformanceMonitor.Analysis.PerfCast.TenantStorageGrowth storage, bool upper) =>
        (upper
            ? PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperDatabaseAddition(storage)
            : PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.DatabaseAddition(storage))!;

    /// <summary>#11051: 10 MB a day and 500 MB free on the volume, over a 90-day lookahead, with the tenant's volume addition.</summary>
    private static string AddedDatabasesSentence(StorageVolumeAddition added)
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d + (d % 2 == 0 ? 1m : -1m), -1m, 500m);
        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m, addedOnVolume: added);
        Assert.Equal(1, result.FilesMovedByAddition);
        return result.Assumptions.Single(a => a.Key == "added_databases").Sentence;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AddedDatabase_WithAKnownSizeAndGrowth_NamesBoth(bool upper)
    {
        var added = VolumeAddition(TenantStorage(100, 2.5), upper);

        Assert.True(added.SizeKnown);
        Assert.True(added.GrowthKnown);
        Assert.Equal(
            "The added database grows no existing file, so it lowers each volume's free space by the 325 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and 2.5 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.",
            AddedDatabasesSentence(added));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AddedDatabase_WithNoGrowthMeasured_SaysTheGrowthIsNotKnown_NotZeroMbADay(bool upper)
    {
        // #11051: the tenant has a size but no growth slope, so the growth is taken as 0 and named as not known.
        var added = VolumeAddition(TenantStorage(100, null), upper);

        Assert.False(added.GrowthKnown);
        Assert.Equal(
            "The added database grows no existing file, so it lowers each volume's free space by the 100 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and growth not known, taken as 0 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.",
            AddedDatabasesSentence(added));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AddedDatabase_WithNoSizeMeasured_SaysTheSizeIsNotKnown_NotZeroMbNow(bool upper)
    {
        var added = VolumeAddition(TenantStorage(null, 2.5), upper);

        Assert.False(added.SizeKnown);
        Assert.Equal(
            "The added database grows no existing file, so it lowers each volume's free space by the 225 MB it holds by the lookahead's end (size not known, taken as 0 MB now, and 2.5 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.",
            AddedDatabasesSentence(added));
    }

    [Theory]
    [InlineData(false, 400.0, 2.5, "The added schema lives in SalesDb, so its 400 MB now and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(true, 400.0, 2.5, "The added schema lives in SalesDb, so its 400 MB now and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(false, 400.0, null, "The added schema lives in SalesDb, so its 400 MB now and its growth, not known and taken as 0 MB a day, are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(true, 400.0, null, "The added schema lives in SalesDb, so its 400 MB now and its growth, not known and taken as 0 MB a day, are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(false, null, 2.5, "The added schema lives in SalesDb, so its size, not known and taken as 0 MB now, and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(true, null, 2.5, "The added schema lives in SalesDb, so its size, not known and taken as 0 MB now, and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.")]
    [InlineData(false, 0.0, null, "The added schema lives in SalesDb and adds no size and no known growth, so no data file takes it.")]
    [InlineData(true, 0.0, null, "The added schema lives in SalesDb and adds no size and no known growth, so no data file takes it.")]
    public void AddedSchema_NamesASizeOrGrowthNotMeasured_AsNotKnown(bool upper, double? sizeMb, double? growthMbPerDay, string expected)
    {
        // #11051: a size or growth the tenant schema has no measure of is taken as 0 and named as not known, never as 0 MB measured.
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var added = SchemaAddition(TenantStorage(sizeMb, growthMbPerDay, "SalesDb"), upper);

        Assert.Equal(sizeMb is not null, added.SizeKnown);
        Assert.Equal(growthMbPerDay is not null, added.GrowthKnown);
        var result = StorageHeadroomProjection.Project(new[] { host }, AsOf, 30, 1m, addedToDatabase: added);
        Assert.Equal(expected, result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    [Fact]
    public void AddedSchema_WithNoGrowthMeasured_OnHostFilesWithNoLimit_SaysTheGrowthIsNotKnown()
    {
        var added = SchemaAddition(TenantStorage(400, null, "SalesDb"), upper: false);

        var result = StorageHeadroomProjection.Project(new[] { NoLimitFile(1, 1_000m) }, AsOf, 30, 1m, boxedSqlServer: false, addedToDatabase: added);

        Assert.Equal(
            "The added schema lives in SalesDb, whose data files have no limit (they can grow, have no max size and no volume free space was collected), so its 400 MB now and its growth, not known and taken as 0 MB a day, were not projected.",
            result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    /// <summary>#11051: the tenant storage growth for 1 tenant with the median and upper edges set apart, in MB, null for not measured.
    /// <paramref name="host"/> set makes it the schema unit.</summary>
    private static PerformanceMonitor.Analysis.PerfCast.TenantStorageGrowth SplitStorage(
        double? sizeMb, double? growthMbPerDay, double? upperSizeMb, double? upperGrowthMbPerDay, string? host = null)
    {
        static long? Size(double? mb) => mb is double s ? (long)(s * BytesPerMb) : null;
        static double? Growth(double? mb) => mb is double g ? g * BytesPerMb : null;
        return new(Size(sizeMb), Size(upperSizeMb), Growth(growthMbPerDay), Growth(upperGrowthMbPerDay), [], [], "") { TenantsAdded = 1, HostDatabase = host };
    }

    private const string AddedDatabaseBothKnown =
        "The added database grows no existing file, so it lowers each volume's free space by the 325 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and 2.5 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.";

    private const string AddedDatabaseNoGrowth =
        "The added database grows no existing file, so it lowers each volume's free space by the 100 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and growth not known, taken as 0 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.";

    private const string AddedDatabaseNoSize =
        "The added database grows no existing file, so it lowers each volume's free space by the 225 MB it holds by the lookahead's end (size not known, taken as 0 MB now, and 2.5 MB a day), taken at as_of and as if it landed on each file's volume, so a date against volume free space comes no later than one with its growth spread over the days. A file whose volume has less free than that is at its limit now, and its limit names the shortfall.";

    private static string AddedDatabaseSentenceFor(bool sizeKnown, bool growthKnown) =>
        !sizeKnown ? AddedDatabaseNoSize : !growthKnown ? AddedDatabaseNoGrowth : AddedDatabaseBothKnown;

    [Theory]
    [InlineData(100.0, 2.5, 100.0, null)]
    [InlineData(100.0, null, 100.0, 2.5)]
    [InlineData(100.0, 2.5, null, 2.5)]
    [InlineData(null, 2.5, 100.0, 2.5)]
    public void AddedDatabase_EachEdgesBuilder_ReadsItsOwnEdgesMeasures(double? sizeMb, double? growthMbPerDay, double? upperSizeMb, double? upperGrowthMbPerDay)
    {
        // #11051: one edge has a measure the other has not, so a builder that read the other edge's field names the wrong one as known.
        var storage = SplitStorage(sizeMb, growthMbPerDay, upperSizeMb, upperGrowthMbPerDay);
        var median = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.Addition(storage)!;
        var upper = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperAddition(storage)!;

        Assert.Equal((sizeMb is not null, growthMbPerDay is not null), (median.SizeKnown, median.GrowthKnown));
        Assert.Equal((upperSizeMb is not null, upperGrowthMbPerDay is not null), (upper.SizeKnown, upper.GrowthKnown));
        Assert.Equal(AddedDatabaseSentenceFor(sizeMb is not null, growthMbPerDay is not null), AddedDatabasesSentence(median));
        Assert.Equal(AddedDatabaseSentenceFor(upperSizeMb is not null, upperGrowthMbPerDay is not null), AddedDatabasesSentence(upper));
    }

    private const string AddedSchemaBothKnown =
        "The added schema lives in SalesDb, so its 400 MB now and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.";

    private const string AddedSchemaNoGrowth =
        "The added schema lives in SalesDb, so its 400 MB now and its growth, not known and taken as 0 MB a day, are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.";

    private const string AddedSchemaNoSize =
        "The added schema lives in SalesDb, so its size, not known and taken as 0 MB now, and 2.5 MB a day are spread on the database's 1 projected data file in proportion to each file's used size, on its used size now and on its slope, and every file limit applies to the sum. SQL Server's proportional fill goes by free space, not used size.";

    private static string AddedSchemaSentence(StorageDatabaseAddition added)
    {
        var host = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m);
        var result = StorageHeadroomProjection.Project(new[] { host }, AsOf, 30, 1m, addedToDatabase: added);
        return result.Assumptions.Single(a => a.Key == "added_to_database").Sentence;
    }

    [Theory]
    [InlineData(400.0, 2.5, 400.0, null)]
    [InlineData(400.0, null, 400.0, 2.5)]
    [InlineData(400.0, 2.5, null, 2.5)]
    [InlineData(null, 2.5, 400.0, 2.5)]
    public void AddedSchema_EachEdgesBuilder_ReadsItsOwnEdgesMeasures(double? sizeMb, double? growthMbPerDay, double? upperSizeMb, double? upperGrowthMbPerDay)
    {
        // #11051: the schema unit's builders, with one edge holding a measure the other has not.
        var storage = SplitStorage(sizeMb, growthMbPerDay, upperSizeMb, upperGrowthMbPerDay, "SalesDb");
        var median = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.DatabaseAddition(storage)!;
        var upper = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpHeadroomTenants.UpperDatabaseAddition(storage)!;

        Assert.Equal((sizeMb is not null, growthMbPerDay is not null), (median.SizeKnown, median.GrowthKnown));
        Assert.Equal((upperSizeMb is not null, upperGrowthMbPerDay is not null), (upper.SizeKnown, upper.GrowthKnown));
        Assert.Equal(sizeMb is null ? AddedSchemaNoSize : growthMbPerDay is null ? AddedSchemaNoGrowth : AddedSchemaBothKnown, AddedSchemaSentence(median));
        Assert.Equal(upperSizeMb is null ? AddedSchemaNoSize : upperGrowthMbPerDay is null ? AddedSchemaNoGrowth : AddedSchemaBothKnown, AddedSchemaSentence(upper));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AddedDatabase_WithNoGrowthMeasured_WhereAMaxSizeBindsFirst_SaysTheGrowthIsNotKnown(bool upper)
    {
        /* #11051: 5 MB a day, a 1200 MB max size and 100 GB free on the volume, so the max size binds first, the added database moves no
           file and added_databases takes its "only volume free space" branch. */
        var file = Series("ROWS", 1, 60, d => 1000m + 5m * d, 1200m, 102400m);
        var added = VolumeAddition(TenantStorage(100, null), upper);

        var result = StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m, addedOnVolume: added);

        Assert.Equal(0, result.FilesMovedByAddition);
        Assert.Equal(StorageLimitKind.MaxSize, Assert.Single(result.Files).FirstLimit.Kind);
        Assert.Equal(
            "The added database grows no existing file and takes only volume free space, the 100 MB it holds by the lookahead's end (100 MB now, allocated with its log files, and growth not known, taken as 0 MB a day), and no file's projection moves with it: no projected file has its volume's free space collected, or each one reaches another limit first.",
            result.Assumptions.Single(a => a.Key == "added_databases").Sentence);
    }

    [Fact]
    public void AddedDatabase_WithNoFileProjected_SaysNoFileIsProjected()
    {
        // #11073: with no file projected at all (a log file only), the sentence says so instead of naming a projected file's volume.
        var log = Series("LOG", 2, 60, d => 1000m + 5m * d, 0m, 102400m);
        var added = VolumeAddition(TenantStorage(100, null), upper: false);

        var result = StorageHeadroomProjection.Project(new[] { log }, AsOf, 90, 1m, addedOnVolume: added);

        Assert.Empty(result.Files);
        Assert.EndsWith("and no file's projection moves with it: no file is projected.", result.Assumptions.Single(a => a.Key == "added_databases").Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void AddedSchema_WithNoGrowthMeasured_OnACaseTwinOfTheHost_SaysTheGrowthIsNotKnown()
    {
        // #11051: App has no file rows and APP matches it only without case, so the addition goes on neither.
        var other = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "APP");
        var added = SchemaAddition(TenantStorage(400, null, "App"), upper: false);

        var result = StorageHeadroomProjection.Project(new[] { other }, AsOf, 30, 1m, addedToDatabase: added);

        Assert.Equal(0, result.FilesTakingDatabaseAddition);
        Assert.Equal(
            "The added schema lives in App, which no collected data file names exactly, and 1 database matches it only without case (APP), so its 400 MB now and its growth, not known and taken as 0 MB a day, were not projected on it.",
            result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
    }

    [Fact]
    public void AddedSchema_WithNoSizeMeasured_OnAHostWithNoProjectedFile_SaysTheSizeIsNotKnown()
    {
        // #11051: only another database has a data file, so SalesDb has no projected data file and no name that matches without case.
        var other = Series("ROWS", 1, 60, _ => 1_000m, -1m, 100_000m, database: "OtherDb");
        var added = SchemaAddition(TenantStorage(null, 2.5, "SalesDb"), upper: true);

        var result = StorageHeadroomProjection.Project(new[] { other }, AsOf, 30, 1m, addedToDatabase: added);

        Assert.Equal(0, result.FilesTakingDatabaseAddition);
        Assert.Equal(
            "The added schema lives in SalesDb, which has no projected data file, so its size, not known and taken as 0 MB now, and 2.5 MB a day were not projected.",
            result.Assumptions.Single(a => a.Key == "added_to_database").Sentence);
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
        Assert.Equal(StorageLeftOutKind.Log, left.Kind);
        Assert.Equal(2, Assert.Single(left.FirstFiles).FileId);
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
    public void FullByAtToday_IsReachedAtToday_AtOrBelowOne_WithTodaysDate_AtAnyAskedMultiplier()
    {
        /* 1000 MB used growing 10 MB a day toward a 1500 MB limit: full in 50 days at 1x, inside 90. The 1x line's highest
           point is 1900 MB at day 90, so the projection reaches the limit by then at 1500 / 1900 = 0.7895, served as 0.79. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);
        var at12 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1.2m).Files);

        Assert.Equal(StorageProjectionStatus.FullBy, at1.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, at1.Headroom.State);
        Assert.Equal(0.79, at1.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.InRange((at1.Headroom.ReachedAtUtc!.Value - AsOf).TotalDays, 49.999, 50.001);
        /* Asked at 1.2x the file fills sooner, but 1x still reaches the limit, so the state, multiplier and date stay
           today's. */
        Assert.True(at12.FullByUtc < at1.FullByUtc);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, at12.Headroom.State);
        Assert.Equal(0.79, at12.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Equal(at1.Headroom.ReachedAtUtc, at12.Headroom.ReachedAtUtc);
        /* The instantaneous multiple, the limit over today's used size, is its own field. */
        Assert.Equal(1.5m, at1.HeadroomMultiplier);
    }

    [Fact]
    public void NotFullWithinTheLookahead_UnderTheHighestOffered_IsReachedWithGrowth_AndNoDateAtToday()
    {
        /* The same file over 28 days reaches 1280 MB, under its 1500 MB limit: 1500 / 1280 = 1.1719, served as 1.18. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);
        var at12 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1.2m).Files);
        var at1175 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1.175m).Files);

        Assert.Equal(StorageProjectionStatus.NotFullWithinLookahead, at1.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, at1.Headroom.State);
        Assert.Equal(1.18, at1.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Null(at1.Headroom.ReachedAtUtc);
        /* At 1.2x, over the reach, the file fills inside the lookahead and that date is given. At 1.175x it fills too,
           but under the 1.18x served, so no date is given beside it. */
        Assert.Equal(StorageProjectionStatus.FullBy, at12.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, at12.Headroom.State);
        Assert.Equal(at12.FullByUtc, at12.Headroom.ReachedAtUtc);
        Assert.Equal(StorageProjectionStatus.FullBy, at1175.Status);
        Assert.Null(at1175.Headroom.ReachedAtUtc);
    }

    [Theory]
    [InlineData(28)]
    [InlineData(90)]
    public void ReachedAtMultiplier_RoundTrips_ProjectingAtItPutsTheFileAtItsLimitAtTheLookahead(int lookaheadDays)
    {
        /* Projecting at the multiplier served puts the file at its 1500 MB limit at the lookahead's end, over it by no more
           than the hundredth it is rounded up by, and a hundredth less leaves it under. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);
        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, lookaheadDays, 1m).Files);
        var reach = (decimal)at1.Headroom.ReachedAtMultiplier!.Value;

        var atReach = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, lookaheadDays, reach).Files);
        var under = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, lookaheadDays, reach - 0.01m).Files);

        Assert.InRange(atReach.ProjectedUsedMbAtLookahead!.Value, 1500.0, 1500.0 + 0.01 * at1.ProjectedUsedMbAtLookahead!.Value);
        Assert.True(under.ProjectedUsedMbAtLookahead < 1500.0);
    }

    [Fact]
    public void AReachAboveTheHighestOffered_IsNotReached_WithNoMultiplier()
    {
        /* 10 MB used growing 0.1 MB a day with 100 GB free: 102,410 MB over the 12.8 MB at day 28 is about 8,000, over the
           1,000 offered. */
        var file = Series("ROWS", 1, 60, d => 10m + 0.1m * d, -1m, 102400m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotFullWithinLookahead, p.Status);
        Assert.Equal(PerfCastHeadroomState.NotReached, p.Headroom.State);
        Assert.Null(p.Headroom.ReachedAtMultiplier);
        Assert.Null(p.Headroom.ReachedAtUtc);
        Assert.Equal(1000.0, p.Headroom.HighestMultiplierOffered);
    }

    [Fact]
    public void StaticFile_AtSixtyPercentOfItsLimit_IsReachedWithGrowth_AtTheLimitOverItsUsedSize()
    {
        /* 600 MB used, flat, against a 1000 MB max size: the data multiplier scales today's used size, so the file reaches
           its limit at 1000 / 600 = 1.6667, served as 1.67, whatever multiplier is asked. */
        var file = Series("ROWS", 1, 60, d => 600m, 1000m, 102400m);

        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);
        var at2 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 2m).Files);

        Assert.Equal(StorageProjectionStatus.NotGrowing, at1.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, at1.Headroom.State);
        Assert.Equal(1.67, at1.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Null(at1.Headroom.ReachedAtUtc);
        /* At 2x the file is at its limit, over the 1.67x reach, so the date is the latest collection's. */
        Assert.Equal(StorageProjectionStatus.AtLimit, at2.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, at2.Headroom.State);
        Assert.Equal(1.67, at2.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Equal(AsOf, at2.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void StaticFile_ReachedAtMultiplier_RoundTrips_ProjectingAtItPutsTheFileAtItsLimit()
    {
        /* Projecting the static 600 MB file at the multiplier served puts it at or over its 1000 MB limit, and a
           hundredth less leaves it under. */
        var file = Series("ROWS", 1, 60, d => 600m, 1000m, 102400m);
        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);
        var reach = (decimal)at1.Headroom.ReachedAtMultiplier!.Value;

        var atReach = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, reach).Files);
        var under = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, reach - 0.01m).Files);

        Assert.Equal(StorageProjectionStatus.AtLimit, atReach.Status);
        Assert.True(atReach.ProjectedUsedMbAtLookahead >= 1000.0);
        Assert.Equal(StorageProjectionStatus.NotGrowing, under.Status);
        Assert.True(under.ProjectedUsedMbAtLookahead < 1000.0);
    }

    [Fact]
    public void StaticFile_FarBelowItsLimit_ReachesItAboveTheHighestOffered_AndIsNotReached()
    {
        /* 10 MB used, flat, with 100 GB free: 102,410 MB over 10 MB is about 10,241, over the 1,000 offered, at 1x and at
           the highest multiplier taken. */
        var file = Series("ROWS", 1, 60, d => 10m, -1m, 102400m);

        foreach (var multiplier in new[] { 1m, 1000m })
        {
            var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, multiplier).Files);

            Assert.Equal(StorageProjectionStatus.NotGrowing, p.Status);
            Assert.Equal(PerfCastHeadroomState.NotReached, p.Headroom.State);
            Assert.Null(p.Headroom.ReachedAtMultiplier);
            Assert.Null(p.Headroom.ReachedAtUtc);
        }
    }

    [Fact]
    public void AtTheReach_TheDateIsWhereTheProjectionReachesTheLimit_ThoughTheLinesNoLongerAgreeThere()
    {
        /* 10 MB a day for the last 14 days up to 1000 MB today, the older days 16 MB lower. The 60-day line misses the
           14-day one by about 4.2 MB at day 28, inside 1% of the 500 MB room at 1x, so 1x is not full inside the 28 days
           and the reach is 1500 / 1280 = 1.1719, served as 1.18. At 1.18x the room is 320 MB and its 1% floor 3.2 MB, under
           the miss scaled to 1.18x, so the asked multiplier's own status is growth uneven. The date comes from the
           projection at 1.18x: 1.18 x (1000 + 10 d) reaches 1500 at d = 27.12. */
        var file = Series("ROWS", 1, 60, d => d >= -13 ? 1000m + 10m * d : 984m + 10m * d, -1m, 500m);

        var at1 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);
        var atReach = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1.18m).Files);

        Assert.Equal(StorageProjectionStatus.NotFullWithinLookahead, at1.Status);
        Assert.Equal(1.18, at1.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Equal(StorageProjectionStatus.GrowthUneven, atReach.Status);
        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, atReach.Headroom.State);
        Assert.NotNull(atReach.Headroom.ReachedAtUtc);
        Assert.InRange((atReach.Headroom.ReachedAtUtc!.Value - AsOf).TotalDays, 27.11, 27.13);
    }

    [Fact]
    public void SharedSentence_AtAnAskedMultiplier_StatesTheSharedStateAndDate()
    {
        /* 1000 MB used growing 10 MB a day toward a 1500 MB limit. Over 90 days it is full at 1x on 2027-01-19 and at 1.2x
           sooner, but the shared state and date are 1x's, so the shared sentence names the 1x date. Over 28 days it is
           reached with growth at 1.18x: at 1.175x no date is given and the sentence names none, at 1.2x it names the 1.2x
           date. The file's own summary stays the asked multiplier's. */
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        var fullAt12 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1.2m).Files);
        var growthAt1175 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1.175m).Files);
        var growthAt12 = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1.2m).Files);

        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, fullAt12.Headroom.State);
        Assert.Contains(Day(fullAt12.Headroom.ReachedAtUtc!.Value), fullAt12.Headroom.Sentence);
        Assert.DoesNotContain(Day(fullAt12.FullByUtc!.Value), fullAt12.Headroom.Sentence);
        Assert.Contains(Day(fullAt12.FullByUtc!.Value), fullAt12.Summary);

        Assert.Equal(PerfCastHeadroomState.ReachedWithGrowth, growthAt1175.Headroom.State);
        Assert.Null(growthAt1175.Headroom.ReachedAtUtc);
        Assert.Contains("1.18x", growthAt1175.Headroom.Sentence);
        Assert.DoesNotContain(Day(growthAt1175.FullByUtc!.Value), growthAt1175.Headroom.Sentence);

        Assert.Contains(Day(growthAt12.Headroom.ReachedAtUtc!.Value), growthAt12.Headroom.Sentence);
    }

    [Fact]
    public void AtLimitFile_ReachIsTheLimitOverTodaysUsedSize_NotAnUntrustedSlope()
    {
        /* A file that cannot grow (max size 0), allocated 1000 MB and using all of it, with 3 samples over 8 days at 800,
           900 and 1000 MB: too few for a date. It is at its limit today, so the reach is 1000 / 1000 = 1.0, not the
           1000 / 3250 = 0.31 that the untrusted 25 MB a day slope gives at day 90. */
        var samples = new[] { (Offset: -8, Used: 800m), (Offset: -4, Used: 900m), (Offset: 0, Used: 1000m) }
            .Select(s => new StorageFileSample(AsOf.AddDays(s.Offset), s.Used, s.Used, 0m, 102400m, 64m))
            .ToList();
        var file = new StorageFileSeries("SalesDb", 1, "file1", "ROWS", "D:\\", samples);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.AtLimit, p.Status);
        Assert.Equal(StorageLimitKind.AllocatedSize, p.FirstLimit.Kind);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, p.Headroom.State);
        Assert.Equal(1.0, p.Headroom.ReachedAtMultiplier!.Value, 6);
        Assert.Equal(AsOf, p.Headroom.ReachedAtUtc);
    }

    [Fact]
    public void SteepDecline_HoldsTheProjectedAndFittedUsedSizeAt0Mb()
    {
        /* #10630: 1,000 MB today, shrinking 50 MB a day for 60 days. Along the slope the file would hold -400 MB in 28 days. */
        var file = Series("ROWS", 1, 60, d => 1000m - 50m * d, -1m, 100000m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotGrowing, p.Status);
        Assert.Equal(0.0, p.ProjectedUsedMbAtLookahead!.Value);
        Assert.Equal(0.0, p.FittedUsedMbAtLookahead!.Value);
    }

    [Fact]
    public void LaterFailedProbe_SetsTheLimitFromItsNewGrowthSetting()
    {
        /* #10630: measured daily up to yesterday, growing 1 MB a day with 64 MB autogrow and 100,000 MB free. Today's only
           row is a failed used-space probe that finds autogrow turned off at 1,100 MB allocated, so the file cannot grow past
           it. The limit is that allocated size, not the volume's free space read with yesterday's setting. */
        var measured = Series("ROWS", 1, 20, d => 1000m + d, -1m, 100000m, endDay: -1);
        var probe = new StorageFileSample(AsOf.AddHours(-2), null, 1100m, -1m, 100000m, 0m, null);
        var file = measured with { Samples = measured.Samples.Append(probe).ToList() };

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(StorageLimitKind.AllocatedSize, p.FirstLimit.Kind);
        Assert.Equal(1100m, p.FirstLimit.LimitUsedMb);
        Assert.Equal(101m, p.HeadroomMb);
    }

    [Fact]
    public void NewestRowTheDailySamplesDropped_SetsTheLimit()
    {
        /* #10630: the reader keeps one sample a day, so a probe that failed after the day's measured reading comes as the
           series' newest row. Its max size of 1,050 MB is the limit. */
        var measured = Series("ROWS", 1, 20, d => 1000m + d, -1m, 100000m, endDay: -1);
        var file = measured with { NewestRow = new StorageFileSample(AsOf.AddDays(-1).AddHours(3), null, 999m, 1050m, 100000m, 64m, null) };

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(StorageLimitKind.MaxSize, p.FirstLimit.Kind);
        Assert.Equal(1050m, p.FirstLimit.LimitUsedMb);
    }

    [Fact]
    public void NewestRowWithTheMeasuredReadingsStamp_SetsTheLimit()
    {
        /* #10630: a failed probe stamped the same instant as the latest measured reading. The store picks it as the newest
           row by its later collection, so its max size of 1,050 MB is the limit, not the measured reading's unlimited one. */
        var measured = Series("ROWS", 1, 20, d => 1000m + d, -1m, 100000m, endDay: -1);
        var file = measured with { NewestRow = new StorageFileSample(AsOf.AddDays(-1), null, 999m, 1050m, 100000m, 64m, null) };

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 28, 1m).Files);

        Assert.Equal(999m, p.CurrentUsedMb);
        Assert.Equal(StorageLimitKind.MaxSize, p.FirstLimit.Kind);
        Assert.Equal(1050m, p.FirstLimit.LimitUsedMb);
    }

    private static string Day(DateTime t) => t.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);

    [Fact]
    public void RoomUnderHalfAMegabyte_ReadsAsUnderOneMb_NotZero()
    {
        var file = Series("ROWS", 1, 60, d => 1000m, -1m, 0.3m);

        var p = Assert.Single(StorageHeadroomProjection.Project(new[] { file }, AsOf, 90, 1m).Files);

        Assert.Equal(StorageProjectionStatus.NotGrowing, p.Status);
        Assert.Contains("under 1 MB left", p.Summary);
    }

    [Fact]
    public void Lookahead_PastNinetyDays_IsRefused()
    {
        var file = Series("ROWS", 1, 60, d => 1000m + 10m * d, -1m, 500m);

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            StorageHeadroomProjection.Project(new List<StorageFileSeries> { file }, AsOf, 91, 1m));
    }
}
