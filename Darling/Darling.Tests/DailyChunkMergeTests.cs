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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11750: the decisions of the daily rollups' chunk merge that need no store. A group is the seven 1-day chunks of one week bucket, all present,
/// all closed for the rollup's quiet span and (for the compressing rollups) all compressed; the merge itself runs only on a TimescaleDB that merges
/// compressed chunks.
/// </summary>
public sealed class DailyChunkMergeTests
{
    /// <summary>A Monday on the week origin's grid.</summary>
    private static readonly DateTime Monday = new(2026, 2, 2, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly TimeSpan Quiet = TimeSpan.FromDays(5);

    private static List<DailyChunkMerge.MergeChunk> Days(DateTime first, int count, bool compressed = true) =>
        Enumerable.Range(0, count)
            .Select(i => new DailyChunkMerge.MergeChunk($"c{first.AddDays(i):yyyyMMdd}", first.AddDays(i), first.AddDays(i + 1), compressed))
            .ToList();

    [Theory]
    [InlineData("2.18.2", false)]
    [InlineData("2.19.0", true)]
    [InlineData("2.19.3", true)]
    [InlineData("2.32.3", true)]
    [InlineData("3.0.0", true)]
    [InlineData("2.9", false)]
    [InlineData("2.19", true)]
    [InlineData("2.19.0-dev", true)]
    [InlineData("", false)]
    [InlineData("garbage", false)]
    [InlineData(null, false)]
    public void TheVersionGate_AdmitsFrom219(string? version, bool expected) =>
        Assert.Equal(expected, DailyChunkMerge.IsMergeSupported(version));

    [Fact]
    public void AnAlignedWeekOfSevenCompressedClosedDays_IsOneGroup_OldestFirst_AcrossWeeks()
    {
        var chunks = Days(Monday.AddDays(7), 7).Concat(Days(Monday, 7)).ToList();

        var groups = DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, Monday.AddDays(40), Quiet);

        Assert.Equal(2, groups.Count);
        Assert.Equal(Monday, groups[0].Start);
        Assert.Equal(Monday.AddDays(7), groups[1].Start);
        Assert.Equal(Days(Monday, 7).Select(c => c.Name), groups[0].Chunks);
    }

    [Fact]
    public void SevenConsecutiveDaysThatStraddleTwoWeeks_AreNoGroup()
    {
        var chunks = Days(Monday.AddDays(1), 7);

        Assert.Empty(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, Monday.AddDays(40), Quiet));
    }

    [Fact]
    public void AWeekWithADayMissing_IsLeftAlone()
    {
        var chunks = Days(Monday, 7).Where(c => c.RangeStart != Monday.AddDays(3)).ToList();

        Assert.Empty(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, Monday.AddDays(40), Quiet));
    }

    [Fact]
    public void AWeekWithAnUncompressedDay_IsLeftAlone_WhereCompressionIsRequired_AndTaken_WhereItIsNot()
    {
        var chunks = Days(Monday, 7);
        chunks[6] = chunks[6] with { IsCompressed = false };

        Assert.Empty(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, Monday.AddDays(40), Quiet));
        Assert.Single(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: false, Monday.AddDays(40), Quiet));
    }

    [Fact]
    public void AWeekWhoseLastDayIsStillInsideTheQuietSpan_IsLeftAlone_UntilItPasses()
    {
        var chunks = Days(Monday, 7);
        var lastDayEnds = Monday.AddDays(7);

        Assert.Empty(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, lastDayEnds + Quiet, Quiet));
        Assert.Single(DailyChunkMerge.PlanWeeks(chunks, requireCompressed: true, lastDayEnds + Quiet + TimeSpan.FromSeconds(1), Quiet));
    }

    [Fact]
    public void AChunkAlreadyWiderThanADay_IsNeverGroupedAgain()
    {
        var merged = new DailyChunkMerge.MergeChunk("merged", Monday, Monday.AddDays(7), true);

        Assert.Empty(DailyChunkMerge.PlanWeeks(new[] { merged }, requireCompressed: true, Monday.AddDays(40), Quiet));

        var withTwoStragglers = new[] { merged }.Concat(Days(Monday.AddDays(7), 2)).ToList();
        Assert.Empty(DailyChunkMerge.PlanWeeks(withTwoStragglers, requireCompressed: true, Monday.AddDays(40), Quiet));
    }

    [Fact]
    public void TheGroupGrid_IsTheWeekBucketOfTheDefaultOrigin()
    {
        Assert.Equal(DayOfWeek.Monday, DailyChunkMerge.GroupOrigin.DayOfWeek);
        Assert.Equal(Monday, DailyChunkMerge.GroupStartOf(Monday));
        Assert.Equal(Monday, DailyChunkMerge.GroupStartOf(Monday.AddDays(6)));
        Assert.Equal(Monday.AddDays(7), DailyChunkMerge.GroupStartOf(Monday.AddDays(7)));
        Assert.Equal(Monday.AddDays(-7), DailyChunkMerge.GroupStartOf(Monday.AddDays(-1)));
    }

    [Fact]
    public void TheWaitTotalsDaily_DoesNotCompress_AndWaitsFiveDays_AndTheRegisteredRollupWaitsItsCompressAfter()
    {
        Assert.False(DailyChunkMerge.CompressesFor(TimescaleSupport.WaitStatsDailyView));
        Assert.True(DailyChunkMerge.CompressesFor(TimescaleSupport.QueryStatsIoDailyView));
        Assert.Equal(TimeSpan.FromDays(5), DailyChunkMerge.QuietAfterFor(TimescaleSupport.WaitStatsDailyView));
        Assert.Equal(TimescaleSupport.AggregateCompressAfterSpanFor(TimescaleSupport.QueryStatsIoDailyView), DailyChunkMerge.QuietAfterFor(TimescaleSupport.QueryStatsIoDailyView));
    }

    [Theory]
    [InlineData(1000, 500)]
    [InlineData(4000, 1000)]
    [InlineData(100, 0)]
    public void TheLockWait_IsTheStoreConventionHeldToOneSecond_AndZeroWhereThereIsNoRoom(int deadlockTimeoutMs, int expected) =>
        Assert.Equal(expected, DailyChunkMerge.LockTimeoutMs(deadlockTimeoutMs));

    private static List<DailyChunkMerge.MergeChunk> Wide(DateTime first, int count, TimeSpan width, bool compressed = true) =>
        Enumerable.Range(0, count)
            .Select(i => new DailyChunkMerge.MergeChunk($"w{width.TotalHours:0.#}h{i:D3}-{first:yyyyMMdd}", first.AddTicks(width.Ticks * i), first.AddTicks(width.Ticks * (i + 1)), compressed))
            .ToList();

    [Theory]
    [InlineData(12.0, 14)]
    [InlineData(6.0, 28)]
    [InlineData(24.0, 7)]
    [InlineData(8.0, 21)]
    [InlineData(84.0, 2)]
    [InlineData(5.0, 0)]
    [InlineData(48.0, 0)]
    [InlineData(168.0, 0)]
    [InlineData(336.0, 0)]
    [InlineData(0.0, 0)]
    public void TheGroupSize_IsTheCountOfChunksOfTheTableWidthThatTileASevenDayBucket_AndZeroWhereTheyDoNot(double widthHours, int expected) =>
        Assert.Equal(expected, DailyChunkMerge.GroupSizeFor(TimeSpan.FromHours(widthHours)));

    [Fact]
    public void ATwelveHourTable_GroupsFourteenChunks_ASixHourTableTwentyEight_EachFromItsOwnWidth()
    {
        var twelve = TimeSpan.FromHours(12);
        var six = TimeSpan.FromHours(6);
        var now = Monday.AddDays(40);

        var twelveGroups = DailyChunkMerge.PlanGroups(Wide(Monday, 14, twelve), twelve, requireCompressed: true, now, Quiet);
        var group = Assert.Single(twelveGroups);
        Assert.Equal(Monday, group.Start);
        Assert.Equal(14, group.Chunks.Count);

        var sixGroups = DailyChunkMerge.PlanGroups(Wide(Monday, 28, six), six, requireCompressed: true, now, Quiet);
        Assert.Equal(28, Assert.Single(sixGroups).Chunks.Count);

        /* The width is the table's, not a constant: 6-hour chunks read at a 12-hour width are chunks of another width, so no bucket is whole. */
        Assert.Empty(DailyChunkMerge.PlanGroups(Wide(Monday, 28, six), twelve, requireCompressed: true, now, Quiet));
        Assert.Empty(DailyChunkMerge.PlanGroups(Wide(Monday, 14, twelve), six, requireCompressed: true, now, Quiet));
    }

    [Fact]
    public void AWidthThatDoesNotTileSevenDays_GivesNoGroup_WhateverTheChunks()
    {
        var five = TimeSpan.FromHours(5);

        /* 33 five-hour chunks and 3 two-day chunks are what a width that rounded down would call a whole bucket, and they leave a part of the 7 days uncovered. */
        Assert.Empty(DailyChunkMerge.PlanGroups(Wide(Monday, 33, five), five, requireCompressed: true, Monday.AddDays(60), Quiet));
        Assert.Empty(DailyChunkMerge.PlanGroups(Wide(Monday, 34, five), five, requireCompressed: true, Monday.AddDays(60), Quiet));
        Assert.Empty(DailyChunkMerge.PlanGroups(Wide(Monday, 3, TimeSpan.FromDays(2)), TimeSpan.FromDays(2), requireCompressed: true, Monday.AddDays(60), Quiet));
    }

    [Fact]
    public void AnEventBucketMissingAChunk_HoldingAnUncompressedChunk_OrHoldingAChunkOfAnotherWidth_IsLeftAlone()
    {
        var twelve = TimeSpan.FromHours(12);
        var now = Monday.AddDays(40);

        var missing = Wide(Monday, 14, twelve).Where((_, i) => i != 6).ToList();
        Assert.Empty(DailyChunkMerge.PlanGroups(missing, twelve, requireCompressed: true, now, Quiet));

        var uncompressed = Wide(Monday, 14, twelve);
        uncompressed[13] = uncompressed[13] with { IsCompressed = false };
        Assert.Empty(DailyChunkMerge.PlanGroups(uncompressed, twelve, requireCompressed: true, now, Quiet));

        var otherWidth = Wide(Monday.AddDays(1), 12, twelve);
        otherWidth.Insert(0, new DailyChunkMerge.MergeChunk("day", Monday, Monday.AddDays(1), true));
        Assert.Empty(DailyChunkMerge.PlanGroups(otherWidth, twelve, requireCompressed: true, now, Quiet));

        /* The whole week beside the left-alone ones still merges. */
        var mixed = Wide(Monday.AddDays(7), 14, twelve).Concat(missing).ToList();
        Assert.Equal(Monday.AddDays(7), Assert.Single(DailyChunkMerge.PlanGroups(mixed, twelve, requireCompressed: true, now, Quiet)).Start);
    }

    [Fact]
    public void AnEventBucketWhoseLastChunkIsInsideTheTablesCompressAfter_IsLeftAlone_UntilItPasses()
    {
        var twelve = TimeSpan.FromHours(12);
        var quiet = DailyChunkMerge.EventQuietAfterFor("cpu_utilization_stats");
        var chunks = Wide(Monday, 14, twelve);
        var lastEnds = Monday.AddDays(7);

        Assert.True(quiet >= TimeSpan.FromDays(TimescaleSupport.CompressAfterDays));
        Assert.Empty(DailyChunkMerge.PlanGroups(chunks, twelve, requireCompressed: true, lastEnds + quiet, quiet));
        Assert.Single(DailyChunkMerge.PlanGroups(chunks, twelve, requireCompressed: true, lastEnds + quiet + TimeSpan.FromSeconds(1), quiet));
    }

    [Fact]
    public void TheStepCounts_CountMergedAsBuilt_AndFailedAsFailed_AndASkippedPassAsSkipped()
    {
        var ran = DarlingWorker.DailyChunkMergeStepCounts(new DailyChunkMerge.MergePassResult(Merged: 3, Failed: 1, LockSkipped: 2, Deferred: 4, Skipped: false, Detail: null));
        Assert.Equal(3, ran.Built);
        Assert.Equal(1, ran.Failed);
        Assert.False(ran.Skipped);

        var skipped = DarlingWorker.DailyChunkMergeStepCounts(new DailyChunkMerge.MergePassResult(0, 0, 0, 0, Skipped: true, Detail: "old"));
        Assert.True(skipped.Skipped);
    }
}
