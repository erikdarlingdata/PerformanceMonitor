/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11722: the run bounds (<c>$11</c> to <c>$14</c>) belong to the daily tier. A read for the hourly tier names none of them, so its caller binds nothing past
/// <c>$10</c> and reads no bounds for them, whatever the store holds. Bound after <c>$8</c> through <see cref="DailySummaryRangeRead.Bind"/> with every value set,
/// the number of parameters a statement takes says the highest one it names: two or fewer means none of the run bounds, four means the wait run, six the
/// stitched query stats run too. A bound the statement names and the caller reads as NULL is refused, because a NULL run end would read no row at all.
/// These facts need no store.
/// </summary>
public sealed class DailySummaryRunBoundsTierTests
{
    private static readonly DateTime Now = new(2026, 9, 24, 12, 0, 0, DateTimeKind.Utc);

    private static readonly DateTime Set = new(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    /// <summary>The floors that stitch the daily query stats rollups: the frozen daily below the interval daily's first day, which starts where the interval hourly does.</summary>
    private static readonly (string View, DateTime Floor)[] DailyStitchFloors =
    [
        (TimescaleSupport.QueryStatsDailyView, DaysAgo(200).Date),
        (TimescaleSupport.QueryStatsIntervalDailyView, DaysAgo(60).Date),
        (TimescaleSupport.QueryStatsIntervalHourlyView, DaysAgo(60).Date),
    ];

    /// <summary>The floors that stitch the hourly query stats rollups: the frozen hourly below the interval hourly's first hour.</summary>
    private static readonly (string View, DateTime Floor)[] HourlyStitchFloors =
    [
        (TimescaleSupport.QueryStatsHourlyView, DaysAgo(80)),
        (TimescaleSupport.QueryStatsIntervalHourlyView, DaysAgo(5)),
    ];

    private static RollupCoverage Coverage(RollupAvailability availability, params (string View, DateTime Floor)[] floors)
    {
        var map = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var (view, floor) in floors)
        {
            map[view] = floor;
        }

        return new RollupCoverage(map, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);
    }

    /// <summary>The coverages the facts read under: the daily wait rollup alone, with the hourly wait rollup, and each of those with the query stats rollups stitched at the tier's own cut.</summary>
    private static IEnumerable<(string Name, RollupCoverage Coverage)> Coverages(RetentionTier tier)
    {
        var withWaitDaily = RollupAvailability.All with { WaitStatsDaily = true, WaitStatsHourly = false };
        var withWaitDailyAndHourly = RollupAvailability.All with { WaitStatsDaily = true, WaitStatsHourly = true };

        yield return ("daily wait rollup, no stitch", Coverage(withWaitDaily));
        yield return ("daily and hourly wait rollups, no stitch", Coverage(withWaitDailyAndHourly));

        var stitched = tier == RetentionTier.Daily ? DailyStitchFloors : HourlyStitchFloors;
        yield return ("daily wait rollup, stitched query stats", Coverage(withWaitDaily, stitched));
        yield return ("daily and hourly wait rollups, stitched query stats", Coverage(withWaitDailyAndHourly, stitched));
    }

    private static DateTime WindowStart(RetentionTier tier) => tier == RetentionTier.Daily ? DaysAgo(365) : DaysAgo(10);

    /// <summary>How many parameters after <c>$8</c> the caller binds for <paramref name="read"/>, every bound set: the highest of <c>$9</c> to <c>$14</c> its text names.</summary>
    private static int BoundAfterEight(DailySummaryRangeRead read)
    {
        using var command = new NpgsqlCommand();
        DailySummaryRangeRead.Bind(command.Parameters, read.Sql, new DailySummaryRangeBounds(Set, Set, Set, Set, Set, Set));
        return command.Parameters.Count;
    }

    [Fact]
    public void TheHourlyTier_NamesNoRunBound_WhateverTheStoreHolds()
    {
        foreach (var (name, coverage) in Coverages(RetentionTier.Hourly))
        {
            var read = DailySummarySql.RangeReadFor(RetentionTier.Hourly, coverage, WindowStart(RetentionTier.Hourly));

            var bound = BoundAfterEight(read);
            Assert.True(bound <= 2, $"{name}: the hourly tier binds {bound} parameters after $8, so it names a run bound ($11 to $14).");
        }
    }

    [Fact]
    public void TheDailyTier_NamesTheRunBounds_OnTheSameCoverages()
    {
        foreach (var (name, coverage) in Coverages(RetentionTier.Daily))
        {
            var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, coverage, WindowStart(RetentionTier.Daily));

            var bound = BoundAfterEight(read);
            var stitched = name.Contains("stitched", StringComparison.Ordinal);
            Assert.True(
                stitched ? bound == 6 : bound == 4,
                $"{name}: the daily tier binds {bound} parameters after $8, expected {(stitched ? 6 : 4)} (the wait run{(stitched ? " and the stitched query stats run" : string.Empty)}).");
        }
    }

    /// <summary>
    /// The statement names a run bound and the caller read none for it: <see cref="DailySummaryRangeRead.Bind"/> refuses rather than bind a NULL that would read no row. One
    /// end of each run is NULL in turn on a read that names all four.
    /// </summary>
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(4)]
    [InlineData(5)]
    public void ARunEndTheStatementNamesAndTheBoundsLackAreRefused(int nullIndex)
    {
        var stitched = Coverage(RollupAvailability.All with { WaitStatsDaily = true }, DailyStitchFloors);
        var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, stitched, WindowStart(RetentionTier.Daily));
        Assert.Equal(6, BoundAfterEight(read));

        DateTime?[] values = [Set, Set, Set, Set, Set, Set];
        values[nullIndex] = null;
        var bounds = new DailySummaryRangeBounds(values[0], values[1], values[2], values[3], values[4], values[5]);

        using var command = new NpgsqlCommand();
        Assert.Throws<InvalidOperationException>(() => DailySummaryRangeRead.Bind(command.Parameters, read.Sql, bounds));
    }
}
