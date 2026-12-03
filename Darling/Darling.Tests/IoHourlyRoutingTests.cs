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

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10226: <see cref="RollupCoverage.IoHourlyFor"/> names the io hourly in place of an interval-honest hourly only where the io view holds as much of
/// the window as the interval view does, and names the interval view everywhere else (an absent, empty or later-starting io view). The table is the
/// supply rule (<see cref="TimescaleSupport.PrefersSuccessor"/>) over measured floors, for the query_stats pair and the procedure_stats pair.
/// </summary>
public sealed class IoHourlyRoutingTests
{
    private static readonly DateTime Now = new(2026, 12, 2, 12, 0, 0, DateTimeKind.Unspecified);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    private static RollupCoverage Coverage(string interval, string io, double? intervalFloorDays, double? ioFloorDays, RollupAvailability availability)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (intervalFloorDays is double i)
        {
            floors[interval] = DaysAgo(i);
        }

        if (ioFloorDays is double o)
        {
            floors[io] = DaysAgo(o);
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);
    }

    public static IEnumerable<object[]> Pairs() => new[]
    {
        new object[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView },
        new object[] { TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView },
    };

    [Theory]
    [MemberData(nameof(Pairs))]
    public void NamesTheIoHourly_WhenItReachesAsFarBackAsTheIntervalView(string interval, string io)
    {
        /* Equal floors: the io view loses nothing for any window. */
        var equal = Coverage(interval, io, 30, 30, RollupAvailability.All);
        Assert.Equal(io, equal.IoHourlyFor(interval, DaysAgo(5)));
        Assert.Equal(io, equal.IoHourlyFor(interval, DaysAgo(30)));
        Assert.Equal(io, equal.IoHourlyFor(interval, DaysAgo(90)));

        /* A deeper io floor: the same. */
        Assert.Equal(io, Coverage(interval, io, 30, 60, RollupAvailability.All).IoHourlyFor(interval, DaysAgo(45)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void NamesTheIoHourly_WhenItReachesTheWindowAndTheIntervalViewReachesFurther(string interval, string io)
    {
        /* The io view starts 3 days ago, the interval view 30 days ago. A window that starts 2 days ago asks for nothing the interval view holds and the
           io view does not, so it reads the io view. */
        var coverage = Coverage(interval, io, 30, 3, RollupAvailability.All);
        Assert.Equal(io, coverage.IoHourlyFor(interval, DaysAgo(2)));
        Assert.Equal(io, coverage.IoHourlyFor(interval, DaysAgo(3)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void AWindowStartingBeforeTheIoFloor_ReadsTheFrozenIntervalViewBelowIt_AndTheIoViewFromIt_ToTheIoCeiling(string interval, string io)
    {
        /* The window starts 10 days ago: the frozen interval view holds 30 days and ends at the freeze 5 days ago, the io view holds 3 days and ends now.
           The one name IoHourlyFor answers is still the interval view (the io view lacks 7 days of the window), and the stitched read names the io
           view, reads the interval view below the io floor and the io view from it, and ends at the io view's ceiling, not at the freeze. */
        var legacy = string.Equals(interval, TimescaleSupport.QueryStatsIntervalHourlyView, StringComparison.Ordinal)
            ? TimescaleSupport.QueryStatsHourlyView
            : TimescaleSupport.ProcedureStatsHourlyView;
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [interval] = DaysAgo(30), [io] = DaysAgo(3) };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [interval] = DaysAgo(5), [io] = Now };
        var coverage = new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
        var start = DaysAgo(10);

        Assert.Equal(interval, coverage.IoHourlyFor(interval, start));
        Assert.Equal(io, coverage.IoServedHourlyFor(legacy, start));
        Assert.Equal(DaysAgo(3), coverage.StitchFloor(io, RollupCoverage.StitchTier.Hourly, start));
        var from = coverage.StitchedRelationSql(io, "f", start, RollupCoverage.StitchTier.Hourly);
        Assert.Contains($" FROM collect.{interval} WHERE bucket < ", from, StringComparison.Ordinal);
        Assert.Contains($" FROM collect.{io} WHERE bucket >= ", from, StringComparison.Ordinal);
        Assert.Equal(Now, coverage.HourlyEndCeiling(io, start));

        /* A window that starts at or after the io floor reads the io view alone. */
        Assert.Equal($"collect.{io} AS f", coverage.StitchedRelationSql(io, "f", DaysAgo(2), RollupCoverage.StitchTier.Hourly));
        Assert.Null(coverage.StitchFloor(io, RollupCoverage.StitchTier.Hourly, DaysAgo(2)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void KeepsTheIntervalView_WhenTheIoHourlyIsAbsentOrEmpty(string interval, string io)
    {
        /* A store whose service predates the io hourly names no io relation. */
        var absent = Coverage(interval, io, 30, null, RollupAvailability.WithoutIoHourlies);
        Assert.Equal(interval, absent.IoHourlyFor(interval, DaysAgo(5)));

        /* The io hourly exists and has not materialized (WITH NO DATA): it holds nothing, so the interval view answers. */
        var empty = Coverage(interval, io, 30, null, RollupAvailability.All);
        Assert.Equal(interval, empty.IoHourlyFor(interval, DaysAgo(5)));

        /* Neither view holds anything: the answer is the relation read today. */
        var neither = Coverage(interval, io, null, null, RollupAvailability.All);
        Assert.Equal(interval, neither.IoHourlyFor(interval, DaysAgo(5)));

        /* No coverage at all. */
        Assert.Equal(interval, RollupCoverage.Unknown.IoHourlyFor(interval, DaysAgo(5)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void NamesTheIoHourly_WhenTheIntervalViewHoldsNothingAndTheIoHourlyHoldsRows(string interval, string io)
    {
        /* The shape a later freeze of the interval view leaves once retention has trimmed it: the io view is the only one with rows. */
        var coverage = Coverage(interval, io, null, 30, RollupAvailability.All);
        Assert.Equal(io, coverage.IoHourlyFor(interval, DaysAgo(5)));
    }

    [Fact]
    public void AnswersTheNameItWasGiven_ForARelationThatHasNoIoSibling()
    {
        var coverage = Coverage(TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, 30, 30, RollupAvailability.All);
        foreach (var other in new[]
        {
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView,
            TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
        })
        {
            Assert.Null(TimescaleSupport.IoSuccessorOf(other));
            Assert.Equal(other, coverage.IoHourlyFor(other, DaysAgo(5)));
        }
    }

    private static RollupCoverage CoverageWithCeilings(string interval, string io, DateTime? intervalCeiling, DateTime? ioCeiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [interval] = DaysAgo(30), [io] = DaysAgo(30) };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (intervalCeiling is DateTime i)
        {
            ceilings[interval] = i;
        }

        if (ioCeiling is DateTime o)
        {
            ceilings[io] = o;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void KeepsTheIntervalView_WhenTheIoCeilingIsInAnEarlierHourThanTheIntervalCeiling(string interval, string io)
    {
        /* The io refresh slot (:15) follows the interval slots (:13 and :14), so between the two the interval hourly holds the newest hour and the io hourly
           does not. A read that named the io hourly would end an hour before the interval route's answer does. */
        var lagging = CoverageWithCeilings(interval, io, intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-2));
        Assert.Equal(interval, lagging.IoHourlyFor(interval, DaysAgo(5)));
        Assert.Equal(interval, lagging.IoHourlyFor(interval, Now.AddHours(-1)));

        /* A ceiling is judged by its hour: minutes apart inside one hour is not a lag. */
        var sameHour = CoverageWithCeilings(interval, io, intervalCeiling: Now.AddHours(-1).AddMinutes(50), ioCeiling: Now.AddHours(-1));
        Assert.Equal(io, sameHour.IoHourlyFor(interval, DaysAgo(5)));

        /* The io hourly ahead of the interval hourly is not a lag either. */
        var ahead = CoverageWithCeilings(interval, io, intervalCeiling: Now.AddHours(-2), ioCeiling: Now.AddHours(-1));
        Assert.Equal(io, ahead.IoHourlyFor(interval, DaysAgo(5)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void NamesTheIoHourly_WhenACeilingIsNotMeasured_BecauseALagCannotBeShown(string interval, string io)
    {
        /* Neither ceiling measured: nothing shows a lag, so the io hourly is named, as it is where the ceilings agree. */
        Assert.Equal(io, CoverageWithCeilings(interval, io, null, null).IoHourlyFor(interval, DaysAgo(5)));

        /* One side measured and the other not: still no lag to show. */
        Assert.Equal(io, CoverageWithCeilings(interval, io, Now.AddHours(-1), null).IoHourlyFor(interval, DaysAgo(5)));
        Assert.Equal(io, CoverageWithCeilings(interval, io, null, Now.AddHours(-3)).IoHourlyFor(interval, DaysAgo(5)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void FollowsALateSample_FromTheIntervalView_UntilTheIoHourlyRefreshesToo(string interval, string io)
    {
        /* Both views refreshed through the same hour: the io hourly. */
        var settled = CoverageWithCeilings(interval, io, intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-1));
        Assert.Equal(io, settled.IoHourlyFor(interval, DaysAgo(5)));

        /* A sample lands late, in the hour after both refreshed, and the interval refresh slot materializes it first: the interval hourly keeps the window,
           for a window that ends in that hour and for a single-hour window that starts in it. */
        var interim = CoverageWithCeilings(interval, io, intervalCeiling: Now, ioCeiling: Now.AddHours(-1));
        Assert.Equal(interval, interim.IoHourlyFor(interval, DaysAgo(5)));
        Assert.Equal(interval, interim.IoHourlyFor(interval, Now));

        /* The io refresh slot follows: the io hourly again, for the long window and for the single-hour one. */
        var caughtUp = CoverageWithCeilings(interval, io, intervalCeiling: Now, ioCeiling: Now);
        Assert.Equal(io, caughtUp.IoHourlyFor(interval, DaysAgo(5)));
        Assert.Equal(io, caughtUp.IoHourlyFor(interval, Now));
    }

    [Fact]
    public void EachIoHourlyIsTheSiblingOfOneIntervalHourly_TheIoHourlyRefreshed_AndTheIntervalHourlyFrozen()
    {
        var hourly = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, view) in TimescaleSupport.HourlyAggregates)
        {
            hourly.Add(view);
        }

        var frozen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, view) in TimescaleSupport.FrozenRollupAggregates)
        {
            frozen.Add(view);
        }

        /* #10226: the io hourly is the refreshed hourly and its interval hourly is frozen (FrozenRollupAggregates), off the
           refresh grid. */
        Assert.Equal(2, TimescaleSupport.IoSupersededHourlyRollups.Length);
        foreach (var (interval, io) in TimescaleSupport.IoSupersededHourlyRollups)
        {
            Assert.Contains(interval, frozen);
            Assert.DoesNotContain(interval, hourly);
            Assert.Contains(io, hourly);
            Assert.DoesNotContain(io, frozen);
            Assert.Equal(io, TimescaleSupport.IoSuccessorOf(interval));
        }
    }
}
