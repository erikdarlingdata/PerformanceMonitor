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
    public void KeepsTheIntervalView_WhenAWindowStartsBeforeTheIoFloor(string interval, string io)
    {
        /* The window starts 10 days ago: the interval view holds 20 days of it that the io view (3 days) does not. */
        var coverage = Coverage(interval, io, 30, 3, RollupAvailability.All);
        Assert.Equal(interval, coverage.IoHourlyFor(interval, DaysAgo(10)));
        Assert.Equal(interval, coverage.IoHourlyFor(interval, DaysAgo(4)));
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

    [Fact]
    public void EachIoHourlyIsTheSiblingOfOneIntervalHourly_AndBothAreRefreshedHourlyAggregates()
    {
        var hourly = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (_, view) in TimescaleSupport.HourlyAggregates)
        {
            hourly.Add(view);
        }

        Assert.Equal(2, TimescaleSupport.IoSupersededHourlyRollups.Length);
        foreach (var (interval, io) in TimescaleSupport.IoSupersededHourlyRollups)
        {
            Assert.Contains(interval, hourly);
            Assert.Contains(io, hourly);
            Assert.Equal(io, TimescaleSupport.IoSuccessorOf(interval));
        }
    }
}
