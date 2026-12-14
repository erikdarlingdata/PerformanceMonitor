/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10239: the daily stitch boundary does not follow the successor hourly's retention. The boundary is
/// <c>F_d = max(D, min(E, D + 1 day, L + 1 day))</c> (<see cref="RollupCoverage.DailyStitchBoundary"/>), with <c>D</c> the successor
/// daily's floor, <c>E</c> the first whole day at or after the successor hourly's floor and <c>L</c> the frozen legacy daily's newest
/// day. Pure: a table of cases over rolled depth (0, 1, 40 and 120 days), a first bucket at midnight and mid-day, a legacy that ends
/// before the successor daily's floor, an unknown legacy end and a successor daily that starts after the hourly. Every case also
/// checks that <see cref="RollupCoverage.StitchFloor"/> and <see cref="RollupCoverage.StitchedRelationSql"/> answer that same boundary.
/// </summary>
public sealed class DailyStitchBoundaryTests
{
    private const string LegacyDaily = TimescaleSupport.QueryStatsDailyView;
    private const string SuccessorDaily = TimescaleSupport.QueryStatsIntervalDailyView;
    private const string SuccessorHourly = TimescaleSupport.QueryStatsIntervalHourlyView;

    /// <summary>The successor daily's first day (a Monday).</summary>
    private static readonly DateTime B = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private static DateTime Day(int offset) => B.AddDays(offset);

    private static DateTime MidDay(int offset) => B.AddDays(offset).AddHours(13);

    private sealed record Case(string Name, DateTime HourlyFloor, DateTime DailyFloor, DateTime? LegacyLast, DateTime Expected);

    private static readonly Case[] Cases =
    {
        /* Not rolled: the answer is today's, E itself. */
        new("mid-day first bucket, rolled 0", MidDay(0), Day(0), Day(6), Day(1)),
        new("midnight first bucket, rolled 0 (a whole first day reads from the successor)", Day(0), Day(0), Day(6), Day(0)),

        /* Rolled mid-day first bucket: the retention floor lands on a midnight, then mid-day. */
        new("mid-day first bucket, rolled 1", Day(1), Day(0), Day(6), Day(1)),
        new("mid-day first bucket, rolled 40", Day(40), Day(0), Day(6), Day(1)),
        new("mid-day first bucket, rolled 40 (floor mid-day)", MidDay(40), Day(0), Day(6), Day(1)),
        new("mid-day first bucket, rolled 120", Day(120), Day(0), Day(6), Day(1)),

        /* Rolled midnight first bucket: the first roll hands day D to the legacy, which holds it whole, then nothing moves. */
        new("midnight first bucket, rolled 1", Day(1), Day(0), Day(6), Day(1)),
        new("midnight first bucket, rolled 40", Day(40), Day(0), Day(6), Day(1)),
        new("midnight first bucket, rolled 120", Day(120), Day(0), Day(6), Day(1)),

        /* The legacy ends before the successor daily's floor: day D reads from the successor, at every roll depth. */
        new("legacy ends before the successor daily, mid-day first bucket, rolled 0", MidDay(0), Day(0), Day(-3), Day(0)),
        new("legacy ends before the successor daily, midnight first bucket, rolled 0", Day(0), Day(0), Day(-3), Day(0)),
        new("legacy ends before the successor daily, rolled 40", Day(40), Day(0), Day(-3), Day(0)),
        new("legacy ends before the successor daily, rolled 120", Day(120), Day(0), Day(-3), Day(0)),

        /* The legacy ends on the successor daily's first day: it holds that day, so it keeps it. */
        new("legacy ends on the successor daily's first day, mid-day first bucket, rolled 0", MidDay(0), Day(0), Day(0), Day(1)),
        new("legacy ends on the successor daily's first day, rolled 120", Day(120), Day(0), Day(0), Day(1)),

        /* The legacy end is unknown (a probe that could not read it): the legacy holds the first day, the gap is still closed. */
        new("unknown legacy end, mid-day first bucket, rolled 0", MidDay(0), Day(0), null, Day(1)),
        new("unknown legacy end, midnight first bucket, rolled 0", Day(0), Day(0), null, Day(0)),
        new("unknown legacy end, rolled 120", Day(120), Day(0), null, Day(1)),

        /* The successor daily starts after the hourly's first day (not backfilled to it). */
        new("successor daily starts after the hourly, rolled 0", MidDay(0), Day(3), Day(6), Day(3)),
        new("successor daily starts after the hourly, rolled 120", Day(120), Day(3), Day(6), Day(4)),
    };

    private static RollupCoverage CoverageFor(Case c)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [LegacyDaily] = Day(-200),
            [SuccessorDaily] = c.DailyFloor,
            [SuccessorHourly] = c.HourlyFloor,
        };
        var lastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (c.LegacyLast is DateTime last)
        {
            lastBuckets[LegacyDaily] = last;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All)
        {
            LastBuckets = lastBuckets,
        };
    }

    private static string Literal(DateTime boundary) =>
        string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");

    [Fact]
    public void Boundary_IsTheRuleInEveryCase()
    {
        foreach (var c in Cases)
        {
            var actual = RollupCoverage.DailyStitchBoundary(c.DailyFloor, c.HourlyFloor, c.LegacyLast);
            Assert.True(c.Expected == actual, $"{c.Name}: expected {c.Expected:yyyy-MM-dd HH:mm}, got {actual:yyyy-MM-dd HH:mm}");
        }
    }

    [Fact]
    public void StitchFloor_AndStitchedRelationSql_AnswerTheRuleInEveryCase()
    {
        var windowStart = Day(-365);
        foreach (var c in Cases)
        {
            var coverage = CoverageFor(c);

            var floor = coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart);
            Assert.True(floor == c.Expected, $"{c.Name}: StitchFloor expected {c.Expected:yyyy-MM-dd HH:mm}, got {floor:yyyy-MM-dd HH:mm}");

            var sql = coverage.StitchedRelationSql(LegacyDaily, "f", windowStart, RollupCoverage.StitchTier.Daily);
            Assert.True(
                sql.Contains($"collect.{LegacyDaily} WHERE bucket < {Literal(c.Expected)}", StringComparison.Ordinal)
                && sql.Contains($"collect.{SuccessorDaily} WHERE bucket >= {Literal(c.Expected)}", StringComparison.Ordinal),
                $"{c.Name}: StitchedRelationSql does not split at {c.Expected:yyyy-MM-dd HH:mm}: {sql}");
        }
    }

    /// <summary>The same read at a window that starts at or after the boundary is the successor daily alone, and
    /// <see cref="RollupCoverage.StitchFloor"/> answers null for it, as it does for any single relation.</summary>
    [Fact]
    public void WindowStartingAtOrAfterTheBoundary_IsTheSuccessorAlone()
    {
        foreach (var c in Cases)
        {
            var coverage = CoverageFor(c);
            Assert.Null(coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, c.Expected));
            Assert.Equal(
                $"collect.{SuccessorDaily} AS f",
                coverage.StitchedRelationSql(LegacyDaily, "f", c.Expected, RollupCoverage.StitchTier.Daily));
        }
    }

    /// <summary>The roll depth never moves the boundary once the hourly's floor is past the successor daily's first day: 1, 40 and
    /// 120 days rolled (and every day between) answer the same.</summary>
    [Fact]
    public void BoundaryDoesNotMoveWithTheHourlyRetention_OnceRolled()
    {
        foreach (var lastDay in new DateTime?[] { Day(6), Day(0), Day(-3), null })
        {
            DateTime? seen = null;
            for (var rolled = 1; rolled <= 365; rolled++)
            {
                foreach (var floor in new[] { Day(rolled), MidDay(rolled) })
                {
                    var boundary = RollupCoverage.DailyStitchBoundary(Day(0), floor, lastDay);
                    seen ??= boundary;
                    Assert.True(seen == boundary, $"rolled {rolled} days (legacy last {lastDay:yyyy-MM-dd}): boundary {boundary:yyyy-MM-dd HH:mm} moved from {seen:yyyy-MM-dd HH:mm}");
                }
            }
        }
    }

    /// <summary>The boundary never reaches a day after the legacy's last day while the legacy holds the successor daily's first
    /// day: no day of the successor daily is read from the legacy, which lacks it.</summary>
    [Fact]
    public void BoundaryNeverPassesTheLegacysLastDay()
    {
        foreach (var c in Cases)
        {
            if (c.LegacyLast is not DateTime last || last < c.DailyFloor)
            {
                continue;
            }

            var boundary = RollupCoverage.DailyStitchBoundary(c.DailyFloor, c.HourlyFloor, last);
            Assert.True(boundary <= last.Date.AddDays(1), $"{c.Name}: boundary {boundary:yyyy-MM-dd HH:mm} passes the legacy's last day {last:yyyy-MM-dd}");
        }
    }

    [Fact]
    public void LegacyEmpty_SuccessorEmpty_AndHourlyEmpty_KeepTheirSingleRelationAnswers()
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [LegacyDaily] = Day(-200),
            [SuccessorDaily] = Day(0),
            [SuccessorHourly] = MidDay(0),
        };
        var lastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [LegacyDaily] = Day(6) };
        var oldest = new Dictionary<string, DateTime>(StringComparer.Ordinal);

        RollupCoverage Without(string view)
        {
            var copy = new Dictionary<string, DateTime>(floors, StringComparer.Ordinal);
            copy.Remove(view);
            return new RollupCoverage(copy, oldest, RollupAvailability.All) { LastBuckets = lastBuckets };
        }

        var legacyEmpty = Without(LegacyDaily);
        Assert.Null(legacyEmpty.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, Day(-365)));
        Assert.Equal($"collect.{SuccessorDaily} AS f", legacyEmpty.StitchedRelationSql(LegacyDaily, "f", Day(-365), RollupCoverage.StitchTier.Daily));

        var successorEmpty = Without(SuccessorDaily);
        Assert.Null(successorEmpty.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, Day(-365)));
        Assert.Equal($"collect.{LegacyDaily} AS f", successorEmpty.StitchedRelationSql(LegacyDaily, "f", Day(-365), RollupCoverage.StitchTier.Daily));

        var hourlyEmpty = Without(SuccessorHourly);
        Assert.Null(hourlyEmpty.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, Day(-365)));
        Assert.Equal($"collect.{LegacyDaily} AS f", hourlyEmpty.StitchedRelationSql(LegacyDaily, "f", Day(-365), RollupCoverage.StitchTier.Daily));
    }

    /// <summary>All three families take the same rule: each legacy daily is read against its own last bucket.</summary>
    [Fact]
    public void EveryFamily_ReadsItsOwnLegacyLastBucket()
    {
        foreach (var (legacyDaily, successorDaily, successorHourly) in TimescaleSupport.SupersededDailyRollups)
        {
            var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [legacyDaily] = Day(-200),
                [successorDaily] = Day(0),
                [successorHourly] = Day(120),
            };
            var oldest = new Dictionary<string, DateTime>(StringComparer.Ordinal);

            var holdsFirstDay = new RollupCoverage(floors, oldest, RollupAvailability.All)
            {
                LastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacyDaily] = Day(6) },
            };
            Assert.Equal(Day(1), holdsFirstDay.StitchFloor(legacyDaily, RollupCoverage.StitchTier.Daily, Day(-365)));

            var endsBefore = new RollupCoverage(floors, oldest, RollupAvailability.All)
            {
                LastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [legacyDaily] = Day(-3) },
            };
            Assert.Equal(Day(0), endsBefore.StitchFloor(legacyDaily, RollupCoverage.StitchTier.Daily, Day(-365)));
        }
    }
}
