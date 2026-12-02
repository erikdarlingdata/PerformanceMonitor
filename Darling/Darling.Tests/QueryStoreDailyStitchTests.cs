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
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10227: the Query Store daily tier read as one relation, the legacy daily below the stitch boundary and the corrected daily from
/// it, so the legacy hourly (the legacy daily's parent) can freeze without a deep daily window losing a day. The boundary is the
/// rule the interval-honest trio uses (<see cref="RollupCoverage.DailyStitchBoundary"/>, #10239). Pure, no live store: the clause
/// text, the boundary and the degrades are pinned here, and the live proof that the clause executes and returns each day once is in
/// <c>LegacyQueryStoreHourlyFreezeTests</c>.
/// </summary>
public sealed class QueryStoreDailyStitchTests
{
    private static readonly DateTime Now = new(2026, 9, 24, 12, 0, 0, DateTimeKind.Unspecified);

    private static readonly string LegacyDaily = TimescaleSupport.QueryStoreStatsDailyView;
    private static readonly string CorrectedDaily = TimescaleSupport.QueryStoreStatsCorrectedDailyView;
    private static readonly string CorrectedHourly = TimescaleSupport.QueryStoreStatsCorrectedHourlyView;

    /// <summary>The twelve columns the legacy and the corrected daily share, in the order the stitched clause selects them.</summary>
    private const string Columns =
        "server_id, server_name, database_name, module_name, query_hash, bucket, execution_count_sum, duration_us_weighted_sum, "
        + "cpu_us_weighted_sum, max_duration_us_max, max_cpu_time_us_max, sample_count";

    private static DateTime Midnight(int daysAgo) => Now.Date.AddDays(-daysAgo);

    private static string Literal(DateTime boundary) =>
        string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");

    private static RollupCoverage Coverage(
        DateTime? legacyDaily, DateTime? correctedDaily, DateTime? correctedHourly, RollupAvailability? availability = null,
        DateTime? legacyLastBucket = null)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (legacyDaily is { } l)
        {
            floors[LegacyDaily] = l;
        }

        if (correctedDaily is { } d)
        {
            floors[CorrectedDaily] = d;
        }

        if (correctedHourly is { } h)
        {
            floors[CorrectedHourly] = h;
        }

        var lastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (legacyLastBucket is { } last)
        {
            lastBuckets[LegacyDaily] = last;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability ?? RollupAvailability.All)
        {
            LastBuckets = lastBuckets,
        };
    }

    /// <summary>
    /// The boundary of the Query Store pair is the rule the interval-honest trio uses (#10239), at every age of the corrected hourly.
    /// The corrected daily's first day is built from the corrected hourly's first buckets, so it is partial when that hourly's first
    /// bucket sat inside it, and it stays partial after the hourly ages out (the hourly keeps 90 days, the daily keeps every day). That
    /// day is read from the legacy daily for as long as the legacy daily holds it, so the boundary is the end of the corrected daily's
    /// first day, and the boundary never follows the aging hourly past the last day the frozen legacy daily holds. A legacy daily that
    /// ends before the corrected daily's first day hands that day to the corrected daily, and an unmeasured end reads as holding it.
    /// </summary>
    [Fact]
    public void TheBoundary_KeepsAPartialFirstDayOnTheLegacySide_AtEveryAgeOfTheCorrectedHourly()
    {
        var floor = Midnight(120);
        var windowStart = Midnight(150);
        var legacyLast = Midnight(100);

        var cases = new (string Name, DateTime Hourly, DateTime? LegacyLast, DateTime Expected)[]
        {
            ("whole first day", floor, legacyLast, floor),
            ("partial first day, hourly six hours in", floor.AddHours(6), legacyLast, floor.AddDays(1)),
            ("partial first day, hourly one second before the next midnight", floor.AddDays(1).AddSeconds(-1), legacyLast, floor.AddDays(1)),
            ("hourly at the next midnight", floor.AddDays(1), legacyLast, floor.AddDays(1)),
            ("hourly aged forty days and five hours", floor.AddDays(40).AddHours(5), legacyLast, floor.AddDays(1)),
            ("hourly aged to the legacy daily's last day", legacyLast.AddHours(5), legacyLast, floor.AddDays(1)),
            ("hourly aged past the legacy daily's last day", legacyLast.AddDays(9), legacyLast, floor.AddDays(1)),
            ("hourly earlier than the floor", floor.AddHours(-3), legacyLast, floor),
            ("legacy daily ends the day before the floor", floor.AddDays(40).AddHours(5), floor.AddDays(-1), floor),
            ("legacy daily ends long before the floor", floor.AddDays(40).AddHours(5), floor.AddDays(-30), floor),
            ("legacy daily's last day is the first day", floor.AddDays(40).AddHours(5), floor, floor.AddDays(1)),
            ("legacy daily's end unmeasured", floor.AddDays(40).AddHours(5), null, floor.AddDays(1)),
        };

        foreach (var c in cases)
        {
            var coverage = Coverage(Midnight(200), floor, c.Hourly, legacyLastBucket: c.LegacyLast);

            Assert.True(
                c.Expected == RollupCoverage.DailyStitchBoundary(floor, c.Hourly, c.LegacyLast),
                $"{c.Name}: the rule says {RollupCoverage.DailyStitchBoundary(floor, c.Hourly, c.LegacyLast):O}");
            Assert.True(
                c.Expected == coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart),
                $"{c.Name}: the stitch splits at {coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart):O}");
            Assert.Contains(
                Literal(c.Expected), coverage.StitchedRelationSql(LegacyDaily, "f", windowStart, RollupCoverage.StitchTier.Daily), StringComparison.Ordinal);
        }
    }

    /// <summary>Every pair a stitched daily read splits, the interval-honest trio's and the Query Store pair, takes one boundary from one
    /// function: the same inputs give the same split for each.</summary>
    [Fact]
    public void EveryStitchedDailyPair_SplitsAtTheSameBoundaryForTheSameInputs()
    {
        var floor = Midnight(120);
        var windowStart = Midnight(150);
        var pairs = TimescaleSupport.StitchedDailyPairs.ToArray();
        Assert.Equal(TimescaleSupport.SupersededDailyRollups.Length + 1, pairs.Length);
        Assert.Contains(TimescaleSupport.SupersededQueryStoreDaily, pairs);

        foreach (var (legacyDaily, successorDaily, successorHourly) in pairs)
        {
            foreach (var (hourly, legacyLast) in new (DateTime, DateTime?)[]
            {
                (floor, Midnight(100)),
                (floor.AddHours(6), Midnight(100)),
                (floor.AddDays(40).AddHours(5), Midnight(100)),
                (floor.AddDays(40).AddHours(5), floor.AddDays(-1)),
                (floor.AddDays(40).AddHours(5), null),
            })
            {
                var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
                {
                    [legacyDaily] = Midnight(200),
                    [successorDaily] = floor,
                    [successorHourly] = hourly,
                };
                var lastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal);
                if (legacyLast is { } last)
                {
                    lastBuckets[legacyDaily] = last;
                }

                var coverage = new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All)
                {
                    LastBuckets = lastBuckets,
                };

                Assert.Equal(
                    RollupCoverage.DailyStitchBoundary(floor, hourly, legacyLast),
                    coverage.StitchFloor(legacyDaily, RollupCoverage.StitchTier.Daily, windowStart));
            }
        }
    }

    /// <summary>The Query Store pair has its own registry entry and is not in the trio's, so everything that walks the trio's registry (the
    /// freeze, the hole walk's ordering, the daily summary's per-pair reads) is as it was.</summary>
    [Fact]
    public void TheStitchPairs_AreTheTriosAndTheQueryStorePair_AndTheTrioRegistryDoesNotHoldTheQueryStorePair()
    {
        var pair = TimescaleSupport.DailyStitchPairFor(LegacyDaily);
        Assert.Equal(LegacyDaily, pair.LegacyDaily);
        Assert.Equal(CorrectedDaily, pair.SuccessorDaily);
        Assert.Equal(CorrectedHourly, pair.SuccessorHourly);
        Assert.Equal(TimescaleSupport.SupersededQueryStoreDaily.LegacyDaily, LegacyDaily);
        Assert.DoesNotContain(TimescaleSupport.SupersededDailyRollups, p => p.LegacyDaily == LegacyDaily || p.SuccessorDaily == CorrectedDaily);

        foreach (var (legacyDaily, successorDaily, successorHourly) in TimescaleSupport.SupersededDailyRollups)
        {
            var found = TimescaleSupport.DailyStitchPairFor(legacyDaily);
            Assert.Equal(successorDaily, found.SuccessorDaily);
            Assert.Equal(successorHourly, found.SuccessorHourly);
            Assert.True(TimescaleSupport.IsDailyStitchPair(legacyDaily, successorDaily));
            Assert.False(TimescaleSupport.IsDailyStitchPair(legacyDaily, CorrectedDaily));
        }

        Assert.True(TimescaleSupport.IsDailyStitchPair(LegacyDaily, CorrectedDaily));
        Assert.False(TimescaleSupport.IsDailyStitchPair(LegacyDaily, TimescaleSupport.QueryStatsIntervalDailyView));
        Assert.False(TimescaleSupport.IsDailyStitchPair(CorrectedDaily, LegacyDaily));

        var none = TimescaleSupport.DailyStitchPairFor(TimescaleSupport.QueryStoreStatsHourlyView);
        Assert.Null(none.LegacyDaily);
        Assert.Null(none.SuccessorDaily);
        Assert.Null(none.SuccessorHourly);
    }

    /// <summary>
    /// A window that starts below the boundary reads one relation: the legacy daily for the buckets below the boundary and the
    /// corrected daily for the buckets from it, the same instant on both sides, so a day is on exactly one side. The boundary is the
    /// corrected daily's floor for a corrected hourly that starts on it (a whole first day), and the next day for one that starts inside
    /// the first day or has aged well past it (a first day that is partial, or was).
    /// </summary>
    [Fact]
    public void AWindowBelowTheBoundary_ReadsTheLegacyDailyBelowItAndTheCorrectedDailyFromIt()
    {
        var floor = Midnight(120);
        var windowStart = Midnight(150);

        foreach (var (correctedHourly, boundary) in new[]
        {
            (Midnight(30).AddHours(7), floor.AddDays(1)),
            (floor, floor),
            (floor.AddHours(7), floor.AddDays(1)),
        })
        {
            var coverage = Coverage(legacyDaily: Midnight(200), correctedDaily: floor, correctedHourly: correctedHourly, legacyLastBucket: Midnight(100));

            var sql = coverage.StitchedRelationSql(LegacyDaily, "f", windowStart, RollupCoverage.StitchTier.Daily);

            Assert.Equal(
                $"(SELECT {Columns} FROM collect.{LegacyDaily} WHERE bucket < {Literal(boundary)} UNION ALL "
                + $"SELECT {Columns} FROM collect.{CorrectedDaily} WHERE bucket >= {Literal(boundary)}) AS f",
                sql);
            Assert.Equal(boundary, coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, windowStart));
        }
    }

    /// <summary>Each degrade of the stitch, with the floor it reports: one relation whenever the other half has nothing to add for the
    /// window, and the stitch only when both halves apply.</summary>
    [Fact]
    public void TheStitchDegrades_ToTheOneRelationThatCanAnswer()
    {
        var floor = Midnight(120);
        var hourly = Midnight(30).AddHours(7);
        var legacyOnly = $"collect.{LegacyDaily} AS f";
        var correctedOnly = $"collect.{CorrectedDaily} AS f";

        var cases = new (string Name, RollupCoverage Coverage, DateTime WindowStart, string? Expected)[]
        {
            ("window starts at the boundary", Coverage(Midnight(200), floor, hourly), floor.AddDays(1), correctedOnly),
            ("window starts after the boundary", Coverage(Midnight(200), floor, hourly), Midnight(60), correctedOnly),
            ("window starts inside the corrected daily's first day", Coverage(Midnight(200), floor, hourly), floor.AddHours(3), null),
            ("legacy daily empty", Coverage(null, floor, hourly), Midnight(150), correctedOnly),
            ("corrected daily empty", Coverage(Midnight(200), null, hourly), Midnight(150), legacyOnly),
            ("corrected hourly empty", Coverage(Midnight(200), floor, null), Midnight(150), legacyOnly),
            ("corrected pair absent from the store", Coverage(Midnight(200), floor, hourly, RollupAvailability.WithoutCorrectedQueryStore), Midnight(150), legacyOnly),
            ("both halves apply", Coverage(Midnight(200), floor, hourly), Midnight(150), null),
        };

        foreach (var c in cases)
        {
            var sql = c.Coverage.StitchedRelationSql(LegacyDaily, "f", c.WindowStart, RollupCoverage.StitchTier.Daily);
            var boundary = c.Coverage.StitchFloor(LegacyDaily, RollupCoverage.StitchTier.Daily, c.WindowStart);

            if (c.Expected is null)
            {
                Assert.Contains("UNION ALL", sql, StringComparison.Ordinal);
                Assert.NotNull(boundary);
            }
            else
            {
                Assert.True(string.Equals(c.Expected, sql, StringComparison.Ordinal), $"{c.Name}: {sql}");
                Assert.Null(boundary);
            }
        }
    }
}
