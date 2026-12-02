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
/// #10227: the Query Store daily tier read as one relation, the legacy daily below the corrected daily's floor and the corrected daily
/// from it, so the legacy hourly (the legacy daily's parent) can freeze without a deep daily window losing a day. Pure, no live
/// store: the clause text, the boundary and the degrades are pinned here, and the live proof that the clause executes and returns each
/// day once is in <c>LegacyQueryStoreHourlyFreezeTests</c>.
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
        DateTime? legacyDaily, DateTime? correctedDaily, DateTime? correctedHourly, RollupAvailability? availability = null)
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

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability ?? RollupAvailability.All);
    }

    /// <summary>
    /// The boundary is the corrected daily's own floor. It moves to the next day only when the corrected hourly's first bucket lies
    /// strictly inside that first day, which marks the day as partial. A corrected hourly that has aged past its first day (it keeps 90
    /// days and the daily keeps every day) leaves the boundary where it is, because a boundary that followed the rolling hourly would
    /// pass the last day the frozen legacy daily holds and leave the days between unread.
    /// </summary>
    [Fact]
    public void TheBoundary_IsTheCorrectedDailysFloor_MovedOneDayOnlyForAPartialFirstDay()
    {
        var floor = Midnight(120);

        Assert.Equal(floor, TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor));
        Assert.Equal(floor.AddDays(1), TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor.AddHours(6)));
        Assert.Equal(floor.AddDays(1), TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor.AddDays(1).AddSeconds(-1)));
        Assert.Equal(floor, TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor.AddDays(1)));
        Assert.Equal(floor, TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor.AddDays(40).AddHours(5)));
        Assert.Equal(floor, TimescaleSupport.DailyStitchBoundary(LegacyDaily, floor, floor.AddHours(-3)));
    }

    /// <summary>The interval-honest trio keeps its own rule, the later of the successor daily's floor and the first whole day after the
    /// successor hourly's first bucket, so the Query Store rule does not leak into them.</summary>
    [Fact]
    public void TheTriosBoundary_IsUnchanged()
    {
        var floor = Midnight(120);
        var trio = TimescaleSupport.SupersededDailyRollups.Select(p => p.LegacyDaily).ToArray();
        Assert.NotEmpty(trio);

        foreach (var legacyDaily in trio)
        {
            Assert.Equal(floor, TimescaleSupport.DailyStitchBoundary(legacyDaily, floor, floor));
            Assert.Equal(floor.AddDays(1), TimescaleSupport.DailyStitchBoundary(legacyDaily, floor, floor.AddHours(6)));
            Assert.Equal(floor.AddDays(41), TimescaleSupport.DailyStitchBoundary(legacyDaily, floor, floor.AddDays(40).AddHours(5)));
            Assert.Equal(floor.AddDays(40), TimescaleSupport.DailyStitchBoundary(legacyDaily, floor, floor.AddDays(40)));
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
    /// corrected daily's floor for a corrected hourly that has aged well past it, and the next day for one that starts inside the
    /// first day.
    /// </summary>
    [Fact]
    public void AWindowBelowTheBoundary_ReadsTheLegacyDailyBelowItAndTheCorrectedDailyFromIt()
    {
        var floor = Midnight(120);
        var windowStart = Midnight(150);

        foreach (var (correctedHourly, boundary) in new[]
        {
            (Midnight(30).AddHours(7), floor),
            (floor, floor),
            (floor.AddHours(7), floor.AddDays(1)),
        })
        {
            var coverage = Coverage(legacyDaily: Midnight(200), correctedDaily: floor, correctedHourly: correctedHourly);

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
            ("window starts at the boundary", Coverage(Midnight(200), floor, hourly), floor, correctedOnly),
            ("window starts after the boundary", Coverage(Midnight(200), floor, hourly), Midnight(60), correctedOnly),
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
