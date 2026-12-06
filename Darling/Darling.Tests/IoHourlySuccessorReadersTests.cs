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
using System.Text.Json.Nodes;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #10226: the readers that name the interval hourly through the legacy hourly's routing (the Daily Summary range read, the heat map rollup, the duration
/// trends, the compose router, the ranked top reads) name the io hourly in its place only where the interval hourly ALONE serves the window and the io hourly
/// reaches as far back into it as the interval hourly does (<see cref="RollupCoverage.IoServedHourlyFor"/>). Everything else keeps the name it had: a stitch
/// across the legacy hourly, an io hourly that starts after the window, an absent or empty io hourly, an unmeasured ceiling. Where a reader decides by relation
/// name which family a rollup belongs to (the interval daily a Daily Summary counts closed days from, the floor and ceiling a read is bounded by, the relation a
/// notice probes, the lower bound of a stitch's successor half), the io hourly gets the answer the interval hourly gets. Pure decision logic, no database.
/// </summary>
public sealed class IoHourlySuccessorReadersTests
{
    private static readonly DateTime Now = new(2026, 12, 2, 12, 0, 0, DateTimeKind.Unspecified);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    /// <summary>Every rollup but the two io hourlies: the store a build without them leaves, with the wait rollups still there so a statement differs only by the relation it names.</summary>
    private static readonly RollupAvailability NoIo = RollupAvailability.All with { QueryGrainIoHourly = false, ProcedureGrainIoHourly = false };

    public static IEnumerable<object[]> Pairs() => new[]
    {
        new object[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView },
        new object[] { TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView },
    };

    private static RollupCoverage Coverage(
        string legacy, string interval, string io, double? legacyFloorDays, double? intervalFloorDays, double? ioFloorDays,
        RollupAvailability? availability = null, DateTime? intervalCeiling = null, DateTime? ioCeiling = null)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (legacyFloorDays is double l)
        {
            floors[legacy] = DaysAgo(l);
        }

        if (intervalFloorDays is double i)
        {
            floors[interval] = DaysAgo(i);
        }

        if (ioFloorDays is double o)
        {
            floors[io] = DaysAgo(o);
        }

        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (intervalCeiling is DateTime ic)
        {
            ceilings[interval] = ic;
        }

        if (ioCeiling is DateTime oc)
        {
            ceilings[io] = oc;
        }

        /* The io hourly's sample-count child is warm: it holds rows from the io hourly's own first hour, so no window the io hourly reaches is one its child does not. */
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (ioFloorDays is double c)
        {
            childFloors[IoHourlySampleCounts.ChildOf(io)!] = DaysAgo(c);
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability ?? RollupAvailability.All, ceilings) { IoChildFloors = childFloors };
    }

    /// <summary>The query_stats pair's coverage, the shape most of the reader tests use.</summary>
    private static RollupCoverage QueryCoverage(
        double? legacyFloorDays, double? intervalFloorDays, double? ioFloorDays, RollupAvailability? availability = null,
        DateTime? intervalCeiling = null, DateTime? ioCeiling = null) =>
        Coverage(
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            legacyFloorDays, intervalFloorDays, ioFloorDays, availability, intervalCeiling, ioCeiling);

    /// <summary>The text with either hourly's name replaced by one token, so two statements that differ only by the relation they name compare equal.</summary>
    private static string ByRelation(string text, string interval, string io) =>
        text.Replace(io, "<hourly>", StringComparison.Ordinal).Replace(interval, "<hourly>", StringComparison.Ordinal);

    /* ─────────────────────────── IntervalHourlyOf ─────────────────────────── */

    [Theory]
    [MemberData(nameof(Pairs))]
    public void IntervalHourlyOf_AnswersTheIntervalHourly_ForBothMembersOfThePair(string legacy, string interval, string io)
    {
        Assert.Equal(interval, TimescaleSupport.IntervalHourlyOf(interval));
        Assert.Equal(interval, TimescaleSupport.IntervalHourlyOf(io));
        Assert.Null(TimescaleSupport.IntervalHourlyOf(legacy));
    }

    [Fact]
    public void IntervalHourlyOf_AnswersNull_ForEveryOtherRelation()
    {
        foreach (var other in new[]
        {
            TimescaleSupport.QueryStatsDbIntervalHourlyView, TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsDailyView,
            TimescaleSupport.QueryStoreStatsCorrectedHourlyView, TimescaleSupport.ProcedureStatsIntervalDailyView, "no_such_relation", "",
        })
        {
            Assert.Null(TimescaleSupport.IntervalHourlyOf(other));
        }
    }

    /* ─────────────────────────── IoServedHourlyFor ─────────────────────────── */

    [Theory]
    [MemberData(nameof(Pairs))]
    public void IoServedHourlyFor_NamesTheIoHourly_WhereTheIntervalHourlyAloneServesAndTheIoHourlyReachesTheWindow(string legacy, string interval, string io)
    {
        /* The legacy hourly holds nothing: the interval hourly alone serves, and an io hourly as deep as it serves in its place. */
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 30).IoServedHourlyFor(legacy, DaysAgo(5)));

        /* The io hourly starts after the interval hourly but not after the window. */
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 3).IoServedHourlyFor(legacy, DaysAgo(2)));

        /* The interval hourly starts below the window start, so the legacy hourly below it does not matter: still the interval hourly alone. */
        Assert.Equal(io, Coverage(legacy, interval, io, 80, 30, 30).IoServedHourlyFor(legacy, DaysAgo(20)));

        /* A window that starts before both floors with no legacy rows: the interval hourly alone serves from its floor, the io hourly reaches it too. */
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 30).IoServedHourlyFor(legacy, DaysAgo(40)));
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 45).IoServedHourlyFor(legacy, DaysAgo(40)));

        /* Both ceilings measured: the io hourly's own ceiling will bound the read. */
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 30, intervalCeiling: Now, ioCeiling: Now).IoServedHourlyFor(legacy, DaysAgo(5)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void IoServedHourlyFor_NamesTheLegacyHourly_WhereAStitchOrTheIntervalHourlyKeepsTheWindow(string legacy, string interval, string io)
    {
        /* The legacy hourly holds rows below the interval floor and the window reaches them: the stitch names the interval hourly in its successor half. */
        Assert.Equal(legacy, Coverage(legacy, interval, io, 80, 30, 30).IoServedHourlyFor(legacy, DaysAgo(40)));

        /* The io hourly holds nothing. */
        Assert.Equal(legacy, Coverage(legacy, interval, io, null, 30, null).IoServedHourlyFor(legacy, DaysAgo(5)));

        /* The io hourly does not exist on this store, or the interval hourly does not. */
        Assert.Equal(legacy, Coverage(legacy, interval, io, null, 30, 30, NoIo).IoServedHourlyFor(legacy, DaysAgo(5)));
        Assert.Equal(legacy, Coverage(legacy, interval, io, 30, null, null, RollupAvailability.WithoutIntervalHourlies).IoServedHourlyFor(legacy, DaysAgo(5)));

        /* The interval hourly holds nothing and the legacy hourly holds the window. */
        Assert.Equal(legacy, Coverage(legacy, interval, io, 80, null, 30).IoServedHourlyFor(legacy, DaysAgo(5)));

        /* No coverage at all. */
        Assert.Equal(legacy, RollupCoverage.Unknown.IoServedHourlyFor(legacy, DaysAgo(5)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void IoServedHourlyFor_NamesTheIoHourly_StitchedToTheFrozenIntervalHourly_WhereTheIoHourlyStartsAfterTheWindow(string legacy, string interval, string io)
    {
        /* #10226: the io hourly starts after the window while the frozen interval hourly reaches it. The io hourly is named, and its stitch reads the
           interval hourly below the io floor. */
        var shortIo = Coverage(legacy, interval, io, null, 30, 3);
        Assert.Equal(io, shortIo.IoServedHourlyFor(legacy, DaysAgo(5)));
        Assert.Equal(DaysAgo(3), shortIo.StitchFloor(io, RollupCoverage.StitchTier.Hourly, DaysAgo(5)));
        Assert.Contains($" FROM collect.{interval} WHERE bucket < ", shortIo.StitchedRelationSql(io, "f", DaysAgo(5), RollupCoverage.StitchTier.Hourly), StringComparison.Ordinal);

        /* Past both floors with the io hourly later than the interval hourly: the same split, at the io floor. */
        var laterIo = Coverage(legacy, interval, io, null, 30, 20);
        Assert.Equal(io, laterIo.IoServedHourlyFor(legacy, DaysAgo(40)));
        Assert.Equal(DaysAgo(20), laterIo.StitchFloor(io, RollupCoverage.StitchTier.Hourly, DaysAgo(40)));
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void IoServedHourlyFor_KeepsTheLegacyHourly_UntilTheIoHourlysCeilingIsMeasured(string legacy, string interval, string io)
    {
        /* A ceiling known for the interval hourly and not for the io hourly: the io read would be unbounded where the interval read is bounded. */
        Assert.Equal(legacy, Coverage(legacy, interval, io, null, 30, 30, intervalCeiling: Now).IoServedHourlyFor(legacy, DaysAgo(5)));

        /* Neither ceiling known, or only the io hourly's known: no bound is lost. */
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 30).IoServedHourlyFor(legacy, DaysAgo(5)));
        Assert.Equal(io, Coverage(legacy, interval, io, null, 30, 30, ioCeiling: Now).IoServedHourlyFor(legacy, DaysAgo(5)));
    }

    [Fact]
    public void IoServedHourlyFor_AnswersTheNameItWasGiven_ForARelationWithoutAnIoSibling()
    {
        var coverage = QueryCoverage(null, 30, 30);
        foreach (var other in new[]
        {
            TimescaleSupport.QueryStoreStatsHourlyView, TimescaleSupport.QueryStatsDbIntervalHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView,
            TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsDailyView,
        })
        {
            Assert.Equal(other, coverage.IoServedHourlyFor(other, DaysAgo(5)));
        }
    }

    [Fact]
    public void TheNamedRelationsOwnFloorAndCeiling_AreTheOnesTheMembersAnswer()
    {
        /* The members that route by name answer the io hourly's own floor, ceiling and first-bucket relation, because it has no successor and no stitch.
           The io hourly's ceiling is an hour past the interval hourly's, so the answer shows whose ceiling is read (an io ceiling behind the interval's
           keeps the interval hourly, TheIntervalHourly_ServesEveryReader_WhenTheIoHourlysCeilingIsAnHourBehind). */
        var ioCeiling = Now.AddHours(-1);
        var coverage = QueryCoverage(null, 30, 25, intervalCeiling: Now.AddHours(-2), ioCeiling: ioCeiling);
        var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, DaysAgo(5));

        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, served);
        Assert.Equal(ioCeiling, coverage.HourlyEndCeiling(served, DaysAgo(5)));
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", coverage.StitchedRelationSql(served, "f", DaysAgo(5), RollupCoverage.StitchTier.Hourly));
        Assert.Null(coverage.StitchFloor(served, RollupCoverage.StitchTier.Hourly, DaysAgo(5)));
        Assert.Equal(DaysAgo(25), coverage.FloorOf(served));
    }

    /* ─────────────────────────── the io hourly's ceiling an hour behind the interval hourly's ─────────────────────────── */

    /// <summary>
    /// The io hourly's refresh runs after the interval hourly's on the policy grid, so between the two its ceiling is an hour below. A reader that named it then would end an
    /// hour before the interval route's answer does, so every reader that prefers the io hourly names the interval route's relation and ends where the interval route ends. This
    /// asserts the shared helpers and the duration trend for both pairs. The top reads' relation choice is in IoHourlyTopReadersRelationTests, the heat map, the Daily Summary and
    /// the compose raw edges are in the test below, and the Viewer's grids and the mid read choose through the same helpers (their live reads are IoHourlySuccessorReadersLiveTests
    /// and ViewerIoRollupRouteLiveTests).
    /// </summary>
    [Theory]
    [MemberData(nameof(Pairs))]
    public void TheIntervalHourly_ServesTheHelpersAndTheTrend_WhenTheIoHourlysCeilingIsAnHourBehind(string legacy, string interval, string io)
    {
        var intervalCeiling = Now.AddHours(-1);
        var behind = Coverage(legacy, interval, io, null, 30, 30, intervalCeiling: intervalCeiling, ioCeiling: Now.AddHours(-2));
        var withoutIo = Coverage(legacy, interval, io, null, 30, 30, NoIo, intervalCeiling: intervalCeiling, ioCeiling: Now.AddHours(-2));
        var start = DaysAgo(5);

        Assert.Equal(interval, behind.IoHourlyFor(interval, start));
        Assert.Equal(legacy, behind.IoServedHourlyFor(legacy, start));
        Assert.Equal(intervalCeiling, behind.HourlyEndCeiling(behind.IoServedHourlyFor(legacy, start), start));

        var trendBehind = TrendRoute(legacy, DaysAgo(10), Now, behind);
        var trendWithout = TrendRoute(legacy, DaysAgo(10), Now, withoutIo);
        Assert.Equal(interval, trendBehind.HourlyView);
        /* The store holds the io hourly, so the sample probe reads it too, and a store without one probes only the interval hourly. */
        Assert.Equal(io, trendBehind.ProbeIoHourlyView);
        Assert.Null(trendWithout.ProbeIoHourlyView);
        Assert.Equal(trendWithout, trendBehind with { Coverage = trendWithout.Coverage, ProbeIoHourlyView = null });
    }

    [Fact]
    public void TheIntervalHourly_ServesTheHeatmapTheDailySummaryAndTheComposeEdges_WhenTheIoHourlysCeilingIsAnHourBehind()
    {
        var intervalCeiling = Now.AddHours(-1);
        var ioCeiling = Now.AddHours(-2);
        var behind = QueryCoverage(null, 30, 30, intervalCeiling: intervalCeiling, ioCeiling: ioCeiling);
        var withoutIo = QueryCoverage(null, 30, 30, NoIo, intervalCeiling: intervalCeiling, ioCeiling: ioCeiling);

        var heatBehind = DarlingQueryHeatmapReader.PlanRollup(behind, HeatmapMetric.Duration, 360, HeatStart, HeatEnd)!;
        var heatWithout = DarlingQueryHeatmapReader.PlanRollup(withoutIo, HeatmapMetric.Duration, 360, HeatStart, HeatEnd)!;
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", heatBehind.HourlyRelation);
        Assert.Equal(heatWithout.HourlyRelation, heatBehind.HourlyRelation);
        Assert.Equal(heatWithout.FromUtc, heatBehind.FromUtc);
        Assert.Equal(intervalCeiling, heatBehind.ToUtc);
        Assert.Equal(heatWithout.ToUtc, heatBehind.ToUtc);

        var summaryBehind = DailySummary(behind, 10);
        Assert.Equal(DailySummary(withoutIo, 10), summaryBehind);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, summaryBehind, StringComparison.Ordinal);

        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(Plan(), Now, Now - TimeSpan.FromHours(24), Now, RollupAvailability.All, behind);
        Assert.NotNull(candidate);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, candidate!.SuccessorView);
    }

    /* ─────────────────────────── the Daily Summary range read ─────────────────────────── */

    private static string DailySummary(RollupCoverage coverage, double windowStartDaysAgo) =>
        DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, DaysAgo(windowStartDaysAgo));

    [Fact]
    public void DailySummary_SingleRelation_NamesTheIoHourly_AndCountsClosedDaysFromTheIntervalDaily()
    {
        var withIo = DailySummary(QueryCoverage(null, 30, 30), 10);
        var withoutIo = DailySummary(QueryCoverage(null, 30, 30, NoIo), 10);

        /* The interval hourly serves the second read, and its statement counts its closed days from the interval daily. */
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", withoutIo, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsIntervalDailyView, withoutIo, StringComparison.Ordinal);

        /* The io hourly serves the first, with the same family: the statement is the interval hourly's with the relation's name changed. */
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", withIo, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, withIo, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsIntervalDailyView, withIo, StringComparison.Ordinal);
        Assert.Equal(
            ByRelation(withoutIo, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView),
            ByRelation(withIo, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView));
    }

    [Fact]
    public void DailySummary_SingleRelation_ReadsTheFrozenIntervalHourlyBelowTheIoFloor_AndTheIoHourlyFromIt_WhenTheIoHourlyStartsAfterTheWindow()
    {
        /* The io hourly starts 3 days ago, inside a 10-day window over an interval hourly holding 30: the frozen interval hourly answers the days
           below the io floor's day and the io hourly the days from it, so the days after the freeze are counted. */
        var late = DailySummary(QueryCoverage(null, 30, 3), 10);
        var withoutIo = DailySummary(QueryCoverage(null, 30, 3, NoIo), 10);

        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", late, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", late, StringComparison.Ordinal);
        Assert.Contains("queries_ceiling_successor", late, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsIntervalDailyView, late, StringComparison.Ordinal);

        /* With no io hourly the interval hourly alone serves, unstitched. */
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, withoutIo, StringComparison.Ordinal);
        Assert.DoesNotContain("queries_ceiling_successor", withoutIo, StringComparison.Ordinal);
    }

    [Fact]
    public void DailySummary_SingleRelation_ReadsTheIoHourly_WhereTheIntervalHourlyHoldsNoRow_AndKeepsTheLegacyFamilyWithoutIt()
    {
        /* No interval hourly row, the store that took the interval rollups and their freeze in one upgrade: the io hourly stands in for the empty
           interval hourly (RollupCoverage.HourlyStitchSuccessorOf) and reaches the window start, so it serves alone. With no io hourly the legacy
           hourly serves, with no interval daily, and the io hourly is not named. */
        var jump = DailySummary(QueryCoverage(30, null, 30), 10);
        var legacyOnly = DailySummary(QueryCoverage(30, null, 30, NoIo), 10);

        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", jump, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, jump, StringComparison.Ordinal);

        Assert.Contains($"collect.{TimescaleSupport.QueryStatsHourlyView}", legacyOnly, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, legacyOnly, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, legacyOnly, StringComparison.Ordinal);
        Assert.Equal(DailySummary(QueryCoverage(30, null, null, NoIo), 10), legacyOnly);
    }

    [Fact]
    public void DailySummary_StitchedSuccessorHalf_NamesTheIoHourly_AtTheIntervalHourlysBoundary()
    {
        /* The window starts below the interval floor and the legacy hourly holds rows there: the stitch splits at the interval floor. */
        var withIo = DailySummary(QueryCoverage(80, 30, 30), 40);
        var withoutIo = DailySummary(QueryCoverage(80, 30, 30, NoIo), 40);

        Assert.Contains($"collect.{TimescaleSupport.QueryStatsHourlyView}", withIo, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView}", withIo, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, withIo, StringComparison.Ordinal);
        Assert.Contains(TimescaleSupport.QueryStatsIntervalHourlyView, withoutIo, StringComparison.Ordinal);

        /* Same boundary literal, same interval daily, same legacy half: only the successor half's relation differs. */
        Assert.Contains(TimescaleSupport.QueryStatsIntervalDailyView, withIo, StringComparison.Ordinal);
        Assert.Equal(
            ByRelation(withoutIo, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView),
            ByRelation(withIo, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView));
    }

    [Fact]
    public void DailySummary_StitchedSuccessorHalf_ReadsTheIntervalHourlyBelowTheIoFloor_AndTheIoHourlyFromIt_WhenTheIoHourlyStartsAfterTheBoundary()
    {
        /* The interval hourly is frozen behind the io hourly, so the successor half reads the interval hourly up to the io hourly's first whole day
           and the io hourly from it (the hourly three-way stitch). With no io hourly the text keeps the interval hourly alone. */
        var late = DailySummary(QueryCoverage(80, 30, 20), 40);

        Assert.Contains($"FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket < ", late, StringComparison.Ordinal);
        Assert.Contains($"FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= ", late, StringComparison.Ordinal);
        var noIo = DailySummary(QueryCoverage(80, 30, 20, NoIo), 40);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView}", noIo, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, noIo, StringComparison.Ordinal);
    }

    [Fact]
    public void DailySummary_StitchedSuccessorHalf_WhereTheIoDailyStartsAfterTheIntervalDaily_HoldsTheIntervalDailyBelowTheIoDailysBoundary()
    {
        /* The io rollups start 20 days ago, after the interval rollups (30 days ago), and the window starts 40 days ago, where the legacy rollups hold rows.
           The hourly tier reads the interval hourly below the io hourly's floor and the io hourly from it, and the daily tier has an io cut, but the io daily
           does not reach as far back as the interval daily, so the held daily is the interval daily below the io daily's own boundary and the io daily from it. */
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsDailyView] = DaysAgo(80).Date,
            [TimescaleSupport.QueryStatsHourlyView] = DaysAgo(80).Date,
            [TimescaleSupport.QueryStatsIntervalDailyView] = DaysAgo(30).Date,
            [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(30).Date,
            [TimescaleSupport.QueryStatsIoDailyView] = DaysAgo(20).Date,
            [TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(20).Date,
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIoDailyView] = Now.Date,
            [TimescaleSupport.QueryStatsIoHourlyView] = Now.AddHours(-1),
        };
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [IoHourlySampleCounts.ChildOf(TimescaleSupport.QueryStatsIoHourlyView)!] = DaysAgo(20).Date,
        };
        var coverage = new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings) { IoChildFloors = childFloors };
        var start = DaysAgo(40).Date;

        Assert.True(coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start) is not null, "the fixture needs the hourly three-way stitch");
        Assert.True(coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start) is not null, "the fixture needs a daily io cut");
        Assert.Equal(TimescaleSupport.QueryStatsIntervalDailyView, coverage.IoDailyFor(TimescaleSupport.QueryStatsIntervalDailyView, start));
        var ioBoundary = coverage.StitchFloor(TimescaleSupport.QueryStatsIoDailyView, RollupCoverage.StitchTier.Daily, start);
        Assert.True(ioBoundary is not null, "the fixture needs the io daily's stitch boundary");

        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start);
        var literal = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{ioBoundary:yyyy-MM-dd HH:mm:ss.ffffff}'");
        Assert.Contains($"FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} WHERE bucket < {literal} ", sql, StringComparison.Ordinal);
        Assert.Contains($"FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= {literal}) AS held_daily", sql, StringComparison.Ordinal);
    }

    /* ─────────────────────────── the heat map rollup ─────────────────────────── */

    private static readonly DateTime HeatStart = Now.AddDays(-10);
    private static readonly DateTime HeatEnd = Now;

    [Fact]
    public void Heatmap_PlanRollup_NamesTheIoHourly_AndIsBoundedByItsOwnCeiling()
    {
        /* The io hourly's ceiling is an hour past the interval hourly's, so the plan's end shows whose ceiling bounds it. */
        var intervalCeiling = Now.AddHours(-2);
        var ioCeiling = Now.AddHours(-1);
        var withIo = DarlingQueryHeatmapReader.PlanRollup(
            QueryCoverage(null, 30, 30, intervalCeiling: intervalCeiling, ioCeiling: ioCeiling), HeatmapMetric.Duration, 360, HeatStart, HeatEnd);
        var withoutIo = DarlingQueryHeatmapReader.PlanRollup(
            QueryCoverage(null, 30, 30, NoIo, intervalCeiling: intervalCeiling, ioCeiling: ioCeiling), HeatmapMetric.Duration, 360, HeatStart, HeatEnd);

        Assert.NotNull(withIo);
        Assert.NotNull(withoutIo);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", withIo!.HourlyRelation);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", withoutIo!.HourlyRelation);

        /* The window the rollup serves starts at the same whole hour, and ends at the earlier of the window's last whole hour and the NAMED relation's ceiling. */
        Assert.Equal(withoutIo.FromUtc, withIo.FromUtc);
        Assert.Equal(ioCeiling, withIo.ToUtc);
        Assert.Equal(intervalCeiling, withoutIo.ToUtc);
    }

    [Fact]
    public void Heatmap_PlanRollup_KeepsTheIntervalHourly_WhenTheIoHourlyStartsAfterTheWindow()
    {
        var late = DarlingQueryHeatmapReader.PlanRollup(
            QueryCoverage(null, 30, 3, intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-2)), HeatmapMetric.Duration, 360, HeatStart, HeatEnd);

        Assert.NotNull(late);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", late!.HourlyRelation);
        Assert.Equal(Now.AddHours(-1), late.ToUtc);
    }

    [Fact]
    public void Heatmap_PlanRollup_KeepsTheIntervalHourly_WhenTheIoHourlysCeilingIsUnmeasured()
    {
        /* An io hourly with no measured ceiling is never named while the interval hourly's is, so the plan is the interval hourly's. */
        var plan = DarlingQueryHeatmapReader.PlanRollup(QueryCoverage(null, 30, 30, intervalCeiling: Now.AddHours(-1)), HeatmapMetric.Duration, 360, HeatStart, HeatEnd);

        Assert.NotNull(plan);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", plan!.HourlyRelation);
    }

    [Fact]
    public void Heatmap_NoticeSources_ProbeTheIoHourlyWhole_AsTheyProbeTheIntervalHourly()
    {
        var ceilings = (interval: Now.AddHours(-2), io: Now.AddHours(-1));
        var withIoCoverage = QueryCoverage(null, 30, 30, intervalCeiling: ceilings.interval, ioCeiling: ceilings.io);
        var withoutIoCoverage = QueryCoverage(null, 30, 30, NoIo, intervalCeiling: ceilings.interval, ioCeiling: ceilings.io);
        var withIoPlan = DarlingQueryHeatmapReader.PlanRollup(withIoCoverage, HeatmapMetric.Duration, 360, HeatStart, HeatEnd)!;
        var withoutIoPlan = DarlingQueryHeatmapReader.PlanRollup(withoutIoCoverage, HeatmapMetric.Duration, 360, HeatStart, HeatEnd)!;

        var io = DarlingQueryHeatmapReader.NoticeSources(withIoCoverage, withIoPlan, HeatStart);
        var interval = DarlingQueryHeatmapReader.NoticeSources(withoutIoCoverage, withoutIoPlan, HeatStart);

        /* The raw table, then the one rollup the read named, probed whole (no stitch, so no lower bound). */
        Assert.Equal(2, io.Count);
        Assert.Equal(interval.Count, io.Count);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, io[1].Relation);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, interval[1].Relation);
        Assert.Null(io[1].LowerBoundUtc);
        Assert.Equal(interval[1].LowerBoundUtc, io[1].LowerBoundUtc);
        Assert.Equal(interval[1].TimeColumn, io[1].TimeColumn);
        Assert.Equal(interval[1].EndExclusive, io[1].EndExclusive);
        Assert.Equal(interval[0].Relation, io[0].Relation);
    }

    [Fact]
    public void Heatmap_NoticeSources_BoundAnIoSuccessorOfAStitchAtTheStitchFloor_AsTheyBoundTheIntervalSuccessor()
    {
        /* A stitch of the legacy hourly and an io successor (no reader builds one yet, the clause is hand-built): the successor half is read from the
           stitch floor up, so its probe starts there, whichever relation the successor half names. */
        var coverage = QueryCoverage(80, 30, 30);
        var start = DaysAgo(40);
        var stitchFloor = coverage.StitchFloor(TimescaleSupport.QueryStatsHourlyView, RollupCoverage.StitchTier.Hourly, start);
        Assert.Equal(DaysAgo(30), stitchFloor);

        foreach (var successor in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView })
        {
            var clause = $"(SELECT bucket FROM collect.{TimescaleSupport.QueryStatsHourlyView} WHERE bucket < TIMESTAMP '2026-11-02 12:00:00.000000'"
                + $" UNION ALL SELECT bucket FROM collect.{successor} WHERE bucket >= TIMESTAMP '2026-11-02 12:00:00.000000') AS f";
            var sources = DarlingQueryHeatmapReader.NoticeSources(coverage, new DarlingQueryHeatmapReader.HeatmapRollupPlan(clause, start, Now), start);

            Assert.Equal(3, sources.Count);
            Assert.Equal(TimescaleSupport.QueryStatsHourlyView, sources[1].Relation);
            Assert.Null(sources[1].LowerBoundUtc);
            Assert.Equal(successor, sources[2].Relation);
            Assert.Equal(stitchFloor, sources[2].LowerBoundUtc);
        }
    }

    [Fact]
    public void AWindowBelowTheIntervalFloor_WhereTheIoHourlyReachesAsFarBack_ReadsTheIntervalHourlyToItsCeilingHour_AndTheIoHourlyFromIt_AndEndsAtItsCeiling()
    {
        /* The io hourly reaches back as far as the frozen interval hourly, but a store-wide floor does not show it holds each hour the interval hourly holds:
           the stitch reads the legacy hourly below the interval floor, the interval hourly up to its ceiling's hour and the io hourly from it, and the read
           ends where the io hourly does. */
        var intervalCeiling = Now.AddDays(-3).AddMinutes(20);
        var ioCeiling = Now.AddHours(-1);
        var coverage = QueryCoverage(80, 30, 30, intervalCeiling: intervalCeiling, ioCeiling: ioCeiling);
        var start = DaysAgo(40);
        var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
        var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);

        Assert.True(from.Contains($" FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket >= TIMESTAMP '2026-11-02 12:00:00.000000' AND bucket < TIMESTAMP '2026-11-29 12:00:00.000000'", StringComparison.Ordinal)
                && from.Contains($" FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= TIMESTAMP '2026-11-29 12:00:00.000000')", StringComparison.Ordinal),
            $"a window below the interval floor must read the frozen interval hourly up to its ceiling's hour and the io hourly from it, read {from}");
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsHourlyView} WHERE bucket < TIMESTAMP '2026-11-02 12:00:00.000000'", from, StringComparison.Ordinal);
        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoHourlyView, Now.AddDays(-3)), coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start));
        Assert.Equal(DaysAgo(30), coverage.StitchFloor(served, RollupCoverage.StitchTier.Hourly, start));
        Assert.Equal(ioCeiling, coverage.HourlyEndCeiling(served, start));
    }

    [Fact]
    public void AWindowBelowTheIntervalFloor_WhereTheIoHourlyReachesAsFarBack_ButEndsAnHourBehind_StaysOnTheIntervalHourly_WithItsCeiling()
    {
        /* The io hourly's ceiling is in an earlier hour than the interval hourly's, so it does not carry the read past the freeze: the stitch stays on the legacy
           and interval hourlies and ends at the interval hourly's ceiling. */
        var intervalCeiling = Now.AddHours(-1);
        var coverage = QueryCoverage(80, 30, 30, intervalCeiling: intervalCeiling, ioCeiling: Now.AddHours(-2));
        var start = DaysAgo(40);
        var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
        var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);

        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, from, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", from, StringComparison.Ordinal);
        Assert.Null(coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start));
        Assert.Equal(intervalCeiling, coverage.HourlyEndCeiling(served, start));
    }

    /// <summary>The query_stats daily chain (legacy daily, interval daily and hourly, io daily and hourly) with the floors and ceilings given.</summary>
    private static RollupCoverage DailyChainCoverage(
        DateTime intervalHourlyFloor, DateTime ioHourlyFloor, DateTime dailyFloor, DateTime? intervalHourlyCeiling, DateTime? intervalDailyCeiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsDailyView] = DaysAgo(80).Date,
            [TimescaleSupport.QueryStatsHourlyView] = DaysAgo(80),
            [TimescaleSupport.QueryStatsIntervalDailyView] = dailyFloor,
            [TimescaleSupport.QueryStatsIoDailyView] = dailyFloor,
            [TimescaleSupport.QueryStatsIntervalHourlyView] = intervalHourlyFloor,
            [TimescaleSupport.QueryStatsIoHourlyView] = ioHourlyFloor,
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIoDailyView] = Now.Date,
            [TimescaleSupport.QueryStatsIoHourlyView] = Now.AddHours(-1),
        };
        if (intervalHourlyCeiling is DateTime hourly)
        {
            ceilings[TimescaleSupport.QueryStatsIntervalHourlyView] = hourly;
        }

        if (intervalDailyCeiling is DateTime daily)
        {
            ceilings[TimescaleSupport.QueryStatsIntervalDailyView] = daily;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WithEqualDailyFloors_ButALaterIoHourlyFloor_DoesNotReadTheIoDailyForTheFirstDay()
    {
        /* Both dailies start on day D, but the io hourly starts at D 05:00, so the io daily's day D lacks 00:00 to 05:00. Day D reads from the interval
           daily, which holds it whole, and the io daily from the next day. */
        var day = DaysAgo(30).Date;
        var coverage = DailyChainCoverage(day, day.AddHours(5), day, Now.AddDays(-3), Now.Date.AddDays(-3));
        var start = DaysAgo(40).Date;
        var from = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);

        Assert.Equal(day, coverage.StitchFloor(TimescaleSupport.QueryStatsDailyView, RollupCoverage.StitchTier.Daily, start));
        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, day.AddDays(1)), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.DoesNotContain(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{day:yyyy-MM-dd HH:mm:ss.ffffff}'"),
            from, StringComparison.Ordinal);
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} WHERE bucket >= TIMESTAMP '{day:yyyy-MM-dd HH:mm:ss.ffffff}'"),
            from, StringComparison.Ordinal);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WhereTheIoRollupsReachAsFarBack_ReadsTheIntervalDailyBelowTheDayOfTheHourlyCut_AndTheIoDailyFromIt()
    {
        /* The io hourly and daily reach back as far as the interval ones. The interval hourly's ceiling is 05:00 on a day three days back, so the interval
           daily holds that day at most to 05:00, and the io daily holds it whole: the cut day reads from the io daily, the days below it from the interval daily. */
        var day = DaysAgo(30).Date;
        var cutDay = Now.Date.AddDays(-3);
        var coverage = DailyChainCoverage(day, day, day, cutDay.AddHours(5), cutDay.AddDays(1));
        var start = DaysAgo(40).Date;
        var from = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);

        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, cutDay), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture,
                $" FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} WHERE bucket >= TIMESTAMP '{day:yyyy-MM-dd HH:mm:ss.ffffff}' AND bucket < TIMESTAMP '{cutDay:yyyy-MM-dd HH:mm:ss.ffffff}'"),
            from, StringComparison.Ordinal);
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{cutDay:yyyy-MM-dd HH:mm:ss.ffffff}')"),
            from, StringComparison.Ordinal);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WithEqualDailyFloors_AndBothHourlyFloorsInsideTheFirstDay_ReadsTheIoDailyPastTheFreeze_AsTheHourlyTierReadsTheIoHourly()
    {
        /* Both dailies start on day D, the interval hourly at D 03:00 and the io hourly at D 05:00. The legacy daily holds day D, so the legacy boundary
           is D + 1, and the io daily holds every day from it whole: the daily tier reads the io daily from D + 1, past the freeze, as the hourly tier
           reads the io hourly past it. */
        var day = DaysAgo(30).Date;
        var coverage = DailyChainCoverage(day.AddHours(3), day.AddHours(5), day, Now.AddDays(-3), Now.Date.AddDays(-3));
        var start = DaysAgo(40).Date;
        var daily = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);

        Assert.Equal(day.AddDays(1), coverage.StitchFloor(TimescaleSupport.QueryStatsDailyView, RollupCoverage.StitchTier.Daily, start));
        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, day.AddDays(1)), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{day.AddDays(1):yyyy-MM-dd HH:mm:ss.ffffff}')"),
            daily, StringComparison.Ordinal);
        Assert.DoesNotContain($" FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} ", daily, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoDailyView}", DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start), StringComparison.Ordinal);

        /* The hourly tier of the same store reads the io hourly from its floor up. */
        var hourly = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);
        Assert.NotNull(coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start));
        Assert.Contains($" FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= ", hourly, StringComparison.Ordinal);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WhereTheIoRollupsReachAsFarBack_AndTheIntervalDailyEndsADayBeforeTheHourlyCut_ReadsTheIoDailyFromTheIntervalDailysCeiling()
    {
        /* The interval hourly's ceiling is three days back, and the interval daily's ceiling a day before that day: the interval daily holds the days below
           its ceiling, and the io daily reads from it. */
        var day = DaysAgo(30).Date;
        var cutDay = Now.Date.AddDays(-3);
        var dailyCeiling = cutDay.AddDays(-1);
        var coverage = DailyChainCoverage(day, day, day, cutDay.AddHours(5), dailyCeiling);
        var start = DaysAgo(40).Date;
        var from = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);

        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, dailyCeiling), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture,
                $" FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} WHERE bucket >= TIMESTAMP '{day:yyyy-MM-dd HH:mm:ss.ffffff}' AND bucket < TIMESTAMP '{dailyCeiling:yyyy-MM-dd HH:mm:ss.ffffff}'"),
            from, StringComparison.Ordinal);
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{dailyCeiling:yyyy-MM-dd HH:mm:ss.ffffff}')"),
            from, StringComparison.Ordinal);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WhereTheIoRollupsReachAsFarBack_AndTheIntervalHourlyCeilingIsNotMeasured_ReadsTheIoDailyFromTheLegacyBoundary()
    {
        /* With no measured interval hourly ceiling there is no hourly cut to follow: both tiers read the legacy rollup below the legacy boundary and the io
           rollup from it. */
        var day = DaysAgo(30).Date;
        var coverage = DailyChainCoverage(day, day, day, null, Now.Date.AddDays(-2));
        var start = DaysAgo(40).Date;
        var daily = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);
        var hourly = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);

        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, day), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{day:yyyy-MM-dd HH:mm:ss.ffffff}')"),
            daily, StringComparison.Ordinal);
        Assert.DoesNotContain($" FROM collect.{TimescaleSupport.QueryStatsIntervalDailyView} ", daily, StringComparison.Ordinal);
        Assert.DoesNotContain($" FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", hourly, StringComparison.Ordinal);
        Assert.Contains($" FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= ", hourly, StringComparison.Ordinal);
    }

    [Fact]
    public void ADailyWindowBelowTheIntervalDailyFloor_WhereTheHourlyCutFallsOnTheLegacyDailysLastDay_ReadsTheIoDailyFromTheLegacyBoundary()
    {
        /* The interval hourly starts at D 03:00 (the io hourly at D 00:00) and froze at D 10:00, so the hourly cut's day is D, and the legacy daily holds
           day D: the legacy boundary is D + 1, above the cut day, and the io daily reads from the legacy boundary. */
        var day = DaysAgo(30).Date;
        var coverage = DailyChainCoverage(day.AddHours(3), day, day, day.AddHours(10), day.AddDays(1));
        var start = DaysAgo(40).Date;
        var from = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily);

        Assert.Equal(day.AddDays(1), coverage.StitchFloor(TimescaleSupport.QueryStatsDailyView, RollupCoverage.StitchTier.Daily, start));
        Assert.Equal<(string, DateTime)?>((TimescaleSupport.QueryStatsIoDailyView, day.AddDays(1)), coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Contains(
            string.Create(CultureInfo.InvariantCulture, $" FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE bucket >= TIMESTAMP '{day.AddDays(1):yyyy-MM-dd HH:mm:ss.ffffff}')"),
            from, StringComparison.Ordinal);
    }

    [Fact]
    public void DailySummary_KeepsTheIntervalHourly_WhereTheIoCeilingIsNotMeasured_AndTheIntervalCeilingIs_AsTheGridDoes()
    {
        /* The grid refuses an io hourly with no measured ceiling where the interval hourly's is measured (the stitch stays on the interval hourly and ends
           at its ceiling), and the Daily Summary picks the same successor, so the two end at the same ceiling. */
        var coverage = QueryCoverage(80, 30, 30, intervalCeiling: Now.AddDays(-3));
        var start = DaysAgo(40);
        var from = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsHourlyView, "f", start, RollupCoverage.StitchTier.Hourly);

        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, from, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, DailySummary(coverage, 40), StringComparison.Ordinal);
    }

    [Fact]
    public void AThreeWayStitch_WhoseIoCeilingIsNotMeasured_WhereTheIntervalCeilingIs_StaysTwoWay_WithTheIntervalCeiling()
    {
        /* IoServedHourlyFor refuses an io hourly with no measured ceiling where the interval hourly's is measured, and the three-way stitch refuses it
           the same way: the read stays on the legacy and interval hourlies and ends at the interval hourly's ceiling. */
        var intervalCeiling = Now.AddDays(-3);
        var coverage = QueryCoverage(80, 30, 3, intervalCeiling: intervalCeiling);
        var start = DaysAgo(40);
        var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
        var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);

        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, from, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", from, StringComparison.Ordinal);
        Assert.Null(coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start));
        Assert.Equal(intervalCeiling, coverage.HourlyEndCeiling(served, start));
    }

    /* ─────────────────────────── the duration trends ─────────────────────────── */

    private static DarlingTrendReader.DurationTrendRoute TrendRoute(string legacy, DateTime start, DateTime end, RollupCoverage coverage) =>
        string.Equals(legacy, TimescaleSupport.QueryStatsHourlyView, StringComparison.Ordinal)
            ? DarlingTrendReader.ResolveQueryDurationTrendRoute(start, RollupAvailability.All, coverage, Now, end)
            : DarlingTrendReader.ResolveProcedureDurationTrendRoute(start, RollupAvailability.All, coverage, Now, end);

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_WalksTheIoHourly_AsItWalksTheIntervalHourly(string legacy, string interval, string io)
    {
        var start = DaysAgo(10);
        var withIo = TrendRoute(legacy, start, Now, Coverage(legacy, interval, io, null, 30, 30));
        var withoutIo = TrendRoute(legacy, start, Now, Coverage(legacy, interval, io, null, 30, 30, NoIo));

        Assert.Equal(io, withIo.HourlyView);
        Assert.Equal($"collect.{io} AS h", withIo.HourlyFromClauseOrDefault);
        Assert.Equal(io, withIo.ProbeHourlyViewOrDefault);
        Assert.Equal(interval, withoutIo.HourlyView);
        Assert.Equal($"collect.{interval} AS h", withoutIo.HourlyFromClauseOrDefault);
        Assert.Equal(interval, withoutIo.ProbeHourlyViewOrDefault);

        /* The tier, its coverage and the answer's source word are decided over the legacy pair and do not move. */
        Assert.Equal(RetentionTier.Hourly, withIo.Tier);
        Assert.Equal(withoutIo.Tier, withIo.Tier);
        Assert.Equal(withoutIo.Coverage, withIo.Coverage);
        Assert.Equal(withoutIo.Source, withIo.Source);
        Assert.Equal(withoutIo.HourlyAvailable, withIo.HourlyAvailable);
        Assert.Equal(withoutIo.RawRetentionApplies, withIo.RawRetentionApplies);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_ProbesTheIoHourly_OnlyWhenItsFloorIsAtOrBeforeTheWindowsEnd(string legacy, string interval, string io)
    {
        /* The window ends before the io floor: nothing to probe in the io hourly for this window. The probe name is unset and falls back to the route's relation (the io
           hourly, which serves the window), as it does for the interval hourly with a floor after the window's end. */
        var coverage = Coverage(legacy, interval, io, null, 30, 30);
        var endBeforeFloor = TrendRoute(legacy, DaysAgo(40), DaysAgo(35), coverage);
        Assert.Equal(io, endBeforeFloor.HourlyView);
        Assert.Null(endBeforeFloor.ProbeHourlyView);
        Assert.Equal(endBeforeFloor.HourlyView, endBeforeFloor.ProbeHourlyViewOrDefault);

        /* No window end resolved: the probe name is the route's relation. */
        var noEnd = string.Equals(legacy, TimescaleSupport.QueryStatsHourlyView, StringComparison.Ordinal)
            ? DarlingTrendReader.ResolveQueryDurationTrendRoute(DaysAgo(10), RollupAvailability.All, coverage, Now)
            : DarlingTrendReader.ResolveProcedureDurationTrendRoute(DaysAgo(10), RollupAvailability.All, coverage, Now);
        Assert.Null(noEnd.ProbeHourlyView);
        Assert.Equal(noEnd.HourlyView, noEnd.ProbeHourlyViewOrDefault);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_ReadsTheFrozenIntervalHourlyBelowTheIoFloor_AndTheIoHourlyFromIt_WhenTheIoHourlyStartsAfterTheWindow(string legacy, string interval, string io)
    {
        /* The interval hourly is frozen, so its rows stop at the freeze. A window starting before the io floor reads the interval hourly below
           that floor and the io hourly from it, to the io hourly's ceiling. With no io hourly the interval hourly alone serves the window. */
        var late = TrendRoute(legacy, DaysAgo(10), Now, Coverage(legacy, interval, io, null, 30, 3));
        var without = TrendRoute(legacy, DaysAgo(10), Now, Coverage(legacy, interval, io, null, 30, null, NoIo));

        Assert.Equal(io, late.HourlyView);
        Assert.Contains($" FROM collect.{interval} WHERE bucket < ", late.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.Contains($" FROM collect.{io} WHERE bucket >= ", late.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.Equal(io, late.ProbeHourlyViewOrDefault);
        Assert.Equal(interval, without.HourlyView);
        Assert.Equal($"collect.{interval} AS h", without.HourlyFromClauseOrDefault);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_KeepsTheStitch_WhereTheLegacyHourlyHoldsRowsBelowTheIntervalFloor_WithTheIoHourlyAsItsSuccessor(string legacy, string interval, string io)
    {
        /* The io hourly reaches back as far as the frozen interval hourly, so the stitch reads it in the interval hourly's place, split at the same floor. */
        var stitched = TrendRoute(legacy, DaysAgo(40), Now, Coverage(legacy, interval, io, 80, 30, 30));
        var without = TrendRoute(legacy, DaysAgo(40), Now, Coverage(legacy, interval, io, 80, 30, 30, NoIo));

        Assert.Contains("UNION ALL", stitched.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.Contains($"collect.{legacy} ", stitched.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.Contains($"collect.{io} ", stitched.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.DoesNotContain(interval, stitched.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.DoesNotContain(io, without.HourlyFromClauseOrDefault, StringComparison.Ordinal);
        Assert.Equal(
            without with
            {
                Coverage = stitched.Coverage,
                HourlyFromClause = without.HourlyFromClauseOrDefault.Replace($"collect.{interval} ", $"collect.{io} ", StringComparison.Ordinal),
                ProbeIoHourlyView = io,
            },
            stitched);

        /* The probe names the frozen interval hourly, and a server first seen after the freeze holds rows in the io hourly only, so the "has any sample"
           fallback reads the io hourly too. A store without the io hourly has none to read. */
        Assert.Equal(interval, stitched.ProbeHourlyViewOrDefault);
        Assert.Equal(io, stitched.ProbeIoHourlyView);
        Assert.Null(without.ProbeIoHourlyView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_ProbesTheIoHourly_WhereTheIntervalHourlyNeverFilled(string legacy, string interval, string io)
    {
        /* The interval hourly holds no rows, so the probe names the legacy hourly, and a server first seen after the legacy hourly's freeze holds rows in the
           io hourly only: the "has any sample" fallback reads the io hourly, from the coverage's own availability. */
        var route = TrendRoute(legacy, DaysAgo(40), Now, Coverage(legacy, interval, io, 80, null, 30));
        var without = TrendRoute(legacy, DaysAgo(40), Now, Coverage(legacy, interval, io, 80, null, 30, NoIo));

        Assert.NotEqual(io, route.ProbeHourlyViewOrDefault);
        Assert.Equal(io, route.ProbeIoHourlyView);
        Assert.Null(without.ProbeIoHourlyView);
    }

    [Theory]
    [MemberData(nameof(Pairs))]
    public void Trend_Route_ProbesTheIoHourly_WhereItsFloorIsAfterTheWindowsEnd(string legacy, string interval, string io)
    {
        /* The window runs from 50 to 30 days ago, across the interval hourly's floor (40 days ago), so the probe names the frozen interval hourly. The io
           hourly starts 20 days ago, after the window's end. A server first seen after the interval hourly's freeze holds rows in the io hourly only, and
           the "has any sample" fallback asks whether the server was ever sampled, so it reads the io hourly for a window that ends before the io floor
           too. A store without the io hourly has none to read. */
        var route = TrendRoute(legacy, DaysAgo(50), DaysAgo(30), Coverage(legacy, interval, io, 80, 40, 20));
        var without = TrendRoute(legacy, DaysAgo(50), DaysAgo(30), Coverage(legacy, interval, io, 80, 40, 20, NoIo));

        Assert.Equal(interval, route.ProbeHourlyViewOrDefault);
        Assert.Equal(io, route.ProbeIoHourlyView);
        Assert.Null(without.ProbeIoHourlyView);
    }

    /* ─────────────────────────── the fleet summary plans ─────────────────────────── */

    /// <summary>The query_stats pair with the interval or the legacy daily measured, as the fleet summary's mid route needs: both hourlies and the daily reach back 30 days, the hourlies end at their ceilings and the daily at today.</summary>
    private static RollupCoverage FleetCoverage(
        bool intervalDaily = true, RollupAvailability? availability = null, DateTime? intervalCeiling = null, DateTime? ioCeiling = null, DateTime? ioDailyCeiling = null)
    {
        var dailyView = intervalDaily ? TimescaleSupport.QueryStatsIntervalDailyView : TimescaleSupport.QueryStatsDailyView;
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(30),
            [TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(30),
            [dailyView] = DaysAgo(30),
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalHourlyView] = intervalCeiling ?? Now.AddHours(-1),
            [TimescaleSupport.QueryStatsIoHourlyView] = ioCeiling ?? Now.AddHours(-1),
            [dailyView] = Now.Date,
        };
        if (ioDailyCeiling is DateTime ioDailyEnd)
        {
            floors[TimescaleSupport.QueryStatsIoDailyView] = DaysAgo(30);
            ceilings[TimescaleSupport.QueryStatsIoDailyView] = ioDailyEnd;
        }
        var childFloors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [IoHourlySampleCounts.ChildOf(TimescaleSupport.QueryStatsIoHourlyView)!] = DaysAgo(30),
        };
        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), availability ?? RollupAvailability.All, ceilings) { IoChildFloors = childFloors };
    }

    [Fact]
    public void FleetSummary_RawTierPlan_NamesTheIoHourly_AndIsBoundedByItsMeasuredCeiling()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(
            FleetCoverage(intervalCeiling: Now.AddHours(-2), ioCeiling: Now.AddHours(-1)), Now.AddHours(-30), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, plan!.HourlyView);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", plan.HourlyRelation);
        Assert.Equal(Now.AddHours(-30), plan.HoursFrom);
        Assert.Equal(Now.AddHours(-1), plan.HoursTo);
    }

    [Fact]
    public void FleetSummary_RawTierPlan_KeepsTheIntervalHourly_WhereTheIoHourlyIsAnHourShort()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(
            FleetCoverage(intervalCeiling: Now.AddHours(-1), ioCeiling: Now.AddHours(-2)), Now.AddHours(-30), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, plan!.HourlyView);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", plan.HourlyRelation);
        Assert.Equal(Now.AddHours(-1), plan.HoursTo);
    }

    [Fact]
    public void FleetSummary_RawTierPlan_KeepsTheIntervalHourly_WhereTheStoreHasNoIoHourly()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(FleetCoverage(availability: NoIo), Now.AddHours(-30), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, plan!.HourlyView);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", plan.HourlyRelation);
    }

    [Fact]
    public void FleetSummary_DailyMidPlan_SurvivesWhereTheHourlyHalfIsTheIoHourly_AndPlansTheDaysTheIntervalHourlyDoes()
    {
        var start = Now.AddDays(-12);
        var withIo = FleetCoverage();
        var served = withIo.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, served);
        var ioRelation = withIo.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", ioRelation);

        var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(withIo, ioRelation, start, Now, withIo.HourlyEndCeiling(served, start), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalDailyView, plan!.DailyView);

        var withoutIo = FleetCoverage(availability: NoIo);
        var servedWithout = withoutIo.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
        var intervalRelation = withoutIo.StitchedRelationSql(servedWithout, "f", start, RollupCoverage.StitchTier.Hourly);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", intervalRelation);
        Assert.Equal(plan, DarlingMcpQueryFleetSummaryTools.PlanDailyMid(withoutIo, intervalRelation, start, Now, withoutIo.HourlyEndCeiling(servedWithout, start), Now));
    }

    [Fact]
    public void FleetSummary_DailyMidPlan_ReadsTheIoDaily_WhereItReachesTheMid_AndPlansTheDaysTheIntervalDailyDoes()
    {
        var start = Now.AddDays(-12);
        const string ioRelation = $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f";
        var withIoDaily = FleetCoverage(ioDailyCeiling: Now.Date);
        var withoutIoDaily = FleetCoverage();

        var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(withIoDaily, ioRelation, start, Now, Now.AddHours(-1), Now);
        var intervalPlan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(withoutIoDaily, ioRelation, start, Now, Now.AddHours(-1), Now);

        Assert.NotNull(plan);
        Assert.NotNull(intervalPlan);
        Assert.Equal(TimescaleSupport.QueryStatsIoDailyView, plan!.DailyView);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoDailyView} AS d", plan.DailyRelation);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalDailyView, intervalPlan!.DailyView);
        Assert.Equal((intervalPlan.DStart, intervalPlan.DEnd), (plan.DStart, plan.DEnd));
    }

    [Fact]
    public void FleetSummary_DailyMidPlan_KeepsTheIntervalDaily_WhereTheIoDailyIsADayShort()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(
            FleetCoverage(ioDailyCeiling: Now.Date.AddDays(-1)), $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", Now.AddDays(-12), Now, Now.AddHours(-1), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalDailyView, plan!.DailyView);
    }

    [Fact]
    public void FleetSummary_DailyMidPlan_StillDeclines_WhereTheHourlyHalfIsTheIoHourlyAndTheDailyHalfIsTheLegacyDaily()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(
            FleetCoverage(intervalDaily: false), $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", Now.AddDays(-12), Now, Now.AddHours(-1), Now);

        Assert.Null(plan);
    }

    [Fact]
    public void FleetSummary_DailyMidPlan_PlansTheLegacyDaily_WhereTheHourlyHalfIsTheLegacyHourly()
    {
        var plan = DarlingMcpQueryFleetSummaryTools.PlanDailyMid(
            FleetCoverage(intervalDaily: false), $"collect.{TimescaleSupport.QueryStatsHourlyView} AS f", Now.AddDays(-12), Now, Now.AddHours(-1), Now);

        Assert.NotNull(plan);
        Assert.Equal(TimescaleSupport.QueryStatsDailyView, plan!.DailyView);
    }

    /* ─────────────────────────── the io dailies ─────────────────────────── */

    /// <summary>A store whose interval daily and interval hourly reach 200 days back, the io daily too when <paramref name="ioDaily"/>, with no legacy rows.</summary>
    private static RollupCoverage DailyCoverage(bool ioDaily, DateTime? ioDailyCeiling = null)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalDailyView] = DaysAgo(200),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(30),
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIntervalDailyView] = Now.Date,
            [TimescaleSupport.QueryStatsIntervalHourlyView] = Now.AddHours(-1),
        };
        if (ioDaily)
        {
            floors[TimescaleSupport.QueryStatsIoDailyView] = DaysAgo(200);
            ceilings[TimescaleSupport.QueryStatsIoDailyView] = ioDailyCeiling ?? Now.Date;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    [Fact]
    public void IoServedDailyFor_NamesTheIoDaily_WhereTheIntervalDailyAloneServes_AndKeepsTheLegacyNameOtherwise()
    {
        var start = DaysAgo(120);
        var without = DailyCoverage(ioDaily: false);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalDailyView} AS f", without.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", start, RollupCoverage.StitchTier.Daily));
        Assert.Equal(TimescaleSupport.QueryStatsDailyView, without.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, start));

        var with = DailyCoverage(ioDaily: true);
        var served = with.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, start);
        Assert.Equal(TimescaleSupport.QueryStatsIoDailyView, served);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoDailyView} AS f", with.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Daily));

        Assert.Equal(TimescaleSupport.QueryStatsDailyView, DailyCoverage(ioDaily: true, Now.Date.AddDays(-1)).IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, start));
        Assert.Equal(TimescaleSupport.QueryStatsDbDailyView, with.IoServedDailyFor(TimescaleSupport.QueryStatsDbDailyView, start));
    }

    [Fact]
    public void FinOps_TopConsumers_DailyTier_ReadsTheIoDaily_WithTheIntervalDailysStatementOtherwise()
    {
        var start = DaysAgo(120);
        var io = PerformanceMonitor.Darling.Storage.FinOps.DarlingFinOpsDatabaseResourcesReader.TopResourceConsumersSqlFor(RetentionTier.Daily, DailyCoverage(ioDaily: true), start);
        var interval = PerformanceMonitor.Darling.Storage.FinOps.DarlingFinOpsDatabaseResourcesReader.TopResourceConsumersSqlFor(RetentionTier.Daily, DailyCoverage(ioDaily: false), start);

        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoDailyView} AS f", io, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalDailyView, io, StringComparison.Ordinal);
        Assert.Contains($"collect.{TimescaleSupport.QueryStatsIntervalDailyView} AS f", interval, StringComparison.Ordinal);
        Assert.Equal(interval.Replace(TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsIoDailyView, StringComparison.Ordinal), io);
    }

    [Fact]
    public void Compose_DailyRoute_NamesTheIoDaily_WhereTheIntervalDailyAloneServes()
    {
        var start = DaysAgo(120);
        var withIo = ComposeSourceRouter.Resolve(Plan(), Now, start, RollupAvailability.All, DailyCoverage(ioDaily: true));
        var withoutIo = ComposeSourceRouter.Resolve(Plan(), Now, start, RollupAvailability.All, DailyCoverage(ioDaily: false));

        Assert.Equal(ComposeSourceTier.Daily, withoutIo.Tier);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalDailyView} AS f", withoutIo.CaggFromClause);
        Assert.Equal(ComposeSourceTier.Daily, withIo.Tier);
        Assert.Equal(TimescaleSupport.QueryStatsIoDailyView, withIo.CaggRelation);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoDailyView} AS f", withIo.CaggFromClause);
        Assert.Equal(withoutIo.StitchBoundaryUtc, withIo.StitchBoundaryUtc);
    }

    /* ─────────────────────────── the compose router ─────────────────────────── */

    private const string QueryCell =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"viz\":\"line\","
        + "\"overlay\":{\"measure\":\"query_executions\",\"aggregate\":\"sum\",\"unit\":\"count\"},"
        + "\"filters\":[{\"dimension\":\"query_hash\",\"op\":\"eq\",\"value\":\"0x1A2B3C4D5E6F7081\"}]}";

    private static PanelPlan Plan()
    {
        var (plan, error) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(QueryCell)!, []);
        Assert.True(error is null, error);
        return plan!;
    }

    [Fact]
    public void Compose_HourlyRoute_NamesTheIoHourly_AndKeepsTheTierAndItsFloor()
    {
        var withIo = ComposeSourceRouter.Resolve(Plan(), Now, DaysAgo(10), RollupAvailability.All, QueryCoverage(null, 30, 30));
        var withoutIo = ComposeSourceRouter.Resolve(Plan(), Now, DaysAgo(10), RollupAvailability.All, QueryCoverage(null, 30, 30, NoIo));

        Assert.Equal(ComposeSourceTier.Hourly, withIo.Tier);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, withIo.CaggRelation);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f", withIo.CaggFromClause);
        Assert.Null(withIo.StitchBoundaryUtc);

        Assert.Equal(ComposeSourceTier.Hourly, withoutIo.Tier);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, withoutIo.CaggRelation);
        Assert.Equal($"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} AS f", withoutIo.CaggFromClause);
        Assert.Equal(withoutIo.IsCagg, withIo.IsCagg);
    }

    [Fact]
    public void Compose_HourlyRoute_ReadsTheFrozenIntervalHourlyBelowTheIoFloor_AndTheIoHourlyFromIt_WhenTheIoHourlyStartsAfterTheWindow()
    {
        /* The FROM item splits at the io floor, and the route carries that floor as its stitch boundary, the one the data-start probe reads from. */
        var late = ComposeSourceRouter.Resolve(Plan(), Now, DaysAgo(10), RollupAvailability.All, QueryCoverage(null, 30, 3));

        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, late.CaggRelation);
        Assert.Contains($" FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket < ", late.CaggFromClause, StringComparison.Ordinal);
        Assert.Contains($" FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= ", late.CaggFromClause, StringComparison.Ordinal);
        Assert.Equal(DaysAgo(3), late.StitchBoundaryUtc);
    }

    [Fact]
    public void Compose_HourlyRoute_KeepsTheStitch_WhereTheLegacyHourlyHoldsRowsBelowTheIntervalFloor_WithTheIoHourlyAsItsSuccessor()
    {
        /* The io hourly reaches back as far as the frozen interval hourly, so the stitch reads it in the interval hourly's place, split at the same floor. */
        var stitched = ComposeSourceRouter.Resolve(Plan(), Now, DaysAgo(40), RollupAvailability.All, QueryCoverage(80, 30, 30));
        var without = ComposeSourceRouter.Resolve(Plan(), Now, DaysAgo(40), RollupAvailability.All, QueryCoverage(80, 30, 30, NoIo));

        Assert.Contains("UNION ALL", stitched.CaggFromClause, StringComparison.Ordinal);
        Assert.Contains($" FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket >= ", stitched.CaggFromClause, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, stitched.CaggFromClause, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, without.CaggFromClause, StringComparison.Ordinal);
        Assert.Equal(
            without with
            {
                CaggFromClause = without.CaggFromClause!.Replace(
                    $"collect.{TimescaleSupport.QueryStatsIntervalHourlyView} ", $"collect.{TimescaleSupport.QueryStatsIoHourlyView} ", StringComparison.Ordinal),
            },
            stitched);
        Assert.Equal(DaysAgo(30), stitched.StitchBoundaryUtc);
    }

    [Fact]
    public void Compose_HourlyRawEdges_NamesTheIoHourly_OnlyWhereItHoldsTheMiddleAsTheIntervalHourlyDoes()
    {
        /* The count guard proves the relation the router names, so the whole-hour middle reads the io hourly where it reaches as far back and is as current as the interval hourly, and the interval hourly otherwise. */
        var window = TimeSpan.FromHours(24);
        var both = QueryCoverage(null, 3, 3, intervalCeiling: Now.AddMinutes(-20), ioCeiling: Now.AddMinutes(-20));
        var ioStartsLate = QueryCoverage(null, 3, 0.5, intervalCeiling: Now.AddMinutes(-20), ioCeiling: Now.AddMinutes(-20));

        var withBoth = ComposeSourceRouter.HourlyRawEdgesCandidate(Plan(), Now, Now - window, Now, RollupAvailability.All, both);
        var withLateIo = ComposeSourceRouter.HourlyRawEdgesCandidate(Plan(), Now, Now - window, Now, RollupAvailability.All, ioStartsLate);

        Assert.NotNull(withBoth);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, withBoth!.SuccessorView);
        Assert.NotNull(withLateIo);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, withLateIo!.SuccessorView);
    }

    [Fact]
    public void Compose_DataStartSources_ProbeAnIoRouteWhole()
    {
        var route = new ComposeRoute(
            ComposeSourceTier.Hourly, TimescaleSupport.QueryStatsIoHourlyView, $"collect.{TimescaleSupport.QueryStatsIoHourlyView} AS f");

        var source = Assert.Single(ComposeStoreAvailability.DataStartSources("query_stats", route));

        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, source.Relation);
        Assert.Equal("bucket", source.TimeColumn);
        Assert.True(source.EndExclusive);
        Assert.Null(source.LowerBoundUtc);
    }

    [Fact]
    public void Compose_DataStartSources_BoundAnIoSuccessorOfAStitchAtTheBoundary_InEitherClauseOrder()
    {
        var boundary = new DateTime(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);
        foreach (var order in new[]
        {
            new[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIoHourlyView },
            new[] { TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.QueryStatsHourlyView },
        })
        {
            var from = $"(SELECT bucket FROM collect.{order[0]} WHERE bucket < TIMESTAMP '2026-09-01 00:00:00.000000' UNION ALL SELECT bucket FROM collect.{order[1]}"
                + " WHERE bucket >= TIMESTAMP '2026-09-01 00:00:00.000000') AS f";
            var route = new ComposeRoute(ComposeSourceTier.Hourly, TimescaleSupport.QueryStatsHourlyView, from, boundary);

            var sources = ComposeStoreAvailability.DataStartSources("query_stats", route).ToDictionary(s => s.Relation, StringComparer.Ordinal);

            Assert.Equal(2, sources.Count);
            Assert.Null(sources[TimescaleSupport.QueryStatsHourlyView].LowerBoundUtc);
            Assert.Equal(boundary, sources[TimescaleSupport.QueryStatsIoHourlyView].LowerBoundUtc);
        }
    }

    [Fact]
    public void Compose_DataStartSources_BoundTheIntervalSuccessorOfAStitch_AsBefore()
    {
        var boundary = new DateTime(2026, 9, 1, 0, 0, 0, DateTimeKind.Unspecified);
        var from = $"(SELECT bucket FROM collect.{TimescaleSupport.QueryStatsHourlyView} WHERE bucket < TIMESTAMP '2026-09-01 00:00:00.000000'"
            + $" UNION ALL SELECT bucket FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket >= TIMESTAMP '2026-09-01 00:00:00.000000') AS f";
        var route = new ComposeRoute(ComposeSourceTier.Hourly, TimescaleSupport.QueryStatsHourlyView, from, boundary);

        var sources = ComposeStoreAvailability.DataStartSources("query_stats", route).ToDictionary(s => s.Relation, StringComparer.Ordinal);

        Assert.Null(sources[TimescaleSupport.QueryStatsHourlyView].LowerBoundUtc);
        Assert.Equal(boundary, sources[TimescaleSupport.QueryStatsIntervalHourlyView].LowerBoundUtc);
    }
}
