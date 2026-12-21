/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #1759 Phase 1: the router stops routing windows onto rollups that never materialized them.
///
/// <para>The defect these pin: a continuous aggregate created <c>WITH NO DATA</c> over pre-existing history
/// serves ONLY its materialized span, because the real-time watermark is a hard partition (materialized below
/// <c>UNION ALL</c> raw at-or-above) rather than a fallback. Age-only routing therefore sent old windows to a
/// rollup that answered with silence while raw still held every row — and raw kept every row precisely because
/// the #1680 arming gate held its purge closed for the same reason.</para>
///
/// <para>The hard half is NOT "fall back when the window predates the floor" — it is NOT falling back when raw
/// would return LESS. On a healthy store raw keeps ~4 days against the rollups' weeks, so a window older than
/// any floor is the NORMAL case there, and a naive floor check would send every long window to a 4-day table.
/// Half of the table below exists to hold that line.</para>
/// </summary>
[Trait("Stage", "Guard")] // #5798: walks the repo tree, so the guard stage runs it
public sealed class RollupCoverageRoutingTests
{
    private static readonly DateTime Now = new(2026, 7, 25, 12, 0, 0, DateTimeKind.Utc);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    /* ─────────────────────────── the routing truth table ─────────────────────────── */

    /// <summary>
    /// One row per store shape that actually occurs in the field. <c>windowDays</c> is the age of the window's
    /// oldest point; the three floors are ages in days (negative = the relation is EMPTY, i.e. no floor at all).
    /// </summary>
    [Theory]
    /* ── The #1759 store: rollups created over a year of pre-existing history, purges HELD, so raw is deep and
          the rollups only reach back to creation-minus-3-days. Every window past that must reach raw. ── */
    [InlineData(10, 3, 3, 365, RetentionTier.Raw)]      /* hourly-age window, hourly floor too shallow */
    [InlineData(120, 3, 3, 365, RetentionTier.Raw)]     /* daily-age window, daily floor too shallow */
    [InlineData(400, 3, 3, 365, RetentionTier.Raw)]     /* far past everything */
    [InlineData(2, 3, 3, 365, RetentionTier.Raw)]       /* recent — raw by AGE, unchanged */
    /* ── The same store AFTER --backfill-rollups: coverage reaches raw, so routing returns to the rollups.
          This is the pin that says Phase 2 actually restores acceleration rather than stranding reads on raw. ── */
    [InlineData(10, 365, 365, 365, RetentionTier.Hourly)]
    [InlineData(120, 365, 365, 365, RetentionTier.Daily)]
    /* ── A HEALTHY store with armed purges: raw keeps ~4 days, the rollups keep weeks. A window older than every
          floor is routine here, and dropping to raw would return LESS. The fallback must stay silent. ── */
    [InlineData(120, 10, 10, 4, RetentionTier.Daily)]   /* 10-day-old store: raw is shallower — stay put */
    [InlineData(10, 21, 60, 4, RetentionTier.Hourly)]   /* mature store, window inside hourly coverage */
    [InlineData(120, 60, 200, 4, RetentionTier.Daily)]  /* mature store, window inside daily coverage */
    [InlineData(400, 21, 60, 4, RetentionTier.Daily)]   /* past even the daily floor, but raw is shallower */
    /* ── #1937's REGROW PERIOD, decided by #1939: complete beats partial. A store upgraded onto the 90-day
          hourly horizon still holds only ~21 days of hourly MATERIALIZED, because the rest was purged under the
          old horizon and raw (4 days) cannot rebuild it. A 30-day window is hourly by AGE now and its floor does
          not reach — but the DAILY floor covers the whole window, so the router serves it COMPLETELY at daily
          grain rather than partially at hourly with the older weeks silently blank. A month view missing its
          older weeks is the #1937 complaint wearing routing clothes; for ~10 weeks after upgrade these stores
          render month-plus windows at daily grain, exactly as they did before the horizon moved, and gain
          hourly grain as the tier regrows. ── */
    [InlineData(30, 21, 60, 4, RetentionTier.Daily)]
    /* ...and the arm's SELF-LIMIT: when the daily floor cannot cover the window either (25d floor, 30d window),
          nothing complete exists, so the pre-#1939 behavior stands — partial at the finest tier that reaches. */
    [InlineData(30, 21, 25, 4, RetentionTier.Hourly)]
    /* ── The TRANSIENT tier-2 shape (#1759's withdrawn-overclaim comment): a daily rollup still empty while its
          hourly has materialized. A 30-day window must land on the hourly, NOT skip it to a 4-day raw. ── */
    [InlineData(30, 21, -1, 4, RetentionTier.Hourly)]
    /* ...and the same shape on a HELD store, where raw IS deeper than the hourly: raw wins. */
    [InlineData(30, 3, -1, 365, RetentionTier.Raw)]
    /* ── Everything empty (a fresh store): no evidence anywhere, so the age ladder decides. 30 days reaching
          HOURLY rather than daily is the #1937 change itself. ── */
    [InlineData(120, -1, -1, -1, RetentionTier.Daily)]
    [InlineData(30, -1, -1, -1, RetentionTier.Hourly)]
    [InlineData(10, -1, -1, -1, RetentionTier.Hourly)]
    public void Resolve_WithCoverage_PrefersTheTierThatMeasurablyReachesFurthestBack(
        double windowDays, double hourlyFloorDays, double dailyFloorDays, double rawOldestDays, RetentionTier expected)
    {
        var coverage = new TierCoverage(
            hourlyFloorDays < 0 ? null : DaysAgo(hourlyFloorDays),
            dailyFloorDays < 0 ? null : DaysAgo(dailyFloorDays),
            rawOldestDays < 0 ? null : DaysAgo(rawOldestDays));

        Assert.Equal(
            expected,
            RetentionTierRouter.Resolve(Now, DaysAgo(windowDays), hourlyAvailable: true, dailyAvailable: true, coverage));
    }

    /// <summary>
    /// WATCHED (mutation): drop the floor check — i.e. let the coverage overload behave like the age-only one —
    /// and a #1759 store routes its 30-day window at a rollup whose materialization starts 3 days ago. That is
    /// the shipped defect: an EMPTY panel over data raw still holds. The two overloads must DISAGREE here.
    /// </summary>
    [Fact]
    public void Resolve_OnAHeldStore_DivergesFromTheAgeOnlyLadder()
    {
        var held = new TierCoverage(DaysAgo(3), DaysAgo(3), DaysAgo(365));
        var window = DaysAgo(30);

        /* 30 days is HOURLY by age since #1937 (it was Daily under the 21-day horizon). The point of this
           test is unchanged: the two overloads must DISAGREE on a held store, whatever the age answer is. */
        Assert.Equal(RetentionTier.Hourly, RetentionTierRouter.Resolve(Now, window, true, true));
        Assert.Equal(RetentionTier.Raw, RetentionTierRouter.Resolve(Now, window, true, true, held));
    }

    /// <summary>
    /// Unknown coverage is INERT: a failed probe, a plain-PostgreSQL store and a partially-built one all produce
    /// nulls, and nulls must never move a window. Anything else would make a transient store hiccup silently
    /// re-route every panel — the availability guard's own #1664 lesson.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(10)]
    [InlineData(30)]
    [InlineData(400)]
    public void Resolve_UnknownCoverage_MatchesTheAgeAndAvailabilityLadderExactly(int ageDays)
    {
        foreach (var (hourly, daily) in new[] { (true, true), (true, false), (false, true), (false, false) })
        {
            Assert.Equal(
                RetentionTierRouter.Resolve(Now, DaysAgo(ageDays), hourly, daily),
                RetentionTierRouter.Resolve(Now, DaysAgo(ageDays), hourly, daily, TierCoverage.Unknown));
        }
    }

    /// <summary>
    /// Coverage never OVERRIDES availability: a store missing the hourly view cannot be routed to it just
    /// because its floor looks deep (a floor can only be stale, never a licence to name a missing relation —
    /// the #1664 42P01 in front of the user).
    /// </summary>
    [Fact]
    public void Resolve_CoverageNeverRoutesToAnUnavailableTier()
    {
        /* Daily-age window, daily view ABSENT, hourly deep, raw deeper still. */
        var coverage = new TierCoverage(DaysAgo(200), DaysAgo(300), DaysAgo(365));

        Assert.Equal(
            RetentionTier.Hourly,
            RetentionTierRouter.Resolve(Now, DaysAgo(30), hourlyAvailable: true, dailyAvailable: false, coverage));

        /* Both views absent: raw, exactly as availability alone decides. */
        Assert.Equal(
            RetentionTier.Raw,
            RetentionTierRouter.Resolve(Now, DaysAgo(30), hourlyAvailable: false, dailyAvailable: false, coverage));
    }

    /// <summary>An exactly-on-the-floor window is COVERED — the floor is the oldest bucket the rollup holds, so a
    /// window starting there is fully answerable. Off by one in this direction would strand a whole bucket.</summary>
    [Fact]
    public void Covers_IsInclusiveOfTheFloorItself()
    {
        Assert.True(TierCoverage.Covers(DaysAgo(10), DaysAgo(10)));
        Assert.True(TierCoverage.Covers(DaysAgo(10), DaysAgo(9)));
        Assert.False(TierCoverage.Covers(DaysAgo(10), DaysAgo(10.001)));

        /* A null floor covers NOTHING — the #1759 defect in one line. */
        Assert.False(TierCoverage.Covers(null, DaysAgo(1)));
    }

    /// <summary>
    /// The comparison that keeps the fix from becoming its own regression. A null candidate never wins (no
    /// evidence beats no evidence), a null incumbent loses to any real measurement (a tier holding nothing loses
    /// to one holding something), and equal floors do NOT trigger a move — otherwise a store whose tiers are all
    /// the same age would churn down the ladder for no gain.
    /// </summary>
    [Fact]
    public void ReachesFurtherBack_RequiresPositiveEvidenceAndAStrictImprovement()
    {
        Assert.True(TierCoverage.ReachesFurtherBack(DaysAgo(365), DaysAgo(3)));
        Assert.False(TierCoverage.ReachesFurtherBack(DaysAgo(3), DaysAgo(365)));
        Assert.False(TierCoverage.ReachesFurtherBack(DaysAgo(10), DaysAgo(10)));
        Assert.True(TierCoverage.ReachesFurtherBack(DaysAgo(4), null));
        Assert.False(TierCoverage.ReachesFurtherBack(null, DaysAgo(10)));
        Assert.False(TierCoverage.ReachesFurtherBack(null, null));
    }

    /* ─────────────────────────── the coverage probe ─────────────────────────── */

    /// <summary>
    /// The probe must name every view the router can route to, read the SAME <c>min(bucket)</c> the arming gate
    /// reads, and carry the raw floor for each rolled table (without which the router could not tell a held
    /// store from a healthy one and would have no basis to fall back at all).
    /// </summary>
    [Fact]
    public void CoverageProbe_CoversEveryRoutedViewAndEveryRolledRawTable()
    {
        var rawSql = TimescaleSupport.RawFloorProbeSql(TimescaleSupport.RolledRawTables);

        foreach (var view in new[]
        {
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbDailyView,
            TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView,
            TimescaleSupport.QueryStoreStatsHourlyView, TimescaleSupport.QueryStoreStatsDailyView,
        })
        {
            Assert.Contains($"(SELECT {TimescaleSupport.ColdFloorMarker} min(bucket) FROM collect.{view})", TimescaleSupport.RollupColdFloorSql(view), StringComparison.Ordinal);

            /* And every routed view must resolve to a raw table, or its ladder would have no floor to fall to. */
            Assert.NotNull(RollupCoverage.RawTableFor(view));
        }

        foreach (var rawTable in TimescaleSupport.RolledRawTables)
        {
            Assert.Contains($"(SELECT min(collection_time) FROM collect.{rawTable})", rawSql, StringComparison.Ordinal);
        }

        /* The probe's view list IS the availability probe's view list — a rollup added to one and not the other
           would route on evidence the other never gathered. */
        Assert.Equal(
            TimescaleSupport.RollupViews.Select(r => r.View).OrderBy(v => v, StringComparer.Ordinal).ToArray(),
            TimescaleSupport.RollupViews.Select(r => r.View).Where(RollupAvailability.All.Has)
                .OrderBy(v => v, StringComparer.Ordinal).ToArray());

        Assert.Null(RollupCoverage.RawTableFor("some_future_rollup"));
    }

    /// <summary>
    /// WATCHED (mutation): name an absent view in a statement and it raises 42P01, killing the whole cycle, so
    /// coverage would be permanently unknown on exactly the partially-built stores #1664 exists for. A relation
    /// is resolved at PARSE time, so no in-statement <c>to_regclass</c> guard can save it. #5808: the cycle names a
    /// rollup relation only in a one-view statement (<see cref="TimescaleSupport.RollupColdFloorSql"/>) it runs for a
    /// view availability proved present; the shared reads name none. The raw-floor read names no rollup at all, so
    /// a plain-PostgreSQL store still reads its raw floors, and the chunk-catalog read lists only present views (as
    /// literals, never as relations) and is skipped when none is present.
    /// </summary>
    [Fact]
    public void CoverageProbe_NeverNamesAViewTheStoreDoesNotHave()
    {
        var partial = RollupAvailability.All with { QueryGrainDaily = false, QueryStoreGrainHourly = false };
        var catalog = TimescaleSupport.RollupOldestChunkSql(partial);

        Assert.NotNull(catalog);
        Assert.DoesNotContain($"'{TimescaleSupport.QueryStatsDailyView}'", catalog, StringComparison.Ordinal);
        Assert.DoesNotContain($"'{TimescaleSupport.QueryStoreStatsHourlyView}'", catalog, StringComparison.Ordinal);
        Assert.Contains($"'{TimescaleSupport.QueryStatsHourlyView}'", catalog, StringComparison.Ordinal);

        /* Plain PostgreSQL: no catalog read at all, and the raw floors still read without naming a rollup. */
        Assert.Null(TimescaleSupport.RollupOldestChunkSql(RollupAvailability.None));
        var raw = TimescaleSupport.RawFloorProbeSql(TimescaleSupport.RolledRawTables);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            Assert.DoesNotContain($"collect.{view}", raw, StringComparison.Ordinal);
        }

        Assert.Contains("min(collection_time) FROM collect.query_stats)", raw, StringComparison.Ordinal);
    }

    /* ─────────────────────────── the per-ladder lookup ─────────────────────────── */

    /// <summary>
    /// <see cref="RollupCoverage.For"/> must hand each ladder ITS OWN floors and the raw table underneath it —
    /// mixing two tables' floors would let a well-covered query_stats rollup vouch for a starved
    /// procedure_stats one, which is exactly the per-table isolation #1665 established for availability.
    /// </summary>
    [Fact]
    public void For_ResolvesEachLaddersOwnFloorsAndItsOwnRawTable()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = DaysAgo(20),
                [TimescaleSupport.QueryStatsDailyView] = DaysAgo(60),
                [TimescaleSupport.ProcedureStatsHourlyView] = DaysAgo(3),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                ["query_stats"] = DaysAgo(4),
                ["procedure_stats"] = DaysAgo(365),
            });

        var query = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);
        Assert.Equal(DaysAgo(20), query.HourlyFloorUtc);
        Assert.Equal(DaysAgo(60), query.DailyFloorUtc);
        Assert.Equal(DaysAgo(4), query.RawOldestUtc);

        /* procedure_stats: same store, opposite shape — starved rollup over deep raw (the held-purge case). */
        var procedure = coverage.For(TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsDailyView);
        Assert.Equal(DaysAgo(3), procedure.HourlyFloorUtc);
        Assert.Null(procedure.DailyFloorUtc);
        Assert.Equal(DaysAgo(365), procedure.RawOldestUtc);

        /* And they route differently on the same store, same window. */
        Assert.Equal(RetentionTier.Daily, RetentionTierRouter.Resolve(Now, DaysAgo(30), true, true, query));
        Assert.Equal(RetentionTier.Raw, RetentionTierRouter.Resolve(Now, DaysAgo(30), true, true, procedure));

        /* A pair with no daily view answers with a null daily floor rather than guessing. */
        Assert.Null(coverage.For(TimescaleSupport.QueryStatsHourlyView, null).DailyFloorUtc);

        /* Unknown answers null everywhere — the inert shape. */
        Assert.Null(RollupCoverage.Unknown.FloorOf(TimescaleSupport.QueryStatsHourlyView));
        Assert.Null(RollupCoverage.Unknown.RawOldestOf("query_stats"));
    }

    /* ─────── For stitch: legacy+successor floors for frozen pairs (#3653 LC) ─────── */

    /// <summary>
    /// On a FRESH store (just upgraded, legacy starts WITH NO DATA) the legacy floor is null and the successor
    /// holds the data. Without the stitch, every window older than ~4 days falls to raw even though the successor
    /// already has days/weeks of hourly and daily data.
    /// </summary>
    [Fact]
    public void For_FreshStore_SuccessorFloorUsedWhenLegacyIsEmpty()
    {
        // Legacy trio floors absent (fresh store); successor hourlies and dailies have 30 and 90 days.
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(30),
                [TimescaleSupport.QueryStatsIntervalDailyView]  = DaysAgo(90),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                ["query_stats"] = DaysAgo(4),
            });

        var tc = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

        // The stitched hourly floor is the successor's floor, not null.
        Assert.Equal(DaysAgo(30), tc.HourlyFloorUtc);
        Assert.Equal(DaysAgo(90), tc.DailyFloorUtc);

        // A 20-day window routes to Hourly, not Raw.
        Assert.Equal(RetentionTier.Hourly, RetentionTierRouter.Resolve(Now, DaysAgo(20), true, true, tc));
    }

    /// <summary>
    /// 90+ days post-freeze: retention has drained the legacy; the successor is the only active rollup.
    /// Routing must still reach the hourly tier.
    /// </summary>
    [Fact]
    public void For_PostTrimStore_SuccessorFloorUsedWhenLegacyDrained()
    {
        // Legacy is fully drained; successor has 30/90 days of data.
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(30),
                [TimescaleSupport.QueryStatsIntervalDailyView]  = DaysAgo(90),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                ["query_stats"] = DaysAgo(4),
            });

        var tc = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

        Assert.Equal(DaysAgo(30), tc.HourlyFloorUtc);
        Assert.Equal(DaysAgo(90), tc.DailyFloorUtc);
        Assert.Equal(RetentionTier.Hourly, RetentionTierRouter.Resolve(Now, DaysAgo(20), true, true, tc));
    }

    /// <summary>
    /// #11787: a store frozen since #10226 fills only the io rollups, so its legacy and interval floors are both absent while the io hourly and the io
    /// daily hold weeks. Raw keeps four days. The io floors are the tier floors, so a 20-day window routes Hourly and a 120-day window Daily, not Raw.
    /// </summary>
    private static RollupCoverage FrozenStoreCoverage() => new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(30),
            [TimescaleSupport.QueryStatsIoDailyView]  = DaysAgo(90),
        },
        new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            ["query_stats"] = DaysAgo(4),
        },
        RollupAvailability.All);

    [Fact]
    public void For_FrozenStore_IoFloorsUsedWhenLegacyAndIntervalAreEmpty()
    {
        var tc = FrozenStoreCoverage().For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

        Assert.Equal(DaysAgo(30), tc.HourlyFloorUtc);
        Assert.Equal(DaysAgo(90), tc.DailyFloorUtc);
        Assert.Equal(RetentionTier.Hourly, RetentionTierRouter.Resolve(Now, DaysAgo(20), true, true, tc));
        Assert.Equal(RetentionTier.Daily, RetentionTierRouter.Resolve(Now, DaysAgo(120), true, true, tc));
    }

    /// <summary>
    /// #11787: the tier the router answers for that store reads the io rollup of the tier, never an empty legacy or interval relation.
    /// </summary>
    [Fact]
    public void DailySummaryRangeRead_FrozenStore_NamesTheIoRollupOfTheTier()
    {
        var coverage = FrozenStoreCoverage();

        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, DailySummarySql.RangeReadFor(RetentionTier.Hourly, coverage, DaysAgo(20)).Relation);
        Assert.Equal(TimescaleSupport.QueryStatsIoDailyView, DailySummarySql.RangeReadFor(RetentionTier.Daily, coverage, DaysAgo(120)).Relation);
    }

    /// <summary>
    /// Pre-freeze store (legacy still has data, successor not yet present): the legacy floor is used unchanged.
    /// The stitch must not disturb stores that never ran the freeze migration.
    /// </summary>
    [Fact]
    public void For_PreFreezeStore_LegacyFloorUsedWhenSuccessorAbsent()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = DaysAgo(20),
                [TimescaleSupport.QueryStatsDailyView]  = DaysAgo(60),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                ["query_stats"] = DaysAgo(4),
            });

        var tc = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

        Assert.Equal(DaysAgo(20), tc.HourlyFloorUtc);
        Assert.Equal(DaysAgo(60), tc.DailyFloorUtc);
    }

    /// <summary>
    /// Post-freeze store with BOTH legacy and successor data (stitch boundary period): the deeper (earlier)
    /// floor of the two wins for each tier.
    /// </summary>
    [Fact]
    public void For_StitchBoundary_DeeperFloorWins()
    {
        // Legacy has 40 days, successor has 10 days (just started filling after freeze).
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView]         = DaysAgo(40),
                [TimescaleSupport.QueryStatsDailyView]          = DaysAgo(80),
                [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(10),
                [TimescaleSupport.QueryStatsIntervalDailyView]  = DaysAgo(10),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                ["query_stats"] = DaysAgo(4),
            });

        var tc = coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView);

        // Legacy is deeper — its floor wins.
        Assert.Equal(DaysAgo(40), tc.HourlyFloorUtc);
        Assert.Equal(DaysAgo(80), tc.DailyFloorUtc);

        // A 30-day window (inside the legacy's 40-day reach) routes to Hourly.
        Assert.Equal(RetentionTier.Hourly, RetentionTierRouter.Resolve(Now, DaysAgo(30), true, true, tc));
    }

    /* ─────────────────────────── the drift guard ─────────────────────────── */

    /// <summary>
    /// Every PRODUCTION caller of the tier router must pass coverage. The compiler cannot enforce this: the
    /// four-argument availability overload is legitimate (the coverage form is built on it, and the tests above
    /// compare the two), so a new reader added without coverage compiles perfectly and silently serves the
    /// #1759 defect.
    ///
    /// <para>This is not hypothetical. Routing readers arrive one at a time and each is a separate file:
    /// #1661 added the composer, #1664 the viewer's built-in tabs, #1665 the composer's per-table flags, and
    /// the MCP <c>get_daily_health</c> reader answers the SAME question as the viewer's calendar off the SAME
    /// SQL — so a reader left un-gated would not just be stale, it would disagree with its own twin about how
    /// many queries ran on a given day, on exactly the stores this issue is about.</para>
    ///
    /// <para>Matched by CONTAINMENT, not by argument position or formatting, so reformatting or renaming a
    /// local cannot break it. The predicate is deliberately TWO-SIDED — a positive match on a real coverage
    /// lookup (<c>.For(</c>) AND an explicit rejection of <c>TierCoverage.Unknown</c>.</para>
    ///
    /// <para><b>Why two-sided, learned the hard way.</b> The first cut of this guard only checked that the
    /// argument list contained the substring <c>"overage"</c> — which is a substring of the TYPE NAME
    /// <c>TierCoverage</c>, so a reader passing <c>TierCoverage.Unknown</c> SATISFIED it. That form is the
    /// canonical un-gated value, it COMPILES, and it reads as deliberate, which makes it the single most
    /// probable way #1759 comes back: not by someone dropping an argument (a compile-shaped review catches
    /// that, and it was the only form the guard had been verified against), but by someone reaching for the
    /// inert value because it was the easy way to satisfy a signature. The guard standing between this defect
    /// and its own return has to see the likely path back, not just the obvious one. Both forms are now
    /// pinned as mutations.</para>
    ///
    /// <para><c>TierCoverage.Unknown</c> is legitimate in the TESTS — they use it to prove the coverage
    /// overload matches the age-only ladder exactly — which is why the scan excludes the test project. In a
    /// production reader it means "route this window on no evidence", and if that is ever genuinely wanted it
    /// should have to break this guard and be argued for, not slip through.</para>
    /// </summary>
    [Fact]
    public void EveryProductionRoutingCaller_PassesCoverage()
    {
        var root = FindRepoRoot();

        /* FAIL rather than skip when the tree cannot be found — a guard that silently skips is a guard that
           silently stopped guarding, which is this whole file's failure mode. */
        Assert.True(root is not null,
            "Could not locate the repository root (walked up from the test binary looking for " +
            "PerformanceMonitor.sln). This test scans the source tree, so it cannot run without it — fix the " +
            "walk-up rather than skipping.");

        /* The call plus its argument list, up to the closing paren of the call itself. */
        var callPattern = new Regex(@"RetentionTierRouter\.Resolve\(([^;]*?)\)\s*;", RegexOptions.Singleline);

        var offenders = new List<string>();
        var scanned = 0;
        foreach (var file in Directory.EnumerateFiles(Path.Combine(root!, "Darling"), "*.cs", SearchOption.AllDirectories))
        {
            if (IsExcludedFromScan(Path.GetRelativePath(root!, file)))
            {
                continue;
            }

            /* COMMENTS STRIPPED FIRST. A <see cref="RetentionTierRouter.Resolve(…, TierCoverage)"/> in a doc
               comment is not a call site, and the pattern spans newlines looking for the closing ");" — so a
               cref matched forward into whatever real code followed it. The old one-sided predicate hid that:
               the cref text contains the type name, so "mentions coverage" was satisfied and the phantom
               match passed silently while also inflating the rot-detector's count. */
            var text = StripComments(File.ReadAllText(file));
            foreach (Match match in callPattern.Matches(text))
            {
                scanned++;
                var arguments = match.Groups[1].Value;

                /* TWO-SIDED. A positive match on a real coverage lookup, AND a rejection of the inert value.
                   Either half alone is holed: "mentions coverage" is satisfied by the TYPE NAME in
                   TierCoverage.Unknown, and "does not say Unknown" is satisfied by passing nothing at all. */
                var lookedUpCoverage = arguments.Contains(".For(", StringComparison.Ordinal);
                var routedOnNoEvidence = arguments.Contains("TierCoverage.Unknown", StringComparison.Ordinal);

                if (!lookedUpCoverage || routedOnNoEvidence)
                {
                    var line = text.AsSpan(0, match.Index).Count('\n') + 1;
                    offenders.Add(
                        $"{Path.GetRelativePath(root!, file)}:{line}" +
                        (routedOnNoEvidence ? "  (passes TierCoverage.Unknown — routes on NO evidence)" : "  (passes no coverage lookup)"));
                }
            }
        }

        /* Rot detector, not a census: if the scan stops matching, the guard passes vacuously and nobody
           notices. Five production call sites today (the composer, the MCP daily-health reader, the viewer's
           calendar, and two FinOps readers). #4227 merged the three FinOps reads into two. A legitimate
           REMOVAL should lower this deliberately rather than be absorbed silently. */
        Assert.True(scanned >= 5, $"expected to find the production routing callers, but matched {scanned} call(s) — the scan has rotted.");

        Assert.True(offenders.Count == 0,
            "These readers reach the tier router without real coverage, so on a store whose rollups were " +
            "created over pre-existing history they will serve EMPTY results for windows raw still holds " +
            "(#1759). Pass the matching coverage.For(hourlyView, dailyView).\n\n" +
            "TierCoverage.Unknown does NOT count. It means \"route on no evidence\" and is the inert value the " +
            "tests use to prove the coverage overload matches the age-only ladder — reaching for it in a " +
            "production reader satisfies the signature and reinstates the defect. If a reader genuinely has no " +
            "coverage available, that is a design question, not a value to paste.\n\n" +
            "And if this reader has a twin answering the same question elsewhere, gate BOTH or the two will " +
            "disagree:\n\n" +
            string.Join("\n", offenders));
    }

    /// <summary>
    /// #3653 A6, decision 5: no reader outside <c>TimescaleSupport.cs</c> itself (the builder) may call
    /// <c>HourlyRelationFor(</c> any more — every hourly-tier reader routes through
    /// <see cref="RollupCoverage.StitchedRelationSql"/> instead, so a frozen legacy hourly still answers a
    /// window past its successor's floor without a visible gap.
    ///
    /// <para>Marked <c>[Fact(Explicit = true)]</c> until LA-3b's readers (<c>DarlingTrendReader.cs</c>'s
    /// route and query-history read, <c>DailySummary.cs</c>/<c>DailySummarySql.cs</c>,
    /// <c>DarlingHealthReader.cs</c>) are also routed — LA-3a alone leaves <c>HourlyRelationFor(</c> call
    /// sites in those files, and a guard that starts red teaches nobody anything. LA-3b flips it to a plain
    /// <c>[Fact]</c> once all ten readers are routed.</para>
    ///
    /// <para>Matched by literal substring on the method name plus an open paren, over comment-stripped
    /// text (<see cref="StripComments"/>) so a doc-comment <c>&lt;see cref="RollupCoverage.HourlyRelationFor"/&gt;</c>
    /// is not a false offender. <see cref="IsExcludedFromScan"/> keeps the test project and build output out
    /// of the walk, same as <see cref="EveryProductionRoutingCaller_PassesCoverage"/> above — the one file
    /// allowed to still call it is <c>TimescaleSupport.cs</c>, the builder <see cref="RollupCoverage.HourlyRelationFor"/>
    /// and <see cref="RollupCoverage.StitchedRelationSql"/> both live in, and which keeps
    /// <c>HourlyRelationFor</c> around for the pins (lane-3653-A6-LA-2.md).</para>
    /// </summary>
    [Fact]
    public void NoReaderOutsideTheBuilder_CallsHourlyRelationForDirectly()
    {
        var root = FindRepoRoot();

        Assert.True(root is not null,
            "Could not locate the repository root (walked up from the test binary looking for " +
            "PerformanceMonitor.sln). This test scans the source tree, so it cannot run without it — fix the " +
            "walk-up rather than skipping.");

        var offenders = new List<string>();
        var scanned = 0;
        foreach (var file in Directory.EnumerateFiles(Path.Combine(root!, "Darling"), "*.cs", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(root!, file);
            if (IsExcludedFromScan(relative))
            {
                continue;
            }

            /* TimescaleSupport.cs and the seven partials the #12489 split created are the builder: HourlyRelationFor is DEFINED there, and its own method
               body/XML doc necessarily says the name. Kept out of the scan entirely rather than pattern-
               matched around, because a definition site saying its own name is not a call site. */
            if (IsTimescaleBuilderFile(relative))
            {
                continue;
            }

            var text = StripComments(File.ReadAllText(file));
            var index = 0;
            while ((index = text.IndexOf("HourlyRelationFor(", index, StringComparison.Ordinal)) >= 0)
            {
                scanned++;
                var line = text.AsSpan(0, index).Count('\n') + 1;
                offenders.Add($"{relative}:{line}");
                index += "HourlyRelationFor(".Length;
            }
        }

        Assert.True(offenders.Count == 0,
            "These call sites still name the hourly relation by NAME (RollupCoverage.HourlyRelationFor) " +
            "instead of routing through RollupCoverage.StitchedRelationSql (#3653 A6, decision 5). A reader " +
            "that splices a bare name into its SQL rather than the stitch's FROM-clause item will read only " +
            "the frozen legacy once its successor exists — silently missing every bucket at or after the " +
            "successor's floor. Route through StitchedRelationSql instead; HourlyRelationFor stays reserved " +
            "for the pins and for probes/logs that need the plain relation NAME (decision 1).\n\n" +
            string.Join("\n", offenders));
    }

    /// <summary>
    /// #3653 A6, lane LA-8: no reader outside <c>TimescaleSupport.cs</c> (the builder) may splice a DAILY
    /// rollup's name directly into a FROM clause by string interpolation — <c>$"collect.{...DailyView} AS f"</c>
    /// or similar — instead of going through <see cref="RollupCoverage.StitchedRelationSql"/>. A bare splice
    /// like that can never grow a stitch: it will read only the legacy daily forever, even once a successor
    /// daily exists and is backfilled, which is exactly the shape the three FinOps splices and
    /// <c>ComposeSourceRouter</c>'s daily arm were in before this lane routed them.
    ///
    /// <para>Matched over comment-stripped text against three regex shapes, so a splice cannot dodge the scan
    /// merely by moving the constant reference inside a ternary or a string concatenation:
    /// <list type="bullet">
    /// <item>an interpolation hole naming a legacy daily constant ANYWHERE in its expression — so
    /// <c>collect.{(tier == RetentionTier.Hourly ? ... : TimescaleSupport.QueryStatsDbDailyView)} AS f</c> is
    /// caught, not just the bare <c>collect.{TimescaleSupport.X} AS f</c> shape;</item>
    /// <item>a <c>"collect." + TimescaleSupport.&lt;X&gt;DailyView</c> (or unqualified) concatenation; and</item>
    /// <item>the legacy view NAME itself written straight after <c>collect.</c>, for a caller that already
    /// resolved the constant into a local.</item>
    /// </list></para>
    ///
    /// <para><see cref="IsExcludedFromScan"/> keeps the test project and build output out of the walk, same
    /// carve-out as <see cref="NoReaderOutsideTheBuilder_CallsHourlyRelationForDirectly"/> above;
    /// <c>TimescaleSupport.cs</c> is excluded the same way — it is the builder, and
    /// <c>s_stitchColumnsByLegacy</c>'s doc comments and the registry itself necessarily say these names beside
    /// <c>collect.</c> text.</para>
    /// </summary>
    [Fact]
    public void NoReaderOutsideTheBuilder_SplicesADailyViewNameBySubstitution()
    {
        var root = FindRepoRoot();

        Assert.True(root is not null,
            "Could not locate the repository root (walked up from the test binary looking for " +
            "PerformanceMonitor.sln). This test scans the source tree, so it cannot run without it — fix the " +
            "walk-up rather than skipping.");

        const string constants = @"(?:QueryStatsDailyView|ProcedureStatsDailyView|QueryStatsDbDailyView)";
        var viewNames = "(?:" + string.Join("|", TimescaleSupport.SupersededDailyRollups.Select(p => Regex.Escape(p.LegacyDaily))) + ")";
        var patterns = new[]
        {
            new Regex(@"collect\.\{[^{}]*\b" + constants + @"\b[^{}]*\}", RegexOptions.CultureInvariant),
            new Regex(@"collect\.""\s*\+\s*(?:TimescaleSupport\.)?" + constants + @"\b", RegexOptions.CultureInvariant),
            new Regex(@"collect\." + viewNames + @"\b", RegexOptions.CultureInvariant),
        };

        var offenders = new List<string>();
        foreach (var file in Directory.EnumerateFiles(Path.Combine(root!, "Darling"), "*.cs", SearchOption.AllDirectories))
        {
            var relative = Path.GetRelativePath(root!, file);
            if (IsExcludedFromScan(relative) || IsTimescaleBuilderFile(relative))
            {
                continue;
            }

            var text = StripComments(File.ReadAllText(file));
            foreach (var pattern in patterns)
            {
                foreach (Match match in pattern.Matches(text))
                {
                    var line = text.AsSpan(0, match.Index).Count('\n') + 1;
                    offenders.Add($"{relative}:{line} ({match.Value})");
                }
            }
        }

        Assert.True(offenders.Count == 0,
            "These call sites splice a legacy DAILY rollup's name directly into a FROM clause by string " +
            "interpolation instead of routing through RollupCoverage.StitchedRelationSql (#3653 A6, lane " +
            "LA-8). A reader built this way can never read an interval-honest successor daily once one exists " +
            "and is backfilled — it is stuck on the frozen legacy forever, invisibly. Route through " +
            "StitchedRelationSql(legacyDaily, alias, windowStartUtc, RollupCoverage.StitchTier.Daily) instead; " +
            "the daily view constants stay reserved for probes, logs, and the registry itself.\n\n" +
            string.Join("\n", offenders));
    }

    /// <summary>
    /// True when a path is generated build output, or the test project's own source. Compared as whole
    /// path SEGMENTS against BOTH separator characters, so the scanned set is the same wherever this runs
    /// and a directory merely named <c>Objects</c> stays in it.
    ///
    /// <para><b>Both separators.</b> A substring test for <c>\bin\</c> matches nothing where the separator
    /// is <c>/</c>, so off Windows this scan would take in the generated <c>.AssemblyInfo.cs</c> under
    /// <c>obj/</c> AND the test project — and then report the test project's deliberate un-gated calls as
    /// production offenders, which is a guard whose verdict depends on who ran it.</para>
    ///
    /// <para><b>The test project is excluded</b> because it calls the un-gated overload on purpose, to
    /// prove the coverage-aware ladder and the age-only one agree. The same call in production code routes
    /// a window on no evidence, which is what this file forbids.</para>
    /// </summary>
    private static bool IsExcludedFromScan(string relativePath) =>
        relativePath.Split('/', '\\')
            .Any(s => string.Equals(s, "bin", StringComparison.OrdinalIgnoreCase)
                      || string.Equals(s, "obj", StringComparison.OrdinalIgnoreCase)
                      || string.Equals(s, "Darling.Tests", StringComparison.OrdinalIgnoreCase));

    /// <summary>
    /// The builder: <c>TimescaleSupport.cs</c> and the seven partials the #12489 split created. Only these are kept out of
    /// the two scans, so the older <c>TimescaleSupport.*.cs</c> partials are scanned as before the split.
    /// </summary>
    private static readonly HashSet<string> s_timescaleBuilderFiles = new(StringComparer.OrdinalIgnoreCase)
    {
        "TimescaleSupport.cs",
        "TimescaleSupport.Compression.cs",
        "TimescaleSupport.BaselineAggregates.cs",
        "TimescaleSupport.AggregateDefinitions.cs",
        "TimescaleSupport.RefreshSchedule.cs",
        "TimescaleSupport.Retention.cs",
        "TimescaleSupport.RollupFloors.cs",
        "TimescaleSupport.PolicyJobs.cs",
    };

    private static bool IsTimescaleBuilderFile(string relativePath) =>
        s_timescaleBuilderFiles.Contains(Path.GetFileName(relativePath));

    /// <summary>
    /// <see cref="IsExcludedFromScan"/> reaches the same verdict for a path written with either separator.
    /// The cases are written out rather than composed with <see cref="Path.Combine"/>, which emits only the
    /// HOST's separator and so would leave one flavour unasserted wherever this ran.
    /// </summary>
    [Theory]
    [InlineData(true, "Darling/Darling.Tests/RollupCoverageRoutingTests.cs")]
    [InlineData(true, @"Darling\Darling.Tests\RollupCoverageRoutingTests.cs")]
    [InlineData(true, "Darling/PerformanceMonitor.Darling.Storage/obj/Debug/net10.0/Generated.cs")]
    [InlineData(true, @"Darling\PerformanceMonitor.Darling.Storage\obj\Debug\net10.0\Generated.cs")]
    [InlineData(true, "Darling/PerformanceMonitor.Darling.Storage/bin/Debug/net10.0/Generated.cs")]
    [InlineData(true, @"Darling\PerformanceMonitor.Darling.Storage\bin\Debug\net10.0\Generated.cs")]
    [InlineData(false, "Darling/PerformanceMonitor.Darling.Storage/RetentionTierRouter.cs")]
    [InlineData(false, @"Darling\PerformanceMonitor.Darling.Storage\RetentionTierRouter.cs")]
    /* Segments, not substrings: source that merely CONTAINS an excluded name stays in the scan. */
    [InlineData(false, "Darling/PerformanceMonitor.Darling.Storage/Objects/ObjectStore.cs")]
    [InlineData(false, @"Darling\PerformanceMonitor.Darling.Storage\Objects\ObjectStore.cs")]
    public void TheScanExclusionReadsBothSeparatorsTheSameWay(bool excluded, string relativePath)
    {
        Assert.True(
            IsExcludedFromScan(relativePath) == excluded,
            $"'{relativePath}' should{(excluded ? " " : " NOT ")}be excluded from the production scan. " +
            "A separator-specific exclusion gives this guard a different set of files on Windows than on " +
            "macOS or Linux: off Windows it would read the test project, whose un-gated calls are " +
            "deliberate, and report them as production defects.");
    }

    /// <summary>
    /// Blanks out block and line comments so the scan sees only CODE, preserving line count (comment bodies
    /// become blank lines / spaces) so reported line numbers still point where a reader can open them.
    ///
    /// <para>Crude by design: a <c>//</c> inside a string literal is blanked too. That is harmless here —
    /// mangling a literal cannot manufacture a <c>RetentionTierRouter.Resolve(…);</c> call that was not
    /// already there — and the alternative is a C# lexer in a drift guard.</para>
    /// </summary>
    private static string StripComments(string source)
    {
        var withoutBlocks = Regex.Replace(
            source,
            @"/\*.*?\*/",
            m => Regex.Replace(m.Value, @"[^\r\n]", " "),
            RegexOptions.Singleline);

        return Regex.Replace(withoutBlocks, @"//[^\r\n]*", m => new string(' ', m.Value.Length));
    }

    /// <summary>Walks up from the test output directory to the repo root — the directory holding
    /// <c>PerformanceMonitor.sln</c>.</summary>
    private static string? FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        for (var i = 0; i < 10 && directory is not null; i++)
        {
            if (File.Exists(Path.Combine(directory.FullName, "PerformanceMonitor.sln")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        return null;
    }

    /// <summary>
    /// #5329: the routing the Top Queries reader derives from what the store measured, with the io rollup ABSENT (not on
    /// the store, even with a stale floor cached for its name), EMPTY (present, no floor), PARTIAL (a floor after the
    /// window's start) and COVERING (a floor at or before it). The window starts ten days back and raw keeps four.
    /// </summary>
    [Theory]
    [InlineData("absent", TopRanking.Reads, HourlyRoute.Raw)]
    [InlineData("absent", TopRanking.Cpu, HourlyRoute.Stitched)]
    [InlineData("empty", TopRanking.Reads, HourlyRoute.Raw)]
    [InlineData("empty", TopRanking.Duration, HourlyRoute.Stitched)]
    [InlineData("partial", TopRanking.Reads, HourlyRoute.Io)]      // io (6 days) reaches further back than raw (4 days)
    [InlineData("partial", TopRanking.Executions, HourlyRoute.Stitched)]
    [InlineData("covering", TopRanking.Reads, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Cpu, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Duration, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Executions, HourlyRoute.Io)]
    public void TheQueriesReader_RoutesOnTheIoRollupsAvailabilityAndFloor(string io, TopRanking ranking, HourlyRoute expected)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = DaysAgo(30),
        };
        switch (io)
        {
            case "absent":
                floors[TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(30);   /* a stale floor under a name the store does not have */
                break;
            case "partial":
                floors[TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(6);
                break;
            case "covering":
                floors[TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(30);
                break;
        }

        var availability = io == "absent" ? RollupAvailability.WithoutIoHourlies : RollupAvailability.All;
        var coverage = new RollupCoverage(
            floors,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = DaysAgo(4) },
            availability);

        Assert.Equal(expected, DarlingDataReader.ChooseQueriesHourlyRoute(availability, coverage, ranking, DaysAgo(10)));
    }

    /// <summary>
    /// #5329 lane B2: the same table for the Top Procedures reader, over <c>procedure_stats_io_hourly</c> and
    /// <c>procedure_stats</c>'s oldest row. Each case also plants the QUERIES io floor the other way round, so a procedures
    /// route that read the queries relation's floor would answer differently and fail.
    /// </summary>
    [Theory]
    [InlineData("absent", TopRanking.Reads, HourlyRoute.Raw)]
    [InlineData("absent", TopRanking.Cpu, HourlyRoute.Stitched)]
    [InlineData("empty", TopRanking.Reads, HourlyRoute.Raw)]
    [InlineData("empty", TopRanking.Duration, HourlyRoute.Stitched)]
    [InlineData("partial", TopRanking.Reads, HourlyRoute.Io)]      // io (6 days) reaches further back than raw (4 days)
    [InlineData("partial", TopRanking.Executions, HourlyRoute.Stitched)]
    [InlineData("partialShallow", TopRanking.Reads, HourlyRoute.Raw)]   // raw (4 days) reaches further back than io (2 days)
    [InlineData("covering", TopRanking.Reads, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Cpu, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Duration, HourlyRoute.Io)]
    [InlineData("covering", TopRanking.Executions, HourlyRoute.Io)]
    public void TheProceduresReader_RoutesOnTheIoRollupsAvailabilityAndFloor(string io, TopRanking ranking, HourlyRoute expected)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.ProcedureStatsHourlyView] = DaysAgo(30),
            /* the queries io rollup says the opposite of every case below: covering, where procedures is not */
            [TimescaleSupport.QueryStatsIoHourlyView] = DaysAgo(30),
        };
        switch (io)
        {
            case "absent":
                floors[TimescaleSupport.ProcedureStatsIoHourlyView] = DaysAgo(30);   /* a stale floor under a name the store does not have */
                break;
            case "partial":
                floors[TimescaleSupport.ProcedureStatsIoHourlyView] = DaysAgo(6);
                break;
            case "partialShallow":
                floors[TimescaleSupport.ProcedureStatsIoHourlyView] = DaysAgo(2);
                break;
            case "covering":
                floors[TimescaleSupport.ProcedureStatsIoHourlyView] = DaysAgo(30);
                break;
        }

        var availability = io == "absent" ? RollupAvailability.WithoutIoHourlies : RollupAvailability.All;
        var coverage = new RollupCoverage(
            floors,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["procedure_stats"] = DaysAgo(4), ["query_stats"] = DaysAgo(4) },
            availability);

        Assert.Equal(expected, DarlingDataReader.ChooseProceduresHourlyRoute(availability, coverage, ranking, DaysAgo(10)));
    }
}
