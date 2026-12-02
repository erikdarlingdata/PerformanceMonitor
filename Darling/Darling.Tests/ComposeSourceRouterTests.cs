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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Pins <see cref="ComposeSourceRouter"/>: source selection by the window's oldest-point AGE (not display grain,
/// not window span), the CAGG dimension-coverage gate (post-reshape), and the margin-below-retention invariant.
/// Pure decision logic — no DB — so it runs ungated.
/// </summary>
public sealed class ComposeSourceRouterTests
{
    private static readonly DateTime Now = new(2026, 7, 23, 12, 0, 0, DateTimeKind.Unspecified);

    private static ComposeMeasure Measure(string key) =>
        MeasureCatalog.Measures.First(m => string.Equals(m.Key, key, StringComparison.Ordinal));

    private static PanelPlan Plan(
        string measureKey,
        PanelMode mode = PanelMode.TimeSeries,
        IReadOnlyList<ComposeDimension>? groupBy = null) =>
        new()
        {
            Measure = Measure(measureKey),
            Unit = "ms",
            Mode = mode,
            Filters = Array.Empty<ComposeFilter>(),
            GroupBy = groupBy ?? Array.Empty<ComposeDimension>(),
            Viz = "line",
        };

    [Fact]
    public void RecentWindow_RoutesRaw()
    {
        /* oldest point 2 days old — inside the 3-day raw route max → raw. */
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-2), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Raw, route.Tier);
        Assert.False(route.IsCagg);
        Assert.Null(route.CaggRelation);
    }

    [Fact]
    public void MidWindow_RoutesHourlyCagg()
    {
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-10), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
        Assert.Equal("query_stats_hourly", route.CaggRelation);
    }

    [Fact]
    public void OldWindow_RoutesDailyCagg()
    {
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal("query_stats_daily", route.CaggRelation);
    }

    [Fact]
    public void HistoricalWindow_RoutesByAge_NotWindowSpan()
    {
        /* A 5-day-SPAN window that is 120→115 days OLD must route by age (120d → daily), NOT by span (5d → hourly):
           the hourly chunks for that range were already dropped, so span-based routing would return empty.
           (30 days was past the hourly horizon when this was written; since #1937 old means past 90.) */
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
    }

    [Fact]
    public void RankedMode_RoutesByAge_WithNoDisplayGrain()
    {
        /* Ranked panels resolve no display grain at all — the v1-killer case. Age-based routing still works:
           a 120-day "top N" reaches the daily CAGG instead of truncating at raw's 4 days. */
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us", PanelMode.Ranked), Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
    }

    [Fact]
    public void NoCaggTable_AlwaysRaw()
    {
        /* wait_stats has no CAGG → raw even for a 40-day window (routing is a no-op for the ~30 non-CAGG tables). */
        var route = ComposeSourceRouter.Resolve(Plan("wait_time_ms"), Now, Now.AddDays(-40), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Raw, route.Tier);
    }

    [Fact]
    public void ObjectNameDimension_NowRoutes_ViaModuleMap()
    {
        /* query_stats object_name is a #1568 module join, but now coverable on the CAGG via module_map (the CAGG
           carries sql_handle) → it routes; the compiler joins module_map for the attribution. */
        var objectName = MeasureCatalog.Dimension("query_stats", "object_name")!;
        var plan = Plan("query_worker_us", groupBy: new[] { objectName });
        Assert.True(plan.UsesModuleJoin);
        var route = ComposeSourceRouter.Resolve(plan, Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal("query_stats_daily", route.CaggRelation);
    }

    [Fact]
    public void CoveredDimension_QueryHash_Routes()
    {
        var queryHash = MeasureCatalog.Dimension("query_stats", "query_hash")!;
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us", groupBy: new[] { queryHash }), Now, Now.AddDays(-10), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
    }

    [Fact]
    public void ServerDimension_IsUniversallyCovered()
    {
        var server = MeasureCatalog.ServerDimension("query_stats");
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us", groupBy: new[] { server }), Now, Now.AddDays(-10), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
    }

    [Fact]
    public void ProcedureStats_SchemaName_NowRoutes()
    {
        /* schema_name was added to the procedure_stats CAGG in the reshape (#1624) → it now routes. */
        var schemaName = MeasureCatalog.Dimension("procedure_stats", "schema_name")!;
        var route = ComposeSourceRouter.Resolve(Plan("proc_worker_us", groupBy: new[] { schemaName }), Now, Now.AddDays(-10), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
        Assert.Equal("procedure_stats_hourly", route.CaggRelation);
    }

    [Fact]
    public void QueryStore_RoutesByComposerDims()
    {
        /* query_store_stats routes by module_name/query_hash (the reshaped composer dims), and since #1849
           the primary pair is the CORRECTED one — same dims, same column names, deduped values. */
        var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-10), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
        Assert.Equal("query_store_stats_corrected_hourly", route.CaggRelation);
    }

    [Fact]
    public void QueryStore_OldWindow_RoutesToDailyCagg()
    {
        /* A 120-day window routes to the daily tier, not the 90d-capped (#1937) hourly — and to the CORRECTED daily
           since #1849. With no coverage evidence the corrected pair wins: the legacy fallback is comparative
           and fires only where legacy is MEASURED to reach further back. */
        var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal("query_store_stats_corrected_daily", route.CaggRelation);
    }

    [Fact]
    public void RouteThresholds_StayBelowRetentionHorizons()
    {
        /* The safety invariant: a route max must be strictly inside its retention horizon, so a drop lagging the
           boundary can never leave the chosen tier missing its oldest chunk. Raw kept 4d, hourly history CAGGs
           kept 90d since #1937 — the horizon is read from the constant below rather than from this sentence. */
        Assert.True(ComposeSourceRouter.RawRouteMaxAge < TimeSpan.FromDays(4));
        Assert.True(ComposeSourceRouter.HourlyRouteMaxAge < TimescaleSupport.HourlyRetentionSpan);
    }

    /* ── #1665: availability gates the age decision — route to what the store HAS ── */

    /// <summary>
    /// The 42P01 shape: a plain-PostgreSQL store has no rollups at all, so every window — hourly-age or
    /// daily-age — must stay on raw, which plain PG never drops and which therefore holds the complete answer.
    /// Before #1665 the router chose <c>query_stats_hourly</c>/<c>_daily</c> by age alone and the compiled
    /// panel failed at run time against the missing relation.
    /// </summary>
    [Theory]
    [InlineData(10)]
    [InlineData(40)]
    public void OldWindow_NoRollupsInStore_RoutesRaw(int ageDays)
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("query_worker_us"), Now, Now.AddDays(-ageDays), RollupAvailability.None, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Raw, route.Tier);
    }

    /// <summary>
    /// The flags are per TABLE: a failure-isolated ensure sweep can build one table's pair and not
    /// another's, and only the panels reading the missing pair may degrade. query_stats' hourly view gone →
    /// its panel falls to raw; a procedure_stats panel on the same store still routes to ITS hourly view.
    /// </summary>
    [Fact]
    public void HourlyMissing_DegradesOnlyTheTableThatLostIt()
    {
        var partial = RollupAvailability.All with { QueryGrainHourly = false };

        var queryRoute = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-10), partial, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Raw, queryRoute.Tier);

        var procedureRoute = ComposeSourceRouter.Resolve(Plan("proc_elapsed_us"), Now, Now.AddDays(-10), partial, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, procedureRoute.Tier);
        Assert.Equal("procedure_stats_hourly", procedureRoute.CaggRelation);

        /* query_store_stats now has TWO rollup families (#1849), so losing ONE hourly view no longer strands
           the table on raw — the corrected pair still answers. Clearing only the legacy hourly must therefore
           still route, and route to the CORRECTED view. */
        var qsLegacyGone = RollupAvailability.All with { QueryStoreGrainHourly = false };
        var qsLegacyGoneRoute = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-10), qsLegacyGone, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, qsLegacyGoneRoute.Tier);
        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, qsLegacyGoneRoute.CaggRelation);

        /* Both families' hourly views gone IS the degrade-to-raw case. */
        var qsPartial = RollupAvailability.All with { QueryStoreGrainHourly = false, QueryStoreCorrectedHourly = false };
        var qsRoute = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-10), qsPartial, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Raw, qsRoute.Tier);
    }

    /* ─────────────── the corrected / legacy Query Store boundary (#1849) ─────────────── */

    /// <summary>
    /// A store whose service predates the corrected rollups has none of them, and every Query Store window
    /// must keep routing to the ORIGINAL pair rather than compiling SQL against relations that do not exist.
    /// This is the #1664/#1665 per-tier degrade doing the job that lets #1849 ship without a schema migration
    /// or a viewer version gate: existence IS the probe.
    /// </summary>
    [Fact]
    public void QueryStore_CorrectedRollupsAbsent_RoutesToTheLegacyPair()
    {
        var old = RollupAvailability.WithoutCorrectedQueryStore;

        var hourly = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-10), old, RollupCoverage.Unknown);
        Assert.Equal(TimescaleSupport.QueryStoreStatsHourlyView, hourly.CaggRelation);

        var daily = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-120), old, RollupCoverage.Unknown);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDailyView, daily.CaggRelation);
    }

    /// <summary>
    /// WATCHED (mutation): drop the legacy fallback and this goes red. The corrected rollups start EMPTY and
    /// deepen from deploy, while the original pair already holds up to 21 days of hourly and unbounded daily
    /// history. A window inside the corrected coverage must read the corrected (deduped) numbers; a window
    /// OLDER than the corrected rollups have materialized must fall back to the legacy pair, which is the only
    /// relation holding that history at all — inflated, and documented as such, but present.
    ///
    /// <para>The fallback is COMPARATIVE, never absolute: legacy wins only where it measurably reaches
    /// further back. A store where the corrected pair covers everything asked for must never silently prefer
    /// the inflated numbers, which the first assertion pins.</para>
    /// </summary>
    [Fact]
    public void QueryStore_BeyondCorrectedCoverage_FallsBackToTheLegacyPair()
    {
        /* Corrected materialized back 5 days; legacy back 120. */
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = Now.AddDays(-5),
                [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = Now.AddDays(-5),
                [TimescaleSupport.QueryStoreStatsHourlyView] = Now.AddDays(-120),
                [TimescaleSupport.QueryStoreStatsDailyView] = Now.AddDays(-120),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_store_stats"] = Now.AddDays(-4) });

        /* Inside the corrected coverage → corrected, deduped. */
        var inside = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-4), RollupAvailability.All, coverage);
        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, inside.CaggRelation);

        /* Past it → the legacy pair, which is the only tier holding that history. */
        var beyond = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-100), RollupAvailability.All, coverage);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDailyView, beyond.CaggRelation);
    }

    /// <summary>
    /// The mirror case, and the one that keeps the fallback from becoming a regression: once the corrected
    /// rollups have been backfilled at least as deep as the legacy pair, NOTHING routes to the inflated
    /// relations any more. Without the comparative test — if the fallback fired merely because a window
    /// started below the corrected floor — a fully-backfilled store would still be served inflated numbers
    /// for its oldest windows, which is #1849 unfixed.
    /// </summary>
    [Fact]
    public void QueryStore_CorrectedRollupsBackfilled_NeverRoutesToTheInflatedPair()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = Now.AddDays(-30),
                [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = Now.AddDays(-30),
                [TimescaleSupport.QueryStoreStatsHourlyView] = Now.AddDays(-30),
                [TimescaleSupport.QueryStoreStatsDailyView] = Now.AddDays(-30),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_store_stats"] = Now.AddDays(-4) });

        foreach (var age in new[] { 4, 10, 25, 29 })
        {
            var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-age), RollupAvailability.All, coverage);
            Assert.True(
                route.CaggRelation is TimescaleSupport.QueryStoreStatsCorrectedHourlyView
                    or TimescaleSupport.QueryStoreStatsCorrectedDailyView,
                $"a {age}-day window routed to {route.CaggRelation}, but the corrected rollups cover it — an " +
                "equally-deep legacy pair must never win.");
        }
    }

    /* ─────────────── the DAY-grain daily (#1869) ─────────────── */

    /// <summary>Corrected back 120 days, day-grain back <paramref name="dayGrainDays"/>, legacy back 240 —
    /// the three-deep Query Store daily ladder with each rung's floor stated explicitly.</summary>
    private static RollupCoverage QueryStoreLadder(int dayGrainDays) => new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = Now.AddDays(-120),
            [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = Now.AddDays(-120),
            [TimescaleSupport.QueryStoreStatsDayGrainDailyView] = Now.AddDays(-dayGrainDays),
            [TimescaleSupport.QueryStoreStatsHourlyView] = Now.AddDays(-240),
            [TimescaleSupport.QueryStoreStatsDailyView] = Now.AddDays(-240),
        },
        new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_store_stats"] = Now.AddDays(-4) });

    /// <summary>
    /// WATCHED (mutation): delete the day-grain preference and this goes red. The corrected daily sums each
    /// interval once per collection HOUR, so an interval straddling an hour boundary lands in it about twice
    /// (measured 1.97x on the live proof); the day-grain daily counts it once. Where the newer view has
    /// materialized the window, it is simply the more correct answer and must win.
    /// </summary>
    [Fact]
    public void QueryStore_DayGrainDailyCoversTheWindow_WinsOverTheCorrectedDaily()
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-100), RollupAvailability.All, QueryStoreLadder(dayGrainDays: 120));

        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDayGrainDailyView, route.CaggRelation);
    }

    /// <summary>
    /// WATCHED (mutation): make the preference absolute — prefer the day-grain daily whenever it EXISTS — and
    /// this goes red. It is a NEW aggregate that starts empty and deepens from deploy, so beyond its floor it
    /// holds nothing, and serving a window off it would return empty rows where the corrected daily still has
    /// the (slightly over-counted) history. Coverage beats correctness by exactly one rung, every time.
    /// </summary>
    [Fact]
    public void QueryStore_BeyondDayGrainCoverage_FallsBackToTheCorrectedDaily()
    {
        /* Every age here is past HourlyRouteMaxAge (89 days since #1937): the preference lives at the DAILY tier,
           so a younger window would be answered by the hourly rung and prove nothing about this ladder. */
        var coverage = QueryStoreLadder(dayGrainDays: 100);

        /* Inside the day-grain coverage → the exactly-counted view. */
        var inside = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-95), RollupAvailability.All, coverage);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDayGrainDailyView, inside.CaggRelation);

        /* Past it but inside the corrected daily → the corrected daily, NOT the legacy pair below it. */
        var beyond = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-110), RollupAvailability.All, coverage);
        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, beyond.CaggRelation);

        /* Past BOTH → the superseded daily, the only relation holding it. The full three-rung ladder. */
        var ancient = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-300), RollupAvailability.All, coverage);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDailyView, ancient.CaggRelation);
    }

    /// <summary>
    /// WATCHED (mutation): drop the <c>ReachesFurtherBack</c> arm of the day-grain preference — return the
    /// corrected daily whenever the day-grain one does not COVER the window — and this goes red.
    ///
    /// <para>The third outcome of that preference, and the only one the #1885 review found untested: neither
    /// daily holds the window, but the day-grain one is measurably DEEPER, so it wins on the same
    /// comparative rule the corrected/legacy step below it uses. Serving from the shallower relation when a
    /// deeper one exists returns fewer rows AND the over-counted ones, which is the worst of both.</para>
    ///
    /// <para>The ladder is built inline rather than from <see cref="QueryStoreLadder"/> because the shape
    /// this branch needs is the inverse of that one's: the day-grain daily has to out-reach the corrected
    /// daily, and the legacy pair must NOT out-reach the day-grain daily — otherwise the legacy comparison
    /// in <c>Resolve</c> takes the window back off it and the assertion would pass for the wrong reason.</para>
    /// </summary>
    [Fact]
    public void QueryStore_NeitherDailyCoversTheWindow_DeeperDayGrainStillWins()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = Now.AddDays(-120),
                [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = Now.AddDays(-120),
                [TimescaleSupport.QueryStoreStatsDayGrainDailyView] = Now.AddDays(-160),
                [TimescaleSupport.QueryStoreStatsHourlyView] = Now.AddDays(-140),
                [TimescaleSupport.QueryStoreStatsDailyView] = Now.AddDays(-140),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_store_stats"] = Now.AddDays(-4) });

        /* -200 days: past every floor on the ladder, so nothing COVERS it and only depth can decide. */
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-200), RollupAvailability.All, coverage);

        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal(TimescaleSupport.QueryStoreStatsDayGrainDailyView, route.CaggRelation);
    }

    /// <summary>
    /// The residual is IRREDUCIBLE at the hourly grain — an interval genuinely collected across two hours has
    /// to appear in both — so #1869 buys nothing there and must change nothing there. An hourly-age window
    /// routes exactly where #1849 left it, whatever the day-grain daily has materialized.
    /// </summary>
    [Fact]
    public void QueryStore_HourlyAgeWindow_IsUntouchedByTheDayGrainDaily()
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-10), RollupAvailability.All, QueryStoreLadder(dayGrainDays: 120));

        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, route.CaggRelation);
    }

    /// <summary>
    /// A store whose service predates #1869 has the corrected rollups but no day-grain pair, and every Query
    /// Store daily window must keep routing to the corrected daily rather than compiling SQL against a
    /// relation that does not exist. The same existence-is-the-probe degrade that let #1849 ship with no
    /// schema migration, which is why #1869 needs none either.
    /// </summary>
    [Fact]
    public void QueryStore_DayGrainDailyAbsent_KeepsRoutingToTheCorrectedDaily()
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-100),
            RollupAvailability.WithoutDayGrainQueryStore, QueryStoreLadder(dayGrainDays: 120));

        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, route.CaggRelation);
    }

    /// <summary>
    /// No coverage measured at all (a failed probe) moves nothing: null is "no evidence" everywhere else in
    /// this router, and a rollup that might be empty must not displace one that was already answering. This is
    /// also what keeps every pre-#1869 routing pin in this file honest rather than silently re-targeted.
    /// </summary>
    [Fact]
    public void QueryStore_NoCoverageEvidence_LeavesTheCorrectedDailyInPlace()
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-120), RollupAvailability.All, RollupCoverage.Unknown);

        Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, route.CaggRelation);
    }

    /// <summary>Daily-age window, daily view missing but hourly present: fall to the hourly view (capped at
    /// its 90-day horizon, #1937) — the same ladder the built-in tabs use, better than raw's 4 days.</summary>
    [Fact]
    public void DailyAgeWindow_DailyMissing_FallsToHourly()
    {
        var partial = RollupAvailability.All with { QueryGrainDaily = false };
        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-120), partial, RollupCoverage.Unknown);
        Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
        Assert.Equal("query_stats_hourly", route.CaggRelation);
    }

    /* ─────────────── the FROM clause and stitch boundary a route carries ─────────────── */

    private static RollupCoverage QueryStatsHourlyStore(DateTime successorFloor) => new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStatsHourlyView] = Now.AddDays(-80),
            [TimescaleSupport.QueryStatsIntervalHourlyView] = successorFloor,
            [TimescaleSupport.QueryStatsDailyView] = Now.AddDays(-110),
        },
        new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = Now.AddDays(-4) },
        RollupAvailability.All);

    /// <summary>The route carries the instant its stitched clause splits at, as a value, so the data-start probe
    /// reads the successor over the range the panel does. A route that reads one relation carries none.</summary>
    [Fact]
    public void AStitchedHourlyRoute_CarriesTheBoundaryItSplitsAt_AndAnUnstitchedOneCarriesNone()
    {
        var windowStart = Now.AddDays(-10);

        var stitched = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, windowStart, RollupAvailability.All, QueryStatsHourlyStore(Now.AddDays(-1)));
        Assert.Equal(ComposeSourceTier.Hourly, stitched.Tier);
        Assert.Equal(Now.AddDays(-1), stitched.StitchBoundaryUtc);
        Assert.Contains("UNION ALL", stitched.CaggFromClause, StringComparison.Ordinal);

        var covered = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, windowStart, RollupAvailability.All, QueryStatsHourlyStore(Now.AddDays(-80)));
        Assert.Equal(ComposeSourceTier.Hourly, covered.Tier);
        Assert.Null(covered.StitchBoundaryUtc);
        Assert.DoesNotContain("UNION ALL", covered.CaggFromClause, StringComparison.Ordinal);
    }

    /// <summary>The daily boundary is the first whole day after the successor daily's first day, whatever the successor
    /// hourly holds now (its retention drops old chunks, so its first bucket moves while the superseded daily's last day
    /// does not). The superseded daily supplies the days before the successor daily and, at most, its partial first day,
    /// and the route's FROM clause splits at the instant the route carries.</summary>
    [Fact]
    public void AStitchedDailyRoute_CarriesTheBoundaryItSplitsAt()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = Now.AddDays(-400),
                [TimescaleSupport.QueryStatsDailyView] = Now.AddDays(-400),
                [TimescaleSupport.QueryStatsIntervalHourlyView] = Now.Date.AddDays(-100).AddHours(5),
                [TimescaleSupport.QueryStatsIntervalDailyView] = Now.Date.AddDays(-110),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_stats"] = Now.AddDays(-4) },
            RollupAvailability.All)
        {
            LastBuckets = new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsDailyView] = Now.Date.AddDays(-104) },
        };

        var route = ComposeSourceRouter.Resolve(Plan("query_worker_us"), Now, Now.AddDays(-150), RollupAvailability.All, coverage);

        var boundary = Now.Date.AddDays(-109);
        Assert.Equal(ComposeSourceTier.Daily, route.Tier);
        Assert.Equal(boundary, route.StitchBoundaryUtc);
        Assert.Contains("UNION ALL", route.CaggFromClause, StringComparison.Ordinal);
        var literal = string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{boundary:yyyy-MM-dd HH:mm:ss.ffffff}'");
        Assert.Contains($"WHERE bucket < {literal}", route.CaggFromClause, StringComparison.Ordinal);
        Assert.Contains($"WHERE bucket >= {literal}", route.CaggFromClause, StringComparison.Ordinal);
    }

    /// <summary>The day-grain daily has no successor, so its clause names the one relation. The data-start probe reads
    /// the relations a panel read off the clause, so it must carry one like every other rollup route.</summary>
    [Fact]
    public void TheDayGrainDailyRoute_CarriesItsFromClause_SoTheDataStartProbeReadsIt()
    {
        var route = ComposeSourceRouter.Resolve(
            Plan("qs_executions"), Now, Now.AddDays(-100), RollupAvailability.All, QueryStoreLadder(dayGrainDays: 120));

        Assert.Equal(TimescaleSupport.QueryStoreStatsDayGrainDailyView, route.CaggRelation);
        Assert.Equal($"collect.{TimescaleSupport.QueryStoreStatsDayGrainDailyView} AS f", route.CaggFromClause);
        Assert.Null(route.StitchBoundaryUtc);

        var source = Assert.Single(ComposeStoreAvailability.DataStartSources("query_store_stats", route));
        Assert.Equal(TimescaleSupport.QueryStoreStatsDayGrainDailyView, source.Relation);
        Assert.Null(source.LowerBoundUtc);
    }

    [Fact]
    public void EveryRollupRoute_CarriesTheFromClauseItReads()
    {
        var coverages = new[]
        {
            RollupCoverage.Unknown,
            QueryStoreLadder(dayGrainDays: 120),
            QueryStatsHourlyStore(Now.AddDays(-1)),
            QueryStatsHourlyStore(Now.AddDays(-80)),
        };

        foreach (var plan in new[] { Plan("query_worker_us"), Plan("qs_executions") })
        {
            foreach (var coverage in coverages)
            {
                foreach (var age in new[] { 10, 40, 100, 150, 300 })
                {
                    var route = ComposeSourceRouter.Resolve(plan, Now, Now.AddDays(-age), RollupAvailability.All, coverage);

                    if (route.IsCagg)
                    {
                        Assert.False(string.IsNullOrEmpty(route.CaggFromClause), $"a {age}-day window routed to {route.CaggRelation} with no FROM clause");
                    }
                }
            }
        }
    }

    /* ─────────────── the hourly-raw-edges candidate ─────────────── */

    private static readonly DateTime EdgeStart = Now.AddHours(-23.5);

    private static RollupCoverage EdgeCoverage(DateTime? floor, DateTime? ceiling)
    {
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (floor is not null)
        {
            floors[TimescaleSupport.QueryStatsIntervalHourlyView] = floor.Value;
        }

        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        if (ceiling is not null)
        {
            ceilings[TimescaleSupport.QueryStatsIntervalHourlyView] = ceiling.Value;
        }

        return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
    }

    private static PanelPlan EdgePlan(
        string measureKey = "query_worker_us", PanelMode mode = PanelMode.TimeSeries,
        ComposeTimeBucket bucket = ComposeTimeBucket.Hour, ComposeAggregate aggregate = ComposeAggregate.Sum) =>
        Plan(measureKey, mode) with { TimeBucket = bucket, Aggregate = aggregate };

    private static ComposeHourlyEdgesCandidate? Edge(
        PanelPlan? plan = null, DateTime? start = null, DateTime? end = null, DateTime? now = null,
        RollupAvailability? rollups = null, RollupCoverage? coverage = null) =>
        ComposeSourceRouter.HourlyRawEdgesCandidate(
            plan ?? EdgePlan(), now ?? Now, start ?? EdgeStart, end ?? Now,
            rollups ?? RollupAvailability.All, coverage ?? EdgeCoverage(Now.AddDays(-3), Now.AddMinutes(-20)));

    [Fact]
    public void HourlyRawEdges_AnEligibleWindow_YieldsTheWholeHourMiddleAndTheSuccessor()
    {
        var candidate = Edge();

        Assert.NotNull(candidate);
        Assert.Equal("query_stats", candidate!.SourceTable);
        Assert.Equal(TimescaleSupport.QueryStatsIntervalHourlyView, candidate.SuccessorView);
        Assert.Equal(Now.AddHours(-23), candidate.HourStartUtc);
        Assert.Equal(Now.AddHours(-1), candidate.HourEndUtc);
    }

    [Fact]
    public void HourlyRawEdges_StartAndEndExactlyOnTheHour_AreKept()
    {
        var candidate = Edge(start: Now.AddHours(-24), coverage: EdgeCoverage(Now.AddDays(-3), Now.AddMinutes(30)));

        Assert.NotNull(candidate);
        Assert.Equal(Now.AddHours(-24), candidate!.HourStartUtc);
        Assert.Equal(Now, candidate.HourEndUtc);
    }

    [Fact]
    public void HourlyRawEdges_TheCeiling_ClampsTheEnd()
    {
        var candidate = Edge(coverage: EdgeCoverage(Now.AddDays(-3), Now.AddHours(-5).AddMinutes(10)));

        Assert.NotNull(candidate);
        Assert.Equal(Now.AddHours(-5), candidate!.HourEndUtc);
    }

    [Fact]
    public void HourlyRawEdges_AMiddleUnderAnHour_IsNull()
    {
        /* The ceiling leaves 0 whole hours after the first whole hour of the window. */
        Assert.Null(Edge(coverage: EdgeCoverage(Now.AddDays(-3), Now.AddHours(-23).AddMinutes(30))));
        Assert.Null(Edge(start: Now.AddHours(-12).AddMinutes(-30), end: Now.AddHours(0), coverage: EdgeCoverage(Now.AddDays(-3), Now.AddHours(-12))));
    }

    [Fact]
    public void HourlyRawEdges_ResolveNotRaw_IsNull()
    {
        Assert.Null(Edge(start: Now.AddDays(-10)));
    }

    [Fact]
    public void HourlyRawEdges_ProcedureStats_TakesTheRoute_WithItsOwnSuccessor()
    {
        /* #9357: procedure_stats is enabled, so with complete coverage of its own successor it gets a candidate for that source and view. */
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.ProcedureStatsIntervalHourlyView] = Now.AddDays(-3) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.ProcedureStatsIntervalHourlyView] = Now.AddMinutes(-20) });
        var candidate = Edge(plan: EdgePlan("proc_worker_us"), coverage: coverage);
        Assert.NotNull(candidate);
        Assert.Equal("procedure_stats", candidate!.SourceTable);
        Assert.Equal(TimescaleSupport.ProcedureStatsIntervalHourlyView, candidate.SuccessorView);
    }

    [Fact]
    public void HourlyRawEdges_ASourceOutsideTheEnabledSet_IsNull()
    {
        /* query_store_stats keeps its own corrected/legacy comparison and is not enabled. */
        Assert.Null(Edge(plan: EdgePlan("qs_executions")));
    }

    [Fact]
    public void HourlyRawEdges_ANonCumulativeMeasure_IsNull()
    {
        var perEvent = Measure("query_worker_us") with { Archetype = MeasureArchetype.PerEvent, DeltaColumn = null };
        Assert.Null(Edge(plan: EdgePlan() with { Measure = perEvent }));
    }

    [Fact]
    public void HourlyRawEdges_ARatioMeasure_IsNull_ByTheExplicitKindCheck()
    {
        /* A Ratio's AggregationColumn is null already, so a bare ratio would be refused by the column gate. Giving it
           a mapped column proves the refusal comes from the explicit Kind check, not from that gate. */
        var ratio = Measure("query_avg_cpu_us") with { Archetype = MeasureArchetype.Cumulative, DeltaColumn = "delta_worker_time" };
        Assert.Equal(MeasureKind.Ratio, ratio.Kind);
        Assert.Equal("delta_worker_time", ratio.AggregationColumn);
        Assert.Null(Edge(plan: EdgePlan() with { Measure = ratio }));
    }

    [Fact]
    public void NormalizeServerScope_NullAndEmptyAreTheFleet_AnythingElseIsTheList()
    {
        var list = new[] { "A", "B" };
        Assert.Null(ComposeSourceRouter.NormalizeServerScope(null));
        Assert.Null(ComposeSourceRouter.NormalizeServerScope(Array.Empty<string>()));
        Assert.Same(list, ComposeSourceRouter.NormalizeServerScope(list));
    }

    [Fact]
    public void HourlyRawEdges_AMeasureColumnTheSuccessorLacks_IsNull()
    {
        var unmapped = Measure("query_worker_us") with { DeltaColumn = "delta_rows" };
        Assert.Null(Edge(plan: EdgePlan() with { Measure = unmapped }));
    }

    [Theory]
    [InlineData(ComposeAggregate.Sum, true)]
    [InlineData(ComposeAggregate.Max, true)]
    [InlineData(ComposeAggregate.Min, true)]
    [InlineData(ComposeAggregate.Avg, false)]
    [InlineData(ComposeAggregate.Count, false)]
    public void HourlyRawEdges_OnlySumMaxAndMin_Qualify(ComposeAggregate aggregate, bool expected) =>
        Assert.Equal(expected, Edge(plan: EdgePlan(aggregate: aggregate)) is not null);

    [Fact]
    public void HourlyRawEdges_AnOverlay_MustMatchSourceAggregateAndColumn()
    {
        var sameShape = new ComposeOverlay(Measure("query_executions"), ComposeAggregate.Sum, "count");
        Assert.NotNull(Edge(plan: EdgePlan() with { Overlay = sameShape }));

        var otherAggregate = new ComposeOverlay(Measure("query_executions"), ComposeAggregate.Max, "count");
        Assert.Null(Edge(plan: EdgePlan() with { Overlay = otherAggregate }));

        var otherSource = new ComposeOverlay(Measure("proc_executions"), ComposeAggregate.Sum, "count");
        Assert.Null(Edge(plan: EdgePlan() with { Overlay = otherSource }));

        var unmapped = new ComposeOverlay(Measure("query_executions") with { DeltaColumn = "delta_rows" }, ComposeAggregate.Sum, "count");
        Assert.Null(Edge(plan: EdgePlan() with { Overlay = unmapped }));
    }

    [Theory]
    [InlineData(PanelMode.Ranked, ComposeTimeBucket.None, true)]
    [InlineData(PanelMode.Scalar, ComposeTimeBucket.None, true)]
    [InlineData(PanelMode.TimeSeries, ComposeTimeBucket.Hour, true)]
    [InlineData(PanelMode.TimeSeries, ComposeTimeBucket.Day, true)]
    [InlineData(PanelMode.RankedTimeSeries, ComposeTimeBucket.Hour, true)]
    [InlineData(PanelMode.TimeSeries, ComposeTimeBucket.Minute, false)]
    [InlineData(PanelMode.TimeSeries, ComposeTimeBucket.Auto, false)]
    [InlineData(PanelMode.RankedTimeSeries, ComposeTimeBucket.Minute, false)]
    public void HourlyRawEdges_ModeAndBucket(PanelMode mode, ComposeTimeBucket bucket, bool expected) =>
        Assert.Equal(expected, Edge(plan: EdgePlan(mode: mode, bucket: bucket)) is not null);

    [Fact]
    public void HourlyRawEdges_AutoBucketThatResolvesToHour_Qualifies()
    {
        /* Auto resolves to Hour above 2 days; a 3-day-old start still routes raw, so 2.5 days it is. */
        var start = Now.AddDays(-2.5);
        Assert.NotNull(Edge(plan: EdgePlan(bucket: ComposeTimeBucket.Auto), start: start));
    }

    [Fact]
    public void HourlyRawEdges_StatementDimension_Qualifies_BecauseItReadsOnlyMappedAndModuleColumns()
    {
        /* statement groups on COALESCE(m.object_name, f.query_hash): the module join plus the successor's own
           query_hash column. */
        var statement = MeasureCatalog.Dimension("query_stats", "statement")!;
        Assert.Equal("query_hash", statement.FallbackColumn);
        Assert.NotNull(Edge(plan: EdgePlan(mode: PanelMode.Ranked) with { GroupBy = new[] { statement } }));

        var objectName = MeasureCatalog.Dimension("query_stats", "object_name")!;
        Assert.NotNull(Edge(plan: EdgePlan(mode: PanelMode.Ranked) with { GroupBy = new[] { objectName } }));
    }

    [Fact]
    public void HourlyRawEdges_ADimensionTheSuccessorLacks_IsNull()
    {
        var unmapped = new ComposeDimension("query_stats", "rows_dim", "total_rows", Likeable: false);
        Assert.Null(Edge(plan: EdgePlan(mode: PanelMode.Ranked) with { GroupBy = new[] { unmapped } }));

        var filter = new ComposeFilter(unmapped, ComposeFilterOp.Eq, new ComposeFilterValue(new[] { "1" }, null));
        Assert.Null(Edge(plan: EdgePlan() with { Filters = new[] { filter } }));
    }

    [Fact]
    public void HourlyRawEdges_TheSuccessorAbsent_IsNull()
    {
        var rollups = RollupAvailability.All with { QueryGrainIntervalHourly = false };
        Assert.Null(Edge(rollups: rollups));
    }

    [Fact]
    public void HourlyRawEdges_ASuccessorFloorAfterTheFirstWholeHour_IsNull()
    {
        Assert.Null(Edge(coverage: EdgeCoverage(Now.AddHours(-22), Now.AddMinutes(-20))));
        Assert.Null(Edge(coverage: EdgeCoverage(null, Now.AddMinutes(-20))));
        Assert.NotNull(Edge(coverage: EdgeCoverage(Now.AddHours(-23), Now.AddMinutes(-20))));
    }

    [Fact]
    public void HourlyRawEdges_NoMeasuredCeiling_IsNull()
    {
        Assert.Null(Edge(coverage: EdgeCoverage(Now.AddDays(-3), null)));
        Assert.Null(Edge(coverage: RollupCoverage.Unknown));
    }

    [Fact]
    public void HourlyRawEdges_AWindowNotEndingNow_IsNull()
    {
        Assert.Null(Edge(start: Now.AddHours(-30), end: Now.AddHours(-2)));
        Assert.NotNull(Edge(end: Now.AddSeconds(-30)));
    }

    [Fact]
    public void HourlyRawEdges_AWindowUnder12Hours_IsNull()
    {
        Assert.Null(Edge(start: Now.AddHours(-11.5), coverage: EdgeCoverage(Now.AddDays(-3), Now.AddMinutes(30))));
        Assert.NotNull(Edge(start: Now.AddHours(-12), coverage: EdgeCoverage(Now.AddDays(-3), Now.AddMinutes(30))));
    }

    [Fact]
    public void HourlyRawEdges_EnabledSources_AreQueryStatsAndProcedureStats()
    {
        Assert.True(
            ComposeSourceRouter.HourlyRawEdgesEnabledSources.SetEquals(new[] { "query_stats", "procedure_stats" }),
            "Each enabled source has an hour ledger the count guard reads (#4605, #9357).");
    }

    [Fact]
    public void IsCagg_IsTrueOnlyForTheHourlyAndDailyTiers()
    {
        Assert.False(new ComposeRoute(ComposeSourceTier.Raw, null).IsCagg);
        Assert.True(new ComposeRoute(ComposeSourceTier.Hourly, "x").IsCagg);
        Assert.True(new ComposeRoute(ComposeSourceTier.Daily, "x").IsCagg);
        Assert.False(new ComposeRoute(ComposeSourceTier.HourlyRawEdges, "x", null, null, Now, Now).IsCagg);
    }

    /* ─────────────── the legacy Query Store hourly's freeze point (#10227) ─────────────── */

    /// <summary>The Query Store rollup floors of a store, each a number of days before <see cref="Now"/>, with every rollup present
    /// (the stitched clause names the corrected daily only when the store has it). Raw keeps four days.</summary>
    private static RollupCoverage QueryStoreFloors(int correctedHourly, int correctedDaily, int legacyHourly, int legacyDaily) => new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [TimescaleSupport.QueryStoreStatsCorrectedHourlyView] = Now.AddDays(-correctedHourly),
            [TimescaleSupport.QueryStoreStatsCorrectedDailyView] = Now.AddDays(-correctedDaily),
            [TimescaleSupport.QueryStoreStatsHourlyView] = Now.AddDays(-legacyHourly),
            [TimescaleSupport.QueryStoreStatsDailyView] = Now.AddDays(-legacyDaily),
        },
        new Dictionary<string, DateTime>(StringComparer.Ordinal) { ["query_store_stats"] = Now.AddDays(-4) },
        RollupAvailability.All);

    /// <summary>
    /// At the freeze point the corrected hourly reaches the hourly tier's horizon, so every window the hourly tier can take starts
    /// inside it, whatever the legacy hourly's own floor is (it is deliberately deeper here), and the router reads the corrected
    /// hourly for all of them without a change to the router. The windows are a recent one, the middle of the tier and the
    /// deepest the tier takes (exactly its route limit). The router sees a window's start against the real clock, so a historical
    /// window read as of an earlier moment is the same call as a window with that start. A minute past the limit the daily tier
    /// answers, and there too the corrected daily reads, because the legacy daily is no deeper than it.
    /// </summary>
    [Theory]
    [InlineData(90)]
    [InlineData(91)]
    [InlineData(97)]
    public void QueryStore_AtTheFreezePoint_EveryWindowReadsTheCorrectedPair(int correctedHourlyDays)
    {
        var coverage = QueryStoreFloors(correctedHourlyDays, correctedDaily: 300, legacyHourly: correctedHourlyDays + 5, legacyDaily: 300);
        Assert.True(
            TimescaleSupport.LegacyQueryStoreHourlyFreezes(Now.AddDays(-correctedHourlyDays), Now),
            "the fixture is a store at the freeze point");

        foreach (var age in new[] { TimeSpan.FromDays(5), TimeSpan.FromDays(30), TimeSpan.FromDays(60), ComposeSourceRouter.HourlyRouteMaxAge })
        {
            var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now - age, RollupAvailability.All, coverage);
            Assert.Equal(ComposeSourceTier.Hourly, route.Tier);
            Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedHourlyView, route.CaggRelation);
        }

        foreach (var age in new[] { ComposeSourceRouter.HourlyRouteMaxAge + TimeSpan.FromMinutes(1), TimeSpan.FromDays(150), TimeSpan.FromDays(299) })
        {
            var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now - age, RollupAvailability.All, coverage);
            Assert.Equal(ComposeSourceTier.Daily, route.Tier);
            Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, route.CaggRelation);
        }
    }

    /// <summary>
    /// Past the hourly tier the router reads the LEGACY daily whenever that reaches strictly further back than the corrected daily, and
    /// the legacy daily is hierarchical from the legacy hourly, which freezes at the milestone. The route for such a window is the
    /// legacy daily below the stitch boundary and the corrected daily from it, as one FROM clause that carries the boundary, so
    /// the freeze loses no day the legacy daily holds and no day is read twice. Where the legacy daily is no deeper the corrected daily
    /// reads alone. The stores below differ only in the legacy daily's floor, and every one of them is at the milestone.
    /// </summary>
    [Fact]
    public void QueryStore_AWindowOnlyTheLegacyDailyReaches_ReadsItBelowTheCorrectedDailyAndTheCorrectedDailyFromIt()
    {
        foreach (var (legacyDailyDays, stitches) in new[] { (300, false), (301, true), (400, true) })
        {
            var coverage = QueryStoreFloors(correctedHourly: 91, correctedDaily: 300, legacyHourly: 96, legacyDaily: legacyDailyDays);
            Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(Now.AddDays(-91), Now), "the fixture is a store at the freeze point");

            /* A window that starts at the legacy daily's own floor: no deeper than the corrected daily's where they are equal. */
            var deep = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-legacyDailyDays), RollupAvailability.All, coverage);
            Assert.Equal(ComposeSourceTier.Daily, deep.Tier);

            if (!stitches)
            {
                Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, deep.CaggRelation);
                Assert.Null(deep.StitchBoundaryUtc);
                Assert.DoesNotContain("UNION ALL", deep.CaggFromClause, StringComparison.Ordinal);
            }
            else
            {
                /* The route names the legacy daily (the by-name answer) and its clause reads both sides. The boundary is the end of the
                   corrected daily's first day: the corrected hourly starts long after that day, which marks it as a day the hourly
                   aged past, and the legacy daily holds it. */
                Assert.Equal(TimescaleSupport.QueryStoreStatsDailyView, deep.CaggRelation);
                Assert.Equal(Now.AddDays(-299), deep.StitchBoundaryUtc);
                Assert.Contains(
                    $"FROM collect.{TimescaleSupport.QueryStoreStatsDailyView} WHERE bucket < TIMESTAMP '", deep.CaggFromClause, StringComparison.Ordinal);
                Assert.Contains(
                    $"FROM collect.{TimescaleSupport.QueryStoreStatsCorrectedDailyView} WHERE bucket >= TIMESTAMP '", deep.CaggFromClause, StringComparison.Ordinal);
            }

            /* Inside the corrected daily's own reach the corrected daily reads alone, frozen or not. */
            var inside = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-120), RollupAvailability.All, coverage);
            Assert.Equal(TimescaleSupport.QueryStoreStatsCorrectedDailyView, inside.CaggRelation);
            Assert.Null(inside.StitchBoundaryUtc);
        }
    }

    /// <summary>
    /// The data-start probe reads the relations a panel read off the route's clause. For the stitched Query Store daily that is both
    /// halves: the legacy daily whole, and the corrected daily from the boundary the route carries, so a corrected-daily bucket below
    /// the boundary cannot move the start earlier than the stitched read starts.
    /// </summary>
    [Fact]
    public void QueryStore_AStitchedDailyRoute_ProbesBothHalves_AndBoundsTheCorrectedDailyByTheBoundary()
    {
        var coverage = QueryStoreFloors(correctedHourly: 91, correctedDaily: 300, legacyHourly: 96, legacyDaily: 400);
        var route = ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-380), RollupAvailability.All, coverage);
        Assert.Equal(Now.AddDays(-299), route.StitchBoundaryUtc);

        var sources = ComposeStoreAvailability.DataStartSources("query_store_stats", route).ToDictionary(s => s.Relation, StringComparer.Ordinal);
        Assert.Equal(2, sources.Count);
        Assert.Null(sources[TimescaleSupport.QueryStoreStatsDailyView].LowerBoundUtc);
        Assert.Equal(route.StitchBoundaryUtc, sources[TimescaleSupport.QueryStoreStatsCorrectedDailyView].LowerBoundUtc);
    }

    /// <summary>
    /// The hand-over milestone with the clock fixed: the corrected hourly must reach the hourly tier's horizon (a bucket exactly on it
    /// counts and an hour short of it does not), and nothing else decides the freeze. Before the milestone the router is what it is on
    /// any store: a window past the corrected hourly's floor reads the legacy hourly where that reaches further back.
    /// </summary>
    [Fact]
    public void QueryStore_TheFreezeCondition_IsTheMilestoneAlone()
    {
        var horizon = Now - TimescaleSupport.HourlyRetentionSpan;

        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon, Now));
        Assert.True(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddDays(-5), Now));
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(horizon.AddHours(1), Now));
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(null, Now));

        var before = QueryStoreFloors(correctedHourly: 80, correctedDaily: 80, legacyHourly: 89, legacyDaily: 200);
        Assert.False(TimescaleSupport.LegacyQueryStoreHourlyFreezes(Now.AddDays(-80), Now));
        Assert.Equal(
            TimescaleSupport.QueryStoreStatsCorrectedHourlyView,
            ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-30), RollupAvailability.All, before).CaggRelation);
        Assert.Equal(
            TimescaleSupport.QueryStoreStatsHourlyView,
            ComposeSourceRouter.Resolve(Plan("qs_executions"), Now, Now.AddDays(-85), RollupAvailability.All, before).CaggRelation);
    }
}
