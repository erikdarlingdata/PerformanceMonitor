/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4605: the live exactness proof for the hourly-raw-edges Compose route, first half. Each fact seeds its own scratch
/// store (a fresh data source too, so the per-data-source rollup and coverage cache cannot leak between facts), refreshes
/// <c>collect.query_stats_interval_hourly</c> up to the anchor's hour, and runs a fleet Ranked SUM of <c>query_worker_us</c>
/// through <see cref="DarlingWebEndpoints.RunComposedPanelAsync"/> over a 24-hour window that ends at the anchor. Every
/// fact then asserts two things: the payload SQL names <c>query_stats_interval_hourly AS mid</c> (the hybrid really was
/// taken, so the comparison is not raw against raw), and the payload rows, serialized as JSON, equal byte for byte the rows
/// of the SAME panel compiled with no verdict (the raw route) and run on its own connection. The raw side is produced by
/// <see cref="ComposeCompiler.Compile"/> on a <see cref="ComposeRunContext"/> built from the same window, rollups and
/// coverage, and its rows are serialized with the runner's own value mapping (<see cref="DarlingWebEndpoints.DbValueToJson"/>).
/// Seeds are placed relative to the whole-hour middle <c>[h1, h2)</c> computed here the way the router does.
///
/// <para>The whole class runs on ONE fixed anchor (<see cref="Anchor"/>), passed to the runner as its <c>nowUtc</c> seam. The
/// seeds, the aggregate refresh range, h1 and h2, the window and the raw compile's context are all built from it, so no fact
/// waits for an hour edge or races the hour turning over. A past-window fact ends its window hours before the anchor and rolls the
/// aggregate up to the anchor's hour. Two things on the compose path still read the real clock: the rollup-probe cache lifetime and the coverage
/// floor-reuse lifetime. Every fact opens a fresh data source, so a fact's probe is always a first probe and neither lifetime
/// can change which route is taken. A pin below keeps this class from reading the wall clock or sleeping.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every fact reaches DARLING_TEST_PG only to CREATE and
   DROP its own database through ScratchPostgres, then works entirely inside it. */
[Trait("Cost", "Slow")]
public sealed class ComposeHourlyRawEdgesGuardLiveTests
{
    private const int ServerIdA = -47001;
    private const int ServerIdB = -47002;
    private const string ServerA = "EdgesServerA";
    private const string ServerB = "EdgesServerB";
    private const string Hybrid = "query_stats_interval_hourly AS mid";

    private const string PanelByDatabase =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}";

    private const string PanelByDatabaseAndObject =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\",\"object_name\"],\"viz\":\"table\"}";

    /// <summary>The one instant every fact runs at: 37 minutes and 21 seconds into an hour, so the window's start is not on an
    /// hour and h1 is the next whole hour (23 whole hours of middle). Its kind is Utc, as the clock the runner reads is, so an
    /// hours-based body gives the router Kind=Utc hour instants; the guard must bind them as naive timestamps. The explicit-window
    /// facts format the window as Unspecified (see RunAsync).</summary>
    private static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);

    /// <summary>The on-the-hour variant: the 24-hour window starts exactly on an hour, so h1 equals the window's start.</summary>
    private static readonly DateTime OnTheHourAnchor = new(2026, 1, 5, 12, 0, 0, DateTimeKind.Utc);

    private static long s_collectionId = Anchor.Ticks;

    /// <summary>Where the hours fall for an anchor and a 24-hour window: h1 is the first whole hour at or after the window's
    /// start, h2 the last whole hour at or before its end (the router's CeilHour and FloorHour).</summary>
    private readonly record struct Layout(DateTime H1, DateTime H2)
    {
        public static Layout For(DateTime anchor)
        {
            var h2 = FloorHour(anchor);
            var start = anchor.AddHours(-24);
            var h1 = start == FloorHour(start) ? start : FloorHour(start).AddHours(1);
            return new Layout(h1, h2);
        }
    }

    [Fact]
    public async Task RestartRowsOnly_InTheMiddle_GiveNullValues_TheHybridKeeps_AsRawDoes()
    {
        await using var store = await StoreAsync();
        var h1 = store.Layout.H1;
        await SeedAnchorAsync(store);
        /* every middle-hour row of this group is a restart marker: raw's measured-delta filter leaves it NULL */
        await QsAsync(store, ServerA, "RestartOnlyDb", "HR", "0xR", h1.AddHours(2).AddMinutes(5), 777, 0);
        await QsAsync(store, ServerA, "RestartOnlyDb", "HR", "0xR", h1.AddHours(3).AddMinutes(5), 888, 0);
        await QsAsync(store, ServerB, "RestartOnlyDb", "HR", "0xR", h1.AddHours(5).AddMinutes(5), 999, 0);
        await QsAsync(store, ServerA, "NormalDb", "HN", "0xN", h1.AddHours(4).AddMinutes(5), 500, 300);
        await store.RefreshAsync();

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));

        var restartRow = raw.OfType<JsonObject>().Single(r => r["database_name"]?.GetValue<string>() == "RestartOnlyDb");
        Assert.Null(restartRow["value"]);
    }

    [Fact]
    public async Task EdgeOnlyGroups_OnEachSide_AndARowAtTheWindowEnd_AreCountedOnce()
    {
        await using var store = await StoreAsync();
        var (h1, h2) = (store.Layout.H1, store.Layout.H2);
        await SeedAnchorAsync(store);
        await QsAsync(store, ServerA, "LeftEdgeDb", "HL", "0xL", h1.AddSeconds(-1), 11, 300);
        await QsAsync(store, ServerB, "LeftEdgeDb", "HL", "0xL", h1.AddMinutes(-2), 13, 300);
        await QsAsync(store, ServerA, "RightEdgeDb", "HRT", "0xRT", h2, 17, 300);
        await QsAsync(store, ServerA, "RightEdgeDb", "HRT", "0xRT", h2.AddSeconds(1), 19, 300);
        await store.RefreshAsync();
        /* the row at the window's end is written after the end is fixed, exactly on it: raw's `<=` takes it, so must the hybrid */
        await QsAsync(store, ServerB, "RightEdgeDb", "HRT", "0xRT", store.WindowEnd, 23, 300);

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));

        Assert.Equal(24, ValueOf(raw, "LeftEdgeDb"), 6);
        Assert.Equal(17 + 19 + 23, ValueOf(raw, "RightEdgeDb"), 6);
    }

    [Fact]
    public async Task AGroup_StraddlingBothMiddleBoundaries_IsCountedOnceAtEachRow()
    {
        await using var store = await StoreAsync();
        var (h1, h2) = (store.Layout.H1, store.Layout.H2);
        await SeedAnchorAsync(store);
        /* h1 - 1 s (edge), exactly h1 (middle), mid-middle, h2 - 1 s (middle), exactly h2 (edge) */
        await QsAsync(store, ServerA, "StraddleDb", "HS", "0xS", h1.AddSeconds(-1), 1, 300);
        await QsAsync(store, ServerA, "StraddleDb", "HS", "0xS", h1, 10, 300);
        await QsAsync(store, ServerA, "StraddleDb", "HS", "0xS", h1.AddHours(7).AddMinutes(11), 100, 300);
        await QsAsync(store, ServerA, "StraddleDb", "HS", "0xS", h2.AddSeconds(-1), 1000, 300);
        await QsAsync(store, ServerA, "StraddleDb", "HS", "0xS", h2, 10000, 300);
        await ProcAsync(store, ServerA, "StraddleDb", "usp_Straddle", "0xS", h1.AddMinutes(10));
        await store.RefreshAsync();

        foreach (var panel in new[] { PanelByDatabase, PanelByDatabaseAndObject })
        {
            var (hybrid, raw) = await RunBothAsync(store, panel);
            AssertHybridTaken(hybrid);
            Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
            Assert.Equal(1 + 10 + 100 + 1000 + 10000, ValueOf(raw, "StraddleDb"), 6);
        }
    }

    [Fact]
    public async Task ANullSampleInterval_InTheMiddle_IsMeasured_InBothRoutes()
    {
        await using var store = await StoreAsync();
        var h1 = store.Layout.H1;
        await SeedAnchorAsync(store);
        await QsAsync(store, ServerA, "NullIntervalDb", "HI", "0xI", h1.AddHours(6).AddMinutes(20), 4242, null);
        await QsAsync(store, ServerA, "NullIntervalDb", "HI", "0xI", h1.AddHours(6).AddMinutes(40), 8, 300);
        await store.RefreshAsync();

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.Equal(4242 + 8, ValueOf(raw, "NullIntervalDb"), 6);
    }

    [Fact]
    public async Task AProcedureStatsPanel_StaysRaw()
    {
        await using var store = await StoreAsync();
        var h1 = store.Layout.H1;
        for (var hour = 0; hour < 23; hour++)
        {
            await ProcAsync(store, ServerA, "ProcDb", "usp_Proc", "0xP", h1.AddHours(hour).AddMinutes(30), workerTime: 100);
        }

        await store.RefreshAsync(TimescaleSupport.ProcedureStatsIntervalHourlyView);

        var outcome = await RunAsync(store, "{\"source\":\"procedure_stats\",\"measure\":\"proc_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}");
        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
        var sql = (string)outcome.Payload!["sql"]!;
        Assert.DoesNotContain("_interval_hourly", sql, StringComparison.Ordinal);
        Assert.NotEmpty((JsonArray)outcome.Payload["rows"]!);
    }

    [Fact]
    public async Task ThePlainFleetPanel_TakesTheHybridRoute()
    {
        await using var store = await StoreAsync();
        await SeedAnchorAsync(store);
        await store.RefreshAsync();

        var outcome = await RunAsync(store, PanelByDatabase);
        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
        AssertHybridTaken(outcome.Payload!);
    }

    [Fact]
    public async Task AnOrdinaryHoursPanel_WithAUtcAnchor_TakesTheRoute_AndMatchesRaw()
    {
        /* the production shape: hours = 24, now = a Kind=Utc DateTime, so the router's hour instants are Kind=Utc */
        Assert.Equal(DateTimeKind.Utc, Anchor.Kind);
        await using var store = await StoreAsync();
        await SeedAnchorAsync(store);
        await store.RefreshAsync();

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase, relativeWindow: true);
        AssertHybridTaken(hybrid);
        Assert.Equal(DateTimeKind.Utc, store.Anchor.Kind);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
    }

    private const string PanelMax =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"max\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}";

    private const string PanelMin =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"min\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}";

    private const string PanelRankedSeriesAtHour =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"timeBucket\":\"hour\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"line\"}";

    private const string PanelScalar =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"viz\":\"stat\"}";

    /// <summary>The seed every aggregate and mode variant shares: edge rows on both sides, middle rows at distinct values
    /// (so Max and Min each have a different winner than Sum), a restart-only group, a NULL interval, and the row exactly
    /// on each middle boundary.</summary>
    private static async Task SeedMixedAsync(Store store)
    {
        var (h1, h2) = (store.Layout.H1, store.Layout.H2);
        await SeedAnchorAsync(store);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h1.AddSeconds(-1), 5000, 300);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h1, 7, 300);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h1.AddHours(3).AddMinutes(10), 4000, 300);
        await QsAsync(store, ServerB, "MixedDb", "HM", "0xM", h1.AddHours(9).AddMinutes(12), 3, 300);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h1.AddHours(9).AddMinutes(30), 2500, null);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h2.AddSeconds(-1), 90, 300);
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", h2, 6000, 300);
        await QsAsync(store, ServerA, "RestartDb", "HR", "0xR", h1.AddHours(4).AddMinutes(5), 777, 0);
        await QsAsync(store, ServerB, "EdgeDb", "HE", "0xE", h2.AddSeconds(2), 11, 300);
        await QsAsync(store, ServerA, "EdgeDb", "HE", "0xE", h1.AddMinutes(-30), 13, 300);
        await store.RefreshAsync();
    }

    [Fact]
    public async Task AMaxPanel_TakesTheHybridRoute_AndMatchesRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var (hybrid, raw) = await RunBothAsync(store, PanelMax);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.Equal(6000, ValueOf(raw, "MixedDb"), 6);
    }

    [Fact]
    public async Task AMinPanel_TakesTheHybridRoute_AndMatchesRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var (hybrid, raw) = await RunBothAsync(store, PanelMin);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.Equal(3, ValueOf(raw, "MixedDb"), 6);
    }

    [Fact]
    public async Task ARankedTimeSeriesPanel_AtHourGrain_TakesTheHybridRoute_AndMatchesRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var (hybrid, raw) = await RunBothAsync(store, PanelRankedSeriesAtHour);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.True(raw.Count > 1, "an hourly series over the seeded window has more than one bucket");
    }

    [Fact]
    public async Task AScalarPanel_TakesTheHybridRoute_AndMatchesRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var (hybrid, raw) = await RunBothAsync(store, PanelScalar);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.Single(raw);
    }

    [Fact]
    public async Task ALateNonRestartRow_AfterTheRefresh_MakesTheGuardRefuse_AndTheRowsStillMatchRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        /* one more measured row in the last middle hour, written after the aggregate was refreshed: raw now holds one
           row the aggregate does not, the counts disagree, and the guard must send the panel down the raw route */
        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", store.Layout.H2.AddHours(-1).AddMinutes(20), 123456, 300);

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase);
        Assert.DoesNotContain("_interval_hourly", (string)hybrid["sql"]!, StringComparison.Ordinal);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        Assert.Equal(5000 + 7 + 4000 + 3 + 2500 + 90 + 6000 + 123456, ValueOf(raw, "MixedDb"), 6);
    }

    /// <summary>
    /// #10226: with both hourlies refreshed over the same hours the route's middle reads the io hourly and the count guard proves it, and the rows are the rows raw gives.
    /// The same store read again after the io hourly is dropped reads the interval hourly and answers the same rows.
    /// </summary>
    [Fact]
    public async Task TheMiddleReadsTheIoHourly_WhenBothHourliesHoldTheSameHours_AndTheRowsEqualTheIntervalRouteAndRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        await store.RefreshAsync(TimescaleSupport.QueryStatsIoHourlyView);
        await store.RefreshAsync(IoHourlySampleCounts.QueryStatsView);

        var (io, raw) = await RunBothAsync(store, PanelByDatabase);
        AssertHybridTaken(io, TimescaleSupport.QueryStatsIoHourlyView + " AS mid");
        var ioSql = (string)io["sql"]!;
        Assert.Contains("collect." + TimescaleSupport.QueryStatsIoHourlyView, ioSql, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, ioSql, StringComparison.Ordinal);
        Assert.Equal(raw.ToJsonString(), hybridRows(io));

        await using (var drop = new NpgsqlCommand($"DROP MATERIALIZED VIEW collect.{TimescaleSupport.QueryStatsIoHourlyView} CASCADE", store.Connection))
        {
            await drop.ExecuteNonQueryAsync(store.Ct);
        }

        /* coverage is cached per data source, so the interval read goes through a fresh one */
        await using var intervalSource = NpgsqlDataSource.Create(store.ConnectionString);
        var interval = await RunAsync(store, PanelByDatabase, source: intervalSource);
        Assert.True(interval.Error is null, $"compose run failed: {interval.Error}");
        AssertHybridTaken(interval.Payload!);
        var intervalSql = (string)interval.Payload!["sql"]!;
        Assert.Contains("collect." + TimescaleSupport.QueryStatsIntervalHourlyView, intervalSql, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, intervalSql, StringComparison.Ordinal);
        Assert.Equal(hybridRows(io), hybridRows(interval.Payload!));
    }

    /// <summary>
    /// #10226: the io hourly has materialized and its sample-count child has not (the rung creates the child with no data and its policy fills only the last day), so the
    /// guard would scan the io hourly's own rows for every hour the child lacks. The route keeps the interval hourly, whose child is warm, until the child holds the
    /// middle, and then names the io hourly. The rows are the rows raw gives on both reads.
    /// </summary>
    [Fact]
    public async Task TheMiddleReadsTheIntervalHourly_UntilTheIoHourlysChildHoldsTheMiddle_ThenTheIoHourly()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        await store.RefreshAsync(TimescaleSupport.QueryStatsIoHourlyView);

        var (cold, raw) = await RunBothAsync(store, PanelByDatabase);
        AssertHybridTaken(cold);
        var coldSql = (string)cold["sql"]!;
        Assert.Contains("collect." + TimescaleSupport.QueryStatsIntervalHourlyView, coldSql, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, coldSql, StringComparison.Ordinal);
        Assert.Equal(raw.ToJsonString(), hybridRows(cold));

        await store.RefreshAsync(IoHourlySampleCounts.QueryStatsView);

        /* coverage is cached per data source, so the warm read goes through a fresh one */
        await using var warmSource = NpgsqlDataSource.Create(store.ConnectionString);
        var warm = await RunAsync(store, PanelByDatabase, source: warmSource);
        Assert.True(warm.Error is null, $"compose run failed: {warm.Error}");
        AssertHybridTaken(warm.Payload!, TimescaleSupport.QueryStatsIoHourlyView + " AS mid");
        Assert.Equal(hybridRows(cold), hybridRows(warm.Payload!));
    }

    /// <summary>
    /// #10226: a row the ledger counts and only the interval hourly has seen. The interval hourly is current and the io hourly is one row behind, so the route
    /// names the io hourly, the guard proves that relation and refuses, and the panel reads raw. A guard that proved the interval hourly would pass here and
    /// serve the io hourly's stale sums.
    /// </summary>
    [Fact]
    public async Task TheGuardRefuses_WhenTheIoHourlyIsOneRowBehind_AndTheIntervalHourlyIsCurrent_AndTheRowsStillMatchRaw()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        await store.RefreshAsync(TimescaleSupport.QueryStatsIoHourlyView);
        await store.RefreshAsync(IoHourlySampleCounts.QueryStatsView);

        await QsAsync(store, ServerA, "MixedDb", "HM", "0xM", store.Layout.H2.AddHours(-1).AddMinutes(20), 123456, 300);
        await store.RefreshAsync();

        var (outcome, raw) = await RunBothAsync(store, PanelByDatabase);
        var sql = (string)outcome["sql"]!;
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIoHourlyView, sql, StringComparison.Ordinal);
        Assert.DoesNotContain(TimescaleSupport.QueryStatsIntervalHourlyView, sql, StringComparison.Ordinal);
        Assert.Equal(raw.ToJsonString(), hybridRows(outcome));
        Assert.Equal(5000 + 7 + 4000 + 3 + 2500 + 90 + 6000 + 123456, ValueOf(raw, "MixedDb"), 6);
    }

    /// <summary>The premise pin for the whole route. The guard compares row COUNTS, so it can only see rows that appear
    /// or disappear. An in-place UPDATE keeps the count, passes the guard, and the hybrid serves the aggregate's stale
    /// value. This fact documents that on purpose: the route is only exact because raw query_stats is append-only.</summary>
    [Fact]
    public async Task APlantedInPlaceUpdate_PassesTheCountGuard_AndTheHybridDiffersFromRaw_ThePremisePin()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        await using (var update = new NpgsqlCommand(
            "UPDATE collect.query_stats SET delta_worker_time = delta_worker_time + 1000000 WHERE database_name = 'MixedDb' AND collection_time = $1", store.Connection))
        {
            update.Parameters.AddWithValue(DateTime.SpecifyKind(store.Layout.H1.AddHours(3).AddMinutes(10), DateTimeKind.Unspecified));
            Assert.Equal(1, await update.ExecuteNonQueryAsync(store.Ct));
        }

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase);
        const string Premise = "the hourly-raw-edges route relies on raw query_stats being append-only (COPY-only writes, whole-row retention); an in-place UPDATE passes the count guard unseen. If this ever starts failing because the rows match, the premise or the guard changed: re-check both.";
        Assert.True(((string)hybrid["sql"]!).Contains(Hybrid, StringComparison.Ordinal), Premise);
        Assert.False(raw.ToJsonString() == hybridRows(hybrid), Premise);
    }

    [Fact]
    public async Task AScopedPanel_TakesTheRoute_WhenOnlyAnotherServerMismatches_AndTheFleetPanelDoesNot()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        /* one more measured row in a middle hour for server B ONLY, after the refresh: B's count now disagrees with its
           aggregate, A's does not */
        await QsAsync(store, ServerB, "MixedDb", "HM", "0xM", store.Layout.H2.AddHours(-1).AddMinutes(20), 123456, 300);

        /* scoped to A: the guard binds a non-null text[] for $3, finds no mismatch in A's scope, and the route is taken */
        var (scoped, scopedRaw) = await RunBothAsync(store, PanelByDatabase, ServerA);
        AssertHybridTaken(scoped);
        Assert.Equal(scopedRaw.ToJsonString(), hybridRows(scoped));
        Assert.Equal(5000 + 7 + 4000 + 2500 + 90 + 6000, ValueOf(scopedRaw, "MixedDb"), 6);

        /* the converse, same store and same panel at fleet scope: B's mismatch is now in scope, so the route is NOT taken
           and the answer is raw's, including the late row */
        var fleet = await RunAsync(store, PanelByDatabase);
        Assert.True(fleet.Error is null, $"compose run failed: {fleet.Error}");
        Assert.DoesNotContain("_interval_hourly", (string)fleet.Payload!["sql"]!, StringComparison.Ordinal);
        var (_, fleetRaw) = await RunBothAsync(store, PanelByDatabase, null);
        Assert.Equal(fleetRaw.ToJsonString(), hybridRows(fleet.Payload!));
        Assert.Equal(5000 + 7 + 4000 + 3 + 2500 + 90 + 6000 + 123456, ValueOf(fleetRaw, "MixedDb"), 6);
    }

    [Fact]
    public async Task AWindowStartingExactlyOnTheHour_TakesTheRoute_WithH1EqualToTheStart_AndMatchesRaw()
    {
        /* hours = 24 at a whole-hour anchor: start is exactly on an hour. CeilHour leaves an exact hour alone, so h1 == start;
           FloorHour of an exact-hour end is the end itself, so h2 == end. */
        await using var store = await StoreAsync(OnTheHourAnchor);
        var (h1, h2) = (store.Layout.H1, store.Layout.H2);
        Assert.Equal(store.WindowStart, h1);
        Assert.Equal(store.WindowEnd, h2);

        await SeedAnchorAsync(store);
        await QsAsync(store, ServerA, "OnHourDb", "HH", "0xH", h1.AddSeconds(-1), 5000, 300);
        await QsAsync(store, ServerA, "OnHourDb", "HH", "0xH", h1, 10, 300);
        await QsAsync(store, ServerA, "OnHourDb", "HH", "0xH", h2, 20, 300);
        await store.RefreshAsync();

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabase, relativeWindow: true);
                AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));
        /* the row one second before the start is outside the window; the rows exactly on the start and on the end are inside */
        Assert.Equal(10 + 20, ValueOf(raw, "OnHourDb"), 6);
    }

    private const string PanelByDatabaseAndQueryHash =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\",\"query_hash\"],\"viz\":\"table\"}";

    /// <summary>#11532: a fleet ranked cell over a 24-hour window that ended 6 hours before now, inside the raw route age, takes the route and
    /// returns the raw route's rows, row for row. The rollup is current past the window's end (its ceiling is the anchor's hour), the window
    /// ends inside its last hour, and rows sit after the end: a route that read the middle past the window's end, or the tail past it, would add them.</summary>
    [Fact]
    public async Task AWindowThatEndedHoursAgo_TakesTheRoute_AndMatchesRaw()
    {
        await using var store = await StoreAsync(windowEndsBefore: TimeSpan.FromHours(6));
        var (h1, h2) = (store.Layout.H1, store.Layout.H2);
        Assert.True(store.Through >= h2.AddHours(6), "the rollup's ceiling is hours past the window's end");
        Assert.True(store.WindowEnd > h2 && store.WindowEnd < h2.AddHours(1), "the window ends inside its last hour, so the tail edge is a partial hour");
        Assert.True(store.WindowStart < h1, "the window starts inside an hour, so the head edge is a partial hour");

        await SeedAnchorAsync(store);
        /* head edge on two servers, and a row two hours before the window */
        await QsAsync(store, ServerA, "PastHeadDb", "HPH", "0xPH", h1.AddSeconds(-1), 11, 300);
        await QsAsync(store, ServerB, "PastHeadDb", "HPH", "0xPH", h1.AddMinutes(-10), 13, 300);
        await QsAsync(store, ServerA, "PastBeforeDb", "HPB", "0xPB", h1.AddHours(-2), 7777, 300);
        /* the middle: a group of restart rows only (NULL on both routes), a restart row carrying a delta next to measured rows, a NULL interval */
        await QsAsync(store, ServerA, "PastRestartDb", "HPR", "0xPR", h1.AddHours(2).AddMinutes(5), 777, 0);
        await QsAsync(store, ServerB, "PastRestartDb", "HPR", "0xPR", h1.AddHours(9).AddMinutes(5), 888, 0);
        await QsAsync(store, ServerA, "PastMidDb", "HPM", "0xPM", h1.AddHours(4).AddMinutes(10), 4000, 300);
        await QsAsync(store, ServerA, "PastMidDb", "HPM", "0xPM", h1.AddHours(4).AddMinutes(40), 500, 0);
        await QsAsync(store, ServerB, "PastMidDb", "HPM", "0xPM", h1.AddHours(12).AddMinutes(20), 30, null);
        /* the tail edge: a row on h2, one in the partial last hour, one exactly on the window's end */
        await QsAsync(store, ServerA, "PastTailDb", "HPT", "0xPT", h2, 17, 300);
        await QsAsync(store, ServerA, "PastTailDb", "HPT", "0xPT", h2.AddMinutes(20), 19, 300);
        await QsAsync(store, ServerB, "PastTailDb", "HPT", "0xPT", store.WindowEnd, 23, 300);
        /* after the window's end: one a second past it, one in a rolled-up hour past it */
        await QsAsync(store, ServerA, "PastAfterDb", "HPA", "0xPA", store.WindowEnd.AddSeconds(1), 9000, 300);
        await QsAsync(store, ServerA, "PastAfterDb", "HPA", "0xPA", h2.AddHours(3).AddMinutes(15), 9100, 300);
        await store.RefreshAsync();

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabaseAndQueryHash);
        AssertHybridTaken(hybrid);
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));

        var databases = raw.OfType<JsonObject>().Select(r => r["database_name"]?.GetValue<string>()).ToList();
        Assert.DoesNotContain("PastBeforeDb", databases);
        Assert.DoesNotContain("PastAfterDb", databases);
        Assert.Null(raw.OfType<JsonObject>().Single(r => r["database_name"]?.GetValue<string>() == "PastRestartDb")["value"]);
        Assert.Equal(24 * 1000, ValueOf(raw, "AnchorDb"), 6);
        Assert.Equal(11 + 13, ValueOf(raw, "PastHeadDb"), 6);
        Assert.Equal(4000 + 30, ValueOf(raw, "PastMidDb"), 6);
        Assert.Equal(17 + 19 + 23, ValueOf(raw, "PastTailDb"), 6);
    }

    /// <summary>#10279: a run on the hourly-edges snapshot resolves its scoped names once, in the snapshot's REPEATABLE READ transaction, and
    /// the count guard and the panel statement take the same array. Without the run binding that array to the panel statement, the
    /// statement's own read would resolve the names a second time on the shared connection, and this run would count two lookups.</summary>
    [Fact]
    public async Task AScopedRunOnTheSnapshot_ResolvesItsServerIdsOnce_TheGuardAndThePanelStatementShareThem()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var lookups = 0;
        ComposePanelRunner.BeforeServerIdsLookup.Value = token =>
        {
            Interlocked.Increment(ref lookups);
            return Task.CompletedTask;
        };
        try
        {
            var outcome = await RunAsync(store, PanelByDatabase, ServerA);
            Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
            AssertHybridTaken(outcome.Payload!);
        }
        finally
        {
            ComposePanelRunner.BeforeServerIdsLookup.Value = null;
        }

        Assert.Equal(1, lookups);
    }

    /// <summary>#10279: a fault in the id lookup the snapshot makes abandons the snapshot. The panel opens a fresh connection and reads raw, and
    /// that statement resolves its own ids in its own transaction (a second lookup), so the run still answers, and with the rows the hourly route
    /// gives on a clean run. The fault is injected before the first lookup's statement runs, so it is the same on every run.</summary>
    [Fact]
    public async Task AFaultedIdLookupOnTheSnapshot_AbandonsIt_AndThePanelReadsRawToTheRowsTheHourlyRouteGives()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var clean = await RunAsync(store, PanelByDatabase, ServerA);
        Assert.True(clean.Error is null, $"compose run failed: {clean.Error}");
        AssertHybridTaken(clean.Payload!);

        var lookups = 0;
        ComposePanelRunner.BeforeServerIdsLookup.Value = token =>
            Interlocked.Increment(ref lookups) == 1 ? throw new InvalidOperationException("injected id lookup fault") : Task.CompletedTask;
        ComposeRunOutcome faulted;
        try
        {
            faulted = await RunAsync(store, PanelByDatabase, ServerA);
        }
        finally
        {
            ComposePanelRunner.BeforeServerIdsLookup.Value = null;
        }

        Assert.True(faulted.Error is null, $"compose run failed: {faulted.Error}");
        Assert.DoesNotContain("_interval_hourly", (string)faulted.Payload!["sql"]!, StringComparison.Ordinal);
        Assert.Equal(2, lookups);
        Assert.Equal(hybridRows(clean.Payload!), hybridRows(faulted.Payload!));
    }

    /// <summary>#10279: the count guard of a scoped run on the snapshot counts the rows the panel statement reads, so it takes the resolved ids (its
    /// <c>$3</c> is an <c>int[]</c>) and not the names (a <c>text[]</c>). The count is the guard statements Npgsql ran on the scratch database in
    /// each form, taken with a control command first so a renamed driver tag reads as a failure and not as a silent zero.</summary>
    [Fact]
    public async Task AScopedRunOnTheSnapshot_RunsItsCountGuardOverTheResolvedIds_NotTheNames()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        using (var control = new NpgsqlCommandCounter(store.DatabaseName, "hourly_edges_guard_control"))
        {
            await using var probe = new NpgsqlCommand("SELECT 1 AS hourly_edges_guard_control", store.Connection);
            await probe.ExecuteScalarAsync(store.Ct);
            Assert.True(control.Count == 1,
                $"The Npgsql activity listener counted {control.Count} control commands on '{store.DatabaseName}' instead of 1, so it cannot see the database name or the command text.");
        }

        using var byIds = new NpgsqlCommandCounter(store.DatabaseName, "$3::int[] IS NULL OR");
        using var byNames = new NpgsqlCommandCounter(store.DatabaseName, "$3::text[] IS NULL OR");
        var outcome = await RunAsync(store, PanelByDatabase, ServerA);
        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
        AssertHybridTaken(outcome.Payload!);
        Assert.True(byIds.Count == 1, $"A scoped run on the snapshot ran {byIds.Count} count guards over the resolved ids; it runs one.");
        Assert.True(byNames.Count == 0, $"A scoped run on the snapshot ran {byNames.Count} count guards over the names; it runs none.");
    }


    private const string PanelByDatabaseAndHash =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\",\"query_hash\"],\"viz\":\"table\"}";

    private const string PanelOneHash =
        "{\"source\":\"query_stats\",\"measure\":\"query_worker_us\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"database_name\"],\"viz\":\"table\","
        + "\"filters\":[{\"dimension\":\"query_hash\",\"op\":\"eq\",\"value\":\"HB7\"}]}";

    /// <summary>
    /// #11932: a fleet panel grouped by query hash reads its whole-hour middle by time. The io hourly's hash-led covering indexes hold every column the panel
    /// names, so the planner answered the middle with an Index Only Scan that walks every leaf in hash order, a random read on a cold store. The middle now
    /// names a column no index holds, so no index-only scan is possible. The planner is made to prefer indexes here (sequential and bitmap scans off) so the
    /// small store shows the choice a large one makes by cost: the same statement without the added predicate (the control, the text the route emitted before)
    /// plans an Index Only Scan of a hash covering index, and the statement the route emits plans none. The window holds rollup hours, raw edges and restart
    /// rows, and the rows the panel returns are the rows raw gives and the rows the control statement gives.
    /// </summary>
    [Fact]
    public async Task AFleetHashPanel_ReadsTheMiddleByTime_NotByTheHashCoveringIndex_AndGivesTheRowsRawGives()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        await SeedBulkHashesAsync(store);

        var (hybrid, raw) = await RunBothAsync(store, PanelByDatabaseAndHash);
        AssertHybridTaken(hybrid, TimescaleSupport.QueryStatsIoHourlyView + " AS mid");
        Assert.Equal(raw.ToJsonString(), hybridRows(hybrid));

        var compiled = await CompileHybridAsync(store, PanelByDatabaseAndHash, scope: null);
        const string byTime = "AND mid.sample_count IS NOT NULL ";
        Assert.Contains(byTime, compiled.Sql, StringComparison.Ordinal);
        var control = compiled.Sql.Replace(byTime, "", StringComparison.Ordinal);

        var controlPlan = await ExplainPreferringIndexesAsync(store, control, compiled);
        Assert.True(HasHashCoveringIndexOnlyScan(controlPlan), "the control statement (the text before #11932) walks a hash covering index: " + Summary(controlPlan));
        var plan = await ExplainPreferringIndexesAsync(store, compiled.Sql, compiled);
        Assert.False(HasHashCoveringIndexOnlyScan(plan), "the middle reads no hash covering index: " + Summary(plan));

        Assert.Equal(await RowsAsync(store, control, compiled), await RowsAsync(store, compiled.Sql, compiled));
    }

    /// <summary>
    /// #11932: a panel filtered to one query hash is the read the hash covering index serves, and it keeps it: the statement compiles with no change and its
    /// plan, with the same preference for indexes, still reads a hash covering index. The same panel scoped to one server keeps it too.
    /// </summary>
    [Theory]
    [InlineData(PanelOneHash, null)]
    [InlineData(PanelByDatabaseAndHash, ServerA)]
    public async Task APanelFilteredToOneHash_OrScopedToAServer_KeepsTheHashCoveringIndex(string panel, string? scope)
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        await SeedBulkHashesAsync(store);

        var compiled = await CompileHybridAsync(store, panel, scope);
        Assert.DoesNotContain("sample_count", compiled.Sql, StringComparison.Ordinal);
        var plan = await ExplainPreferringIndexesAsync(store, compiled.Sql, compiled);
        Assert.True(HasHashCoveringIndexOnlyScan(plan), "the narrow read still uses a hash covering index: " + Summary(plan));
    }

    [Fact]
    public async Task Lane11932Experiment()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);
        var h1 = store.Layout.H1;
        await using (var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT $3 + row_number() OVER (), h + (g % 50) * interval '1 minute', sv.id, sv.name, 'Db' || (g % 20), 'HX' || g, '0xS' || g,
       (g * 7 + extract(hour FROM h))::bigint, (g * 13)::bigint, 1 + g % 5, 300
FROM generate_series($1::timestamp, $2::timestamp, interval '1 hour') AS h, generate_series(1, 20000) AS g,
     (VALUES (-47001, 'EdgesServerA'), (-47002, 'EdgesServerB')) AS sv(id, name)", store.Connection))
        {
            insert.CommandTimeout = 600;
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(h1, DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(DateTime.SpecifyKind(store.Layout.H2.AddHours(-1), DateTimeKind.Unspecified));
            insert.Parameters.AddWithValue(Interlocked.Add(ref s_collectionId, 100_000_000));
            await insert.ExecuteNonQueryAsync(store.Ct);
        }

        foreach (var view in new[] { TimescaleSupport.QueryStatsIoHourlyView, IoHourlySampleCounts.QueryStatsView })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", store.Connection) { CommandTimeout = 900 };
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(h1.AddHours(-2), DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(store.Through, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(store.Ct);
        }

        await using (var vacuum = new NpgsqlCommand("VACUUM (ANALYZE)", store.Connection) { CommandTimeout = 600 })
        {
            await vacuum.ExecuteNonQueryAsync(store.Ct);
        }

        var compiled = await CompileHybridAsync(store, PanelByDatabaseAndHash, scope: null);
        var control = compiled.Sql.Replace("AND mid.sample_count IS NOT NULL ", "", StringComparison.Ordinal);
        var lines = new System.Collections.Generic.List<string>();
        var filter = new System.Text.RegularExpressions.Regex(@"(Scan|Heap Fetches|Execution Time|Planning Time|Workers Launched)");
        foreach (var (name, sql) in new[] { ("dev", control), ("mine", compiled.Sql) })
        {
            await using var connection = await store.DataSource.OpenConnectionAsync(store.Ct);
            await using var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection);
            foreach (var parameter in compiled.Parameters)
            {
                explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = parameter.NpgsqlDbType, Value = parameter.Value });
            }

            await using var reader = await explain.ExecuteReaderAsync(store.Ct);
            var taken = 0;
            while (await reader.ReadAsync(store.Ct))
            {
                var line = reader.GetString(0).Trim();
                if (filter.IsMatch(line) && taken++ < 14)
                {
                    lines.Add(name + ": " + line[..Math.Min(150, line.Length)]);
                }
            }
        }

        var times = new System.Collections.Generic.Dictionary<string, System.Collections.Generic.List<long>> { ["dev"] = new(), ["mine"] = new() };
        for (var run = 0; run < 9; run++)
        {
            foreach (var (name, sql) in new[] { ("dev", control), ("mine", compiled.Sql) })
            {
                var watch = System.Diagnostics.Stopwatch.StartNew();
                await RowsAsync(store, sql, compiled);
                times[name].Add(watch.ElapsedMilliseconds);
            }
        }

        foreach (var (name, list) in times)
        {
            lines.Add($"{name} ms: {string.Join(",", list)} median {list.OrderBy(x => x).ElementAt(list.Count / 2)}");
        }

        System.IO.File.WriteAllLines(System.IO.Path.Combine(AppContext.BaseDirectory, "lane11932-out.txt"), lines);
        System.IO.File.WriteAllText(System.IO.Path.Combine(AppContext.BaseDirectory, "lane11932-sql.txt"), compiled.Sql);
    }

    /// <summary>Forty hashes over six middle hours on four databases, the io hourly and its child refreshed, and every table vacuumed and analyzed.</summary>
    private static async Task SeedBulkHashesAsync(Store store)
    {
        var h1 = store.Layout.H1;
        for (var g = 0; g < 40; g++)
        {
            for (var hour = 0; hour < 6; hour++)
            {
                await QsAsync(store, ServerA, "BulkDb" + (g % 4), "HB" + g, "0xB" + g, h1.AddHours(hour).AddMinutes(5 + g % 50), 100 + g, 300);
            }
        }

        await store.RefreshAsync(TimescaleSupport.QueryStatsIoHourlyView);
        await store.RefreshAsync(IoHourlySampleCounts.QueryStatsView);

        /* VACUUM, not only ANALYZE: an index-only scan is costed by the share of heap pages the visibility map marks all-visible, and a freshly
           refreshed chunk has none, so it would plan a plain Index Scan. A closed, vacuumed day (the case #11932 measured) has them all. */
        await using var vacuum = new NpgsqlCommand("VACUUM (ANALYZE)", store.Connection);
        await vacuum.ExecuteNonQueryAsync(store.Ct);
    }

    /// <summary>The hourly-raw-edges statement for a panel, compiled the way the runner compiles it, over the io hourly's candidate.</summary>
    private static async Task<ComposeCompiled> CompileHybridAsync(Store store, string panelJson, string? scope)
    {
        await store.SeedLedgerAsync();
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(store.DataSource, store.Ct);
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, store.Anchor, store.WindowStart, store.WindowEnd, rollups, coverage);
        Assert.NotNull(candidate);
        Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, candidate!.SuccessorView);
        var servers = scope is null ? null : new[] { scope };
        var context = new ComposeRunContext(
            servers, store.WindowStart, store.WindowEnd, ComposeRunContext.NoVariables, rollups, store.Anchor, coverage, ModuleMapMissing: true,
            HourlyEdges: new ComposeHourlyEdgesVerdict(candidate.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, servers, candidate.SuccessorView));
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
        Assert.True(compileError is null, compileError);
        Assert.Equal(ComposeSourceTier.HourlyRawEdges, compiled!.Route.Tier);
        return compiled;
    }

    /// <summary>EXPLAINs <paramref name="sql"/> with <paramref name="compiled"/>'s parameters in a transaction that turns sequential and bitmap scans off
    /// (this session only), so the plan shows which index the planner takes where a store this small would read the heap.</summary>
    private static async Task<string> ExplainPreferringIndexesAsync(Store store, string sql, ComposeCompiled compiled)
    {
        await using var connection = await store.DataSource.OpenConnectionAsync(store.Ct);
        await using var transaction = await connection.BeginTransactionAsync(store.Ct);
        foreach (var setting in new[] { "SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off" })
        {
            await using var set = new NpgsqlCommand(setting, connection, transaction);
            await set.ExecuteNonQueryAsync(store.Ct);
        }

        await using var explain = new NpgsqlCommand("EXPLAIN (FORMAT JSON) " + sql, connection, transaction);
        foreach (var parameter in compiled.Parameters)
        {
            explain.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = parameter.NpgsqlDbType, Value = parameter.Value });
        }

        var plan = (string)(await explain.ExecuteScalarAsync(store.Ct))!;
        await transaction.RollbackAsync(store.Ct);
        return plan;
    }

    /// <summary>The plan's nodes, one per line, as node type, index and relation: what a failed plan assertion prints.</summary>
    private static string Summary(string explainJson)
    {
        using var document = System.Text.Json.JsonDocument.Parse(explainJson);
        var lines = new System.Collections.Generic.List<string>();
        Walk(document.RootElement[0].GetProperty("Plan"), 0);
        return string.Join(" | ", lines);

        void Walk(System.Text.Json.JsonElement node, int depth)
        {
            string Get(string name) => node.TryGetProperty(name, out var value) ? value.ToString() : "";
            lines.Add(depth + ":" + Get("Node Type") + " " + Get("Index Name") + " " + Get("Relation Name"));
            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child, depth + 1);
                }
            }
        }
    }

    /// <summary>Whether the plan holds an Index Only Scan of one of the io hourly's hash covering indexes (<c>ix_query_stats_io_hourly_hash_cov</c>,
    /// <c>ix_query_stats_io_hourly_hash_bucket_cov</c>).</summary>
    private static bool HasHashCoveringIndexOnlyScan(string explainJson)
    {
        using var document = System.Text.Json.JsonDocument.Parse(explainJson);
        return AnyNode(document.RootElement[0].GetProperty("Plan"));

        static bool AnyNode(System.Text.Json.JsonElement node)
        {
            if (node.TryGetProperty("Node Type", out var type) && type.GetString() == "Index Only Scan"
                && node.TryGetProperty("Index Name", out var index) && index.GetString()!.Contains("hash", StringComparison.Ordinal))
            {
                return true;
            }

            return node.TryGetProperty("Plans", out var children) && children.EnumerateArray().Any(AnyNode);
        }
    }


    /* ---- helpers ---- */

    private static string hybridRows(JsonObject payload) => payload["rows"]!.ToJsonString();

    private static void AssertHybridTaken(JsonObject payload, string hybrid = Hybrid) =>
        Assert.Contains(hybrid, (string)payload["sql"]!, StringComparison.Ordinal);

    private static double ValueOf(JsonArray rows, string database)
    {
        var row = rows.OfType<JsonObject>().First(r => r["database_name"]?.GetValue<string>() == database);
        /* the panel answers in its display unit (ms); the seeds are microseconds */
        return row["value"]!.GetValue<double>() * 1000.0;
    }

    /// <summary>#5525: the hourly-plus-raw-edges statement scoped by server id returns the rows the same statement scoped by
    /// <c>server_name</c> returned. The edges route was pinned on text only, and its raw comparison goes through the by-id scope on both
    /// sides, so this runs the route's own SQL both ways on the planted store.</summary>
    [Fact]
    public async Task TheHourlyEdgesRoute_ScopedById_ReturnsTheRowsItReturnedScopedByName()
    {
        await using var store = await StoreAsync();
        await SeedMixedAsync(store);

        var outcome = await RunAsync(store, PanelByDatabase, ServerA);
        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");
        AssertHybridTaken(outcome.Payload!);

        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(store.DataSource, store.Ct);
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(PanelByDatabase)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, store.Anchor, store.WindowStart, store.WindowEnd, rollups, coverage);
        Assert.NotNull(candidate);
        var scope = new[] { ServerA };
        var context = new ComposeRunContext(
            scope, store.WindowStart, store.WindowEnd, ComposeRunContext.NoVariables, rollups, store.Anchor, coverage,
            HourlyEdges: new ComposeHourlyEdgesVerdict(candidate!.SourceTable, candidate.HourStartUtc, candidate.HourEndUtc, scope));
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, context);
        Assert.True(compileError is null, compileError);
        Assert.Contains(Hybrid, compiled!.Sql, StringComparison.Ordinal);

        const string byId = "f.server_id = ANY(ARRAY(SELECT reg.server_id FROM collect.servers AS reg WHERE reg.server_name = ANY($3)))";
        Assert.Contains(byId, compiled.Sql, StringComparison.Ordinal);
        var byName = compiled.Sql.Replace(byId, "f.server_name = ANY($3)", StringComparison.Ordinal);
        Assert.DoesNotContain("collect.servers", byName, StringComparison.Ordinal);

        var idRows = await RowsAsync(store, compiled.Sql, compiled);
        var nameRows = await RowsAsync(store, byName, compiled);
        Assert.NotEmpty(idRows);
        Assert.Equal(nameRows, idRows);
        Assert.Equal(hybridRows(outcome.Payload!), JsonNode.Parse(idRows)!.ToJsonString());
    }

    private static async Task<string> RowsAsync(Store store, string sql, ComposeCompiled compiled)
    {
        await using var connection = await store.DataSource.OpenConnectionAsync(store.Ct);
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = parameter.NpgsqlDbType, Value = parameter.Value });
        }

        var rows = new JsonArray();
        await using var reader = await command.ExecuteReaderAsync(store.Ct);
        while (await reader.ReadAsync(store.Ct))
        {
            var row = new JsonObject();
            for (var i = 0; i < reader.FieldCount; i++)
            {
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : DarlingWebEndpoints.DbValueToJson(reader.GetValue(i));
            }

            rows.Add(row);
        }

        return rows.ToJsonString();
    }

    /// <summary>Runs the panel through the runner and through a raw compile of the same window, and returns both payloads'
    /// rows: the runner's payload, and the raw rows as a JSON array.</summary>
    private static async Task<(JsonObject Hybrid, JsonArray Raw)> RunBothAsync(Store store, string panelJson, string? scope = null, bool relativeWindow = false)
    {
        var outcome = await RunAsync(store, panelJson, scope, relativeWindow);
        Assert.True(outcome.Error is null, $"compose run failed: {outcome.Error}");

        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(store.DataSource, store.Ct);
        var (plan, parseError) = ComposeSpec.TryParsePanel((JsonObject)JsonNode.Parse(panelJson)!, Array.Empty<string>());
        Assert.True(parseError is null, parseError);

        /* the route must have been a candidate for exactly the hours this test computed, or the layout is wrong */
        var candidate = ComposeSourceRouter.HourlyRawEdgesCandidate(plan!, store.Anchor, store.WindowStart, store.WindowEnd, rollups, coverage);
        Assert.NotNull(candidate);
        Assert.Equal(store.Layout.H1, candidate!.HourStartUtc);
        Assert.Equal(store.Layout.H2, candidate.HourEndUtc);

        /* #5811: these stores never create collect.module_map, and the runner finds that and compiles the window-wide module CTE, so
           the raw oracle is compiled for a store without the map too. */
        var rawContext = new ComposeRunContext(scope is null ? null : new[] { scope }, store.WindowStart, store.WindowEnd, ComposeRunContext.NoVariables, rollups, store.Anchor, coverage, ModuleMapMissing: true);
        var (compiled, compileError) = ComposeCompiler.Compile(plan!, rawContext);
        Assert.True(compileError is null, compileError);
        Assert.DoesNotContain("_interval_hourly", compiled!.Sql, StringComparison.Ordinal);

        await using var connection = await store.DataSource.OpenConnectionAsync(store.Ct);
        await using var command = new NpgsqlCommand(compiled.Sql, connection);
        foreach (var parameter in compiled.Parameters)
        {
            command.Parameters.Add(parameter);
        }

        var rows = new JsonArray();
        await using var reader = await command.ExecuteReaderAsync(store.Ct);
        while (await reader.ReadAsync(store.Ct))
        {
            var row = new JsonObject();
            for (var i = 0; i < reader.FieldCount; i++)
            {
                row[reader.GetName(i)] = reader.IsDBNull(i) ? null : DarlingWebEndpoints.DbValueToJson(reader.GetValue(i));
            }

            rows.Add(row);
        }

        Assert.NotEmpty(rows);
        return (outcome.Payload!, rows);
    }

    /// <summary>Runs the panel at the store's anchor. By default the window is the explicit pair; with
    /// <paramref name="relativeWindow"/> the body carries <c>hours = 24</c> instead, and the runner computes the same window
    /// itself (end = the anchor, start = 24 h before it). A scope puts the server name in the body's <c>server</c> field.</summary>
    private static async Task<ComposeRunOutcome> RunAsync(Store store, string panelJson, string? scope = null, bool relativeWindow = false, NpgsqlDataSource? source = null)
    {
        var body = new JsonObject { ["panel"] = JsonNode.Parse(panelJson) };
        if (relativeWindow)
        {
            body["hours"] = 24;
        }
        else
        {
            body["windowStart"] = DateTime.SpecifyKind(store.WindowStart, DateTimeKind.Unspecified).ToString("o", CultureInfo.InvariantCulture);
            body["windowEnd"] = DateTime.SpecifyKind(store.WindowEnd, DateTimeKind.Unspecified).ToString("o", CultureInfo.InvariantCulture);
        }

        if (scope is not null)
        {
            body["server"] = scope;
        }

        /* #4605: the count guard reads the hour ledger, and these facts plant raw rows with direct INSERTs that write none. Right
           before the panel runs, play the writer: recount the ledger from raw over every hour the facts plant into, and move
           counted_since below them (the V164 rung sets it to the next wall-clock hour, after this fixed past anchor). A row a fact
           planted AFTER its refresh is then in the ledger and not in the rollup, as the writer would leave it, so the guard fails. */
        await store.SeedLedgerAsync();
        return await DarlingWebEndpoints.RunComposedPanelAsync(source ?? store.DataSource, body, store.Ct, nowUtc: store.Anchor);
    }

    /// <summary>One non-restart row per hour in [h1, through), on the anchor group, so the successor has a bucket at h1 and a
    /// measured ceiling at the store's through hour: h2 for a window ending at the anchor, the anchor's hour for a window that ended earlier.</summary>
    private static async Task SeedAnchorAsync(Store store)
    {
        for (var h = store.Layout.H1; h < store.Through; h = h.AddHours(1))
        {
            await QsAsync(store, ServerA, "AnchorDb", "HA", "0xA", h.AddMinutes(30), 1000, 300);
        }
    }

    private static async Task QsAsync(Store store, string server, string database, string hash, string handle, DateTime at, long worker, int? interval)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8, 1, $9)", store.Connection);
        insert.Parameters.AddWithValue(Interlocked.Increment(ref s_collectionId));
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue(server == ServerA ? ServerIdA : ServerIdB);
        insert.Parameters.AddWithValue(server);
        insert.Parameters.AddWithValue(database);
        insert.Parameters.AddWithValue(hash);
        insert.Parameters.AddWithValue(handle);
        insert.Parameters.AddWithValue(worker);
        insert.Parameters.AddWithValue(interval is int value ? value : DBNull.Value);
        await insert.ExecuteNonQueryAsync(store.Ct);
    }

    private static async Task ProcAsync(Store store, string server, string database, string objectName, string handle, DateTime at, long workerTime = 1)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.procedure_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, 'dbo', $6, $7, $8, $8, 1, 300)", store.Connection);
        insert.Parameters.AddWithValue(Interlocked.Increment(ref s_collectionId));
        insert.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
        insert.Parameters.AddWithValue(server == ServerA ? ServerIdA : ServerIdB);
        insert.Parameters.AddWithValue(server);
        insert.Parameters.AddWithValue(database);
        insert.Parameters.AddWithValue(objectName);
        insert.Parameters.AddWithValue(handle);
        insert.Parameters.AddWithValue(workerTime);
        await insert.ExecuteNonQueryAsync(store.Ct);
    }

    /// <summary>A store anchored at <paramref name="anchor"/>, the instant the runner takes as now. The window is 24 hours and ends
    /// <paramref name="windowEndsBefore"/> before the anchor (at the anchor by default), and the hours are laid out from the window's end.</summary>
    private static async Task<Store> StoreAsync(DateTime? anchor = null, TimeSpan? windowEndsBefore = null)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #4605 hourly-raw-edges live test.");
        var ct = TestContext.Current.CancellationToken;

        var at = anchor ?? Anchor;
        var windowEnd = at - (windowEndsBefore ?? TimeSpan.Zero);
        var layout = Layout.For(windowEnd);

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        NpgsqlConnection? connection = null;
        NpgsqlDataSource? dataSource = null;
        try
        {
            connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The hourly-raw-edges route reads a continuous aggregate: TimescaleDB is required.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerIdA, ServerA, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerIdB, ServerB, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* a FRESH data source per fact: the rollup and coverage probe is cached per data source */
            dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            return new Store(scratch, connection, dataSource, at, windowEnd, layout, ct);
        }
        catch
        {
            if (dataSource is not null)
            {
                await dataSource.DisposeAsync();
            }

            if (connection is not null)
            {
                await connection.DisposeAsync();
            }

            await scratch.DisposeAsync();
            throw;
        }
    }

    private static DateTime FloorHour(DateTime value) => new(value.Year, value.Month, value.Day, value.Hour, 0, 0, DateTimeKind.Utc);

    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        public Store(ScratchPostgres scratch, NpgsqlConnection connection, NpgsqlDataSource dataSource, DateTime anchor, DateTime windowEnd, Layout layout, CancellationToken ct)
        {
            _scratch = scratch;
            Connection = connection;
            DataSource = dataSource;
            Layout = layout;
            Ct = ct;
            /* the window: 24 h ending at windowEnd (the anchor unless the fact moved it earlier), so the test and the runner bind the same instants */
            Anchor = anchor;
            WindowEnd = windowEnd;
            WindowStart = windowEnd.AddHours(-24);
            Through = FloorHour(anchor);
        }

        /// <summary>The anchor's hour: the aggregate is refreshed up to it, so the rollup's ceiling is this hour. It equals h2 for a window that
        /// ends at the anchor, and is hours past h2 for a window that ended earlier.</summary>
        public DateTime Through { get; }

        public NpgsqlConnection Connection { get; }
        public NpgsqlDataSource DataSource { get; }
        public string ConnectionString => _scratch.ConnectionString;
        public string DatabaseName => _scratch.DatabaseName;
        public DateTime Anchor { get; }
        public Layout Layout { get; }
        public CancellationToken Ct { get; }
        public DateTime WindowStart { get; }
        public DateTime WindowEnd { get; }

        /// <summary>Materializes the successor (or the one named) for every whole hour before h2.</summary>
        public async Task RefreshAsync(string view = TimescaleSupport.QueryStatsIntervalHourlyView)
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", Connection);
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(Layout.H1.AddHours(-2), DateTimeKind.Unspecified));
            refresh.Parameters.AddWithValue(DateTime.SpecifyKind(Through, DateTimeKind.Unspecified));
            await refresh.ExecuteNonQueryAsync(Ct);
        }

        /// <summary>Makes the hour ledger what the collector's writer would have made it for the hours the facts plant into
        /// (<see cref="QueryStatsLedgerSeed.SeedAsync"/>). The scratch database is dropped whole, so the ledger needs no cleanup.</summary>
        public Task SeedLedgerAsync() => QueryStatsLedgerSeed.SeedAsync(Connection, Layout.H1.AddDays(-2), Through.AddDays(2), Ct);

        public async ValueTask DisposeAsync()
        {
            await DataSource.DisposeAsync();
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
