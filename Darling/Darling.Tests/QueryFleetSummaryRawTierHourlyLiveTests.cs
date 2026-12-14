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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10084: <c>get_query_fleet_summary</c>'s plan cache source reads the hourly rollup for the whole hours it holds when the window
/// starts inside the raw tier, and the raw rows only around them: the part of a first hour after a start that is not on the hour, and
/// the rows from the last whole hour the rollup serves to the window's end.
///
/// <para><b>The oracle</b> is the raw-only statement (<see cref="RawOracleSql"/>, the statement a raw-only read runs) with one added
/// line: inside the hours the rollup serves it leaves out the rows with <c>sample_interval_seconds = 0</c>, which the interval-honest
/// rollup never holds. The edges and the tail are unfiltered.</para>
///
/// <para><b>The store</b> holds one hash on three servers. H is an hour boundary 26 hours behind the test clock. Each server has one
/// measured row an hour from H-170 to H-1 (at 5, 25 and 45 minutes past), the second server under a NULL database name, plus the
/// restart rows and boundary rows each test names. The hourly rollups are refreshed up to H-3, so H-3 and H-2 are whole hours only
/// raw holds. Inside-tier windows are 40 hours or less and end at or before H-1, outside-tier windows are 150 hours: both hold for a
/// test clock within a day of the real one, which the tier decision reads.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database (it materializes continuous aggregates the shared fixture must
/// never inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class QueryFleetSummaryRawTierHourlyLiveTests
{
    private const int One = -1008401;
    private const int Two = -1008402;
    private const int Three = -1008403;
    private const string OneName = "a10084-one";
    private const string TwoName = "a10084-two";
    private const string ThreeName = "a10084-three";
    private const string Hash = "0xQ10084";
    private const long UsPerExecution = 1_000;
    private const int SeededHours = 170;
    private const int InsideHours = 30;
    private const int OutsideHours = 150;
    private const string Stamp = "yyyy-MM-ddTHH:mm:ss";

    /// <summary>
    /// The raw-only statement a raw-only read runs, with one added line (the one that names $7 and $8): a row with
    /// <c>sample_interval_seconds = 0</c> is left out when its <c>collection_time</c> is in <c>[$7, $8)</c>, the hours the rollup serves.
    /// </summary>
    private const string RawOracleSql = """
        WITH
        tail AS
        (
            SELECT q.server_id, q.database_name,
                   SUM(q.delta_execution_count) AS executions, SUM(q.delta_worker_time) AS cpu_us, SUM(q.delta_elapsed_time) AS elapsed_us,
                   MIN(date_trunc('hour', q.collection_time)) AS first_hour, MAX(date_trunc('hour', q.collection_time)) AS last_hour
            FROM query_stats AS q
            WHERE q.query_hash = $1
            AND   q.collection_time >= $4
            AND   q.collection_time <= $3
            AND   q.collection_time > $2
            AND   (q.sample_interval_seconds IS DISTINCT FROM 0 OR q.collection_time < $7 OR q.collection_time >= $8)
            GROUP BY q.server_id, q.database_name
        ),
        pairs AS
        (
            SELECT server_id, database_name,
                   COALESCE(SUM(executions), 0)::bigint AS executions, COALESCE(SUM(cpu_us), 0)::bigint AS cpu_us,
                   COALESCE(SUM(elapsed_us), 0)::bigint AS elapsed_us, MIN(first_hour) AS first_hour, MAX(last_hour) AS last_hour
            FROM (SELECT * FROM tail) AS u
            GROUP BY server_id, database_name
        )
        SELECT s.server_name, s.display_name, p.database_name, p.executions, p.cpu_us, p.elapsed_us, p.first_hour, p.last_hour,
               COUNT(*) OVER () AS pairs
        FROM pairs AS p
        JOIN servers AS s ON s.server_id = p.server_id
        WHERE ($6::integer[] IS NULL OR p.server_id = ANY($6))
        ORDER BY p.cpu_us DESC, s.server_name, p.database_name
        LIMIT $5
        """;

    private sealed record FleetRow(string Server, string Database, long Executions, long CpuUs, long ElapsedUs, DateTime First, DateTime Last)
    {
        /// <summary>One line a failure message can show, in the units the tool reports.</summary>
        public string Line => string.Create(CultureInfo.InvariantCulture,
            $"{Server}|{Database}|{Executions}|{Math.Round(CpuUs / 1000.0, 2):R}|{Math.Round(ElapsedUs / 1000.0, 2):R}|{First.ToString(Stamp, CultureInfo.InvariantCulture)}|{Last.ToString(Stamp, CultureInfo.InvariantCulture)}");
    }

    /// <summary>The plan's guards, with no store: each one that fails leaves the raw-only read, and the hours are cut to what the rollup holds.</summary>
    [Fact]
    public void ThePlan_ServesOnlyWholeHoursTheRollupHolds_AndIsNullWhenAGuardFails()
    {
        var t = new DateTime(2026, 3, 10, 0, 0, 0, DateTimeKind.Unspecified);
        static RollupCoverage Coverage(DateTime? legacyFloor, DateTime? successorFloor, DateTime? ceiling)
        {
            var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal);
            if (legacyFloor is DateTime lf) { floors[TimescaleSupport.QueryStatsHourlyView] = lf; }
            if (successorFloor is DateTime sf) { floors[TimescaleSupport.QueryStatsIntervalHourlyView] = sf; }
            if (ceiling is DateTime c) { ceilings[TimescaleSupport.QueryStatsIntervalHourlyView] = c; }
            return new RollupCoverage(floors, new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.All, ceilings);
        }

        /* Start and end off the hour, the rollup built past the end: the first whole hour to the last whole hour. */
        var plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddDays(-9), t.AddHours(30)), t.AddMinutes(20), t.AddHours(24).AddMinutes(40));
        Assert.Equal(t.AddHours(1), plan!.HoursFrom);
        Assert.Equal(t.AddHours(24), plan.HoursTo);

        /* The ceiling below the end, and a floor later than the start: the rollup is read only between them. */
        plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddHours(5), t.AddHours(20)), t, t.AddHours(24));
        Assert.Equal(t.AddHours(5), plan!.HoursFrom);
        Assert.Equal(t.AddHours(20), plan.HoursTo);

        /* Start and end on the hour: the hour that begins at the start is the first one read. */
        plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddDays(-9), t.AddHours(30)), t, t.AddHours(24));
        Assert.Equal(t, plan!.HoursFrom);
        Assert.Equal(t.AddHours(24), plan.HoursTo);

        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, null, t.AddHours(20)), t, t.AddHours(24)));
        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddDays(-9), null), t, t.AddHours(24)));
        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(t.AddDays(-9), t.AddHours(5), t.AddHours(20)), t, t.AddHours(24)));
        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddDays(-9), t.AddHours(30)), t.AddMinutes(20), t.AddMinutes(50)));
        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(Coverage(null, t.AddDays(-9), t.AddHours(1)), t.AddMinutes(20), t.AddHours(24)));
        Assert.Null(DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(RollupCoverage.Unknown, t, t.AddHours(24)));
    }

    /// <summary>
    /// The statement itself against the oracle, at every pair of: start on the hour or not, end on the hour or not, server filter NULL
    /// or set. The tool's hours_back is whole hours, so its start and end are on the hour together. The statement takes each on its own.
    /// </summary>
    [Fact]
    public async Task TheRawTierStatement_ReturnsTheOraclesRows_AtEveryStartAndEndAlignment_AndBothServerFilters()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var coverage = store.Coverage();
            var cases = 0;
            foreach (var startOnHour in new[] { true, false })
            {
                foreach (var endOnHour in new[] { true, false })
                {
                    foreach (var filter in new int[]?[] { null, new[] { One, Three } })
                    {
                        var end = endOnHour ? h.AddHours(-1) : h.AddHours(-2).AddMinutes(30);
                        var start = startOnHour ? h.AddHours(-31) : h.AddHours(-32).AddMinutes(30);
                        var label = $"start on the hour {startOnHour}, end on the hour {endOnHour}, filter {(filter is null ? "none" : "set")}";

                        var plan = DarlingMcpQueryFleetSummaryTools.PlanRawTierHourly(coverage, start, end);
                        Assert.True(plan is not null, $"no hourly plan for {label}");
                        Assert.Equal(h.AddHours(-31), plan!.HoursFrom);
                        Assert.Equal(h.AddHours(-3), plan.HoursTo);
                        Assert.Contains("collect." + TimescaleSupport.QueryStatsIntervalHourlyView + " ", plan.HourlyRelation, StringComparison.Ordinal);

                        foreach (var limit in new[] { 50, 2 })
                        {
                            var (expected, expectedPairs) = await OracleAsync(postgres, start, end, start, plan.HoursFrom, plan.HoursTo, filter, limit, ct);
                            var (actual, actualPairs) = await RunAsync(
                                postgres, DarlingMcpQueryFleetSummaryTools.BuildRawTierSql(plan.HourlyRelation), start, end, plan.HoursTo, filter, limit, ct,
                                plan.HoursFrom);
                            Assert.True(expected.Count > 0, $"the oracle is empty for {label}");
                            Assert.True(expectedPairs == actualPairs, $"{label}, limit {limit}: the oracle counts {expectedPairs} pairs, the statement {actualPairs}");
                            Assert.Equal(expected.Select(r => r.Line).ToArray(), actual.Select(r => r.Line).ToArray());
                            cases++;
                        }

                        /* The seed puts a restart row in each kind of place: the oracle and the statement agree on all of them. */
                        var (all, _) = await OracleAsync(postgres, start, end, start, plan.HoursFrom, plan.HoursTo, filter, 50, ct);
                        Assert.Contains(all, r => r.Server == ThreeName && r.Database == "TailRestart" && r.Executions == 0);
                        Assert.Equal(!startOnHour, all.Any(r => r.Server == ThreeName && r.Database == "HeadRestart"));
                        Assert.Equal(filter is null, all.Any(r => r.Server == TwoName && r.Database == ""));
                    }
                }
            }

            Assert.Equal(16, cases);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The tool against the oracle on a store whose rollup has a measured ceiling, at every pair of: window start inside or outside the
    /// raw tier, start and end on the hour or not, server filter NULL or set. Inside the raw tier the oracle is the raw-only statement
    /// less the restart rows in the hours the rollup serves. Outside it the reply is the hourly tier's: the buckets from the first hour
    /// boundary at or after the start up to the ceiling, then the raw rows after the ceiling.
    /// </summary>
    [Fact]
    public async Task TheTool_WithAMeasuredCeiling_ReturnsTheOraclesRows_InsideAndOutsideTheRawTier()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            var ceiling = h.AddHours(-3);
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var cases = 0;
            foreach (var inside in new[] { true, false })
            {
                foreach (var onHour in new[] { true, false })
                {
                    foreach (var filter in new int[]?[] { null, new[] { One, Three } })
                    {
                        var end = onHour ? h.AddHours(-1) : h.AddHours(-2).AddMinutes(30);
                        var hours = inside ? InsideHours : OutsideHours;
                        var start = end.AddHours(-hours);
                        var firstHour = onHour ? start : start.AddMinutes(30);
                        var label = $"inside the raw tier {inside}, on the hour {onHour}, filter {(filter is null ? "none" : "set")}";

                        /* Outside the raw tier the first bucket read is the one at the first hour boundary, and no raw row before it is read. */
                        var (expected, expectedPairs) = inside
                            ? await OracleAsync(postgres, start, end, start, firstHour, ceiling, filter, 50, ct)
                            : await OracleAsync(postgres, firstHour.AddTicks(-10), end, firstHour.AddTicks(-10), firstHour, ceiling, filter, 50, ct);
                        var reply = await ToolAsync(postgres, end, hours, 50, filter, ct);

                        Assert.Equal("hourly", reply.Source);
                        Assert.True(expectedPairs == reply.Pairs, $"{label}: the oracle counts {expectedPairs} pairs, the tool {reply.Pairs}");
                        Assert.Equal(expected.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray(), reply.Rows.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray());
                        Assert.Equal(reply.Rows.Select(r => r.CpuUs).OrderDescending().ToArray(), reply.Rows.Select(r => r.CpuUs).ToArray());
                        cases++;
                    }
                }
            }

            Assert.Equal(8, cases);

            /* The cap: the two heaviest pairs, and every pair still counted. */
            var cut = await ToolAsync(postgres, h.AddHours(-1), InsideHours, 2, null, ct);
            var (top, topPairs) = await OracleAsync(postgres, h.AddHours(-31), h.AddHours(-1), h.AddHours(-31), h.AddHours(-31), ceiling, null, 2, ct);
            Assert.Equal(top.Select(r => r.Line).ToArray(), cut.Rows.Select(r => r.Line).ToArray());
            Assert.Equal(topPairs, cut.Pairs);
            Assert.True(cut.Pairs > 2, $"the seed holds more than two pairs, the tool counts {cut.Pairs}");
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A store whose rollup has no measured ceiling (it exists and was never refreshed) reads raw only, at every pair of: window start
    /// inside or outside the raw tier, on the hour or not, server filter NULL or set. The oracle's added line is switched off.
    /// </summary>
    [Fact]
    public async Task TheTool_WithNoMeasuredCeiling_ReadsRawOnly()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: false, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var cases = 0;
            foreach (var inside in new[] { true, false })
            {
                foreach (var onHour in new[] { true, false })
                {
                    foreach (var filter in new int[]?[] { null, new[] { One, Three } })
                    {
                        var end = onHour ? h.AddHours(-1) : h.AddHours(-2).AddMinutes(30);
                        var hours = inside ? InsideHours : OutsideHours;
                        var start = end.AddHours(-hours);
                        var label = $"inside the raw tier {inside}, on the hour {onHour}, filter {(filter is null ? "none" : "set")}";

                        var (expected, expectedPairs) = await OracleAsync(postgres, start, end, start, end.AddHours(1), end.AddHours(1), filter, 50, ct);
                        var reply = await ToolAsync(postgres, end, hours, 50, filter, ct);

                        Assert.Equal("raw", reply.Source);
                        Assert.True(expectedPairs == reply.Pairs, $"{label}: the oracle counts {expectedPairs} pairs, the tool {reply.Pairs}");
                        Assert.Equal(expected.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray(), reply.Rows.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray());
                        cases++;
                    }
                }
            }

            Assert.Equal(8, cases);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The red proof, by count. The raw rows of the middle hours are deleted after the rollup is built. A window inside the raw tier still
    /// counts every hour, because those hours are read from the rollup. A raw-only read counts only the hours left at the two ends.
    /// </summary>
    [Fact]
    public async Task AWindowInsideTheRawTier_CountsTheHoursTheRollupHolds_WhenTheirRawRowsAreGone()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await DarlingMcpTestData.ExecAsync(store.Connection, ct,
                "DELETE FROM collect.query_stats WHERE query_hash = $1 AND collection_time >= $2 AND collection_time < $3",
                Hash, h.AddHours(-28), h.AddHours(-6));

            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reply = await ToolAsync(postgres, h.AddHours(-1), InsideHours, 50, null, ct);

            /* 30 hours, one measured row an hour for each server: 10, 20 and 30 executions a row. 22 of the 30 hours have no raw row left. */
            var one = reply.Rows.Single(r => r.Server == OneName && r.Database == "Db");
            Assert.True(one.Executions == 300,
                $"a window inside the raw tier reads the hourly rollup for the whole hours it holds: {OneName} ran 300 executions in the 30 hours, the tool counts {one.Executions} (the raw rows left hold 80)");
            Assert.Equal(600, reply.Rows.Single(r => r.Server == TwoName && r.Database == "").Executions);
            Assert.Equal(900, reply.Rows.Single(r => r.Server == ThreeName && r.Database == "Db").Executions);
            Assert.Equal(300 * UsPerExecution, one.CpuUs);
            Assert.Equal(h.AddHours(-31), one.First);
            Assert.Equal(h.AddHours(-2), one.Last);
            Assert.Equal("hourly", reply.Source);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// What the rollup's row set leaves out, by count: a pair seen only as restart rows in the hours the rollup serves is not listed,
    /// the same pair is listed with 0 executions when one of its restart rows is in a raw edge hour, and first_hour skips an hour of
    /// the rollup that holds only a restart row.
    /// </summary>
    [Fact]
    public async Task RestartRows_AreCountedInTheRawEdges_AndLeftOutOfTheRollupsHours()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);

            /* (H-35, H-5], on the hour: the rollup serves every hour. The pair's two restart rows (20 past H-22 and H-12) are inside it. */
            var middle = await ToolAsync(postgres, h.AddHours(-5), InsideHours, 50, null, ct);
            Assert.DoesNotContain(middle.Rows, r => r.Database == "RestartOnly");
            Assert.True(middle.Pairs == 5, $"five pairs have a measured row in the window, the tool counts {middle.Pairs} (a raw-only read also lists the pairs seen only as restart rows)");
            Assert.Equal(5, middle.Rows.Count);

            /* The pair first seen as a restart row at 15 past H-25, measured at 15 past H-24 and H-23 (7 executions each). */
            var late = middle.Rows.Single(r => r.Server == TwoName && r.Database == "Late");
            Assert.Equal(14, late.Executions);
            Assert.True(late.First == h.AddHours(-24), $"first_hour skips the restart-only hour: expected {h.AddHours(-24):o}, the tool says {late.First:o}");
            Assert.Equal(h.AddHours(-23), late.Last);

            /* (10 past H-22, 10 past H-7]: the restart row at 20 past H-22 is in the partial first hour, read from raw. */
            var edge = await ToolAsync(postgres, h.AddHours(-7).AddMinutes(10), 15, 50, null, ct);
            var listed = edge.Rows.Single(r => r.Server == ThreeName && r.Database == "RestartOnly");
            Assert.Equal(0, listed.Executions);
            Assert.Equal(0, listed.CpuUs);
            Assert.Equal(h.AddHours(-22), listed.First);
            Assert.Equal(h.AddHours(-22), listed.Last);
            Assert.Equal(5, edge.Pairs);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The window edges on the hourly route. A measured row whose collection_time is exactly an hour-aligned start is counted: it is in
    /// the bucket that begins at the start. A raw-only read (the oracle) leaves it out. A row exactly at an hour-aligned end is counted
    /// by both, from the raw rows.
    /// </summary>
    [Fact]
    public async Task ARowExactlyOnAnHourAlignedStart_IsCounted_AndOneExactlyOnTheEnd_IsCounted()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);

            /* (H-40, H-36]: 3 executions exactly at H-40, 5 exactly at H-36, nothing else for this pair. */
            var reply = await ToolAsync(postgres, h.AddHours(-36), 4, 50, null, ct);
            var pair = reply.Rows.Single(r => r.Server == OneName && r.Database == "Edge");
            Assert.True(pair.Executions == 8, $"the rows exactly at the start (3) and exactly at the end (5) are both counted, the tool counts {pair.Executions}");
            Assert.Equal(h.AddHours(-40), pair.First);
            Assert.Equal(h.AddHours(-36), pair.Last);

            var (rawOnly, _) = await OracleAsync(postgres, h.AddHours(-40), h.AddHours(-36), h.AddHours(-40), h.AddHours(-36), h.AddHours(-36), null, 50, ct);
            var rawPair = rawOnly.Single(r => r.Server == OneName && r.Database == "Edge");
            Assert.Equal(5, rawPair.Executions);
            Assert.Equal(h.AddHours(-36), rawPair.First);

            /* Every other pair has no row on a boundary, and equals the raw-only read. */
            Assert.Equal(
                rawOnly.Where(r => r.Database != "Edge").Select(r => r.Line).Order(StringComparer.Ordinal).ToArray(),
                reply.Rows.Where(r => r.Database != "Edge").Select(r => r.Line).Order(StringComparer.Ordinal).ToArray());
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// A window older than the raw tier on a store whose rollup is shallower than its raw rows reads raw only: the tier is raw because the
    /// raw rows reach further back, not because of the window's age, and that read keeps the raw-only statement.
    /// </summary>
    [Fact]
    public async Task AWindowOlderThanTheRawTier_ThatRawReachesFurtherBackThanTheRollup_ReadsRawOnly()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(rollupHours: 100, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            var end = h.AddHours(-1);
            var start = end.AddHours(-OutsideHours);
            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);

            var (expected, expectedPairs) = await OracleAsync(postgres, start, end, start, end.AddHours(1), end.AddHours(1), null, 50, ct);
            var reply = await ToolAsync(postgres, end, OutsideHours, 50, null, ct);
            Assert.Equal("raw", reply.Source);
            Assert.Equal(expectedPairs, reply.Pairs);
            Assert.Equal(expected.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray(), reply.Rows.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray());
            Assert.Equal(150 * 10, reply.Rows.Single(r => r.Server == OneName && r.Database == "Db").Executions);

            /* The same store inside the raw tier reads the rollup: it holds the window's hours. */
            var inside = await ToolAsync(postgres, end, InsideHours, 50, null, ct);
            Assert.Equal("hourly", inside.Source);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The hourly tier by age (a window that starts before the raw tier): the rollup is read below its measured ceiling and the raw rows from
    /// the ceiling on, so a raw row exactly at the ceiling instant is counted once, from raw. The ceiling is H-3, the hour the refresh stops
    /// before, so the rollup holds no bucket for that row. The pair has one row at the ceiling (6 executions) and one half an hour after it (2).
    /// </summary>
    [Fact]
    public async Task ARowExactlyAtTheCeilingInstant_OfAWindowOlderThanTheRawTier_IsCountedOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await InsertMeasuredAsync(store.Connection, h.AddHours(-3), "Ceiling", 6, ct);
            await InsertMeasuredAsync(store.Connection, h.AddHours(-3).AddMinutes(30), "Ceiling", 2, ct);

            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reply = await ToolAsync(postgres, h.AddHours(-1), OutsideHours, 50, null, ct);

            Assert.Equal("hourly", reply.Source);
            var pair = reply.Rows.SingleOrDefault(r => r.Server == OneName && r.Database == "Ceiling");
            var counted = pair is null ? "no row" : pair.Executions.ToString(CultureInfo.InvariantCulture);
            Assert.True(pair is not null && pair.Executions == 8,
                $"a raw row exactly at the hourly rollup's ceiling is read from the raw rows, once: {OneName} ran 8 executions at and after the ceiling, the tool counts {counted} (a row exactly at the ceiling is in neither arm)");
            Assert.Equal(8 * UsPerExecution, pair!.CpuUs);
            Assert.Equal(h.AddHours(-3), pair.First);
            Assert.Equal(h.AddHours(-3), pair.Last);

            /* The rows around it are unchanged: the pair that runs every hour counts its 150 hours once. */
            Assert.Equal(150 * 10, reply.Rows.Single(r => r.Server == OneName && r.Database == "Db").Executions);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The raw-only read (a rollup with no measured ceiling) counts the rows in (start, end]: a row exactly at the start is left out, the row
    /// after it is counted, and a row exactly at the end is counted.
    /// </summary>
    [Fact]
    public async Task TheRawOnlyRead_LeavesOutARowExactlyAtTheStart_AndCountsOneExactlyAtTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeededStore.CreateAsync(SeededHours, refresh: false, ct);
        if (store is null)
        {
            return;
        }

        var bodySucceeded = false;
        try
        {
            var h = store.H;
            await InsertMeasuredAsync(store.Connection, h.AddHours(-31), "StartEdge", 9, ct);
            await InsertMeasuredAsync(store.Connection, h.AddHours(-31).AddMinutes(10), "StartEdge", 2, ct);
            await InsertMeasuredAsync(store.Connection, h.AddHours(-1), "StartEdge", 4, ct);

            await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
            var reply = await ToolAsync(postgres, h.AddHours(-1), InsideHours, 50, null, ct);

            Assert.Equal("raw", reply.Source);
            var pair = reply.Rows.Single(r => r.Server == OneName && r.Database == "StartEdge");
            Assert.True(pair.Executions == 6,
                $"the raw-only read counts (start, end]: the row exactly at the start (9) is left out, the row after it (2) and the row exactly at the end (4) are counted, the tool counts {pair.Executions}");
            Assert.Equal(h.AddHours(-31), pair.First);
            Assert.Equal(h.AddHours(-1), pair.Last);
            bodySucceeded = true;
        }
        finally
        {
            await store.CleanupAsync(bodySucceeded);
        }
    }

    /// <summary>
    /// The red proof for the hole check, by count. A refresh outage leaves hours the hourly rollup lacks while the raw rows still hold them,
    /// and the rollup's ceiling and floor say nothing about them. A window inside the raw tier with such an hour in
    /// <c>[HoursFrom, HoursTo)</c> reads the raw rows alone and counts every hour. The same hole one hour before the window's first hour
    /// leaves the route on the rollup. Cases: the hole in the middle of the range, at its first hour, one hour below its last, and one hour
    /// before it.
    /// </summary>
    [Fact]
    public async Task AWindowInsideTheRawTier_WithAnHourTheRollupLacks_ReadsRawOnly_AndOnlyWhenTheHourIsInTheRange()
    {
        var ct = TestContext.Current.CancellationToken;
        var cases = new (string Label, int From, int To, bool ReadsRaw)[]
        {
            ("six hours in the middle of the range", -20, -14, true),
            ("the first hour of the range", -31, -30, true),
            ("one hour below the last hour of the range", -5, -4, true),
            ("the hour before the range", -32, -31, false),
        };

        foreach (var (label, from, to, readsRaw) in cases)
        {
            await using var store = await SeededStore.CreateAsync(SeededHours, refresh: true, ct, (from, to));
            if (store is null)
            {
                return;
            }

            var bodySucceeded = false;
            try
            {
                var h = store.H;
                var end = h.AddHours(-1);
                var start = end.AddHours(-InsideHours);
                await using var postgres = NpgsqlDataSource.Create(store.ConnectionString);
                var reply = await ToolAsync(postgres, end, InsideHours, 50, null, ct);

                /* 30 hours, one measured row an hour for each server: 10, 20 and 30 executions a row. */
                var one = reply.Rows.Single(r => r.Server == OneName && r.Database == "Db");
                var counted = one.Executions.ToString(CultureInfo.InvariantCulture);
                var lost = readsRaw ? (to - from) * 10 : 0;
                Assert.True(one.Executions == 300,
                    $"{label}: the hourly rollup lacks {to - from} hour(s) of the 30 while the raw rows hold them, and a hole in the range is read from the raw rows: {OneName} ran 300 executions in the 30 hours, the tool counts {counted} (the rollup would leave out {lost})");
                Assert.Equal(readsRaw ? "raw" : "hourly", reply.Source);

                var (expected, expectedPairs) = readsRaw
                    ? await OracleAsync(postgres, start, end, start, end.AddHours(1), end.AddHours(1), null, 50, ct)
                    : await OracleAsync(postgres, start, end, start, start, h.AddHours(-3), null, 50, ct);
                Assert.Equal(expectedPairs, reply.Pairs);
                Assert.Equal(expected.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray(), reply.Rows.Select(r => r.Line).Order(StringComparer.Ordinal).ToArray());
                bodySucceeded = true;
            }
            finally
            {
                await store.CleanupAsync(bodySucceeded);
            }
        }
    }

    /// <summary>One measured row (3600 second interval) for the first server, <paramref name="executions"/> executions at <paramref name="at"/>.</summary>
    private static Task InsertMeasuredAsync(NpgsqlConnection connection, DateTime at, string database, long executions, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                  delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, min_dop, max_dop,
                  query_plan_hash, sample_interval_seconds)
              VALUES ($1, $2, $3, $4, $5, $6, '0xH10084', $7, $8, $9, 100, 100, 1, 1, '0xPLAN10084', 3600)",
            CollectionIdGenerator.Next(), at, One, OneName, database, Hash, executions, executions * UsPerExecution, executions * 2 * UsPerExecution);

    private sealed record ToolReply(string Source, int Pairs, IReadOnlyList<FleetRow> Rows);

    private static string AsOf(DateTime end) => end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);

    /// <summary>The tool's plan cache rows for the <paramref name="hours"/> ending at <paramref name="end"/>, under a web server scope when <paramref name="filter"/> is set.</summary>
    private static async Task<ToolReply> ToolAsync(NpgsqlDataSource postgres, DateTime end, int hours, int limit, int[]? filter, CancellationToken ct)
    {
        Task<string> Read() => DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(postgres, Hash, hours, AsOf(end), limit, ct);
        var json = filter is null ? await Read() : await DarlingServerResolver.ReadWebScopeAsync(filter, Array.Empty<int>(), Read);
        var root = JsonDocument.Parse(json).RootElement;
        Assert.True(root.TryGetProperty("servers", out var servers), json);
        var rows = servers.EnumerateArray()
            .Where(r => r.GetProperty("source").GetString() == DarlingMcpQueryFleetSummaryTools.PlanCacheSource)
            .Select(r => new FleetRow(
                r.GetProperty("server_name").GetString()!, r.GetProperty("database_name").GetString()!, r.GetProperty("execution_count").GetInt64(),
                (long)Math.Round(r.GetProperty("cpu_ms").GetDouble() * 1000), (long)Math.Round(r.GetProperty("elapsed_ms").GetDouble() * 1000),
                DateTime.ParseExact(r.GetProperty("first_hour").GetString()![..19], Stamp, CultureInfo.InvariantCulture),
                DateTime.ParseExact(r.GetProperty("last_hour").GetString()![..19], Stamp, CultureInfo.InvariantCulture)))
            .ToList();
        Assert.Equal(0, root.GetProperty("query_store").GetProperty("rows").GetInt32());
        return new ToolReply(root.GetProperty("source").GetString()!, root.GetProperty("server_database_pairs").GetInt32(), rows);
    }

    /// <summary>The oracle: the raw-only statement over <c>(rawFrom, end]</c> at or after <paramref name="start"/>, less the restart rows in <c>[hoursFrom, hoursTo)</c>.</summary>
    private static Task<(List<FleetRow> Rows, int Pairs)> OracleAsync(
        NpgsqlDataSource postgres, DateTime start, DateTime end, DateTime rawFrom, DateTime hoursFrom, DateTime hoursTo, int[]? filter, int limit, CancellationToken ct) =>
        RunAsync(postgres, RawOracleSql, start, end, rawFrom, filter, limit, ct, hoursFrom, hoursTo);

    /// <summary>Runs a fleet statement: $1 hash, $2 start, $3 end, $4, $5 limit, $6 server filter, then <paramref name="more"/> from $7 on.</summary>
    private static async Task<(List<FleetRow> Rows, int Pairs)> RunAsync(
        NpgsqlDataSource postgres, string sql, DateTime start, DateTime end, DateTime fourth, int[]? filter, int limit, CancellationToken ct, params DateTime[] more)
    {
        await using var command = postgres.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = Hash });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = fourth });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = limit });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Integer, Value = (object?)filter ?? DBNull.Value });
        foreach (var instant in more)
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = instant });
        }

        var rows = new List<FleetRow>();
        var pairs = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new FleetRow(
                reader.GetString(0), reader.IsDBNull(2) ? "" : reader.GetString(2), reader.GetInt64(3), reader.GetInt64(4), reader.GetInt64(5),
                reader.GetDateTime(6), reader.GetDateTime(7)));
            pairs = (int)reader.GetInt64(8);
        }

        return (rows, pairs);
    }

    /// <summary>
    /// A scratch store with the hash seeded on three servers and, when asked, both hourly rollups refreshed from
    /// <c>H - rollupHours</c> up to H-3. The background workers are stopped, so no policy run moves the floor or the ceiling.
    /// </summary>
    private sealed class SeededStore : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        private readonly DateTime _rollupFrom;

        private SeededStore(ScratchPostgres scratch, NpgsqlConnection connection, DateTime h, DateTime rollupFrom)
        {
            _scratch = scratch;
            Connection = connection;
            H = h;
            _rollupFrom = rollupFrom;
        }

        public NpgsqlConnection Connection { get; }

        public string ConnectionString => _scratch.ConnectionString;

        /// <summary>An hour boundary 26 hours behind the test clock: every row and every as_of is in the past of a real clock within a day of it.</summary>
        public DateTime H { get; }

        /// <summary>The coverage the refresh left: both hourly rollups hold buckets from the rollup's first hour and are built up to H-3.</summary>
        public RollupCoverage Coverage() => new(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = _rollupFrom,
                [TimescaleSupport.QueryStatsIntervalHourlyView] = _rollupFrom,
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsHourlyView] = H.AddHours(-3),
                [TimescaleSupport.QueryStatsIntervalHourlyView] = H.AddHours(-3),
            });

        /// <summary>
        /// <paramref name="hole"/>, when set, is the range <c>[H + From, H + To)</c> (hours, negative behind H) the refresh skips: both
        /// hourly rollups hold no bucket there while the raw rows do, and hold every hour on either side up to H-3.
        /// </summary>
        public static async Task<SeededStore?> CreateAsync(int rollupHours, bool refresh, CancellationToken ct, (int From, int To)? hole = null)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live fleet summary raw tier tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            var created = false;
            try
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
                    "The hourly tier needs TimescaleDB: it is the rollup's continuous aggregate.");
                await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

                await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
                {
                    await stop.ExecuteNonQueryAsync(ct);
                }

                await DarlingMcpTestData.RegisterServerAsync(connection, One, OneName, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, Two, TwoName, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, Three, ThreeName, ct);

                var now = LiveClock.Now();
                var h = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-26);
                var first = h.AddHours(-SeededHours);
                var ids = CollectionIdGenerator.Next();
                var batch = 0;

                async Task Rows(DateTime at, int count, int serverId, string serverName, string database, long executions, int intervalSeconds)
                {
                    batch++;
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                              delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, min_dop, max_dop,
                              query_plan_hash, sample_interval_seconds)
                          SELECT $1 + g, $2 + g * INTERVAL '1 hour', $3, $4, NULLIF($5, ''), $6, '0xH10084', $7, $8, $9, 100, 100, 1, 1, '0xPLAN10084', $10
                          FROM generate_series(0, $11) AS g",
                        ids + (batch * 1_000_000L), at, serverId, serverName, database, Hash,
                        executions, executions * UsPerExecution, executions * 2 * UsPerExecution, intervalSeconds, count - 1);
                }

                /* One measured row an hour from H-170 to H-1 for each server, the second under a NULL database name. */
                await Rows(first.AddMinutes(5), SeededHours, One, OneName, "Db", 10, 3600);
                await Rows(first.AddMinutes(25), SeededHours, Two, TwoName, "", 20, 3600);
                await Rows(first.AddMinutes(45), SeededHours, Three, ThreeName, "Db", 30, 3600);
                await Rows(first.AddMinutes(50), SeededHours, One, OneName, "Other", 4, 3600);

                /* Restart rows: zero deltas over a zero interval, as the collector writes them. */
                await Rows(h.AddHours(-16).AddMinutes(55), 1, One, OneName, "Db", 0, 0);
                await Rows(h.AddHours(-22).AddMinutes(20), 1, Three, ThreeName, "RestartOnly", 0, 0);
                await Rows(h.AddHours(-12).AddMinutes(20), 1, Three, ThreeName, "RestartOnly", 0, 0);
                await Rows(h.AddHours(-25).AddMinutes(15), 1, Two, TwoName, "Late", 0, 0);
                await Rows(h.AddHours(-24).AddMinutes(15), 2, Two, TwoName, "Late", 7, 3600);
                await Rows(h.AddHours(-32).AddMinutes(40), 1, Three, ThreeName, "HeadRestart", 0, 0);
                await Rows(h.AddHours(-2).AddMinutes(10), 1, Three, ThreeName, "TailRestart", 0, 0);

                /* Measured rows exactly on an hour boundary. */
                await Rows(h.AddHours(-40), 1, One, OneName, "Edge", 3, 3600);
                await Rows(h.AddHours(-36), 1, One, OneName, "Edge", 5, 3600);

                await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
                var rollupFrom = h.AddHours(-rollupHours);
                if (refresh)
                {
                    var windows = hole is (int holeFrom, int holeTo)
                        ? new[] { (rollupFrom, h.AddHours(holeFrom)), (h.AddHours(holeTo), h.AddHours(-3)) }
                        : new[] { (rollupFrom, h.AddHours(-3)) };
                    foreach (var view in new[] { TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView })
                    {
                        foreach (var (windowStart, windowEnd) in windows)
                        {
                            await using var command = new NpgsqlCommand(
                                $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                            command.Parameters.AddWithValue(windowStart);
                            command.Parameters.AddWithValue(windowEnd);
                            await command.ExecuteNonQueryAsync(ct);
                        }
                    }
                }

                created = true;
                return new SeededStore(scratch, connection, h, rollupFrom);
            }
            finally
            {
                if (!created)
                {
                    await connection.DisposeAsync();
                    await scratch.DisposeAsync();
                }
            }
        }

        public Task CleanupAsync(bool bodySucceeded) =>
            LiveStoreCleanup.RunAsync(ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
            });

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
