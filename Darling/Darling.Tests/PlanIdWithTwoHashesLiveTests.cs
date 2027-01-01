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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10200, #10260: one plan_id can carry two query_plan_hash values (Query Store renumbers its ids after a clear, a restore or a drop and
/// recreate of a same-named database), and the plan regression reads key their plan aggregate by (plan_id, hash): each hash is a plan of its own,
/// costed on its own rows. Query 100's plan 1001 carries one hash in an early interval and another in the last two, and its cheap plan 1002 shares
/// the early hash: the early hash group is both plans' early rows and the late hash group is plan 1001's late rows alone, so the compare sees
/// the late hash's own cost and not a blend of the two hashes. The raw read, the interval-table read and the daily-totals read each return the
/// one regression, the same one on every run. Query 500's plan 5001 alone carries both hashes: a compare of the plan with itself, which a
/// plan_id-grain read could not see. A NULL hash is not a plan to compare (a group of 25 or more executions that is the newest or the cheapest
/// of its query leaves the others compared), and the drill-down names the best plan's force target only when one plan_id names that plan alone.
/// The investigation evidence read shows the newest hash for its bad plan.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class PlanIdWithTwoHashesLiveTests
{
    private const int ServerId = -10200001;
    private const int Runs = 10;

    /// <summary>Day-aligned, so the window's exact start and the daily read's edge are the same instant.</summary>
    private static readonly DateTime TimeRangeStart = new(2026, 9, 10, 10, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime WindowStart = TimeRangeStart.AddDays(-14);

    private static readonly DateTime T0 = TimeRangeStart.Date.AddDays(-9);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// With <paramref name="earlyDailyRowHasNoLastExec"/>, the daily-totals row that carries plan 1001's early hash has no last_exec, as a row
    /// written without a time would: that row never names the plan's hash, so the daily read still picks the newest dated row's hash and
    /// returns what the raw read returns. The raw and interval-table reads drop a row without a last_execution_time in their window filter,
    /// so the daily totals are where a NULL time reaches the pick. With <paramref name="aRowHasNoHash"/>, plan 1001 also has an interval whose
    /// row carries no query_plan_hash: the pick skips it, but its executions and cost still add to the plan's totals in every read.
    /// </summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task TheThreePlanRegressionReads_CostEachHashOnItsOwnRows_OnEveryRun(bool earlyDailyRowHasNoLastExec, bool aRowHasNoHash)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10200 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedAsync(runner, aRowHasNoHash, ct);
        /* Coverage below every seeded row, as a store that has filled for longer than the window would have. */
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        if (earlyDailyRowHasNoLastExec)
        {
            await ExecAsync(connection,
                "UPDATE collect.plan_regression_daily SET last_exec = NULL WHERE server_id = @s AND plan_id = 1001 AND query_plan_hash = '0xPA'", ct);
        }

        var raw = await RawRowsAsync(connection, ct);
        var table = await TableRowsAsync(connection, ct);
        var daily = await DailyRowsAsync(connection, ct);

        /* The one regression is query 100's. Its late hash is a plan of its own, costed on its own 40,000 executions at 1,000 us and not blended
           with plan 1001's 300 executions at 100 us under the early hash, and a row that carries no hash is a group of its own that the compare
           leaves out, so the late hash's cost is 1,000 us with or without it. The early hash's group is both plans' early rows: 600 at 100 us. */
        var row = Assert.Single(raw);
        var columns = row.Split('|');
        Assert.Equal("100", columns[0]);
        Assert.InRange(double.Parse(columns[1], CultureInfo.InvariantCulture), 999.99, 1000.01);
        Assert.InRange(double.Parse(columns[5], CultureInfo.InvariantCulture), 99.99, 100.01);
        Assert.Equal("0xPB", columns[15]);
        Assert.Equal("0xPA", columns[16]);
        /* Plan 1001 carries both hashes and plan 1002 only the early one, so the best plan is plan 1002, the id no other hash group holds; the
           latest plan has only plan 1001 to name. */
        Assert.Equal("1001", columns[10]);
        Assert.Equal("1002", columns[11]);

        Assert.Equal(raw, table);
        Assert.Equal(raw, daily);

        for (var run = 0; run < Runs; run++)
        {
            Assert.Equal(raw, await RawRowsAsync(connection, ct));
            Assert.Equal(raw, await TableRowsAsync(connection, ct));
            Assert.Equal(raw, await DailyRowsAsync(connection, ct));
        }
    }

    [Fact]
    public async Task TheInvestigationRegressionTargets_ShowThePlanIdsNewestHash_WhenItsRowsCarryTwoHashes()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10200 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        /* Query 900, inside the read's one-day lookback: plan 2 is cheap and older, plan 1 carries 0xPA in a cheap early interval and 0xPB
           in a costly later one. Plan 1 is the newest plan, so it is the bad plan, and its hash is the newest row's. */
        var end = T0.AddDays(10);
        var day = end.AddDays(-1);
        await WriteAsync(runner,
        [
            Row("qsC", 900, 1, 9001, day.AddHours(8), day.AddHours(8).AddMinutes(50), 200, 100, "0xPA"),
            Row("qsC", 900, 2, 9002, day.AddHours(9), day.AddHours(9).AddMinutes(50), 200, 100, "0xP2"),
            Row("qsC", 900, 1, 9003, day.AddHours(10), day.AddHours(10).AddMinutes(50), 200, 4000, "0xPB"),
        ], end, ct);
        /* A snapshot of plan 1 with no last_execution_time carries a third hash: it never names the plan's hash, and the read's window filter leaves it out. */
        var (nullContext, nullServer) = Harness();
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            new List<QueryStoreCollector.Row> { Row("qsC", 900, 1, 9004, day.AddHours(11), null, 200, 100, "0xPN") }, nullServer, end, nullContext, ct);

        var sql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, 60, InvestigationEvidenceCapture.RegressionTargetsSql, ct);
        var first = await TargetsAsync(connection, sql, end, ct);
        var target = Assert.Single(first);
        Assert.Equal("2|0xP2|1|0xPB", target);
        for (var run = 0; run < Runs; run++)
        {
            Assert.Equal(first, await TargetsAsync(connection, sql, end, ct));
        }
    }

    /// <summary>
    /// #10260: what the compare names, and the plan_id it names it by. Every query below is a regression from a cheap best hash (100 us) to
    /// an expensive latest hash (1,000 us, 40,000 executions), in database qsA. The three reads return the same rows, and each row is
    /// <c>query|latest cpu|best cpu|latest plan_id|best plan_id|latest hash|best hash</c>.
    /// <list type="bullet">
    /// <item>500: plan 5001 carries both hashes, the cheap one early and the expensive one late. The compare is of two hashes, so it is found,
    /// and both sides name plan 5001: the input check reads that as a plan compared with itself.</item>
    /// <item>510: the best hash ran under plans 5101 (most executions) and 5102, and plan 5101 also carries the latest hash. The best plan is
    /// the plan_id no other hash group holds, 5102, and not the most executed.</item>
    /// <item>520: the latest hash ran under plans 5201 (newest run) and 5202, and plan 5201 also carries the best hash. The latest plan is 5202.</item>
    /// <item>700: the newest group of the query has no query_plan_hash (5,000 executions at 5,000 us). A NULL hash is not a plan to compare,
    /// so the compare is of the two hashes that exist.</item>
    /// <item>710: the cheapest group of the query has no query_plan_hash (3,000 executions at 10 us), left out the same way.</item>
    /// <item>720: the best hash ran under plans 7201 (most executions, which also has an interval with no hash) and 7203. A group with no hash is
    /// not a second plan of plan 7201, so plan 7201 is not shared and the most executed plan, 7201, is the best plan.</item>
    /// </list>
    /// </summary>
    [Fact]
    public async Task TheThreePlanRegressionReads_NameAPlanIdNoOtherHashGroupHolds_AndLeaveANullHashOut()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedDaysAsync(runner,
        [
            (1, 500, 5001, "0xP5C", 600, 100), (9, 500, 5001, "0xP5D", 40000, 1000),
            (1, 510, 5101, "0xP51C", 600, 100), (2, 510, 5102, "0xP51C", 300, 100), (9, 510, 5101, "0xP51D", 40000, 1000),
            (1, 520, 5201, "0xP52C", 600, 100), (7, 520, 5202, "0xP52D", 20000, 1000), (9, 520, 5201, "0xP52D", 20000, 1000),
            (1, 700, 7001, "0xP7A", 600, 100), (9, 700, 7002, "0xP7B", 40000, 1000), (10, 700, 7003, null, 5000, 5000),
            (1, 710, 7101, "0xP71A", 600, 100), (9, 710, 7102, "0xP71B", 40000, 1000), (3, 710, 7103, null, 3000, 10),
            (1, 720, 7201, "0xP72A", 600, 100), (4, 720, 7201, null, 100, 100), (2, 720, 7203, "0xP72A", 300, 100), (9, 720, 7202, "0xP72B", 40000, 1000),
        ], ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        var raw = await RawRowsAsync(connection, ct);
        var table = await TableRowsAsync(connection, ct);
        var daily = await DailyRowsAsync(connection, ct);

        var expected = string.Join("\n",
            "500|1000|100|5001|5001|0xP5D|0xP5C",
            "510|1000|100|5101|5102|0xP51D|0xP51C",
            "520|1000|100|5202|5201|0xP52D|0xP52C",
            "700|1000|100|7002|7001|0xP7B|0xP7A",
            "710|1000|100|7102|7101|0xP71B|0xP71A",
            "720|1000|100|7202|7201|0xP72B|0xP72A");
        Assert.Equal(expected, Summarize(raw));
        Assert.Equal(expected, Summarize(table));
        Assert.Equal(expected, Summarize(daily));
        Assert.Equal(raw, table);
        Assert.Equal(raw, daily);
    }

    /// <summary>
    /// Two hash groups that tie break on the hash in all three reads, as both evidence reads and Lite's cost read do: query 800's two cheapest groups both cost 100 us a call,
    /// and the lower hash (0xC81) is the best; query 810's two newest groups share one last execution, and the higher hash (0xR82) is the latest. Queries 820 and 830 are the
    /// same ties with the plan_ids the other way round: in 800 the best is the lower plan_id and in 820 the higher, in 810 the latest is the higher plan_id and in 830 the
    /// lower. Each winner is seeded second. So an order that follows the plan_id, or the order the rows were written, leaves at least one query's pick wrong. Query 840 is
    /// 820's cheapest tie with a costly latest hash (0x0A9) that sorts before the tied ones, so a route whose rows reach the sort in hash order still has to sort them.
    /// A reversed tie break fails this test on every route; a removed one fails only through the order PostgreSQL happens to give equal sort keys, which it does not
    /// promise, so a removal's failure is not a guarantee.
    /// </summary>
    [Fact]
    public async Task TheThreePlanRegressionReads_BreakATieBetweenTwoHashGroupsOnTheHash()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedDaysAsync(runner,
        [
            (1, 800, 8002, "0xC82", 600, 100), (2, 800, 8001, "0xC81", 600, 100), (9, 800, 8003, "0xL8", 40000, 1000),
            (1, 810, 8103, "0xB81", 600, 100), (9, 810, 8101, "0xR81", 40000, 900), (9, 810, 8102, "0xR82", 40000, 1000),
            (1, 820, 8201, "0xC92", 600, 100), (2, 820, 8202, "0xC91", 600, 100), (9, 820, 8203, "0xL9", 40000, 1000),
            (1, 830, 8303, "0xB83", 600, 100), (9, 830, 8302, "0xR91", 40000, 900), (9, 830, 8301, "0xR92", 40000, 1000),
            (1, 840, 8401, "0xD92", 600, 100), (2, 840, 8402, "0xD91", 600, 100), (9, 840, 8403, "0x0A9", 40000, 1000),
        ], ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        var expected = string.Join("\n",
            "800|1000|100|8003|8001|0xL8|0xC81",
            "810|1000|100|8102|8103|0xR82|0xB81",
            "820|1000|100|8203|8202|0xL9|0xC91",
            "830|1000|100|8301|8303|0xR92|0xB83",
            "840|1000|100|8403|8402|0x0A9|0xD91");
        Assert.Equal(expected, Summarize(await RawRowsAsync(connection, ct)));
        Assert.Equal(expected, Summarize(await TableRowsAsync(connection, ct)));
        Assert.Equal(expected, Summarize(await DailyRowsAsync(connection, ct)));

        /* The drill-down's latest and cheapest break the same ties the same way on each of its routes, so the card names the fact's hashes. */
        static string Hashes(JsonElement r) => string.Join("|",
            r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
            r.GetProperty("latest_plan_hash").GetString(),
            r.GetProperty("best_plan_hash").GetString());
        Assert.NotEmpty(await BuiltDaysAsync(connection, ct));
        foreach (var route in new[] { "raw", "table", "daily" })
        {
            Assert.Equal("800|0xL8|0xC81\n810|0xR82|0xB81\n820|0xL9|0xC91\n830|0xR92|0xB83\n840|0x0A9|0xD91", await DrillDownRowsAsync(postgres, route, [800, 810, 820, 830, 840], ct, Hashes));
        }
    }

    /// <summary>One line per row of a fact read: the query, both costs, both plan_ids and both hashes, ordered by query.</summary>
    private static string Summarize(IEnumerable<string> rows) =>
        string.Join("\n", rows.Select(r => r.Split('|'))
            .OrderBy(c => long.Parse(c[0], CultureInfo.InvariantCulture))
            .Select(c => string.Join("|", c[0],
                Math.Round(double.Parse(c[1], CultureInfo.InvariantCulture), 2).ToString("0.##", CultureInfo.InvariantCulture),
                Math.Round(double.Parse(c[5], CultureInfo.InvariantCulture), 2).ToString("0.##", CultureInfo.InvariantCulture),
                c[10], c[11], c[15], c[16])));

    /// <summary>
    /// #10260: the drill-down names the best plan's force target only when one plan_id names that plan alone, on each of its three routes (the
    /// raw slice, the interval table and the per-day totals). Each query is a regression from a cheap best hash to an expensive latest hash.
    /// Each row below is <c>query|best_plan_id|forceable|withheld reason|shared|best hash</c>.
    /// <list type="bullet">
    /// <item>11: the best hash ran under plan 1101 alone, and plan 1101 also carries the latest hash ({1101}/{1101}): no plan_id names the best
    /// plan by itself, so none is offered and the reason is plan_id_reused.</item>
    /// <item>12: the best hash ran under plans 1201 and 1202, and plan 1201 also carries the latest hash ({1201, 1202}/{1202}): plan 1202.</item>
    /// <item>13: the best hash ran under plan 1309 early and plan 1305 later (an older generation of ids, then a newer one, the ids
    /// renumbered from the start): the id of the newest row, 1305, and not the highest id.</item>
    /// <item>14: the best hash ran under plan 1401 alone, but the plan map holds another hash for plan 1401 now: none is offered, plan_hash_moved.</item>
    /// <item>15: the best hash ran under plan 1501, and an interval of another plan (1503) has no hash and is the cheapest of the query: a group
    /// with no hash is not a plan to compare, so the best hash is still the one of plan 1501.</item>
    /// <item>16: the best hash ran under plan 1601, which has no plan map row: plan 1601.</item>
    /// <item>17: the best hash ran under plan 1701, which also has an interval with no hash: a group with no hash is not a second plan of
    /// plan 1701, so its id is not shared: plan 1701.</item>
    /// <item>18: the best hash ran under plan 1801, whose plan map hash is the same hash in lower case: it has not moved: plan 1801.</item>
    /// </list>
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task TheRegressedQueriesDrillDown_OffersABestPlanIdOnlyWhenOnePlanIdNamesItAlone_OnEveryRoute(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedDaysAsync(runner,
        [
            (1, 11, 1101, "0xB11", 600, 100), (9, 11, 1101, "0xL11", 40000, 1000),
            (1, 12, 1201, "0xB12", 300, 100), (2, 12, 1202, "0xB12", 300, 100), (9, 12, 1201, "0xL12", 40000, 1000),
            (1, 13, 1309, "0xB13", 300, 100), (3, 13, 1305, "0xB13", 300, 100), (9, 13, 1307, "0xL13", 40000, 1000),
            (1, 14, 1401, "0xB14", 600, 100), (9, 14, 1402, "0xL14", 40000, 1000),
            (1, 15, 1501, "0xB15", 600, 100), (5, 15, 1503, null, 100, 10), (9, 15, 1502, "0xL15", 40000, 1000),
            (1, 16, 1601, "0xB16", 600, 100), (9, 16, 1602, "0xL16", 40000, 1000),
            (1, 17, 1701, "0xB17", 600, 100), (5, 17, 1701, null, 100, 200), (9, 17, 1702, "0xL17", 40000, 1000),
            (1, 18, 1801, "0xB18", 600, 100), (9, 18, 1802, "0xL18", 40000, 1000),
        ], ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        /* The plan map: plan 1401 holds another hash than the best plan's, plan 1801 the best plan's own hash in lower case. */
        await InsertMapAsync(connection, 1401, "0xOTHER", ct);
        await InsertMapAsync(connection, 1801, "0xb18", ct);

        if (route == "daily")
        {
            Assert.NotEmpty(await BuiltDaysAsync(connection, ct));
        }

        var first = await DrillDownRowsAsync(postgres, route, [11, 12, 13], ct);
        var second = await DrillDownRowsAsync(postgres, route, [14, 15, 16], ct);
        var third = await DrillDownRowsAsync(postgres, route, [17, 18], ct);
        Assert.Equal(
            string.Join("\n",
                "11|0|False|plan_id_reused|True|0xB11",
                "12|1202|True||True|0xB12",
                "13|1305|True||False|0xB13"),
            first);
        Assert.Equal(
            string.Join("\n",
                "14|0|False|plan_hash_moved|False|0xB14",
                "15|1501|True||False|0xB15",
                "16|1601|True||False|0xB16"),
            second);
        Assert.Equal(
            string.Join("\n",
                "17|1701|True||False|0xB17",
                "18|1801|True||False|0xB18"),
            third);
    }

    /// <summary>
    /// The daily route reads built days from the totals, whose last_exec can be NULL, with no time filter on them (the raw and table routes filter last_execution_time,
    /// so a NULL never reaches them). A hash group whose only time is NULL is the oldest, as in the fact read: query 21's newest plan is 0xM21 (day 9), not 0xN21 (the same day,
    /// its daily row's last_exec NULL).
    /// </summary>
    [Fact]
    public async Task TheDailyDrillDown_TakesAHashGroupWithNoTime_AsTheOldest()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedDaysAsync(runner,
        [
            (1, 21, 2101, "0xB21", 600, 100), (9, 21, 2102, "0xM21", 40000, 800), (9, 21, 2103, "0xN21", 40000, 400),
        ], ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        Assert.NotEmpty(await BuiltDaysAsync(connection, ct));
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily SET last_exec = NULL WHERE server_id = @s AND plan_id = 2103 AND query_plan_hash = '0xN21'", ct);

        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10200-host",
            TimeRangeStart = TimeRangeStart,
            TimeRangeEnd = TimeRangeStart.AddHours(4),
            ServerUtcOffset = TimeSpan.Zero,
            PlanRegressionOffenders = [new PlanRegressionOffender("qsA", 21)],
            PlanRegressionReadsIntervalTable = true,
            PlanRegressionWindowStart = PgFactCollector.PlanRegressionWindowFloor(WindowStart),
        };
        var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };

        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);

        Assert.NotNull(finding.DrillDown);
        Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var raw), "the drill-down returned no regressed_queries");
        var row = Assert.Single(JsonSerializer.SerializeToElement(raw).EnumerateArray());
        Assert.Equal("0xM21", row.GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xB21", row.GetProperty("best_plan_hash").GetString());
    }

    /// <summary>
    /// The force target's three columns for a best hash that has no <c>plan_pick</c> group. plan_dedup and plan_pick read the same <c>plan_pairs</c>, which
    /// the statement computes once, so no rows reach that case; the drill-down's own expressions and join run here over a hand-made <c>top_five</c> and
    /// <c>plan_pick</c>, the rows Lite's <c>PlanIdWithTwoHashesTests</c> runs Lite's through (its first three: Lite has no plan map, so no moved row). A row
    /// with no group is withheld as Lite withholds it: plan_id 0, not forceable, <c>plan_id_unconfirmed</c>, not plan_dedup's id. A group with an id offers
    /// it, and a group with none says why.
    /// </summary>
    [Fact]
    public async Task TheDrillDownTarget_OfABestHashWithNoPlanPickGroup_IsWithheldAsUnconfirmed_AsLitesIs()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10260 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(baseCs!);
        await connection.OpenAsync(ct);
        var sql = @"WITH top_five (database_name, query_id, query_hash, replica_role, best_plan_id) AS
(
    VALUES ('db', 1::bigint, '0xQ1'::text, NULL::text, 901::bigint), ('db', 2, '0xQ2', NULL, 902), ('db', 3, '0xQ3', NULL, 903), ('db', 4, '0xQ4', NULL, 904)
),
plan_pick (database_name, query_id, row_query_hash, replica_role, hash_groups, plan_id, reused) AS
(
    VALUES ('db', 2::bigint, '0xQ2'::text, NULL::text, 1::bigint, 802::bigint, FALSE), ('db', 3, '0xQ3', NULL, 2, NULL, TRUE), ('db', 4, '0xQ4', NULL, 1, NULL, FALSE)
)
SELECT
    t.query_id,
    " + PgDrillDownCollector.RegressedQueriesBestPlanIdSql + @",
    " + PgDrillDownCollector.RegressedQueriesBestPlanForceableSql + @",
    " + PgDrillDownCollector.RegressedQueriesBestPlanWithheldSql + @"
FROM top_five AS t
" + PgDrillDownCollector.RegressedQueriesBestPlanJoin + @"
ORDER BY t.query_id";
        await using var command = new NpgsqlCommand(sql, connection);

        var expected = new[] { "1|0|False|plan_id_unconfirmed", "2|802|True|<null>", "3|0|False|plan_id_reused", "4|0|False|plan_hash_moved" };
        Assert.Equal(expected, await RowsAsync(command, ct));
    }

    /// <summary>The drill-down's rows on <paramref name="route"/>, one line each by query: the force target columns, or <paramref name="format"/>'s line when given.</summary>
    private static async Task<string> DrillDownRowsAsync(NpgsqlDataSource postgres, string route, long[] queries, CancellationToken ct, Func<JsonElement, string>? format = null)
    {
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10200-host",
            TimeRangeStart = TimeRangeStart,
            TimeRangeEnd = TimeRangeStart.AddHours(4),
            ServerUtcOffset = TimeSpan.Zero,
            PlanRegressionOffenders = [.. queries.Select(q => new PlanRegressionOffender("qsA", q))],
            PlanRegressionReadsIntervalTable = route != "raw",
            PlanRegressionWindowStart = route == "daily" ? PgFactCollector.PlanRegressionWindowFloor(WindowStart) : null,
        };
        var finding = new AnalysisFinding
        {
            RootFactKey = "PLAN_REGRESSION",
            StoryPath = "PLAN_REGRESSION",
            PathKeys = ["PLAN_REGRESSION"],
            Severity = 1.0,
        };

        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);

        Assert.NotNull(finding.DrillDown);
        Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var raw), "the drill-down returned no regressed_queries");
        var rows = JsonSerializer.SerializeToElement(raw).EnumerateArray().ToList();
        return string.Join("\n", rows
            .OrderBy(r => r.GetProperty("query_id").GetInt64())
            .Select(r => format is not null ? format(r) : string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_forceable").GetBoolean(),
                r.GetProperty("best_plan_withheld_reason").GetString(),
                r.GetProperty("best_plan_id_shared").GetBoolean(),
                r.GetProperty("best_plan_hash").GetString())));
    }

    private static Task InsertMapAsync(NpgsqlConnection connection, long planId, string planHash, CancellationToken ct) =>
        ExecAsync(connection,
            "INSERT INTO collect.query_store_plan_map (server_id, database_name, plan_id, digest, plan_hash, last_seen) VALUES (@s, 'qsA', @p, @g, @h, @t) "
            + "ON CONFLICT (server_id, database_name, plan_id) DO UPDATE SET plan_hash = EXCLUDED.plan_hash",
            ct, ("p", planId), ("g", new byte[] { 1, 2, 3 }), ("h", planHash), ("t", T0));

    /// <summary>One interval row per entry, each written as the open snapshot and its closed one on its own day at noon: the day (0 is <see cref="T0"/>), the query, the plan, the hash, the executions and the CPU per execution in us.</summary>
    private static async Task SeedDaysAsync(
        DarlingCollectorRunner runner, IReadOnlyList<(int Day, long Query, long Plan, string? Hash, long Executions, long CpuUs)> seeds, CancellationToken ct)
    {
        var interval = 7000L;
        foreach (var perDay in seeds.GroupBy(s => s.Day).OrderBy(g => g.Key))
        {
            var start = T0.AddDays(perDay.Key).AddHours(12);
            var rows = new List<QueryStoreCollector.Row>();
            foreach (var s in perDay)
            {
                interval++;
                rows.Add(Row("qsA", s.Query, s.Plan, interval, start, start.AddMinutes(55), s.Executions, s.CpuUs, s.Hash!));
            }

            await WriteAsync(runner, rows, start.AddMinutes(65), ct);
        }
    }

    /* ---- the seed ---------------------------------------------------------------------------------------- */

    private static QueryStoreCollector.Row Row(
        string database, long queryId, long planId, long intervalId, DateTime first, DateTime? last, long executions, long cpuUs, string hash) => new()
        {
            DatabaseName = database,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first,
            LastExecutionTime = last,
            QueryHash = "0xQ" + queryId.ToString(CultureInfo.InvariantCulture),
            QueryPlanHash = hash,
            ExecutionCount = executions,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = cpuUs * 3,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            ReplicaRole = null,
            RuntimeStatsIntervalId = intervalId,
        };

    private static (CollectorContext Context, ServerRuntime Server) Harness()
    {
        var context = new CollectorContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10200-host",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qsil-10200", Host = "qsil-10200-host" },
            ConnectionString = "Server=qsil-10200-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qsil-10200-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };
        return (context, server);
    }

    /// <summary>Ships each row as an open snapshot and its closed one, one database at a time, the closed one collected at <paramref name="closedCollection"/>.</summary>
    private static async Task WriteAsync(DarlingCollectorRunner runner, IReadOnlyList<QueryStoreCollector.Row> rows, DateTime closedCollection, CancellationToken ct)
    {
        var (context, server) = Harness();
        foreach (var half in new[] { true, false })
        {
            var batch = rows.Select(r => half
                ? Row(r.DatabaseName, r.QueryId, r.PlanId, r.RuntimeStatsIntervalId!.Value, r.FirstExecutionTime!.Value, r.FirstExecutionTime.Value.AddMinutes(25), r.ExecutionCount / 2, r.AvgCpuTimeUs, r.QueryPlanHash!)
                : r).ToList();
            var collectionTime = half ? closedCollection.AddMinutes(-20) : closedCollection;
            foreach (var perDatabase in batch.GroupBy(r => r.DatabaseName))
            {
                await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, perDatabase.ToList(), server, collectionTime, context, ct);
            }
        }
    }

    /// <summary>
    /// Query 100: plan 1001 carries 0xPA on day 1 (300 executions at 100 us) and 0xPB on days 8 and 9 (20,000 a day at 1,000 us), and its cheap
    /// sibling plan 1002 carries 0xPA on day 2. The newest row of plan 1001 names 0xPB, so plan 1001 is the 0xPB group, the newest one,
    /// against plan 1002's 0xPA group. The older hash is on the older intervals, which come first in every read's scan. With
    /// <paramref name="aRowHasNoHash"/>, plan 1001 also has 100 executions at 100 us on day 5 with no query_plan_hash.
    /// </summary>
    private static async Task SeedAsync(DarlingCollectorRunner runner, bool aRowHasNoHash, CancellationToken ct)
    {
        var interval = 5000L;
        for (var day = 0; day < 10; day++)
        {
            var start = T0.AddDays(day).AddHours(12);
            interval++;
            var rows = new List<QueryStoreCollector.Row>();
            if (day == 1) rows.Add(Row("qsA", 100, 1001, interval, start, start.AddMinutes(55), 300, 100, "0xPA"));
            if (day == 2) rows.Add(Row("qsA", 100, 1002, interval, start, start.AddMinutes(55), 300, 100, "0xPA"));
            if (day is 8 or 9) rows.Add(Row("qsA", 100, 1001, interval, start, start.AddMinutes(55), 20000, 1000, "0xPB"));
            if (aRowHasNoHash && day == 5) rows.Add(Row("qsA", 100, 1001, interval, start, start.AddMinutes(55), 100, 100, null!));
            rows.Add(Row("qsB", 300, 3001, interval, start, start.AddMinutes(55), 1000, 50, "0xP3001"));
            await WriteAsync(runner, rows, start.AddMinutes(65), ct);
        }
    }

    /* ---- the reads, bound as the collectors bind them ---------------------------------------------------- */

    private static async Task<List<string>> RawRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        return await RowsAsync(command, ct);
    }

    private static async Task<List<string>> TableRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionTableSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        return await RowsAsync(command, ct);
    }

    private static async Task<List<PlanRegressionDaily.BuiltDay>> BuiltDaysAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var days = new List<PlanRegressionDaily.BuiltDay>();
        await using var command = new NpgsqlCommand(PlanRegressionDaily.BuiltDaysSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionWindowFloor(WindowStart));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            days.Add(new PlanRegressionDaily.BuiltDay(reader.GetFieldValue<DateOnly>(0), reader.IsDBNull(1) ? null : reader.GetDateTime(1)));
        }

        return days;
    }

    private static async Task<List<string>> DailyRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var days = await BuiltDaysAsync(connection, ct);
        var floor = PgFactCollector.PlanRegressionWindowFloor(WindowStart);
        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionDailySql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = days.Select(b => b.Day).ToArray() });
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(floor, days));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor.AddDays(-1));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = days.Select(b => b.ThroughOrDayEnd).ToArray() });
        return await RowsAsync(command, ct);
    }

    /// <summary>The investigation read, bound as the capture binds it: the lookback start, the window start and end, the factor and the row cap. A row is its good plan id and hash and its bad plan id and hash.</summary>
    private static async Task<List<string>> TargetsAsync(NpgsqlConnection connection, string sql, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end - InvestigationEvidenceCapture.RegressionLookback);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end.AddHours(-1));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = InvestigationEvidenceCapture.RegressionFactor });
        command.Parameters.AddWithValue(InvestigationEvidenceCapture.SectionRows);
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        var goodId = reader.GetOrdinal("good_plan_id");
        var goodHash = reader.GetOrdinal("good_plan_hash");
        var badId = reader.GetOrdinal("bad_plan_id");
        var badHash = reader.GetOrdinal("bad_plan_hash");
        while (await reader.ReadAsync(ct))
        {
            rows.Add(string.Join("|", Convert.ToString(reader.GetValue(goodId), CultureInfo.InvariantCulture), reader.GetString(goodHash),
                Convert.ToString(reader.GetValue(badId), CultureInfo.InvariantCulture), reader.GetString(badHash)));
        }

        return rows;
    }

    /// <summary>What the builder does for one whole day: replace the day's rows, then stamp the built row at the sequence read before the build.</summary>
    private static async Task BuildDayAsync(NpgsqlConnection connection, DateOnly day, CancellationToken ct)
    {
        var d = day.ToDateTime(TimeOnly.MinValue);
        await ExecAsync(connection, "INSERT INTO collect.plan_regression_daily_built (server_id, day) VALUES (@s, @d) ON CONFLICT DO NOTHING", ct, ("d", d));
        long seq;
        await using (var read = new NpgsqlCommand("SELECT late_seq FROM collect.plan_regression_daily_built WHERE server_id = @s AND day = @d", connection))
        {
            read.Parameters.AddWithValue("s", ServerId);
            read.Parameters.AddWithValue("d", NpgsqlDbType.Date, day);
            seq = (long)(await read.ExecuteScalarAsync(ct))!;
        }

        await ExecAsync(connection, "DELETE FROM collect.plan_regression_daily WHERE server_id = @s AND day = @d", ct, ("d", d));
        await using (var build = new NpgsqlCommand(PlanRegressionDaily.BuildDaySql, connection))
        {
            build.Parameters.AddWithValue(ServerId);
            build.Parameters.AddWithValue(NpgsqlDbType.Date, day);
            build.Parameters.AddWithValue(NpgsqlDbType.Timestamp, d.AddDays(1));
            build.Parameters.AddWithValue(NpgsqlDbType.Timestamp, d.AddDays(-1));
            build.Parameters.AddWithValue(NpgsqlDbType.Timestamp, d.AddDays(1));
            await build.ExecuteScalarAsync(ct);
        }

        await ExecAsync(connection,
            "UPDATE collect.plan_regression_daily_built SET built_seq = @q::bigint, partial_seq = NULL, built_through = NULL, built_at = @d, source_rows = 0 WHERE server_id = @s AND day = @d",
            ct, ("d", d), ("q", seq));
    }

    private static async Task<List<string>> RowsAsync(NpgsqlCommand command, CancellationToken ct)
    {
        var rows = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new string[reader.FieldCount];
            for (var i = 0; i < reader.FieldCount; i++)
            {
                values[i] = reader.IsDBNull(i)
                    ? "<null>"
                    : Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture) ?? "";
            }

            rows.Add(string.Join("|", values));
        }

        return rows;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params (string Name, object Value)[] parameters)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("s", ServerId);
        foreach (var (name, value) in parameters)
        {
            command.Parameters.AddWithValue(name, value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
