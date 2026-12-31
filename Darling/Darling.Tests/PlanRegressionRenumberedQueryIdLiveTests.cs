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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10262: Query Store numbers its query ids from 1 again after a clear, a restore or a drop and recreate of a same-named database, so one
/// query_id can hold two statements in the window. The plan regression reads key their compare by (database, query_id, query_hash, replica),
/// so the two statements' plans are never two plans of one query. Query 200 holds statement 0xQA (plan 2001, 400 us a call) in the early days
/// and statement 0xQB (plan 2001 again, renumbered, and plan 2002, 1,000 us a call) in the late days: the newer statement is two and a half times
/// as dear, and nothing is raised. Query 300 is one statement (0xQC) with a cheap plan and a dear one: it is raised, on the raw, interval table
/// and daily routes, and in the regressed-queries drill-down on each. Days built before V330 carry no query_hash, a key of its own: their rows
/// are compared with each other only, as one statement, until the builder builds the day again.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class PlanRegressionRenumberedQueryIdLiveTests
{
    internal const int ServerId = -10262001;

    /// <summary>Day-aligned, so the window's exact start and the daily read's edge are the same instant.</summary>
    internal static readonly DateTime TimeRangeStart = new(2026, 9, 11, 0, 0, 0, DateTimeKind.Unspecified);

    internal static readonly DateTime WindowStart = TimeRangeStart.AddDays(-14);

    private static readonly DateTime T0 = TimeRangeStart.AddDays(-10);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The seed: the day (0 is <see cref="T0"/>), the query, its statement hash, the plan, the plan hash, the executions and the CPU per call in us.</summary>
    private static readonly (int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)[] Seeds =
    [
        (1, 200, "0xQA", 2001, "0xA1", 600, 400), (2, 200, "0xQA", 2001, "0xA1", 600, 400),
        (8, 200, "0xQB", 2001, "0xB1", 20000, 1000), (9, 200, "0xQB", 2002, "0xB1", 20000, 1000),
        (1, 300, "0xQC", 3001, "0xC1", 600, 400), (2, 300, "0xQC", 3001, "0xC1", 600, 400),
        (8, 300, "0xQC", 3002, "0xC2", 20000, 1000), (9, 300, "0xQC", 3002, "0xC2", 20000, 1000),
    ];

    [Theory]
    [InlineData("raw", "0xQ")]
    [InlineData("table", "0xQ")]
    [InlineData("daily", "0xQ")]
    [InlineData("raw", null)]
    [InlineData("table", null)]
    [InlineData("daily", null)]
    public async Task ThePlanRegressionFact_TwoStatementsUnderOneRenumberedQueryId_RaiseNothing_AndOneStatementsDearPlanStillRaises(string route, string? statementPrefix)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres, Statements(statementPrefix), ct);

        var rows = await FactRowsAsync(connection, route, ct);

        /* Query 300 alone: its dear plan against its cheap one, 1,000 us against 400 us. Query 200's two statements are two queries of one plan
           hash each, so neither has a pair. With a NULL statement hash on query 300 (statementPrefix null), NULL is its own key and still pairs. */
        var row = Assert.Single(rows);
        var columns = row.Split('|');
        Assert.Equal("300", columns[0]);
        Assert.InRange(double.Parse(columns[1], CultureInfo.InvariantCulture), 999.99, 1000.01);
        Assert.InRange(double.Parse(columns[5], CultureInfo.InvariantCulture), 399.99, 400.01);
        Assert.Equal("3002", columns[10]);
        Assert.Equal("3001", columns[11]);
    }

    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task TheRegressedQueriesDrillDown_TwoStatementsUnderOneRenumberedQueryId_ListNothing_AndOneStatementsDearPlanStillLists(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres, Statements("0xQ"), ct);

        Assert.Equal("300|3001|0xC1|0xC2", await DrillDownRowsAsync(postgres, route, [200, 300], ct));
    }

    /// <summary>
    /// A day built before V330 has no query_hash on its rows. The daily read takes NULL as a key of its own, so over such days query 200's two
    /// statements are one key and pair, as every read paired them before the rung, while the raw and table reads key them apart. The builder
    /// writes the hash when it builds the day again, and the daily read then agrees with the other two.
    /// </summary>
    [Fact]
    public async Task DaysBuiltBeforeTheRung_ReadWithTheStatementUnknown_UntilTheBuilderBuildsThemAgain()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres, Statements("0xQ"), ct);

        /* The builder wrote each row's statement hash. */
        Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily WHERE server_id = @s AND query_hash IS NULL", ct));

        /* The days as a build before the rung left them. */
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily SET query_hash = NULL WHERE server_id = @s", ct);

        var before = await FactRowsAsync(connection, "daily", ct);
        Assert.Equal(["200", "300"], before.Select(r => r.Split('|')[0]).OrderBy(q => q, StringComparer.Ordinal));
        Assert.Equal("300", Assert.Single(await FactRowsAsync(connection, "table", ct)).Split('|')[0]);

        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }

        Assert.Equal(await FactRowsAsync(connection, "table", ct), await FactRowsAsync(connection, "daily", ct));
    }

    /// <summary>
    /// Two statements under one renumbered query_id that both regress: query 500 holds 0xQE (plan 5001 at 400 us, then plan 5002 at 1,000 us)
    /// and then 0xQF (plan 5003 at 400 us, then plan 5004 at 1,200 us). Both dear plans carry one plan hash, 0xX1, so only the statement hash
    /// tells their plan_ids apart. Each statement is its own row, with its own latest and best plan_id, on every route, and the drill-down lists
    /// each with its own best plan.
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task TwoStatementsUnderOneRenumberedQueryId_BothRegressing_AreTwoRows_EachWithItsOwnPlans(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres,
        [
            (1, 500, "0xQE", 5001, "0xE1", 600, 400), (2, 500, "0xQE", 5001, "0xE1", 600, 400),
            (3, 500, "0xQE", 5002, "0xX1", 20000, 1000), (4, 500, "0xQE", 5002, "0xX1", 20000, 1000),
            (7, 500, "0xQF", 5003, "0xF1", 600, 400), (8, 500, "0xQF", 5003, "0xF1", 600, 400),
            (9, 500, "0xQF", 5004, "0xX1", 20000, 1200), (10, 500, "0xQF", 5004, "0xX1", 20000, 1200),
        ], ct);

        /* query, latest plan_id, best plan_id: the dearer statement leads (it lost more CPU). */
        var rows = await FactRowsAsync(connection, route, ct);
        Assert.Equal(["500|5004|5003", "500|5002|5001"], rows.Select(r => r.Split('|')).Select(c => $"{c[0]}|{c[10]}|{c[11]}"));

        Assert.Equal("500|5001|0xE1|0xX1\n500|5003|0xF1|0xX1", string.Join("\n", (await DrillDownRowsAsync(postgres, route, [500], ct)).Split('\n').OrderBy(r => r, StringComparer.Ordinal)));
    }

    /// <summary>
    /// Right after V330 every built day of the window is marked for a rebuild with the statement hash (<c>rehash_due</c>) and stays valid. The builder
    /// rebuilds the newest marked days first, so for a while query 300's late days (its dear plan 3002) carry 0xQC while its early days (its cheap plan
    /// 3001) still carry NULL. The daily reads take every day as built ($3 holds all twelve) and, while any of them is marked, leave the statement hash
    /// out of their grain, as before V330: query 300 keeps its regression, the row the interval table read gives, and query 200's two statements pair
    /// as they did before the rung. Once the last marked day is rebuilt, the daily reads key by statement and equal the interval table read.
    /// </summary>
    [Fact]
    public async Task DaysMarkedByV330_AreReadAsBuilt_AsBeforeTheRung_UntilTheLastOneIsRebuilt_ThenSplitByStatement()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres, Statements("0xQ"), ct);
        var table = await FactRowsAsync(connection, "table", ct);
        Assert.Equal("300", Assert.Single(table).Split('|')[0]);

        /* The days as a build before the rung left them, each marked as the rung marks it. */
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily SET query_hash = NULL WHERE server_id = @s", ct);
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily_built SET rehash_due = true WHERE server_id = @s", ct);

        /* The builder's own build, newest first: the late days get their statement hash and lose the mark. */
        foreach (var day in Enumerable.Range(6, 6).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            Assert.NotNull(await PlanRegressionDaily.BuildDayAsync(connection, ServerId, day, DateTime.UtcNow, ct));
        }

        Assert.Equal(6L, await ScalarAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due", ct));
        Assert.Equal(12, (await BuiltDaysAsync(connection, ct)).Count);

        var during = await FactRowsAsync(connection, "daily", ct);
        Assert.Equal(["200", "300"], during.Select(r => r.Split('|')[0]).OrderBy(q => q, StringComparer.Ordinal));
        /* While a day is marked the daily route reads at the query_id grain, so its row names no statement hash (the last column)
           and is otherwise the table route's row. */
        var tableRow = Assert.Single(table);
        var duringRow = Assert.Single(during, r => r.StartsWith("300|", StringComparison.Ordinal));
        Assert.EndsWith("|0xQC", tableRow, StringComparison.Ordinal);
        Assert.Equal(tableRow[..tableRow.LastIndexOf('|')] + "|<null>", duringRow);
        Assert.Contains("300|3001|0xC1|0xC2", (await DrillDownRowsAsync(postgres, "daily", [200, 300], ct)).Split('\n'));

        foreach (var day in Enumerable.Range(0, 6).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            Assert.NotNull(await PlanRegressionDaily.BuildDayAsync(connection, ServerId, day, DateTime.UtcNow, ct));
        }

        Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily_built WHERE server_id = @s AND rehash_due", ct));
        Assert.Equal(table, await FactRowsAsync(connection, "daily", ct));
        Assert.Equal("300|3001|0xC1|0xC2", await DrillDownRowsAsync(postgres, "daily", [200, 300], ct));
    }

    /// <summary>
    /// The stored statement text is one row per query_id, so after a renumbering it holds the newer statement. Query 500's statement 0xQE regresses
    /// (plan 5001 at 400 us, then plan 5002 at 1,000 us), the Query Store is cleared, and 0xQF runs steadily under the same query_id, whose text the
    /// store now holds. 0xQE's row carries no text, never 0xQF's, in the fact and in the regressed-queries drill-down; with a text row first
    /// compiled before the row's runs, it carries the text in both, whatever hash the text row holds (#14177).
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task AnOlderStatementsRow_UnderARenumberedQueryId_NeverCarriesTheNewerStatementsText(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres,
        [
            (1, 500, "0xQE", 5001, "0xE1", 600, 400), (2, 500, "0xQE", 5001, "0xE1", 600, 400),
            (3, 500, "0xQE", 5002, "0xX1", 20000, 1000), (4, 500, "0xQE", 5002, "0xX1", 20000, 1000),
            (7, 500, "0xQF", 5003, "0xF1", 20000, 400), (8, 500, "0xQF", 5003, "0xF1", 20000, 400),
        ], ct);
        await ExecAsync(connection,
            "INSERT INTO collect.query_store_text (server_id, database_name, query_id, query_sql_text, last_seen, query_hash, first_compiled) VALUES (@s, 'qsA', 500, 'SELECT newer', @t, '0xQF', @c) "
            + "ON CONFLICT (server_id, database_name, query_id) DO UPDATE SET query_sql_text = EXCLUDED.query_sql_text, query_hash = EXCLUDED.query_hash, first_compiled = EXCLUDED.first_compiled",
            ct, ("t", TimeRangeStart), ("c", T0.AddDays(6)));

        var row = Assert.Single(await FactRowsAsync(connection, route, ct)).Split('|');
        Assert.Equal("500|5002|5001|<null>", $"{row[0]}|{row[10]}|{row[11]}|{row[12]}");
        Assert.Equal(["500|0xX1|"], await DrillDownTextsAsync(postgres, route, ct));

        /* A text stored before the store kept first compile times has none: another known hash still means another statement. */
        await ExecAsync(connection, "UPDATE collect.query_store_text SET first_compiled = NULL WHERE server_id = @s", ct);
        row = Assert.Single(await FactRowsAsync(connection, route, ct)).Split('|');
        Assert.Equal("500|5002|5001|<null>", $"{row[0]}|{row[10]}|{row[11]}|{row[12]}");
        Assert.Equal(["500|0xX1|"], await DrillDownTextsAsync(postgres, route, ct));

        await ExecAsync(connection, "UPDATE collect.query_store_text SET first_compiled = @c WHERE server_id = @s", ct, ("c", T0.AddDays(-30)));
        row = Assert.Single(await FactRowsAsync(connection, route, ct)).Split('|');
        Assert.Equal("500|5002|5001|SELECT newer", $"{row[0]}|{row[10]}|{row[11]}|{row[12]}");
        Assert.Equal(["500|0xX1|SELECT newer"], await DrillDownTextsAsync(postgres, route, ct));
    }

    /// <summary>The regressed-queries drill-down for query 500's statement 0xQE of database qsA on one route, as the fact names it: a line per row, the query, the latest plan hash and the text.</summary>
    private static async Task<List<string>> DrillDownTextsAsync(NpgsqlDataSource postgres, string route, CancellationToken ct)
    {
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10262-host",
            TimeRangeStart = TimeRangeStart,
            TimeRangeEnd = TimeRangeStart.AddHours(4),
            ServerUtcOffset = TimeSpan.Zero,
            PlanRegressionOffenders = [new PlanRegressionOffender("qsA", 500, "0xQE")],
            PlanRegressionReadsIntervalTable = route != "raw",
            PlanRegressionWindowStart = route == "daily" ? PgFactCollector.PlanRegressionWindowFloor(WindowStart) : null,
        };
        var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);
        Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var raw), "the drill-down returned no regressed_queries");
        return [.. JsonSerializer.SerializeToElement(raw).EnumerateArray()
            .Select(r => string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("latest_plan_hash").GetString(),
                r.GetProperty("query_text").GetString()))];
    }

    /// <summary>
    /// A real renumbering restarts the plan ids too: query 500's statement 0xQE runs plan 5001 (0xE1, 400 us) then plan 5002 (0xX1, 1,000 us), and
    /// after the clear statement 0xQF runs plan 5001 again (0xF1, 400 us) then plan 5002 again (0xX2, 1,200 us). Each statement is its own row with
    /// its own latest and best plan_id on every route, and the drill-down lists each statement once with its own two plan hashes. The older statement's
    /// best plan_id now stands for the newer statement's plan, so it is never offered as that row's force target.
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task TwoStatementsUnderOneRenumberedQueryId_ReusingThePlanIds_AreTwoRows_AndNoSharedPlanIdIsAForceTarget(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await SeedAndBuildAsync(connection, postgres,
        [
            (1, 500, "0xQE", 5001, "0xE1", 600, 400), (2, 500, "0xQE", 5001, "0xE1", 600, 400),
            (3, 500, "0xQE", 5002, "0xX1", 20000, 1000), (4, 500, "0xQE", 5002, "0xX1", 20000, 1000),
            (7, 500, "0xQF", 5001, "0xF1", 600, 400), (8, 500, "0xQF", 5001, "0xF1", 600, 400),
            (9, 500, "0xQF", 5002, "0xX2", 20000, 1200), (10, 500, "0xQF", 5002, "0xX2", 20000, 1200),
        ], ct);

        /* query, latest plan_id, best plan_id, latest hash, best hash: the dearer statement leads. */
        var rows = await FactRowsAsync(connection, route, ct);
        Assert.Equal(["500|5002|5001|0xX2|0xF1", "500|5002|5001|0xX1|0xE1"], rows.Select(r => r.Split('|')).Select(c => $"{c[0]}|{c[10]}|{c[11]}|{c[15]}|{c[16]}"));

        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10262-host",
            TimeRangeStart = TimeRangeStart,
            TimeRangeEnd = TimeRangeStart.AddHours(4),
            ServerUtcOffset = TimeSpan.Zero,
            PlanRegressionOffenders = [new PlanRegressionOffender("qsA", 500)],
            PlanRegressionReadsIntervalTable = route != "raw",
            PlanRegressionWindowStart = route == "daily" ? PgFactCollector.PlanRegressionWindowFloor(WindowStart) : null,
        };
        var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
        await new PgDrillDownCollector(postgres).EnrichFindingsAsync([finding], context);
        Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var raw), "the drill-down returned no regressed_queries");
        var listed = JsonSerializer.SerializeToElement(raw).EnumerateArray()
            .Select(r => string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_hash").GetString(),
                r.GetProperty("latest_plan_hash").GetString(),
                r.GetProperty("best_plan_forceable").GetBoolean() ? "forceable" : "withheld"))
            .OrderBy(r => r, StringComparer.Ordinal)
            .ToList();
        Assert.Equal(2, listed.Count);
        Assert.Equal("500|0xE1|0xX1|withheld", listed[0]);
        Assert.StartsWith("500|0xF1|0xX2|", listed[1], StringComparison.Ordinal);
    }

    /// <summary>The seed with each statement hash under <paramref name="prefix"/> (0xQA becomes prefix + "A"), or with query 300's statement hash NULL when it is null.</summary>
    internal static IReadOnlyList<(int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)> Statements(string? prefix) =>
        [.. Seeds.Select(s => s with { QueryHash = prefix is null && s.Query == 300 ? null : (prefix ?? "0xQ") + s.QueryHash![3..] })];

    internal static async Task SeedAndBuildAsync(
        NpgsqlConnection connection, NpgsqlDataSource postgres,
        IReadOnlyList<(int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)> seeds, CancellationToken ct)
    {
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var interval = 9000L;
        foreach (var perDay in seeds.GroupBy(s => s.Day).OrderBy(g => g.Key))
        {
            var start = T0.AddDays(perDay.Key).AddHours(12);
            var rows = new List<QueryStoreCollector.Row>();
            foreach (var s in perDay)
            {
                interval++;
                rows.Add(Row(s.Query, s.QueryHash, s.Plan, interval, start, start.AddMinutes(55), s.Executions, s.CpuUs, s.Hash));
            }

            await WriteAsync(runner, rows, start.AddMinutes(65), ct);
        }

        /* Coverage below every seeded row, as a store that has filled for longer than the window would have. */
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))))
        {
            await BuildDayAsync(connection, day, ct);
        }
    }

    private static QueryStoreCollector.Row Row(
        long queryId, string? queryHash, long planId, long intervalId, DateTime first, DateTime? last, long executions, long cpuUs, string hash) => new()
        {
            DatabaseName = "qsA",
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first,
            LastExecutionTime = last,
            QueryHash = queryHash!,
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
            ServerName = "qsil-10262-host",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qsil-10262", Host = "qsil-10262-host" },
            ConnectionString = "Server=qsil-10262-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qsil-10262-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };
        return (context, server);
    }

    /// <summary>Ships each row as an open snapshot and its closed one, the closed one collected at <paramref name="closedCollection"/>.</summary>
    private static async Task WriteAsync(DarlingCollectorRunner runner, IReadOnlyList<QueryStoreCollector.Row> rows, DateTime closedCollection, CancellationToken ct)
    {
        var (context, server) = Harness();
        foreach (var half in new[] { true, false })
        {
            var batch = rows.Select(r => half
                ? Row(r.QueryId, r.QueryHash, r.PlanId, r.RuntimeStatsIntervalId!.Value, r.FirstExecutionTime!.Value, r.FirstExecutionTime.Value.AddMinutes(25), r.ExecutionCount / 2, r.AvgCpuTimeUs, r.QueryPlanHash!)
                : r).ToList();
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, batch, server, half ? closedCollection.AddMinutes(-20) : closedCollection, context, ct);
        }
    }

    /* ---- the reads, bound as the collectors bind them ---------------------------------------------------- */

    internal static async Task<List<string>> FactRowsAsync(NpgsqlConnection connection, string route, CancellationToken ct)
    {
        if (route == "block")
        {
            return await BlockRowsAsync(connection, ct);
        }

        if (route == "daily")
        {
            var days = await BuiltDaysAsync(connection, ct);
            Assert.NotEmpty(days);
            var floor = PgFactCollector.PlanRegressionWindowFloor(WindowStart);
            await using var daily = new NpgsqlCommand(PgFactCollector.PlanRegressionDailySql, connection);
            daily.Parameters.AddWithValue(ServerId);
            daily.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor);
            daily.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = days.Select(b => b.Day).ToArray() });
            daily.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(floor, days));
            daily.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor.AddDays(-1));
            daily.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = days.Select(b => b.ThroughOrDayEnd).ToArray() });
            return await RowsAsync(daily, ct);
        }

        await using var command = new NpgsqlCommand(route == "raw" ? PgFactCollector.PlanRegressionSql : PgFactCollector.PlanRegressionTableSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        if (route == "table")
        {
            command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        }

        return await RowsAsync(command, ct);
    }

    /// <summary>
    /// The fact's daily read over blocks (#9225, #11408): every whole block of the built days summed, then the read bound as the collector binds it, the
    /// blocks it takes in $8 and the built days no block covers in $7. A block is built from the daily rows as they stand, so the hash it stores for a
    /// plan key is the builder's own pick over the key's days.
    /// </summary>
    private static async Task<List<string>> BlockRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var days = await BuiltDaysAsync(connection, ct);
        Assert.NotEmpty(days);
        var floor = PgFactCollector.PlanRegressionWindowFloor(WindowStart);
        foreach (var start in days.Select(d => PlanRegressionBlock.BlockStart(d.Day)).Distinct())
        {
            await PlanRegressionBlock.BuildBlockAsync(connection, ServerId, start, TimeRangeStart, ct);
        }

        List<DateOnly> blocks, leftover;
        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            var valid = await PlanRegressionBlock.ReadValidBlocksAsync(connection, transaction, ServerId, floor, 60, null, _ => false, ct);
            (blocks, leftover) = PlanRegressionBlock.Select(days, valid);
        }

        /* The route is only the block route when a block is taken: the block of the moving query's first days is one of them. */
        Assert.Contains(DateOnly.FromDateTime(T0.AddDays(1)), blocks);

        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionDailyBlocksSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = days.Select(b => b.Day).ToArray() });
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(floor, days));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor.AddDays(-1));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = days.Select(b => b.ThroughOrDayEnd).ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = leftover.ToArray() });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = blocks.ToArray() });
        return await RowsAsync(command, ct);
    }

    /// <summary>The drill-down for <paramref name="queries"/> of database qsA on one route, a line per row: the query, best_plan_id, the best and the latest plan hash.</summary>
    internal static async Task<string> DrillDownRowsAsync(NpgsqlDataSource postgres, string route, long[] queries, CancellationToken ct) =>
        string.Join("\n", (await DrillDownItemsAsync(postgres, route, queries, ct))
            .Select(r => string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_hash").GetString(),
                r.GetProperty("latest_plan_hash").GetString())));

    /// <summary>The drill-down's <c>regressed_queries</c> rows for <paramref name="queries"/> of database qsA on one route, by query id.</summary>
    internal static async Task<List<JsonElement>> DrillDownItemsAsync(NpgsqlDataSource postgres, string route, long[] queries, CancellationToken ct)
    {
        var context = new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "qsil-10262-host",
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
        return [.. JsonSerializer.SerializeToElement(raw).EnumerateArray().OrderBy(r => r.GetProperty("query_id").GetInt64())];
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

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue("s", ServerId);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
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
