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
using Microsoft.Extensions.Logging.Abstractions;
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
/// and daily routes, and in the regressed-queries drill-down on each. Days built before V330 carry no query_hash. The daily read takes such a
/// row as the statement of its query_id when the read holds one non-NULL hash for that query_id, and as a key of its own otherwise.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class PlanRegressionRenumberedQueryIdLiveTests
{
    private const int ServerId = -10262001;

    /// <summary>Day-aligned, so the window's exact start and the daily read's edge are the same instant.</summary>
    private static readonly DateTime TimeRangeStart = new(2026, 9, 11, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime WindowStart = TimeRangeStart.AddDays(-14);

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
    /// A day built before V330 has no query_hash on its rows. With every day of the read built before the rung, no query_id holds a non-NULL
    /// hash, so NULL is a key of its own: query 200's two statements are one key and pair, as every read paired them before the rung, while the
    /// raw and table reads key them apart. A second case: the builder writes the hash when it builds the day again, and the daily read then
    /// agrees with the other two.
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
    /// The read rule for days built before V330 (#10262). Query 400 is one statement, 0xQD. Days 0 to 8 are NULLed as a build before the rung
    /// left them, and days 9 to 11 carry the hash. "cheap-then-dear": the cheap plan ran on NULL days only and the dear plan on hashed days
    /// only, a regression the table read raises and the daily read must raise too. "cheap-dear-cheap": cheap, then dear, both on NULL days,
    /// then cheap again on hashed days, a resolved regression the table read does not raise and the daily read must not raise either. The
    /// drill-down's daily route lists what its table route lists. Then the builder's own tick runs again: it leaves the NULL days as they are
    /// (they are valid builds), and the daily read still equals the table read.
    /// </summary>
    [Theory]
    [InlineData("cheap-then-dear")]
    [InlineData("cheap-dear-cheap")]
    public async Task DaysBuiltBeforeTheRung_OfAQueryIdWithOneStatementHash_ReadAsThatStatement_SoTheDailyReadEqualsTheTableRead(string shape)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #10262 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        (int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)[] seeds = shape == "cheap-then-dear"
            ? [(1, 400, "0xQD", 4001, "0xD1", 600, 400), (2, 400, "0xQD", 4001, "0xD1", 600, 400),
               (9, 400, "0xQD", 4002, "0xD2", 20000, 1000), (10, 400, "0xQD", 4002, "0xD2", 20000, 1000)]
            : [(1, 400, "0xQD", 4001, "0xD1", 600, 400), (2, 400, "0xQD", 4001, "0xD1", 600, 400),
               (5, 400, "0xQD", 4002, "0xD2", 20000, 1000), (6, 400, "0xQD", 4002, "0xD2", 20000, 1000),
               (9, 400, "0xQD", 4001, "0xD1", 600, 400), (10, 400, "0xQD", 4001, "0xD1", 600, 400)];
        /* Query 300 (0xQC, cheap on days 1 and 2, dear on days 8 and 9) rides along in both shapes: a regression whose days straddle the cut. */
        await SeedAndBuildAsync(connection, postgres, [.. seeds, .. Seeds.Where(x => x.Query == 300)], ct);
        /* The builder's own tick first, so every day carries the builder's own stamps, as a store's days do. */
        await PlanRegressionDaily.RunTickAsync(postgres, TimeRangeStart, NullLogger.Instance, ct);

        await ExecAsync(connection, "UPDATE collect.plan_regression_daily SET query_hash = NULL WHERE server_id = @s AND day < @d", ct, ("d", T0.AddDays(9)));
        const string nullDays = "SELECT count(*) FROM collect.plan_regression_daily WHERE server_id = @s AND query_hash IS NULL";
        var nulls = await ScalarAsync(connection, nullDays, ct);
        Assert.True(nulls > 0, "no day was left without its statement hash");
        Assert.Equal(nulls, await ScalarAsync(connection, "SELECT count(*) FROM collect.plan_regression_daily WHERE server_id = @s AND day < '" + T0.AddDays(9).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + "'::date", ct));

        var table = await FactRowsAsync(connection, "table", ct);
        Assert.Equal(shape == "cheap-then-dear" ? new[] { "300", "400" } : new[] { "300" }, table.Select(r => r.Split('|')[0]).OrderBy(q => q, StringComparer.Ordinal));

        Assert.Equal(table, await FactRowsAsync(connection, "daily", ct));
        Assert.Equal(await DrillDownRowsAsync(postgres, "table", [300, 400], ct), await DrillDownRowsAsync(postgres, "daily", [300, 400], ct));

        await PlanRegressionDaily.RunTickAsync(postgres, TimeRangeStart, NullLogger.Instance, ct);

        Assert.Equal(nulls, await ScalarAsync(connection, nullDays, ct));
        Assert.Equal(table, await FactRowsAsync(connection, "daily", ct));
    }

    /// <summary>The seed with each statement hash under <paramref name="prefix"/> (0xQA becomes prefix + "A"), or with query 300's statement hash NULL when it is null.</summary>
    private static IReadOnlyList<(int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)> Statements(string? prefix) =>
        [.. Seeds.Select(s => s with { QueryHash = prefix is null && s.Query == 300 ? null : (prefix ?? "0xQ") + s.QueryHash![3..] })];

    private static async Task SeedAndBuildAsync(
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

    private static async Task<List<string>> FactRowsAsync(NpgsqlConnection connection, string route, CancellationToken ct)
    {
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

    /// <summary>The drill-down for <paramref name="queries"/> of database qsA on one route, a line per row: the query, best_plan_id, the best and the latest plan hash.</summary>
    private static async Task<string> DrillDownRowsAsync(NpgsqlDataSource postgres, string route, long[] queries, CancellationToken ct)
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
        var rows = JsonSerializer.SerializeToElement(raw).EnumerateArray().ToList();
        return string.Join("\n", rows
            .OrderBy(r => r.GetProperty("query_id").GetInt64())
            .Select(r => string.Join("|",
                r.GetProperty("query_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_id").GetInt64().ToString(CultureInfo.InvariantCulture),
                r.GetProperty("best_plan_hash").GetString(),
                r.GetProperty("latest_plan_hash").GetString())));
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
