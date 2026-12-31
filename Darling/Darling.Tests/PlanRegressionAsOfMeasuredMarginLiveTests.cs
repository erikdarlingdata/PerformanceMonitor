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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11408: a pass anchored at an instant takes a built plan-regression day from its totals when the day closed by the end minus the read's
/// own measured edge margin (<see cref="QueryStoreRegressionBaseline.WholeMarginFor"/>), the margin its late set floors by, and not only when
/// it closed by the end minus <see cref="PlanRegressionDaily.AsOfWholeMargin"/> (27 hours 15 minutes). A server whose Query Store intervals are
/// sixty minutes long measures about four hours, so the day before the end's day, which closed twelve hours before an end at noon, is read
/// from its totals.
///
/// <para>The seed is one query with three plans. A cheap plan ran ten and nine days back. A fast plan (500 us) ran on day D, the day before the end's
/// day, in an interval collected before the end of the day. A costly plan ran in the interval from 11:00 to 12:00 on the end's day: its first
/// snapshot (3000 executions at 5000 us) is collected at 11:30, and its second (7000 at 20000 us) at 12:10, after the end, so the interval table
/// keeps the second and only raw holds the value the end asks for. The fact and the drill-down must report the costly plan at 5000 us and the
/// fast plan as the best, whether D is read from its totals or from the interval table.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates and drops its own database through
   ScratchPostgres. It shares the gap-cache collection with the other tests that read a store through the interval table's gate. */
[Collection("gap-cache-serial")]
public sealed class PlanRegressionAsOfMeasuredMarginLiveTests
{
    private const int ServerId = -11408001;
    private const string Db = "measuredMarginDb";
    private const string ServerName = "measuredmargin11408";
    private const long RegressQuery = 114080;
    private const long FillerQuery = 114089;
    private const long FillerPlanId = 114088;
    private const long CheapPlanId = 114081;
    private const long CostlyPlanId = 114082;
    private const long FastPlanId = 114083;

    private const long CountAtEnd = 3_000;
    private const long CpuAtEndUs = 5_000;
    private const long CountAfterEnd = 7_000;
    private const long CpuAfterEndUs = 20_000;
    private const long CheapCpuUs = 1_000;
    private const long FastCpuUs = 500;
    private const long FastExecutions = 100;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /* The helpers are this class's own, so the class compiles into the build that leaves the Viewer out and runs on Linux. */
    private static async Task ExecAsync(NpgsqlConnection connection, string sql, DateTime? cutoff, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        if (sql.Contains("@server_id", StringComparison.Ordinal))
        {
            command.Parameters.AddWithValue("server_id", ServerId);
        }

        if (cutoff is DateTime c)
        {
            command.Parameters.AddWithValue("cutoff", DateTime.SpecifyKind(c, DateTimeKind.Unspecified));
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        if (sql.Contains("@server_id", StringComparison.Ordinal))
        {
            command.Parameters.AddWithValue("server_id", ServerId);
        }

        var value = await command.ExecuteScalarAsync(ct);
        return value is DBNull ? null : value;
    }

    /// <summary>Successful <c>query_store</c> collection-log rows every five minutes over [from, to], so the gate's cadence check sees a healthy log.</summary>
    private static async Task SeedQueryStoreLogAsync(NpgsqlConnection connection, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
SELECT row_number() OVER (ORDER BY t), @server_id, 'measured-log', 'query_store', t, 'SUCCESS'
FROM generate_series(@from, @to, INTERVAL '5 minutes') AS t", connection);
        command.Parameters.AddWithValue("server_id", ServerId);
        command.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Task ForceFilledSinceAsync(NpgsqlConnection connection, DateTime value, CancellationToken ct) =>
        ExecAsync(connection, "UPDATE collect.query_store_interval_wide_coverage SET filled_since = @cutoff WHERE server_id = @server_id", value, ct);

    private sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }

        /// <summary>The as-of instant: noon of a day two days back, from one clock read.</summary>
        public DateTime End { get; init; }

        /// <summary>The day before the end's day: it closed twelve hours before the end.</summary>
        public DateTime Day => End.Date.AddDays(-1);

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task<Rig> StartAsync(CancellationToken ct)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        var end = now.Date.AddDays(-2).AddHours(12);
        var rig = new Rig { Scratch = scratch, Connection = connection, Postgres = postgres, End = end };

        await ExecAsync(connection, $@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, '{ServerName}', '{ServerName}', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName + "-host", CollectionTime = DateTime.SpecifyKind(now, DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName + "-host" },
            ConnectionString = "Server=" + ServerName + "-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = ServerName + "-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 114_000;
        QueryStoreCollector.Row Row(long planId, DateTime first, DateTime last, long count, long cpuUs, long interval, DateTime intervalStart, long queryId = RegressQuery) => new()
        {
            DatabaseName = Db,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first,
            LastExecutionTime = last,
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + planId.ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = count,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = cpuUs * 2,
            AvgLogicalIoReads = 100,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = interval,
            IntervalStartTimeUtc = intervalStart,
        };

        /* The cheap plan: a few sixty-minute intervals ten and nine days before the end's day, each collected ten minutes after its last execution. */
        foreach (var daysBack in new[] { 10, 9 })
        {
            var last = end.Date.AddDays(-daysBack).AddHours(10);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
                [Row(CheapPlanId, last.AddMinutes(-50), last, 100, CheapCpuUs, ++intervalId, last.AddMinutes(-60))], server,
                DateTime.SpecifyKind(last.AddMinutes(10), DateTimeKind.Unspecified), context, ct);
        }

        /* The interval table is read only when its oldest interval is at or before the read's collection bound (15 days before the pass's start),
           so one interval of another query, with one plan, sits below it. */
        var old = end.Date.AddDays(-16).AddHours(10);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(FillerPlanId, old.AddMinutes(-50), old, 100, CheapCpuUs, ++intervalId, old.AddMinutes(-60), FillerQuery)], server,
            DateTime.SpecifyKind(old.AddMinutes(10), DateTimeKind.Unspecified), context, ct);

        /* The fast plan: the interval from 21:00 to 22:00 on day D, collected at 22:05. Day D holds it, closed and built. */
        var fastLast = rig.Day.AddHours(21).AddMinutes(50);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(FastPlanId, rig.Day.AddHours(21).AddMinutes(10), fastLast, FastExecutions, FastCpuUs, ++intervalId, rig.Day.AddHours(21))], server,
            DateTime.SpecifyKind(rig.Day.AddHours(22).AddMinutes(5), DateTimeKind.Unspecified), context, ct);

        /* The costly plan: the interval from 11:00 to 12:00 on the end's day. Its first snapshot is collected at 11:30, before the end, and its
           second at 12:10, after it. Its first execution (11:05) is inside the four hours fifteen minutes before the end, so the late set holds it. */
        var costlyFirst = end.Date.AddHours(11).AddMinutes(5);
        var costlyInterval = ++intervalId;
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(CostlyPlanId, costlyFirst, end.Date.AddHours(11).AddMinutes(25), CountAtEnd, CpuAtEndUs, costlyInterval, end.Date.AddHours(11))], server,
            DateTime.SpecifyKind(end.Date.AddHours(11).AddMinutes(30), DateTimeKind.Unspecified), context, ct);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(CostlyPlanId, costlyFirst, end.Date.AddHours(11).AddMinutes(55), CountAfterEnd, CpuAfterEndUs, costlyInterval, end.Date.AddHours(11))], server,
            DateTime.SpecifyKind(end.AddMinutes(10), DateTimeKind.Unspecified), context, ct);

        await SeedQueryStoreLogAsync(connection, now.AddDays(-20), now.AddMinutes(-30), ct);
        await ForceFilledSinceAsync(connection, now.AddDays(-20), ct);
        await ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", now.AddDays(-20), ct);

        /* The server's own interval length, captured every six hours back past the oldest day the read reaches. */
        await using (var health = new NpgsqlCommand(@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.c, @server_id, @server_name, @db, 60
FROM generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(c)", connection))
        {
            health.Parameters.AddWithValue("server_id", ServerId);
            health.Parameters.AddWithValue("server_name", ServerName);
            health.Parameters.AddWithValue("db", Db);
            health.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(now.AddDays(-20), DateTimeKind.Unspecified));
            health.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(now.AddHours(1), DateTimeKind.Unspecified));
            await health.ExecuteNonQueryAsync(ct);
        }

        /* Every day from the pass's window floor through D is built, the empty ones too: the live floor's walk over the built days stops at the
           first day that is not built, so a gap below D would set the floor and hide the day cut. */
        var windowFloor = PgFactCollector.PlanRegressionWindowFloor(end.AddHours(-4).AddDays(-PgFactCollector.PlanRegressionWindowDays));
        for (var built = windowFloor; built <= rig.Day; built = built.AddDays(1))
        {
            await PlanRegressionDaily.BuildDayAsync(connection, ServerId, DateOnly.FromDateTime(built), now, ct);
        }

        /* The premise: day D is built, with the fast plan's executions in it. */
        var day = DateOnly.FromDateTime(rig.Day);
        var dayExecs = await ScalarAsync(connection,
            $"SELECT sum(execs) FROM plan_regression_daily WHERE server_id = @server_id AND query_id = {RegressQuery} AND day = DATE '{day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'", ct);
        Assert.Equal(FastExecutions, Convert.ToInt64(dayExecs, CultureInfo.InvariantCulture));
        return rig;
    }

    /// <summary>The pass the collector runs for an anchored read: the fact, then the drill-down over the same context. <c>Floor</c> is the live floor the fact bound.</summary>
    private static async Task<(Dictionary<string, double> Fact, JsonElement Row, DateTime Floor)> RunAsync(Rig rig)
    {
        var bound = new List<DateTime>();
        PgFactCollector.TestOnlyLiveFloorBound.Value = bound.Add;
        try
        {
            var pass = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                TimeRangeStart = rig.End.AddHours(-4),
                TimeRangeEnd = rig.End,
                ServerUtcOffset = TimeSpan.Zero,
                AsOfUtc = rig.End,
            };
            var fact = (await new PgFactCollector(rig.Postgres).CollectFactsAsync(pass)).SingleOrDefault(f => f.Key == "PLAN_REGRESSION");
            Assert.NotNull(fact);
            Assert.Equal(1, fact!.Metadata["offender_count"]);

            var finding = new AnalysisFinding { RootFactKey = "PLAN_REGRESSION", StoryPath = "PLAN_REGRESSION", PathKeys = ["PLAN_REGRESSION"], Severity = 1.0 };
            await new PgDrillDownCollector(rig.Postgres).EnrichFindingsAsync([finding], pass);
            Assert.NotNull(finding.DrillDown);
            Assert.True(finding.DrillDown!.TryGetValue("regressed_queries", out var raw));
            var row = Assert.Single(JsonSerializer.SerializeToElement(raw).EnumerateArray().ToList());
            return (fact.Metadata, row, Assert.Single(bound));
        }
        finally
        {
            PgFactCollector.TestOnlyLiveFloorBound.Value = null;
        }
    }

    private static void AssertReportsTheValueAtTheEnd(Dictionary<string, double> fact, JsonElement row)
    {
        Assert.Equal(RegressQuery, (long)fact["worst_query_id"]);
        Assert.Equal(CpuAtEndUs, fact["latest_cpu_per_exec_us"], 3);
        Assert.Equal(FastCpuUs, fact["best_cpu_per_exec_us"], 3);

        Assert.Equal(RegressQuery, row.GetProperty("query_id").GetInt64());
        Assert.Equal(CpuAtEndUs, row.GetProperty("latest_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(FastCpuUs, row.GetProperty("best_cpu_per_exec_us").GetDouble(), 3);
    }

    /// <summary>
    /// The server reports sixty-minute intervals, so the measured margin is about four hours and day D, which closed twelve hours before the
    /// end, is a whole built day: the first day read live is the end's own day, one interval below its midnight. With the fixed 27 hours 15 minutes
    /// D is the first unbuilt one.
    /// </summary>
    [Fact]
    public async Task WithATrustedIntervalLength_TheDayBeforeTheEndsDayIsReadFromItsTotals()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var (fact, row, floor) = await RunAsync(rig);

        Assert.Equal(rig.End.Date.AddHours(-1), floor);
        AssertReportsTheValueAtTheEnd(fact, row);
    }

    /// <summary>
    /// The rows the fact and the drill-down report from the days taken by the measured margin equal what they report with the fixed margin over
    /// the same store: the server's interval length is removed from the captures, which leaves the fixed margin, and the day D is then read live.
    /// </summary>
    [Fact]
    public async Task TheFactAndTheDrillDown_ReportTheSameRows_AsWithTheFixedMargin()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var measured = await RunAsync(rig);
        Assert.Equal(rig.End.Date.AddHours(-1), measured.Floor);

        await ExecAsync(rig.Connection, "DELETE FROM collect.query_store_health", null, ct);
        var fixedMargin = await RunAsync(rig);
        Assert.True(fixedMargin.Floor < rig.Day, "the fixed margin leaves day D to the live half");

        AssertReportsTheValueAtTheEnd(fixedMargin.Fact, fixedMargin.Row);
        Assert.Equal(
            JsonSerializer.Serialize(fixedMargin.Fact.OrderBy(m => m.Key)),
            JsonSerializer.Serialize(measured.Fact.OrderBy(m => m.Key)));
        Assert.Equal(fixedMargin.Row.GetRawText(), measured.Row.GetRawText());
    }

    /// <summary>
    /// With no capture of the interval length the margin cannot be measured, so the day cut is the fixed margin: the day D (closed twelve hours
    /// before the end) is read live, and the live floor sits a whole day below the first unbuilt day.
    /// </summary>
    [Fact]
    public async Task WithoutATrustedIntervalLength_TheDayCutIsTheFixedMargin()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        await ExecAsync(rig.Connection, "DELETE FROM collect.query_store_health", null, ct);

        var (fact, row, floor) = await RunAsync(rig);

        /* The first unbuilt day under the fixed margin is the first one whose end is past the end less 27 hours 15 minutes: here D, which
           closed at the midnight twelve hours before the end. */
        var wholeBy = rig.End - PlanRegressionDaily.AsOfWholeMargin;
        Assert.True(rig.Day.AddDays(1) > wholeBy);
        Assert.True(rig.Day <= wholeBy);
        Assert.Equal(rig.Day.AddDays(-1), floor);
        AssertReportsTheValueAtTheEnd(fact, row);
    }
}
