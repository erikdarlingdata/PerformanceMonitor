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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11358: an as-of read of get_query_store_regressions took no recent day from the daily totals, so its recent arm hashed every
/// interval of the window from the interval table (a field read of 168 hours took 21 s, 18.6 of them there). It now takes the whole built days
/// that closed by the end minus <see cref="PlanRegressionDaily.AsOfWholeMargin"/> from their totals, and reads only the time after
/// them from the table, with the late set (the intervals whose table row was stored after the end) still applied. The seed holds a regression
/// whose recent rows sit on days that are built, and one interval collected twice around the end, so the table holds its later snapshot and
/// only raw holds the value the end asks for. The answer must equal the raw read at that end and the table read with no recent day.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates and drops its own database through
   ScratchPostgres. It shares the gap-cache collection with the other regressions table tests, because the gate's cadence check
   reads a process-wide cache. */
[Collection("gap-cache-serial")]
public sealed class QueryStoreRegressionsAsOfRecentDaysLiveTests
{
    /* The seed, its rig and these identifiers are shared with QueryStoreRegressionsAsOfRecentDaysViewerLiveTests, which reads the same store through the Viewer.
       That class names the Viewer, so it is left out of the Linux build, and this file stays free of the Viewer to keep these tests there. */
    internal const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    internal const string Db = "qsAsOfDays";
    private const string ServerName = "qsasofdays";
    private const long FillerQuery = 81;
    internal const long RegressQuery = 82;
    private const long LateQuery = 83;
    private const long FullDayQuery = 84;
    private const long OtherDbQuery = 86;
    private const string OtherDb = "qsAsOfDaysB";
    private const int Limit = 500;

    /// <summary>The late interval's execution counts: its snapshot collected before the end, and the later one the table holds.</summary>
    private const long LateCountAtEnd = 400;
    private const long LateCountAfterEnd = 900;

    /// <summary>The full-day interval's execution counts: its snapshot collected before the end, and the later one (collected after it) the table holds.</summary>
    private const long FullDayCountAtEnd = 300;
    private const long FullDayCountAfterEnd = 700;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    internal sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public DateTime Now { get; init; }

        /// <summary>The as-of instant: two days before the seed's clock, so rows were collected after it.</summary>
        public DateTime AsOf { get; init; }

        /// <summary>A full-day rig only: the day whose last execution the full-day interval holds, two days before the end's day.</summary>
        public DateTime FullDay => AsOf.Date.AddDays(-2);

        /// <summary>#11220: a block-aligned rig starts its window on a block start, so the window's first whole days are one aligned block.</summary>
        public DateTime? WindowStartOverride { get; init; }

        public DateTime WindowStart => WindowStartOverride ?? AsOf.AddHours(-168);
        public DateTime BaselineStart => WindowStart.AddHours(-168);

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    /// <param name="ct">The test's token.</param>
    /// <param name="fullDayInterval">#11358: puts the end at 00:30 of a day two days back (from the one clock read), where a day that closes 24 hours
    /// before it is still inside <see cref="PlanRegressionDaily.AsOfWholeMargin"/>, and seeds a full-day interval collected twice around it.</param>
    /// <param name="asOfTimeOfDay">#11358: puts the end at this time of day, two days back, so the day before it closes that long before the end.</param>
    /// <param name="measuredInterval">#11358: stores the server's own interval length (60 minutes), so the read measures an edge margin of four hours fifteen minutes
    /// and not the full 27 hours 15 minutes.</param>
    /// <param name="blockAligned">#11220: starts the window at the block start (<see cref="PlanRegressionBlock.BlockStart"/>) of the day seven days back, so
    /// that day lies seven to ten days back, inside the builder's 14 days, and ends the read six days and four hours later. The baseline arm then holds the whole block that
    /// ends the day before the window, and the recent arm the whole block that starts the window plus one loose day, on any calendar day. A second database carries one more
    /// regression, for the database filter.</param>
    /// <param name="onUtcDayGrid">#11643: no seeded interval straddles a UTC midnight (each row's first execution and interval start are cut at its day's midnight), the
    /// premise of a plan passed <c>onUtcDayGrid: true</c> to <see cref="QueryStoreRegressionBaseline.WithMeasuredHighStart"/>.</param>
    /// <param name="regressPlan">#14284: the plan of the regressed query's run at a time. Null leaves that run out.</param>
    internal static async Task<Rig> StartAsync(
        CancellationToken ct, bool fullDayInterval = false, TimeSpan? asOfTimeOfDay = null, bool measuredInterval = false, bool blockAligned = false, bool onUtcDayGrid = false,
        Func<Rig, DateTime, long?>? regressPlan = null)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11358 live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        var today = DateOnly.FromDateTime(now);
        var blockStart = now.Date.AddDays(PlanRegressionBlock.BlockStart(today.AddDays(-7)).DayNumber - today.DayNumber);
        var asOf = blockAligned ? blockStart.AddDays(6).AddHours(4)
            : fullDayInterval ? now.Date.AddDays(-2).AddMinutes(30)
            : asOfTimeOfDay is TimeSpan timeOfDay ? now.Date.AddDays(-2) + timeOfDay : now.AddDays(-2);
        asOf = asOf.AddTicks(-(asOf.Ticks % TimeSpan.TicksPerSecond));
        var rig = new Rig
        {
            Scratch = scratch, Connection = connection, Postgres = postgres, Now = now, AsOf = asOf, WindowStartOverride = blockAligned ? blockStart : null,
        };

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, $@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES (@server_id, '{ServerName}', '{ServerName}', TRUE, 16, now(), now())
ON CONFLICT (server_id) DO UPDATE SET is_enabled = TRUE;", null, ct);

        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        var context = new CollectorContext { ServerId = ServerId, ServerName = ServerName + "-host", CollectionTime = DateTime.SpecifyKind(rig.Now, DateTimeKind.Utc), Deltas = new CollectorDeltaCalculator() };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = ServerName, Host = ServerName + "-host" },
            ConnectionString = "Server=" + ServerName + "-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = ServerName + "-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };

        long intervalId = 81_000;
        /* #11643: on the UTC day grid (the premise WithMeasuredHighStart's onUtcDayGrid states) Query Store cuts its intervals at UTC midnight, so no row has its
           first execution on the day before its last. The seed's rows begin 50 minutes before their last execution, so for 50 minutes of every six hours of the
           clock (the grid has a row at 00:00 to 00:50) one row straddled a midnight, and the first-day cut, which subtracts only what the baseline's live
           ranges read (they start at that midnight on the grid), counted that row of the window's first day as recent. A grid rig keeps each row inside its day. */
        DateTime Clamped(DateTime value, DateTime lastRun) => onUtcDayGrid && value < lastRun.Date ? lastRun.Date : value;
        QueryStoreCollector.Row Row(long queryId, DateTime lastRun, long count, long cpuUs, long? interval = null, DateTime? first = null, DateTime? intervalStart = null, string? db = null) => new()
        {
            DatabaseName = db ?? Db,
            QueryId = queryId,
            PlanId = queryId + 91,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = first ?? Clamped(lastRun.AddMinutes(-50), lastRun),
            LastExecutionTime = lastRun,
            QueryHash = "0x" + queryId.ToString("X8", CultureInfo.InvariantCulture),
            QueryPlanHash = "0x" + (queryId + 91).ToString("X8", CultureInfo.InvariantCulture),
            QueryText = "SELECT " + queryId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = count,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = cpuUs * 2,
            AvgLogicalIoReads = 100,
            IsForcedPlan = false,
            ForceFailureCount = 0,
            RuntimeStatsIntervalId = interval ?? ++intervalId,
            IntervalStartTimeUtc = intervalStart ?? Clamped(lastRun.AddMinutes(-60), lastRun),
        };

        var rows = new List<QueryStoreCollector.Row>();
        /* #11620: the first row starts 20 days back. A block-aligned rig's baseline starts as far back as 17 days (its window start is up to ten days
           back, its baseline seven more), and the read takes the baseline's built days only when the earliest first execution in the table lies
           QueryStoreIntervalWide.PurgeEdgeMargin (27 hours 15 minutes) before that start, at 20:45 on the day 19 days back. A first row at 19 days plus
           the clock's time of day has its first execution 2 hours 10 minutes after that time of day, so from 18:36 UTC on a day whose window start is ten
           days back it fell inside the margin: the read took no baseline block and the tests found none. The grid is the same six hour grid as before. */
        for (var t = rig.Now.AddDays(-20).AddHours(3); t < rig.Now.AddHours(-1); t = t.AddHours(6))
        {
            /* Nothing within three hours of the end: the late interval below is the only one stored around it. */
            if (Math.Abs((t - rig.AsOf).TotalHours) < 3)
            {
                continue;
            }

            rows.Add(Row(FillerQuery, t, 10, 1_000));
            /* #6781: enough recent runs that the rise adds at least 1 s of CPU (QueryStoreRegressionRules.CostMinAddedCpuMs). */
            var regress = Row(RegressQuery, t, 10, t < rig.WindowStart ? 1_000 : 20_000);
            if (regressPlan is null)
            {
                rows.Add(regress);
            }
            else if (regressPlan(rig, t) is long plan)
            {
                regress.PlanId = plan;
                rows.Add(regress);
            }

            if (blockAligned)
            {
                rows.Add(Row(OtherDbQuery, t, 10, t < rig.WindowStart ? 1_000 : 20_000, db: OtherDb));
            }

            if (t < rig.WindowStart)
            {
                rows.Add(Row(LateQuery, t, 10, 1_000));
                if (fullDayInterval)
                {
                    rows.Add(Row(FullDayQuery, t, 10, 1_000));
                }
            }
        }

        /* One collection per day and side of the end: each batch is collected ten minutes after its last interval. */
        foreach (var batch in rows.GroupBy(r => (r.LastExecutionTime!.Value.Date, After: r.LastExecutionTime!.Value > rig.AsOf)).OrderBy(g => g.Key.Item1).ThenBy(g => g.Key.After))
        {
            var collected = batch.Max(r => r.LastExecutionTime!.Value).AddMinutes(10);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, batch.ToList(), server, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified), context, ct);
        }

        /* One interval, collected twice around the end: the table keeps the second snapshot, which is after the end. Its as-of value is the first. */
        var lateLast = rig.AsOf.AddMinutes(-40);
        var lateInterval = ++intervalId;
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [Row(LateQuery, lateLast, LateCountAtEnd, 20_000, lateInterval)], server,
            DateTime.SpecifyKind(rig.AsOf.AddMinutes(-20), DateTimeKind.Unspecified), context, ct);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, [Row(LateQuery, lateLast, LateCountAfterEnd, 20_000, lateInterval)], server,
            DateTime.SpecifyKind(rig.AsOf.AddMinutes(30), DateTimeKind.Unspecified), context, ct);

        if (fullDayInterval)
        {
            /* #11358: one full-day interval (it starts at the day's midnight) whose executions end on rig.FullDay at 23:50. Its snapshot 1 is
               collected at 23:00, before the end. Its snapshot 2 is collected at 01:00 two days later, after the end (a collector catching up),
               so the table keeps snapshot 2 and only raw holds the value the end asks for. Its first execution (22:00) is after
               collection_time - PurgeEdgeMargin of snapshot 2 (21:45), as every stored row's is, and inside the margin before the end (21:15). */
            var fullDayFirst = rig.FullDay.AddHours(22);
            var fullDayIntervalId = ++intervalId;
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
                [Row(FullDayQuery, rig.FullDay.AddHours(22).AddMinutes(50), FullDayCountAtEnd, 20_000, fullDayIntervalId, fullDayFirst, rig.FullDay)], server,
                DateTime.SpecifyKind(rig.FullDay.AddHours(23), DateTimeKind.Unspecified), context, ct);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
                [Row(FullDayQuery, rig.FullDay.AddHours(23).AddMinutes(50), FullDayCountAfterEnd, 20_000, fullDayIntervalId, fullDayFirst, rig.FullDay)], server,
                DateTime.SpecifyKind(rig.AsOf.AddMinutes(30), DateTimeKind.Unspecified), context, ct);
        }

        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, rig.Now.AddDays(-20), rig.Now.AddMinutes(-30), null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, rig.Now.AddDays(-20), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", rig.Now.AddDays(-20), ct);
        if (measuredInterval)
        {
            await using var health = new NpgsqlCommand(@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, interval_length_minutes)
SELECT row_number() OVER (), c.c, @server_id, @server_name, @db, 60
FROM generate_series(@from::timestamp, @to::timestamp, interval '6 hours') AS c(c)", connection);
            health.Parameters.AddWithValue("server_id", ServerId);
            health.Parameters.AddWithValue("server_name", ServerName);
            health.Parameters.AddWithValue("db", Db);
            health.Parameters.AddWithValue("from", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(rig.BaselineStart.AddDays(-3), DateTimeKind.Unspecified));
            health.Parameters.AddWithValue("to", NpgsqlTypes.NpgsqlDbType.Timestamp, DateTime.SpecifyKind(rig.AsOf.AddHours(1), DateTimeKind.Unspecified));
            await health.ExecuteNonQueryAsync(ct);
        }

        await PlanRegressionDaily.RunTickAsync(postgres, rig.Now, NullLogger.Instance, ct);
        return rig;
    }

    /// <summary>The plan the anchored read resolves, as the table read resolves it (no spans: the interval table covers the whole baseline).</summary>
    private static async Task<QueryStoreRegressionBaseline.Plan> ResolveAsync(Rig rig, CancellationToken ct, bool takeBlocks = false)
    {
        await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await QueryStoreRegressionBaseline.ResolveAsync(
            rig.Connection, transaction, ServerId, rig.BaselineStart, rig.WindowStart, 60, null, ct, windowEnd: rig.AsOf, anchored: true, takeBlocks: takeBlocks);
        await transaction.RollbackAsync(ct);
        return plan;
    }

    /// <summary>One statement over the seeded store, bound as the product binds the read: <paramref name="sql"/> with an all-live plan.</summary>
    private static async Task<List<DarlingQueryStoreRegressionReader.RegressionRow>> ReadAsync(
        Rig rig, string sql, bool regularFromLatest, DateTime costStart, DateTime failureStart, CancellationToken ct)
    {
        var plan = QueryStoreRegressionBaseline.AllLive(rig.WindowStart) with { RegularFromLatest = regularFromLatest, HoursHeldStart = costStart, FailureHoursHeldStart = failureStart };
        await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await using var command = new NpgsqlCommand(sql, rig.Connection, transaction);
        DarlingQueryStoreRegressionReader.AddParameters(command, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, costStart, plan, failureStart);
        List<DarlingQueryStoreRegressionReader.RegressionRow> rows;
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            rows = await DarlingQueryStoreRegressionReader.ReadRowsAsync(reader, ct);
        }

        await transaction.RollbackAsync(ct);
        return rows;
    }

    /// <summary>The recent days are whole builds that closed by the end minus the margin, and the plan binds them.</summary>
    [Fact]
    public async Task AnAnchoredPlan_TakesTheRecentDaysThatWereWholeByTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);
        var plan = await ResolveAsync(rig, ct);

        Assert.True(plan.RegularFromLatest);
        Assert.True(QueryStoreRegressionBaseline.ReadsRecentDays(plan));
        Assert.True(plan.RecentDays.Length >= 3, "the seed builds several days inside the recent window");
        Assert.Null(plan.RecentPartialThrough);
        var lastDay = plan.RecentDays.Max().ToDateTime(TimeOnly.MinValue);
        Assert.True(lastDay.AddDays(1) <= rig.AsOf - PlanRegressionDaily.AsOfWholeMargin);
        Assert.True(plan.RecentDays.Min().ToDateTime(TimeOnly.MinValue) >= rig.WindowStart);
    }

    /// <summary>
    /// The core case: the as-of read takes the recent days from the totals and equals both the raw read at the end and the table read with no
    /// recent day. The late interval is the one whose table row is after the end: its answer is the snapshot collected before it.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_WithRecentDaysFromTheTotals_EqualsTheRawAnswerAtTheEnd()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.Equal("interval_table", read.Source);
        Assert.True(read.Spans!.CostFromLatest);

        var late = Assert.Single(read.Rows, r => r.QueryId == LateQuery);
        Assert.Equal(LateCountAtEnd, late.RecentExecCount);
        Assert.Equal("cost", late.RegressionReason);
        Assert.Contains(read.Rows, r => r.QueryId == RegressQuery);

        /* The table read with every Regular row live (the statement before the change), over the starts the product used. */
        var tableLive = QueryStoreRegressionBaseline.AllLive(rig.WindowStart) with { RegularFromLatest = true };
        var expectedTable = await ReadAsync(rig, DarlingQueryStoreRegressionReader.TableSqlFor(tableLive, splitAtEnd: true), true, read.Spans.CostStart, read.Spans.FailureStart, ct);
        Assert.Equal(expectedTable.Count, read.Rows.Count);
        for (var i = 0; i < expectedTable.Count; i++)
        {
            Assert.Equal(expectedTable[i], read.Rows[i]);
        }

        await AssertEqualsRawAtTheEndAsync(rig, read.Rows, ct);
    }

    /// <summary>
    /// #14284: the query's last run is on a whole day that comes from the totals, under a lower plan_id than the days before it. The form
    /// with the totals names that plan, as the live form does.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_WithTheLastRunInTheTotals_NamesThatRunsPlan()
    {
        var ct = TestContext.Current.CancellationToken;
        static DateTime LastDay(Rig rig) => (rig.AsOf - PlanRegressionDaily.AsOfWholeMargin).Date.AddDays(-1);
        await using var rig = await StartAsync(ct, regressPlan: (r, t) => t >= LastDay(r).AddDays(1) ? null : t >= LastDay(r) ? 500 : 600);
        Assert.Contains(DateOnly.FromDateTime(LastDay(rig)), (await ResolveAsync(rig, ct)).RecentDays);

        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.True(read.Spans!.CostFromLatest);
        var tableLive = QueryStoreRegressionBaseline.AllLive(rig.WindowStart) with { RegularFromLatest = true };
        var live = await ReadAsync(rig, DarlingQueryStoreRegressionReader.TableSqlFor(tableLive, splitAtEnd: true), true, read.Spans.CostStart, read.Spans.FailureStart, ct);

        Assert.Equal(500L, Assert.Single(read.Rows, r => r.QueryId == RegressQuery).RecentPlanId);
        Assert.Equal(500L, Assert.Single(live, r => r.QueryId == RegressQuery).RecentPlanId);
    }

    /// <summary>Raw at the end: the counts and the cost of each query (the per-hour rates divide by the arm's own start, which raw does not share).</summary>
    private static async Task AssertEqualsRawAtTheEndAsync(Rig rig, List<DarlingQueryStoreRegressionReader.RegressionRow> rows, CancellationToken ct)
    {
        var expectedRaw = await ReadAsync(rig, DarlingQueryStoreRegressionReader.BuildSql(wide: false, useDailyTotals: false), false, rig.BaselineStart, rig.BaselineStart, ct);
        static (long, long, long, double, double) Key(DarlingQueryStoreRegressionReader.RegressionRow r) =>
            (r.QueryId, r.BaselineExecCount, r.RecentExecCount, Math.Round(r.BaselineCpuMs, 6), Math.Round(r.RecentCpuMs, 6));
        Assert.Equal(expectedRaw.Select(Key).OrderBy(k => k.Item1), rows.Select(Key).OrderBy(k => k.Item1));
    }

    /// <summary>
    /// #11358: a server whose Query Store interval is a full day. Its interval's last execution is on day D, and its later snapshot is collected
    /// two days after D, after the end (end = D + 2 days, 00:30). One skew day would take D, which closes 24 hours before the end, and its totals
    /// carry that later snapshot, so the answer would hold 700 executions where raw at the end holds 300. <see cref="PlanRegressionDaily.AsOfWholeMargin"/>
    /// (27 hours 15 minutes) puts the end's cut at D 21:15, so D is read live, where the late set gives the snapshot the end asks for.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_WithAFullDayInterval_LeavesOutADayItsLateSnapshotLandsOn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, fullDayInterval: true);
        var day = DateOnly.FromDateTime(rig.FullDay);

        /* Day D is built after both snapshots, so its totals carry snapshot 2: the premise a day taken whole would fail on. */
        var dayExecs = await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(rig.Connection,
            $"SELECT execs FROM plan_regression_daily WHERE server_id = @server_id AND query_id = {FullDayQuery} AND day = DATE '{day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'", ct);
        Assert.Equal(FullDayCountAfterEnd, Convert.ToInt64(dayExecs, CultureInfo.InvariantCulture));

        /* The day before D closed by the end minus the margin and is taken. D closes 24 hours before the end and is not. */
        var plan = await ResolveAsync(rig, ct);
        Assert.True(QueryStoreRegressionBaseline.ReadsRecentDays(plan));
        Assert.Equal(day.AddDays(-1), plan.RecentDays.Max());

        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.Equal("interval_table", read.Source);
        /* The test store has no interval length capture, so the read keeps the full edge margin: the late set reaches the 22:00 first execution. */
        Assert.Equal(QueryStoreIntervalWide.PurgeEdgeMargin, read.Spans!.EdgeMargin);

        var fullDay = Assert.Single(read.Rows, r => r.QueryId == FullDayQuery);
        Assert.Equal(FullDayCountAtEnd, fullDay.RecentExecCount);
        Assert.Equal("cost", fullDay.RegressionReason);
        await AssertEqualsRawAtTheEndAsync(rig, read.Rows, ct);
    }

    /// <summary>
    /// #11358: the whole-day cut is the read's measured edge margin, the one its <c>asof_late</c> is bounded by, so the day before a noon end is
    /// taken from the totals. At the full margin (27 hours 15 minutes) that day, closed 12 hours before the end, stayed on the live arm.
    /// The day's totals are changed after the first read: the answer moves by exactly that change only when the totals are what the read used,
    /// and the first read, before the change, equals raw at the end.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_TakesYesterdayFromTheTotals_OnceTheMeasuredMarginHasPassed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, asOfTimeOfDay: TimeSpan.FromHours(12), measuredInterval: true);
        var yesterday = DateOnly.FromDateTime(rig.AsOf.Date.AddDays(-1));

        var before = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.Equal("interval_table", before.Source);
        Assert.True(before.Spans!.EdgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin, "the stored 60 minute interval length is trusted");
        await AssertEqualsRawAtTheEndAsync(rig, before.Rows, ct);
        var regress = Assert.Single(before.Rows, r => r.QueryId == RegressQuery);

        /* #11220: a block that holds yesterday holds its daily row as it was summed, so the edit below reaches the read only where no block holds the day:
           the stamps go, and the read takes the daily rows on any calendar day. */
        await DropBlockStampsAsync(rig, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE plan_regression_daily SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {RegressQuery} AND day = DATE '{yesterday.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'", null, ct);
        var after = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.Equal(regress.RecentExecCount + 1000, Assert.Single(after.Rows, r => r.QueryId == RegressQuery).RecentExecCount);
    }

    /// <summary>
    /// #11358: a day that closed less than the measured margin before the end is still read live. The end is at 03:00, so the day before it closed
    /// three hours earlier, inside four hours fifteen minutes: its totals (changed here) must not reach the answer, which stays equal to raw at the end.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_LeavesYesterdayLive_WhileItIsInsideTheMeasuredMargin()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, asOfTimeOfDay: TimeSpan.FromHours(3), measuredInterval: true);
        var yesterday = DateOnly.FromDateTime(rig.AsOf.Date.AddDays(-1));

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE plan_regression_daily SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {RegressQuery} AND day = DATE '{yesterday.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'", null, ct);
        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, DatabaseFilter.All, Limit, rig.BaselineStart, null, ct);
        Assert.Equal("interval_table", read.Source);
        Assert.True(read.Spans!.EdgeMargin < QueryStoreIntervalWide.PurgeEdgeMargin, "the stored 60 minute interval length is trusted");
        await AssertEqualsRawAtTheEndAsync(rig, read.Rows, ct);
    }

    private static string Iso(DateOnly day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

    /// <summary>#11220: removes every block stamp, so no block is valid and the read takes the daily rows alone.</summary>
    private static Task DropBlockStampsAsync(Rig rig, CancellationToken ct) =>
        QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection, "DELETE FROM collect.plan_regression_block_built WHERE server_id = @server_id", null, ct);

    /// <summary>The product's table read over the rig's window, through the reader the tool calls.</summary>
    private static async Task<List<DarlingQueryStoreRegressionReader.RegressionRow>> ReadProductAsync(Rig rig, DatabaseFilter databases, CancellationToken ct)
    {
        var read = await DarlingQueryStoreRegressionReader.ReadWithSpansAsync(
            rig.Postgres, ServerId, rig.WindowStart, rig.AsOf, databases, Limit, rig.BaselineStart, null, ct);
        Assert.Equal("interval_table", read.Source);
        return read.Rows;
    }

    /// <summary>#11220: every day of an arm is in exactly one part, a block of the arm or its loose list: a block is aligned and its four days are the arm's own, and no
    /// day a block holds is also read loose.</summary>
    private static void AssertEveryDayIsInOnePart(DateOnly[] days, DateOnly[] blocks, DateOnly[] loose)
    {
        var covered = blocks.SelectMany(b => Enumerable.Range(0, PlanRegressionBlock.BlockDays).Select(i => b.AddDays(i))).ToArray();
        Assert.All(blocks, b => Assert.Equal(PlanRegressionBlock.BlockStart(b), b));
        Assert.All(covered, d => Assert.Contains(d, days));
        Assert.Empty(loose.Intersect(covered));
        Assert.Equal(days.OrderBy(d => d), loose.Concat(covered).OrderBy(d => d));
    }

    /// <summary>
    /// #11220: each arm takes the whole 4-day block its days hold in place of their daily rows, and the answer is the one the daily rows give. The plan holds the block
    /// and leaves its four days out of the loose list, and the read with every stamp removed (no block valid) answers row for row the same, and equals raw at the end.
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_TakingWholeBlocks_AnswersAsTheReadWithNoBlocksDoes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, blockAligned: true);

        var plan = await ResolveAsync(rig, ct, takeBlocks: true);
        Assert.True(QueryStoreRegressionBaseline.ReadsRecentDays(plan));
        Assert.True(QueryStoreRegressionBaseline.TakesRunBlocks(plan), "the baseline arm holds a whole aligned block");
        Assert.True(QueryStoreRegressionBaseline.TakesRecentBlocks(plan), "the recent arm holds a whole aligned block");
        AssertEveryDayIsInOnePart(plan.RunDays, plan.RunBlocks, plan.RunLooseDays);
        AssertEveryDayIsInOnePart(plan.RecentDays, plan.RecentBlocks, plan.RecentLooseDays);
        Assert.Equal(DateOnly.FromDateTime(rig.WindowStart), Assert.Single(plan.RecentBlocks));

        var withBlocks = await ReadProductAsync(rig, DatabaseFilter.All, ct);
        Assert.Contains(withBlocks, r => r.QueryId == RegressQuery);

        await DropBlockStampsAsync(rig, ct);
        var none = await ResolveAsync(rig, ct, takeBlocks: true);
        Assert.Empty(none.RunBlocks);
        Assert.Empty(none.RecentBlocks);
        var without = await ReadProductAsync(rig, DatabaseFilter.All, ct);
        Assert.Equal(without.Count, withBlocks.Count);
        for (var i = 0; i < without.Count; i++)
        {
            Assert.Equal(without[i], withBlocks[i]);
        }

        await AssertEqualsRawAtTheEndAsync(rig, withBlocks, ct);
    }

    /// <summary>
    /// #11220: a valid block is what its arm reads. Each arm's block row is raised by 1000 executions, and the answer rises by exactly that: the arm read the block row,
    /// and not also the daily rows of the block's days (which would add their own sums on top).
    /// </summary>
    [Fact]
    public async Task AnAnchoredRead_ReadsTheBlockRowOfEachArm_AndNotItsDays()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, blockAligned: true);
        var plan = await ResolveAsync(rig, ct, takeBlocks: true);
        var runBlock = plan.RunBlocks[0];
        var recentBlock = plan.RecentBlocks[0];

        var before = Assert.Single(await ReadProductAsync(rig, DatabaseFilter.All, ct), r => r.QueryId == RegressQuery);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_block SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {RegressQuery} AND block_start = DATE '{Iso(runBlock)}'", null, ct);
        var afterRun = Assert.Single(await ReadProductAsync(rig, DatabaseFilter.All, ct), r => r.QueryId == RegressQuery);
        Assert.Equal(before.BaselineExecCount + 1000, afterRun.BaselineExecCount);
        Assert.Equal(before.RecentExecCount, afterRun.RecentExecCount);

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_block SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {RegressQuery} AND block_start = DATE '{Iso(recentBlock)}'", null, ct);
        var afterRecent = Assert.Single(await ReadProductAsync(rig, DatabaseFilter.All, ct), r => r.QueryId == RegressQuery);
        Assert.Equal(before.BaselineExecCount + 1000, afterRecent.BaselineExecCount);
        Assert.Equal(before.RecentExecCount + 1000, afterRecent.RecentExecCount);
    }

    /// <summary>
    /// #11220: a block whose stamp no longer holds is left out and its days are read loose. Each arm's block row is raised by 1000 executions. The baseline block is made
    /// stale by a rebuild of one of its days that did not sum the block again (the day stays whole, its sequence moves), the recent block by a late row on one of its
    /// days (the day is no longer a whole build). Neither raise reaches the answer, which equals raw at the end, and the baseline arm's count is what it was.
    /// </summary>
    [Fact]
    public async Task AStaleBlock_IsLeftOut_AndItsDaysAreReadLoose()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, blockAligned: true);
        var plan = await ResolveAsync(rig, ct, takeBlocks: true);
        var runBlock = plan.RunBlocks[0];
        var recentBlock = plan.RecentBlocks[0];
        var before = Assert.Single(await ReadProductAsync(rig, DatabaseFilter.All, ct), r => r.QueryId == RegressQuery);

        foreach (var block in new[] { runBlock, recentBlock })
        {
            await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
                $"UPDATE collect.plan_regression_block SET execs = execs + 1000 WHERE server_id = @server_id AND query_id = {RegressQuery} AND block_start = DATE '{Iso(block)}'", null, ct);
        }

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_daily_built SET built_seq = built_seq + 1, late_seq = late_seq + 1 WHERE server_id = @server_id AND day = DATE '{Iso(runBlock.AddDays(1))}'", null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(rig.Connection,
            $"UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1 WHERE server_id = @server_id AND day = DATE '{Iso(recentBlock.AddDays(1))}'", null, ct);

        var stale = await ResolveAsync(rig, ct, takeBlocks: true);
        Assert.Empty(stale.RunBlocks);
        Assert.Empty(stale.RecentBlocks);
        Assert.Contains(runBlock.AddDays(1), stale.RunDays);
        Assert.DoesNotContain(recentBlock.AddDays(1), stale.RecentDays);

        var rows = await ReadProductAsync(rig, DatabaseFilter.All, ct);
        Assert.Equal(before.BaselineExecCount, Assert.Single(rows, r => r.QueryId == RegressQuery).BaselineExecCount);
        await AssertEqualsRawAtTheEndAsync(rig, rows, ct);
    }

    /// <summary>
    /// #11220: the database filter applies to the block rows as it does to the daily rows. Each database's read holds that database's rows only, with blocks taken and with
    /// every stamp removed, and the two answers are the same row for row.
    /// </summary>
    [Fact]
    public async Task AFilteredRead_AnswersTheDatabaseItNames_WithAndWithoutBlocks()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct, blockAligned: true);
        var plan = await ResolveAsync(rig, ct, takeBlocks: true);
        Assert.True(QueryStoreRegressionBaseline.TakesRunBlocks(plan));
        Assert.True(QueryStoreRegressionBaseline.TakesRecentBlocks(plan));

        var other = DatabaseFilter.Of(new[] { OtherDb });
        var main = DatabaseFilter.Of(new[] { Db });
        var otherRows = await ReadProductAsync(rig, other, ct);
        var mainRows = await ReadProductAsync(rig, main, ct);
        Assert.Contains(otherRows, r => r.QueryId == OtherDbQuery);
        Assert.All(otherRows, r => Assert.Equal(OtherDb, r.DatabaseName));
        Assert.Contains(mainRows, r => r.QueryId == RegressQuery);
        Assert.All(mainRows, r => Assert.Equal(Db, r.DatabaseName));

        await DropBlockStampsAsync(rig, ct);
        Assert.Equal(otherRows, await ReadProductAsync(rig, other, ct));
        Assert.Equal(mainRows, await ReadProductAsync(rig, main, ct));
    }

    /// <summary>
    /// #11220: which blocks an arm takes, over fixed days. A block is taken only when all four of its days are in that arm's own list, so a block that holds three of the
    /// arm's days, or one that lies across the two arms, is left out; a recent arm's open (partial) last day is never in a block; an arm that takes no block names no block
    /// table and keeps the statement it had; an arm that takes one names it.
    /// </summary>
    [Fact]
    public void TheBlocksAnArmTakes_AreTheWholeAlignedBlocksOfItsOwnDays()
    {
        var b = PlanRegressionBlock.BlockStart(new DateOnly(2026, 11, 20));
        DateOnly[] Days(DateOnly first, int count) => Enumerable.Range(0, count).Select(i => first.AddDays(i)).ToArray();
        var run = Days(b.AddDays(-2), 7);
        var plan = new QueryStoreRegressionBaseline.Plan(run, run[0].ToDateTime(TimeOnly.MinValue), run[^1].ToDateTime(TimeOnly.MinValue)) with { RegularFromLatest = true };

        /* The baseline arm holds b..b+3 whole. The recent arm, b+5..b+9, holds no aligned block: b+4 starts a block it has three days of, b+8 one it has two of. */
        var split = QueryStoreRegressionBaseline.WithRecentDays(plan, Days(b.AddDays(5), 5));
        var taken = QueryStoreRegressionBaseline.WithBlocks(split, new[] { b.AddDays(-4), b, b.AddDays(4), b.AddDays(8) });
        Assert.Equal(new[] { b }, taken.RunBlocks);
        Assert.Equal(new[] { b.AddDays(-2), b.AddDays(-1), b.AddDays(4) }, taken.RunLooseDays);
        Assert.Empty(taken.RecentBlocks);
        Assert.Empty(taken.RecentLooseDays);
        Assert.Equal(run, taken.RunDays);
        Assert.Equal(split.RecentDays, taken.RecentDays);
        Assert.True(QueryStoreRegressionBaseline.TakesRunBlocks(taken));
        Assert.False(QueryStoreRegressionBaseline.TakesRecentBlocks(taken));
        Assert.Contains("plan_regression_block", DarlingQueryStoreRegressionReader.TableSqlFor(taken, splitAtEnd: true), StringComparison.Ordinal);

        /* No block an arm holds whole: the plan and its statement are unchanged. */
        var none = QueryStoreRegressionBaseline.WithBlocks(split, new[] { b.AddDays(-4), b.AddDays(4), b.AddDays(8) });
        Assert.Empty(none.RunBlocks);
        Assert.Empty(none.RecentBlocks);
        Assert.Equal(DarlingQueryStoreRegressionReader.TableSqlFor(split, splitAtEnd: true), DarlingQueryStoreRegressionReader.TableSqlFor(none, splitAtEnd: true));
        Assert.DoesNotContain("plan_regression_block", DarlingQueryStoreRegressionReader.TableSqlFor(none, splitAtEnd: true), StringComparison.Ordinal);

        /* A recent arm of b+4..b+7 takes the block, unless its last day is the open one. */
        var recentWhole = QueryStoreRegressionBaseline.WithBlocks(
            QueryStoreRegressionBaseline.WithRecentDays(plan, Days(b.AddDays(4), 4)), new[] { b.AddDays(4) });
        Assert.Equal(new[] { b.AddDays(4) }, recentWhole.RecentBlocks);
        Assert.Empty(recentWhole.RecentLooseDays);
        var open = QueryStoreRegressionBaseline.WithRecentDays(
            plan, Days(b.AddDays(4), 3), new PlanRegressionDaily.BuiltDay(b.AddDays(7), b.AddDays(7).ToDateTime(new TimeOnly(9, 0))));
        Assert.Equal(4, open.RecentDays.Length);
        Assert.NotNull(open.RecentPartialThrough);
        var recentOpen = QueryStoreRegressionBaseline.WithBlocks(open, new[] { b.AddDays(4) });
        Assert.Empty(recentOpen.RecentBlocks);
        Assert.Empty(recentOpen.RecentLooseDays);

        /* No valid block at all: the plan itself. */
        Assert.Same(split, QueryStoreRegressionBaseline.WithBlocks(split, Array.Empty<DateOnly>()));
    }
}
