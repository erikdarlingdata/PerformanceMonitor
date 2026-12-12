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
/// that closed by the end minus <see cref="QueryStoreRegressionBaseline.AsOfWholeMargin"/> from their totals, and reads only the time after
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
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "qsAsOfDays";
    private const string ServerName = "qsasofdays";
    private const long FillerQuery = 81;
    private const long RegressQuery = 82;
    private const long LateQuery = 83;
    private const int Limit = 500;

    /// <summary>The late interval's execution counts: its snapshot collected before the end, and the later one the table holds.</summary>
    private const long LateCountAtEnd = 400;
    private const long LateCountAfterEnd = 900;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }
        public DateTime Now { get; init; }

        /// <summary>The as-of instant: two days before the seed's clock, so rows were collected after it.</summary>
        public DateTime AsOf { get; init; }

        public DateTime WindowStart => AsOf.AddHours(-168);
        public DateTime BaselineStart => AsOf.AddHours(-336);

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
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11358 live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        var asOf = now.AddDays(-2);
        asOf = asOf.AddTicks(-(asOf.Ticks % TimeSpan.TicksPerSecond));
        var rig = new Rig { Scratch = scratch, Connection = connection, Postgres = postgres, Now = now, AsOf = asOf };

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
        QueryStoreCollector.Row Row(long queryId, DateTime lastRun, long count, long cpuUs, long? interval = null) => new()
        {
            DatabaseName = Db,
            QueryId = queryId,
            PlanId = queryId + 91,
            ExecutionTypeDesc = "Regular",
            FirstExecutionTime = lastRun.AddMinutes(-50),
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
            IntervalStartTimeUtc = lastRun.AddMinutes(-60),
        };

        var rows = new List<QueryStoreCollector.Row>();
        for (var t = rig.Now.AddDays(-19).AddHours(3); t < rig.Now.AddHours(-1); t = t.AddHours(6))
        {
            /* Nothing within three hours of the end: the late interval below is the only one stored around it. */
            if (Math.Abs((t - rig.AsOf).TotalHours) < 3)
            {
                continue;
            }

            rows.Add(Row(FillerQuery, t, 10, 1_000));
            /* #6781: enough recent runs that the rise adds at least 1 s of CPU (QueryStoreRegressionRules.CostMinAddedCpuMs). */
            rows.Add(Row(RegressQuery, t, 10, t < rig.WindowStart ? 1_000 : 20_000));
            if (t < rig.WindowStart)
            {
                rows.Add(Row(LateQuery, t, 10, 1_000));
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

        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, rig.Now.AddDays(-20), rig.Now.AddMinutes(-30), null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, rig.Now.AddDays(-20), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", rig.Now.AddDays(-20), ct);
        await PlanRegressionDaily.RunTickAsync(postgres, rig.Now, NullLogger.Instance, ct);
        return rig;
    }

    /// <summary>The plan the anchored read resolves, as the table read resolves it (no spans: the interval table covers the whole baseline).</summary>
    private static async Task<QueryStoreRegressionBaseline.Plan> ResolveAsync(Rig rig, CancellationToken ct)
    {
        await using var transaction = await rig.Connection.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        var plan = await QueryStoreRegressionBaseline.ResolveAsync(
            rig.Connection, transaction, ServerId, rig.BaselineStart, rig.WindowStart, 60, null, ct, windowEnd: rig.AsOf, anchored: true);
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
        Assert.True(lastDay.AddDays(1) <= rig.AsOf - QueryStoreRegressionBaseline.AsOfWholeMargin);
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

        /* Raw at the end: the counts and the cost of each query (the per-hour rates divide by the arm's own start, which raw does not share). */
        var expectedRaw = await ReadAsync(rig, DarlingQueryStoreRegressionReader.BuildSql(wide: false, useDailyTotals: false), false, rig.BaselineStart, rig.BaselineStart, ct);
        static (long, long, long, double, double) Key(DarlingQueryStoreRegressionReader.RegressionRow r) =>
            (r.QueryId, r.BaselineExecCount, r.RecentExecCount, Math.Round(r.BaselineCpuMs, 6), Math.Round(r.RecentCpuMs, 6));
        Assert.Equal(expectedRaw.Select(Key).OrderBy(k => k.Item1), read.Rows.Select(Key).OrderBy(k => k.Item1));
    }
}
