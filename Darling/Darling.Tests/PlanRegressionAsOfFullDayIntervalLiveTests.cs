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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11416: a pass anchored at an instant takes a built plan-regression day from its totals only when the day closed by the end minus
/// <see cref="PlanRegressionDaily.AsOfWholeMargin"/> (27 hours 15 minutes), where the fact and its drill-down took one day. A server whose
/// Query Store interval is a full day collects a row after the end whose first execution is as early as that margin before it, so a day
/// that closed a day before the end can hold the interval, and its totals carry the snapshot stored after the end.
///
/// <para>The seed is one query with a cheap plan ten days back and a costly plan on a full-day interval whose last execution is on day D.
/// Snapshot 1 of that interval (3000 executions at 5000 us) is collected before the end and snapshot 2 (7000 at 20000 us) after it, and D is
/// built after both. The end is two days after D at 00:30, so D closed 24 hours before it: inside the old margin, outside the new. The fact and
/// the drill-down must report the plan's cost at the end, snapshot 1, and not the day's totals.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test creates and drops its own database through
   ScratchPostgres. It shares the gap-cache collection with the other tests that read a store through the interval table's gate. */
[Collection("gap-cache-serial")]
public sealed class PlanRegressionAsOfFullDayIntervalLiveTests
{
    private const int ServerId = QueryStoreIntervalWideBelowFloorLiveTests.ServerId;
    private const string Db = "fullDayDb";
    private const string ServerName = "fullday11416";
    private const long RegressQuery = 114160;
    private const long FillerQuery = 114169;
    private const long FillerPlanId = 114168;
    private const long CheapPlanId = 114161;
    private const long CostlyPlanId = 114162;

    private const long CountAtEnd = 3_000;
    private const long CpuAtEndUs = 5_000;
    private const long CountAfterEnd = 7_000;
    private const long CpuAfterEndUs = 20_000;
    private const long CheapCpuUs = 1_000;

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private sealed class Rig : IAsyncDisposable
    {
        public required ScratchPostgres Scratch { get; init; }
        public required NpgsqlConnection Connection { get; init; }
        public required NpgsqlDataSource Postgres { get; init; }

        /// <summary>The as-of instant: 00:30 of a day two days back, from one clock read.</summary>
        public DateTime End { get; init; }

        /// <summary>The day the full-day interval's last execution is on, two days before the end's day.</summary>
        public DateTime Day => End.Date.AddDays(-2);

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
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11416 live tests.");

        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        var end = now.Date.AddDays(-2).AddMinutes(30);
        var rig = new Rig { Scratch = scratch, Connection = connection, Postgres = postgres, End = end };

        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection, $@"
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

        /* The cheap plan: a few intervals ten and nine days before the end's day, each collected ten minutes after its last execution. */
        foreach (var daysBack in new[] { 10, 9 })
        {
            var last = end.Date.AddDays(-daysBack).AddHours(10);
            await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
                [Row(CheapPlanId, last.AddMinutes(-50), last, 100, CheapCpuUs, ++intervalId, last.AddMinutes(-60))], server,
                DateTime.SpecifyKind(last.AddMinutes(10), DateTimeKind.Unspecified), context, ct);
        }

        /* The interval table is read only when its oldest interval is at or before the read's collection bound (15 days before the pass's start),
           so one interval of another query, with one plan, sits below it. */
        var old = end.Date.AddDays(-18).AddHours(10);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(FillerPlanId, old.AddMinutes(-50), old, 100, CheapCpuUs, ++intervalId, old.AddMinutes(-60), FillerQuery)], server,
            DateTime.SpecifyKind(old.AddMinutes(10), DateTimeKind.Unspecified), context, ct);

        /* The costly plan: one full-day interval (it starts at the day's midnight) whose executions end on rig.Day at 22:50. Snapshot 1 is
           collected at midnight after the day, 24 hours 30 minutes before the end, which is inside the late set's probe (a day and an hour
           before the end). Snapshot 2 is collected at 01:00 two days after the day, after the end (a collector catching up), so the
           interval table keeps snapshot 2 and only raw holds the value the end asks for. Its first execution (22:00) is after
           collection_time - PurgeEdgeMargin of snapshot 2 (21:45), as every stored row's is, and inside the margin before the end (21:15). */
        var first = rig.Day.AddHours(22);
        var fullDay = ++intervalId;
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(CostlyPlanId, first, rig.Day.AddHours(22).AddMinutes(50), CountAtEnd, CpuAtEndUs, fullDay, rig.Day)], server,
            DateTime.SpecifyKind(rig.Day.AddDays(1), DateTimeKind.Unspecified), context, ct);
        await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance,
            [Row(CostlyPlanId, first, rig.Day.AddHours(23).AddMinutes(50), CountAfterEnd, CpuAfterEndUs, fullDay, rig.Day)], server,
            DateTime.SpecifyKind(end.AddMinutes(30), DateTimeKind.Unspecified), context, ct);

        await QueryStoreIntervalWideBelowFloorLiveTests.SeedQueryStoreLogAsync(connection, ServerId, now.AddDays(-22), now.AddMinutes(-30), null, null, ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ForceFilledSinceAsync(connection, now.AddDays(-22), ct);
        await QueryStoreIntervalWideBelowFloorLiveTests.ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @cutoff WHERE server_id = @server_id", now.AddDays(-22), ct);
        await PlanRegressionDaily.RunTickAsync(postgres, now, NullLogger.Instance, ct);
        return rig;
    }

    /// <summary>The pass the collector runs for an anchored read: the fact, then the drill-down over the same context.</summary>
    private static async Task<(Dictionary<string, double> Fact, JsonElement Row, bool ReadBuiltDays)> RunAsync(Rig rig)
    {
        var bound = new List<DateTime>();
        PgFactCollector.TestOnlyLiveFloorBound.Value = bound.Add;
        try
        {
            var pass = new AnalysisContext
            {
                ServerId = ServerId,
                ServerName = ServerName,
                /* Starts at 22:30 on rig.Day, so the costly plan's last execution (22:50) is in the window. */
                TimeRangeStart = rig.End.AddHours(-26),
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
            return (fact.Metadata, row, bound.Count == 1);
        }
        finally
        {
            PgFactCollector.TestOnlyLiveFloorBound.Value = null;
        }
    }

    /// <summary>
    /// The fact and the drill-down of a pass anchored two days after D report the costly plan at 5000 us per execution, which is snapshot 1,
    /// the value at the end. Day D's totals hold snapshot 2 (7000 executions at 20000 us), which a day taken whole would report. The fact
    /// read per-day totals (it bound a live floor), so the days before D were taken from their totals and D was not.
    /// </summary>
    [Fact]
    public async Task AnAnchoredPass_WithAFullDayInterval_ReportsTheValueAtTheEnd_NotTheDayItsLateSnapshotLandsOn()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await StartAsync(ct);

        /* The premise: D was built after both snapshots, so its totals carry snapshot 2. */
        var day = DateOnly.FromDateTime(rig.Day);
        var dayExecs = await QueryStoreIntervalWideBelowFloorLiveTests.ScalarAsync(rig.Connection,
            $"SELECT sum(execs) FROM plan_regression_daily WHERE server_id = @server_id AND query_id = {RegressQuery} AND day = DATE '{day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}'", ct);
        Assert.Equal(CountAfterEnd, Convert.ToInt64(dayExecs, CultureInfo.InvariantCulture));

        var (fact, row, readBuiltDays) = await RunAsync(rig);
        Assert.True(readBuiltDays, "the fact should read per-day totals for the days that were whole by the end");

        Assert.Equal(RegressQuery, (long)fact["worst_query_id"]);
        Assert.Equal(CpuAtEndUs, fact["latest_cpu_per_exec_us"], 3);
        Assert.Equal(CheapCpuUs, fact["best_cpu_per_exec_us"], 3);
        Assert.Equal((double)CpuAtEndUs / CheapCpuUs, fact["lead_regression_factor"], 6);

        Assert.Equal(RegressQuery, row.GetProperty("query_id").GetInt64());
        Assert.Equal(CpuAtEndUs, row.GetProperty("latest_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(CheapCpuUs, row.GetProperty("best_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal((double)CpuAtEndUs / CheapCpuUs, row.GetProperty("regression_factor").GetDouble(), 6);
    }
}
