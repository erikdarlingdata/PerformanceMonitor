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
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10200: one plan_id can carry two query_plan_hash values (Query Store renumbers its ids after a clear, a restore or a drop and recreate
/// of a same-named database), and the plan regression reads group plan_ids by that hash. The hash a plan_id takes must be its newest row's
/// (ties on the hash), so each read returns the same rows on every run. Query 100's plan 1001 carries one hash in an early interval and
/// another in the last two, and its cheap plan 1002 shares the early hash: a plan 1001 that takes the early hash would join plan 1002's group
/// and leave nothing to compare. The raw read, the interval-table read and the daily-totals read each return the one regression, and the same
/// one on every run. The investigation evidence read shows the newest hash for its bad plan.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: the test creates and drops its own database through ScratchPostgres. */
public sealed class PlanIdWithTwoHashesLiveTests
{
    private const int ServerId = -10200001;
    private const int Runs = 10;

    /// <summary>Day-aligned, so the window's exact start and the daily read's edge are the same instant.</summary>
    private static readonly DateTime TimeRangeStart = new(2026, 9, 11, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime WindowStart = TimeRangeStart.AddDays(-14);

    private static readonly DateTime T0 = TimeRangeStart.AddDays(-10);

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
    public async Task TheThreePlanRegressionReads_PickThePlanIdsNewestHash_OnEveryRun(bool earlyDailyRowHasNoLastExec, bool aRowHasNoHash)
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

        /* The one regression is query 100's, found only because plan 1001 takes its newest row's hash, and costed over both its hashes' rows
           (300 executions at 100 us and 40,000 at 1,000 us, and with a row that has no hash, 100 more at 100 us). */
        var row = Assert.Single(raw);
        var columns = row.Split('|');
        Assert.Equal("100", columns[0]);
        var cost = double.Parse(columns[1], CultureInfo.InvariantCulture);
        if (aRowHasNoHash)
        {
            Assert.InRange(cost, 991.0, 991.2);
        }
        else
        {
            Assert.InRange(cost, 993.2, 993.4);
        }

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
