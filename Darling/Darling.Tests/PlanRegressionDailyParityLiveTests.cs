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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5448's merge gate: PLAN_REGRESSION over per-day totals (<see cref="PgFactCollector.PlanRegressionDailySql"/>) returns
/// EXACTLY what <see cref="PgFactCollector.PlanRegressionTableSql"/> returns over the same snapshots, whichever days are
/// built. The store is seeded through the real write path (open and closed snapshots of each interval, non-Regular rows,
/// two replica roles, a forced plan, plans that share a hash, an interval that straddles midnight, a NULL execution
/// count), the days are built with <see cref="PlanRegressionDaily.BuildDaySql"/>, and the rows are compared in order,
/// column for column. The window start is day-aligned, which is the case the two reads are equal for by construction.
///
/// <para>Cases: no day built (the live half alone), every day built, a mixed set, built days the coverage claim does not
/// reach, a late interval that invalidates the days it can touch (the stale day is left out of the built set, as the
/// collector's built-days read leaves it), and the same store after the rebuild. A last case proves the late-interval
/// case is not vacuous: reading the stale day anyway gives a different answer.</para>
///
/// <para>#11220: the same cases run on each shape the table has: the partitioned parent with its one legacy partition (what a migrated
/// store holds until days age out), a plain table (a store before V360, which the same read text names), and the parent with a
/// partition for each day (what it holds once the legacy partition is dropped). The answer is the table read's in every one.</para>
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres and then works entirely inside it. */
public sealed class PlanRegressionDailyParityLiveTests
{
    private const int ServerId = -5448004;

    /// <summary>Day-aligned, so the window's exact start and M are the same instant.</summary>
    private static readonly DateTime TimeRangeStart = new(2026, 9, 11, 0, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime WindowStart = TimeRangeStart.AddDays(-14);

    private static readonly DateTime T0 = TimeRangeStart.AddDays(-10);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The shapes <c>collect.plan_regression_daily</c> has (#11220).</summary>
    public enum DailyShape
    {
        /// <summary>Partitioned by V360, with the one legacy partition that holds every row.</summary>
        LegacyPartition,

        /// <summary>A plain table, as a store before V360 holds it.</summary>
        PlainTable,

        /// <summary>Partitioned, with a partition for each day and a DEFAULT, and no legacy partition.</summary>
        DayPartitions,
    }

    [Theory]
    [InlineData(DailyShape.LegacyPartition)]
    [InlineData(DailyShape.PlainTable)]
    [InlineData(DailyShape.DayPartitions)]
    public async Task EveryBuiltSet_EqualsTheTableRead_AndALateIntervalInvalidatesThenRebuilds(DailyShape shape)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #5448 parity test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await GiveTheTableTheShapeAsync(connection, shape, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());

        await SeedAsync(runner, ct);
        /* A NULL execution count on one interval of 800's cheap plan: SUM skips it on both routes. */
        await ExecAsync(connection,
            "UPDATE collect.query_store_interval_latest SET execution_count = NULL WHERE server_id = @s AND query_id = 800 AND plan_id = 8001 AND first_execution_time = @f",
            ct, ("f", T0.AddDays(2).AddHours(12)));
        /* Coverage below every seeded row, as a store that has filled for longer than the window would have. */
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));

        var expected = await TableRowsAsync(connection, ct);
        Assert.True(expected.Count >= 5, $"the seed produced {expected.Count} PLAN_REGRESSION row(s); the comparison needs real regressions");

        var allDays = Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i))).ToList();

        /* ---- G empty: the daily read's live half alone is the table read ---- */
        Assert.Empty(await BuiltDaysAsync(connection, ct));
        Assert.Equal(expected, await DailyRowsAsync(connection, ct));

        /* ---- all built ---- */
        foreach (var day in allDays) await BuildDayAsync(connection, day, ct);
        var all = await BuiltDaysAsync(connection, ct);
        Assert.Equal(allDays, all);
        Assert.Equal(expected, await DailyRowsAsync(connection, ct));
        if (shape == DailyShape.DayPartitions)
        {
            /* Not vacuous: the totals really are spread over the day partitions, none in DEFAULT. */
            await using var spread = new NpgsqlCommand(
                "SELECT count(DISTINCT tableoid) FROM collect.plan_regression_daily WHERE tableoid <> to_regclass('collect.plan_regression_daily_default')", connection);
            Assert.True((long)(await spread.ExecuteScalarAsync(ct))! >= allDays.Count);
            await using var inDefault = new NpgsqlCommand("SELECT count(*) FROM collect.plan_regression_daily_default", connection);
            Assert.Equal(0L, (long)(await inDefault.ExecuteScalarAsync(ct))!);
        }

        /* ---- mixed: four days unbuilt, the rest built ---- */
        await ExecAsync(connection, "DELETE FROM collect.plan_regression_daily_built WHERE server_id = @s AND day IN (@d1, @d2, @d3, @d4)", ct,
            ("d1", allDays[1].ToDateTime(TimeOnly.MinValue)), ("d2", allDays[2].ToDateTime(TimeOnly.MinValue)),
            ("d3", allDays[6].ToDateTime(TimeOnly.MinValue)), ("d4", allDays[9].ToDateTime(TimeOnly.MinValue)));
        var mixed = await BuiltDaysAsync(connection, ct);
        Assert.Equal(allDays.Count - 4, mixed.Count);
        Assert.Equal(expected, await DailyRowsAsync(connection, ct));

        /* ---- built days the coverage claim does not reach are left out, and the read is still equal ---- */
        foreach (var day in allDays) await BuildDayAsync(connection, day, ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", T0.AddDays(4).AddHours(12)));
        var covered = await BuiltDaysAsync(connection, ct);
        Assert.Equal(allDays.Where(d => d >= DateOnly.FromDateTime(T0.AddDays(5))).ToList(), covered);
        Assert.Equal(expected, await DailyRowsAsync(connection, ct));
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));

        /* ---- a late interval into a closed day: the trigger's bump (done here by hand, the seed is older than the
           trigger's 17-day reach) leaves the day and the one after it invalid ---- */
        var lateStart = T0.AddDays(2).AddHours(14);
        await WriteAsync(runner, [(1.0, Row("qsA", 100, 1001, 5000, lateStart, lateStart.AddMinutes(30), 4000, 10))], lateStart.AddMinutes(40), ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s",
            ct, ("a", WindowStart.AddDays(-2)));
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily_built SET late_seq = late_seq + 1 WHERE server_id = @s AND day IN (@d1, @d2)",
            ct, ("d1", allDays[2].ToDateTime(TimeOnly.MinValue)), ("d2", allDays[3].ToDateTime(TimeOnly.MinValue)));

        var afterLate = await TableRowsAsync(connection, ct);
        Assert.NotEqual(expected, afterLate);
        var stale = await BuiltDaysAsync(connection, ct);
        Assert.DoesNotContain(allDays[2], stale);
        Assert.DoesNotContain(allDays[3], stale);
        Assert.Equal(afterLate, await DailyRowsAsync(connection, ct));

        /* Not vacuous: had the stale day been read from its old totals, the answer would be wrong. */
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily_built SET built_seq = late_seq WHERE server_id = @s AND day = @d",
            ct, ("d", allDays[2].ToDateTime(TimeOnly.MinValue)));
        var withStale = await DailyRowsAsync(connection, ct);
        Assert.NotEqual(afterLate, withStale);
        await ExecAsync(connection, "UPDATE collect.plan_regression_daily_built SET built_seq = late_seq - 1 WHERE server_id = @s AND day = @d",
            ct, ("d", allDays[2].ToDateTime(TimeOnly.MinValue)));

        /* ---- rebuilt: valid again, and equal ---- */
        await BuildDayAsync(connection, allDays[2], ct);
        await BuildDayAsync(connection, allDays[3], ct);
        Assert.Equal(allDays, await BuiltDaysAsync(connection, ct));
        Assert.Equal(afterLate, await DailyRowsAsync(connection, ct));

        /* ---- partial days (#5812): the builder builds an open day through a watermark on first_execution_time, and the
           read takes that day's rows at or above it from the live half. Every row is counted once: below the watermark in
           the day's totals, at or above it live. The empty days from the window's floor are built too, so the live floor
           rises to the lowest watermark and the read is bounded the way it is on a current store. Day 2 is cut between its
           seeded interval (12:00) and the late one (14:00); day 9 at 11:00, so its regressed plans' intervals are all live and
           only the one that crossed midnight into it is in its totals; day 10 at its own midnight, so it holds only the interval that crossed into it from 23:40 the
           day before. ---- */
        var floorDays = Enumerable.Range(0, (T0 - WindowStart).Days).Select(i => DateOnly.FromDateTime(WindowStart.AddDays(i))).ToList();
        foreach (var day in floorDays) await BuildDayAsync(connection, day, ct);
        var cut2 = T0.AddDays(2).AddHours(13);
        await BuildDayAsync(connection, allDays[2], ct, cut2);
        await BuildDayAsync(connection, allDays[9], ct, T0.AddDays(9).AddHours(11));
        await BuildDayAsync(connection, allDays[10], ct, T0.AddDays(10));
        var partial = await BuiltDaysWithWatermarksAsync(connection, ct);
        Assert.Equal(floorDays.Concat(allDays).ToList(), partial.Select(b => b.Day).ToList());
        Assert.Equal(cut2, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(PgFactCollector.PlanRegressionWindowFloor(WindowStart), partial));
        Assert.Equal(afterLate, await DailyRowsAsync(connection, ct));

        /* Not vacuous: read as whole days, the partial builds lose the rows above their watermarks (the late interval at
           14:00 on day 2 among them). */
        Assert.NotEqual(afterLate, await DailyRowsAsync(connection, ct, watermarksAsWholeDays: true));
    }

    /* SCRATCH-EXPLAIN-BEGIN (removed before the push) */
    [Fact]
    public async Task ScratchExplain_DayPartitions()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "no store");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await GiveTheTableTheShapeAsync(connection, DailyShape.DayPartitions, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var runner = new DarlingCollectorRunner(postgres, new CollectorDeltaCalculator());
        await SeedAsync(runner, ct);
        await ExecAsync(connection, "UPDATE collect.query_store_interval_latest_coverage SET filled_since = @a WHERE server_id = @s", ct, ("a", WindowStart.AddDays(-2)));
        foreach (var day in Enumerable.Range(0, 12).Select(i => DateOnly.FromDateTime(T0.AddDays(i)))) await BuildDayAsync(connection, day, ct);
        await RunAsync(connection, "ANALYZE collect.plan_regression_daily", ct);

        var days = await BuiltDaysWithWatermarksAsync(connection, ct);
        var floor = PgFactCollector.PlanRegressionWindowFloor(WindowStart);
        var lines = new List<string>();
        await using (var count = new NpgsqlCommand("SELECT count(*) FROM pg_inherits WHERE inhparent = to_regclass('collect.plan_regression_daily')", connection))
        {
            lines.Add("partitions of the parent: " + await count.ExecuteScalarAsync(ct) + ", built days read: " + days.Count);
        }

        await using (var command = new NpgsqlCommand("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) " + PgFactCollector.PlanRegressionDailySql, connection))
        {
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = days.Select(b => b.Day).ToArray() });
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionLiveFloorWithWatermarks(floor, days));
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, floor.AddDays(-1));
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Timestamp, Value = days.Select(b => b.ThroughOrDayEnd).ToArray() });
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) lines.Add(reader.GetString(0));
        }

        /* the same read for ONE built day, to show the prune */
        await using (var one = new NpgsqlCommand("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT d.query_id, SUM(d.execs) FROM plan_regression_daily AS d WHERE d.server_id = $1 AND d.day = ANY($2::date[]) GROUP BY d.query_id", connection))
        {
            one.Parameters.AddWithValue(ServerId);
            one.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Date, Value = new[] { DateOnly.FromDateTime(T0.AddDays(3)), DateOnly.FromDateTime(T0.AddDays(4)) } });
            lines.Add("-- two days:");
            await using var reader = await one.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) lines.Add(reader.GetString(0));
        }

        System.IO.File.WriteAllLines("explain.txt", lines);
    }
    /* SCRATCH-EXPLAIN-END */

    /* ---------------------------------------------------------------------------------------------------------- */

    /// <summary>A migrated store holds the partitioned parent and its legacy partition. A plain table is what a store before V360 holds
    /// (the table made again from the parent's columns, with V168's two indexes). The day shape drops the legacy partition, which is empty
    /// before the seed, and makes a partition for every day the test builds, plus the DEFAULT.</summary>
    private static async Task GiveTheTableTheShapeAsync(NpgsqlConnection connection, DailyShape shape, CancellationToken ct)
    {
        switch (shape)
        {
            case DailyShape.PlainTable:
                await RunAsync(connection,
                    "CREATE TABLE collect.pr_shape (LIKE collect.plan_regression_daily INCLUDING DEFAULTS);"
                    + "DROP TABLE collect.plan_regression_daily CASCADE;"
                    + "ALTER TABLE collect.pr_shape RENAME TO plan_regression_daily;"
                    + "CREATE UNIQUE INDEX ux_plan_regression_daily ON collect.plan_regression_daily (server_id, day, database_name, query_id, plan_id, replica_role, query_plan_hash) NULLS NOT DISTINCT;"
                    + "CREATE INDEX ix_plan_regression_daily_server_day ON collect.plan_regression_daily (server_id, day);",
                    ct);
                Assert.Equal("r", await RelKindAsync(connection, ct));
                break;

            case DailyShape.DayPartitions:
                await RunAsync(
                    connection,
                    "ALTER TABLE collect.plan_regression_daily DETACH PARTITION collect.plan_regression_daily_legacy;"
                    + "DROP TABLE collect.plan_regression_daily_legacy;"
                    + "CREATE TABLE collect.plan_regression_daily_default PARTITION OF collect.plan_regression_daily DEFAULT;",
                    ct);
                for (var day = T0.AddDays(-6); day <= T0.AddDays(14); day = day.AddDays(1))
                {
                    await RunAsync(
                        connection,
                        $"CREATE TABLE collect.plan_regression_daily_p{day:yyyyMMdd} PARTITION OF collect.plan_regression_daily "
                        + $"FOR VALUES FROM ('{day:yyyy-MM-dd}') TO ('{day.AddDays(1):yyyy-MM-dd}');",
                        ct);
                }

                Assert.Equal("p", await RelKindAsync(connection, ct));
                break;

            default:
                Assert.Equal("p", await RelKindAsync(connection, ct));
                break;
        }
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string> RelKindAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT relkind::text FROM pg_class WHERE oid = to_regclass('collect.plan_regression_daily')", connection);
        return (string)(await command.ExecuteScalarAsync(ct))!;
    }

    private static QueryStoreCollector.Row Row(
        string database, long queryId, long planId, long intervalId, DateTime first, DateTime last, long executions,
        long cpuUs, string? role = null, string type = "Regular", bool forced = false, string? planHash = null) => new()
        {
            DatabaseName = database,
            QueryId = queryId,
            PlanId = planId,
            ExecutionTypeDesc = type,
            FirstExecutionTime = first,
            LastExecutionTime = last,
            QueryHash = "0xQ" + queryId.ToString(CultureInfo.InvariantCulture),
            QueryPlanHash = planHash ?? "0xP" + planId.ToString(CultureInfo.InvariantCulture),
            ExecutionCount = executions,
            AvgCpuTimeUs = cpuUs,
            AvgDurationUs = cpuUs * 3,
            IsForcedPlan = forced,
            ForceFailureCount = forced ? 2 : 0,
            ReplicaRole = role,
            RuntimeStatsIntervalId = intervalId,
        };

    private static (CollectorContext Context, ServerRuntime Server) Harness()
    {
        var context = new CollectorContext
        {
            ServerId = ServerId,
            ServerName = "qsil-5448-host",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
        };
        var server = new ServerRuntime
        {
            Config = new MonitoredServer { Name = "qsil-5448", Host = "qsil-5448-host" },
            ConnectionString = "Server=qsil-5448-host",
            Target = new CollectorTargetInfo { SqlMajorVersion = 16 },
            StorageName = "qsil-5448-host",
            ServerId = ServerId,
            EngineEdition = 3,
        };
        return (context, server);
    }

    /// <summary>Ships batches of (fraction, row) by fraction, one database at a time, at one collection time per fraction.</summary>
    private static async Task WriteAsync(
        DarlingCollectorRunner runner, IReadOnlyList<(double Fraction, QueryStoreCollector.Row Row)> rows, DateTime closedCollection, CancellationToken ct)
    {
        var (context, server) = Harness();
        foreach (var fraction in rows.Select(r => r.Fraction).Distinct().OrderBy(f => f))
        {
            var batch = rows.Where(r => r.Fraction == fraction).Select(r => r.Row).ToList();
            var collectionTime = fraction >= 1.0 ? closedCollection : closedCollection.AddMinutes(-20);
            foreach (var perDatabase in batch.GroupBy(r => r.DatabaseName))
            {
                await runner.WriteBackfillBatchAsync(QueryStoreCollector.Instance, perDatabase.ToList(), server, collectionTime, context, ct);
            }
        }
    }

    /// <summary>
    /// Ten days of intervals, each an open snapshot and then its closed one. Query 100 regresses on the NULL role,
    /// 200 on a named one, 300 has one plan, 400 is only ever non-Regular, 500's intervals straddle midnight, 600's
    /// cheap plan is forced, 700's plans 7001 and 7002 share a hash, and 800 has a NULL execution count on one interval.
    /// </summary>
    private static async Task SeedAsync(DarlingCollectorRunner runner, CancellationToken ct)
    {
        var interval = 5000L;
        for (var day = 0; day < 10; day++)
        {
            var start = T0.AddDays(day).AddHours(12);
            interval++;

            var rows = new List<(double Fraction, QueryStoreCollector.Row Row)>();
            void Both(string db, long query, long plan, long execs, long cpu, string? role = null, string type = "Regular", bool forced = false, string? hash = null)
            {
                rows.Add((0.5, Row(db, query, plan, interval, start, start.AddMinutes(25), execs / 2, cpu, role, type, forced, hash)));
                rows.Add((1.0, Row(db, query, plan, interval, start, start.AddMinutes(55), execs, cpu, role, type, forced, hash)));
            }

            if (day is >= 1 and <= 3) Both("qsA", 100, 1001, 300, 100);
            if (day is 8 or 9) Both("qsA", 100, 1002, 20000, 1000);
            if (day == 2) Both("qsB", 200, 2001, 500, 200, role: "secondary1");
            if (day == 9) Both("qsB", 200, 2002, 30000, 900, role: "secondary1");
            Both("qsB", 300, 3001, 1000, 50);
            if (day == 5) Both("qsA", 400, 4001, 90, 70, type: "Aborted");
            if (day is >= 1 and <= 3) Both("qsA", 600, 6001, 400, 60, forced: true);
            if (day is 8 or 9) Both("qsA", 600, 6002, 25000, 800);
            if (day is >= 1 and <= 3) Both("qsA", 700, 7001, 200, 40, hash: "0xPSAME");
            if (day == 5) Both("qsA", 700, 7002, 200, 40, hash: "0xPSAME");
            if (day == 9) Both("qsA", 700, 7003, 30000, 700);
            if (day is >= 1 and <= 3) Both("qsA", 800, 8001, 200, 30);
            if (day is 8 or 9) Both("qsA", 800, 8002, 20000, 600);

            await WriteAsync(runner, rows, start.AddMinutes(65), ct);

            /* 500: an interval that opens at 23:40 and closes at 00:35 the next day, so its first execution is in one
               day and its last in the next. Shipped on its own, collected after it closes. */
            var late = T0.AddDays(day).AddHours(23).AddMinutes(40);
            var straddle = new List<(double Fraction, QueryStoreCollector.Row Row)>();
            if (day is >= 1 and <= 3)
            {
                straddle.Add((0.5, Row("qsA", 500, 5001, interval + 100, late, late.AddMinutes(10), 150, 80)));
                straddle.Add((1.0, Row("qsA", 500, 5001, interval + 100, late, late.AddMinutes(55), 300, 80)));
            }

            if (day is 8 or 9)
            {
                straddle.Add((0.5, Row("qsA", 500, 5002, interval + 100, late, late.AddMinutes(10), 10000, 900)));
                straddle.Add((1.0, Row("qsA", 500, 5002, interval + 100, late, late.AddMinutes(55), 20000, 900)));
            }

            await WriteAsync(runner, straddle, late.AddMinutes(65), ct);
        }
    }

    /* ---- the reads, bound as the collector binds them --------------------------------------------------- */

    private static async Task<List<string>> TableRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(PgFactCollector.PlanRegressionTableSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        command.Parameters.AddWithValue(TimeRangeStart.AddDays(-15));
        return await RowsAsync(command, ct);
    }

    private static async Task<List<DateOnly>> BuiltDaysAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var days = new List<DateOnly>();
        await using var command = new NpgsqlCommand(PlanRegressionDaily.BuiltDaysSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PgFactCollector.PlanRegressionWindowFloor(WindowStart));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) days.Add(reader.GetFieldValue<DateOnly>(0));
        return days;
    }

    /// <summary>The built days with their watermarks (#5812), as the collector reads them.</summary>
    private static async Task<List<PlanRegressionDaily.BuiltDay>> BuiltDaysWithWatermarksAsync(NpgsqlConnection connection, CancellationToken ct)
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

    /// <summary>The daily read, bound the way the collector binds it: the built days, the live floor from their watermarks,
    /// and the watermarks themselves ($6, #5812).</summary>
    private static async Task<List<string>> DailyRowsAsync(NpgsqlConnection connection, CancellationToken ct, bool watermarksAsWholeDays = false)
    {
        var days = await BuiltDaysWithWatermarksAsync(connection, ct);
        if (watermarksAsWholeDays)
        {
            days = days.Select(b => new PlanRegressionDaily.BuiltDay(b.Day, null)).ToList();
        }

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

    /// <summary>What the builder does for one day (the builder's tick, minus its lock and timeout): replace the day's rows, then
    /// stamp the built row at the sequence read before the build. <paramref name="through"/> is the watermark ($5, #5812): the
    /// next midnight for a whole day, as the builder stamps a day older than its watermark, or an hour inside the day for a
    /// partial build of an open day.</summary>
    private static async Task BuildDayAsync(NpgsqlConnection connection, DateOnly day, CancellationToken ct, DateTime? through = null)
    {
        var d = day.ToDateTime(TimeOnly.MinValue);
        var watermark = through ?? d.AddDays(1);
        await ExecAsync(connection, "INSERT INTO collect.plan_regression_daily_built (server_id, day) VALUES (@s, @d) ON CONFLICT DO NOTHING",
            ct, ("d", d));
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
            build.Parameters.AddWithValue(NpgsqlDbType.Timestamp, watermark);
            await build.ExecuteScalarAsync(ct);
        }

        await ExecAsync(connection,
            "UPDATE collect.plan_regression_daily_built SET " + PartialAwareStamp + ", built_at = @d, source_rows = 0 WHERE server_id = @s AND day = @d",
            ct, ("d", d), ("q", seq), ("t", watermark));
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

    /// <summary>The stamp <c>PlanRegressionDaily.MarkBuiltSql</c> writes (#5812): a watermark at the next midnight is a whole build
    /// (<c>built_seq</c>), an earlier one a partial build (<c>partial_seq</c> and <c>built_through</c>, <c>built_seq</c> NULL).</summary>
    private const string PartialAwareStamp = "built_seq = CASE WHEN @t::timestamp >= (@d::date + 1)::timestamp THEN @q::bigint END, "
        + "partial_seq = CASE WHEN @t::timestamp >= (@d::date + 1)::timestamp THEN NULL ELSE @q::bigint END, "
        + "built_through = CASE WHEN @t::timestamp >= (@d::date + 1)::timestamp THEN NULL ELSE @t::timestamp END";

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
