/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The rows the hourly and daily rollup definitions make of seeded raw rows, each row with every column in order.
/// <para><b>#1776 own-store</b>: each test mints its own scratch database, so the class is not in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class RollupDefinitionsRowsLiveTests
{
    private const int ServerId = -1467311;
    private static readonly DateTime Ten = new(2026, 1, 5, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime NextDay = Ten.Date.AddDays(1);

    [Fact]
    public async Task QueryStats_RollsUpPerStatement_ByHour_ThenByDay()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);

        foreach (var (at, units) in new[] { (Ten, 30L), (Ten.AddHours(1).AddSeconds(-1), 10L), (Ten.AddHours(1), 100L), (NextDay, 1_000L) })
        {
            await SeedQueryAsync(connection, at, units, ct);
        }

        /* One row per grouping column that differs in that column only. */
        await SeedQueryAsync(connection, Ten, 2, ct, server: ServerId - 1);
        await SeedQueryAsync(connection, Ten, 3, ct, serverName: "srv2");
        await SeedQueryAsync(connection, Ten, 4, ct, database: "db2");
        await SeedQueryAsync(connection, Ten, 5, ct, hash: "h2");
        await SeedQueryAsync(connection, Ten, 6, ct, handle: "s2");

        string[] others =
        [
            Row($"({ServerId - 1},srv,db,h,s", Ten, 2), Row($"({ServerId},srv2,db,h,s", Ten, 3), Row($"({ServerId},srv,db2,h,s", Ten, 4),
            Row($"({ServerId},srv,db,h2,s", Ten, 5), Row($"({ServerId},srv,db,h,s2", Ten, 6),
        ];
        var key = $"({ServerId},srv,db,h,s";
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStatsHourlySql, TimescaleSupport.QueryStatsHourlyView,
            [.. others, Row(key, Ten, 40, 10, 30, 2), Row(key, Ten.AddHours(1), 100), Row(key, NextDay, 1_000)], ct);
        await ExecAsync(connection, "DELETE FROM collect.query_stats", ct); /* the daily rollup reads the hourly one */
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStatsDailySql, TimescaleSupport.QueryStatsDailyView,
            [.. others.Select(OnItsDay), Row(key, Ten.Date, 140, 10, 100, 3), Row(key, NextDay, 1_000)], ct);
    }

    [Fact]
    public async Task ProcedureStats_RollsUpPerProcedure_ByHour_ThenByDay()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);

        foreach (var (at, units) in new[] { (Ten, 30L), (Ten.AddHours(1).AddSeconds(-1), 10L), (Ten.AddHours(1), 100L), (NextDay, 1_000L) })
        {
            await SeedProcedureAsync(connection, at, units, ct);
        }

        await SeedProcedureAsync(connection, Ten, 2, ct, server: ServerId - 1);
        await SeedProcedureAsync(connection, Ten, 3, ct, serverName: "srv2");
        await SeedProcedureAsync(connection, Ten, 4, ct, database: "db2");
        await SeedProcedureAsync(connection, Ten, 5, ct, schema: "sales");
        await SeedProcedureAsync(connection, Ten, 6, ct, name: "p2");

        string[] others =
        [
            Row($"({ServerId - 1},srv,db,dbo,p", Ten, 2), Row($"({ServerId},srv2,db,dbo,p", Ten, 3), Row($"({ServerId},srv,db2,dbo,p", Ten, 4),
            Row($"({ServerId},srv,db,sales,p", Ten, 5), Row($"({ServerId},srv,db,dbo,p2", Ten, 6),
        ];
        var key = $"({ServerId},srv,db,dbo,p";
        await AssertRollupAsync(connection, TimescaleSupport.CreateProcedureStatsHourlySql, TimescaleSupport.ProcedureStatsHourlyView,
            [.. others, Row(key, Ten, 40, 10, 30, 2), Row(key, Ten.AddHours(1), 100), Row(key, NextDay, 1_000)], ct);
        await ExecAsync(connection, "DELETE FROM collect.procedure_stats", ct); /* the daily rollup reads the hourly one */
        await AssertRollupAsync(connection, TimescaleSupport.CreateProcedureStatsDailySql, TimescaleSupport.ProcedureStatsDailyView,
            [.. others.Select(OnItsDay), Row(key, Ten.Date, 140, 10, 100, 3), Row(key, NextDay, 1_000)], ct);
    }

    /// <summary>The database rollup adds up the statements of a database with their reads and writes, and leaves out a row with no
    /// worker time, as the reads over the raw table do.</summary>
    [Fact]
    public async Task QueryStatsPerDatabase_AddsUpReadsAndWrites_WithoutRowsThatHaveNoWorkerTime()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);

        await SeedQueryAsync(connection, Ten, 30, ct);
        await SeedQueryAsync(connection, Ten.AddHours(1).AddSeconds(-1), 10, ct, hash: "h2", handle: "s2");
        await SeedQueryAsync(connection, Ten.AddHours(1), 100, ct);
        await SeedQueryAsync(connection, NextDay, 1_000, ct);
        await SeedQueryAsync(connection, Ten.AddMinutes(30), 9_000, ct, noWorkerTime: true);
        await SeedQueryAsync(connection, Ten, 2, ct, server: ServerId - 1);
        await SeedQueryAsync(connection, Ten, 3, ct, serverName: "srv2");
        await SeedQueryAsync(connection, Ten, 4, ct, database: "db2");

        string[] others =
        [
            DatabaseRow($"({ServerId - 1},srv,db", Ten, 2, Ten), DatabaseRow($"({ServerId},srv2,db", Ten, 3, Ten), DatabaseRow($"({ServerId},srv,db2", Ten, 4, Ten),
        ];
        var key = $"({ServerId},srv,db";
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStatsDbHourlySql, TimescaleSupport.QueryStatsDbHourlyView,
            [.. others, DatabaseRow(key, Ten, 40, Ten.AddHours(1).AddSeconds(-1), 2), DatabaseRow(key, Ten.AddHours(1), 100, Ten.AddHours(1)), DatabaseRow(key, NextDay, 1_000, NextDay)], ct);
        await ExecAsync(connection, "DELETE FROM collect.query_stats", ct); /* the daily rollup reads the hourly one */
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStatsDbDailySql, TimescaleSupport.QueryStatsDbDailyView,
            [
                DatabaseRow($"({ServerId - 1},srv,db", Ten.Date, 2, Ten), DatabaseRow($"({ServerId},srv2,db", Ten.Date, 3, Ten), DatabaseRow($"({ServerId},srv,db2", Ten.Date, 4, Ten),
                DatabaseRow(key, Ten.Date, 140, Ten.AddHours(1), 3), DatabaseRow(key, NextDay, 1_000, NextDay),
            ], ct);
    }

    /// <summary>The Query Store rollups weigh each average by its executions, and group by module and query hash with the query and
    /// plan ids left out. Neither keeps an index per grouping column (#4503).</summary>
    [Fact]
    public async Task QueryStoreStats_WeighsAveragesByExecutions_PerModuleAndQueryHash_WithNoGroupIndexes()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);

        /* The peak is far above the average, so a peak of averages fails. */
        await SeedStoreAsync(connection, Ten, 3, 100, ct, peak: 900);
        await SeedStoreAsync(connection, Ten.AddHours(1).AddSeconds(-1), 1, 200, ct, query: 2, plan: 2);
        await SeedStoreAsync(connection, Ten.AddHours(1), 2, 50, ct);
        await SeedStoreAsync(connection, NextDay, 1, 7, ct);
        await SeedStoreAsync(connection, Ten, 1, 2, ct, server: ServerId - 1);
        await SeedStoreAsync(connection, Ten, 1, 3, ct, serverName: "srv2");
        await SeedStoreAsync(connection, Ten, 1, 4, ct, database: "db2");
        await SeedStoreAsync(connection, Ten, 1, 5, ct, module: "m2");
        await SeedStoreAsync(connection, Ten, 1, 6, ct, hash: "h2");

        string[] others =
        [
            StoreRow($"({ServerId - 1},srv,db,m,h", Ten, 1, 2, 2), StoreRow($"({ServerId},srv2,db,m,h", Ten, 1, 3, 3), StoreRow($"({ServerId},srv,db2,m,h", Ten, 1, 4, 4),
            StoreRow($"({ServerId},srv,db,m2,h", Ten, 1, 5, 5), StoreRow($"({ServerId},srv,db,m,h2", Ten, 1, 6, 6),
        ];
        var key = $"({ServerId},srv,db,m,h";
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStoreStatsHourlySql, TimescaleSupport.QueryStoreStatsHourlyView,
            [.. others, StoreRow(key, Ten, 4, 500, 900, 2), StoreRow(key, Ten.AddHours(1), 2, 100, 50), StoreRow(key, NextDay, 1, 7, 7)], ct);
        await ExecAsync(connection, "DELETE FROM collect.query_store_stats", ct); /* the daily rollup reads the hourly one */
        await AssertRollupAsync(connection, TimescaleSupport.CreateQueryStoreStatsDailySql, TimescaleSupport.QueryStoreStatsDailyView,
            [.. others.Select(OnItsDay), StoreRow(key, Ten.Date, 6, 600, 900, 3), StoreRow(key, NextDay, 1, 7, 7)], ct);

        Assert.Empty(await ReadAsync(connection, """
            SELECT i.indexdef
            FROM pg_catalog.pg_indexes AS i
            JOIN timescaledb_information.continuous_aggregates AS a
              ON i.schemaname = a.materialization_hypertable_schema AND i.tablename = a.materialization_hypertable_name
            WHERE i.indexdef LIKE '%query_hash%'
            """, ct));
    }

    /// <summary>Creates the rollup twice, as each service start does, checks that it is a continuous aggregate that starts empty,
    /// fills it and compares every row.</summary>
    private static async Task AssertRollupAsync(NpgsqlConnection connection, string createSql, string view, string[] expected, CancellationToken ct)
    {
        await ExecAsync(connection, createSql, ct);
        await ExecAsync(connection, createSql, ct);
        Assert.Equal([view], await ReadAsync(connection,
            $"SELECT view_name::text FROM timescaledb_information.continuous_aggregates WHERE view_schema = 'collect' AND view_name = '{view}'", ct));
        Assert.Empty(await ReadAsync(connection, $"SELECT r::text FROM collect.{view} AS r", ct));

        await ExecAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', NULL, NULL)", ct);
        Assert.Equal(
            expected.Order(StringComparer.Ordinal),
            (await ReadAsync(connection, $"SELECT r::text FROM collect.{view} AS r", ct)).Order(StringComparer.Ordinal));
    }

    /// <summary>Worker time, elapsed time and executions are 1, 2 and 3 times the units, so no column can stand in for another.</summary>
    private static string Row(string key, DateTime bucket, long sum, long? min = null, long? max = null, int samples = 1)
    {
        var (low, high) = (min ?? sum, max ?? sum);
        return $"{key},{Stamp(bucket)},{sum},{low},{high},{sum * 2},{low * 2},{high * 2},{sum * 3},{low * 3},{high * 3},{samples})";
    }

    private static string DatabaseRow(string key, DateTime bucket, long sum, DateTime lastExecution, int samples = 1) =>
        $"{key},{Stamp(bucket)},{sum},{sum * 4},{sum * 5},{sum * 6},{sum * 3},{Stamp(lastExecution)},{samples})";

    /// <summary>CPU is twice the duration, in the weighted sum and in the peak.</summary>
    private static string StoreRow(string key, DateTime bucket, long executions, long weighted, long peak, int samples = 1) =>
        $"{key},{Stamp(bucket)},{executions},{weighted},{weighted * 2},{peak},{peak * 2},{samples})";

    private static string Stamp(DateTime at) => FormattableString.Invariant($"\"{at:yyyy-MM-dd HH:mm:ss}\"");

    private static string OnItsDay(string row) => row.Replace(Stamp(Ten), Stamp(Ten.Date), StringComparison.Ordinal);

    private static Task SeedQueryAsync(
        NpgsqlConnection connection, DateTime at, long units, CancellationToken ct, int server = ServerId, string serverName = "srv",
        string database = "db", string hash = "h", string handle = "s", bool noWorkerTime = false) =>
        StoreRowSeed.InsertAsync(connection, "query_stats", server, serverName, at, ct,
            ("server_name", serverName), ("database_name", database), ("query_hash", hash), ("sql_handle", handle),
            ("delta_worker_time", noWorkerTime ? null : units), ("delta_elapsed_time", units * 2), ("delta_execution_count", units * 3),
            ("delta_logical_reads", units * 4), ("delta_physical_reads", units * 5), ("delta_logical_writes", units * 6), ("last_execution_time", at));

    private static Task SeedProcedureAsync(
        NpgsqlConnection connection, DateTime at, long units, CancellationToken ct, int server = ServerId, string serverName = "srv",
        string database = "db", string schema = "dbo", string name = "p") =>
        StoreRowSeed.InsertAsync(connection, "procedure_stats", server, serverName, at, ct,
            ("server_name", serverName), ("database_name", database), ("schema_name", schema), ("object_name", name),
            ("delta_worker_time", units), ("delta_elapsed_time", units * 2), ("delta_execution_count", units * 3));

    private static Task SeedStoreAsync(
        NpgsqlConnection connection, DateTime at, long executions, long duration, CancellationToken ct, int server = ServerId, string serverName = "srv",
        string database = "db", string module = "m", string hash = "h", long query = 1, long plan = 1, long? peak = null) =>
        StoreRowSeed.InsertAsync(connection, "query_store_stats", server, serverName, at, ct,
            ("server_name", serverName), ("database_name", database), ("module_name", module), ("query_hash", hash), ("query_id", query), ("plan_id", plan),
            ("execution_count", executions), ("avg_duration_us", duration), ("avg_cpu_time_us", duration * 2), ("max_duration_us", peak ?? duration), ("max_cpu_time_us", (peak ?? duration) * 2));

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run this live test.");
        var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        return scratch;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescale = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescale, "The rollup definitions need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ScratchPostgres.StopSchedulerAsync(connection, ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<string>> ReadAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var rows = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }
}
