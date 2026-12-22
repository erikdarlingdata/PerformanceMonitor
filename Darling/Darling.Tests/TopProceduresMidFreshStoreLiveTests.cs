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
using NpgsqlTypes;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Line = (string Database, string Schema, string Object, string Type, long Executions, long CpuUs, long ElapsedUs, long MinCpu, long MaxCpu, long MinElapsed, long MaxElapsed);

namespace Darling.Tests;

/// <summary>
/// #12292: a store whose interval hourly never filled (a store built after the interval hourlies were frozen) has only the io hourly, and the
/// stitch names it in the interval hourly's place. A raw top-procedures window on such a store reads the io hourly mid with the raw edges, and the
/// page is the plain raw page of the window, for every non-reads ranking. A raw row in a mid hour the io hourly never built for the server still
/// sends the read to raw.
///
/// <para><b>The store.</b> Only the io hourly is refreshed, so the interval hourly and the legacy hourly stay empty and the io hourly reaches back
/// past the window start. Each test asserts that shape before it reads.</para>
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database, because it builds continuous aggregates the shared fixture must never inherit.</para>
/// </summary>
public sealed class TopProceduresMidFreshStoreLiveTests
{
    private const int ServerId = -1229201;
    private const string ServerName = "a12292-mid-fresh-store";
    private const int Top = 10;

    private static DateTime FloorToHour(DateTime t) => new(t.Year, t.Month, t.Day, t.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>Four procedures with a row around every hour of 48 hours, each hour's sums differing by procedure, so the page's order and totals
    /// come from every hour the mid and the edges read.</summary>
    [Fact]
    public Task AFreshStoresWindow_ReadsTheIoHourlyMid_AndAnswersThePlainRawPage() =>
        WithFreshStoreAsync(SeedEveryHourAsync, async (source, end, ct) =>
        {
            var start = end.AddHours(-46).AddMinutes(20);
            var windowEnd = end.AddHours(-2).AddMinutes(40);
            await AssertFreshShapeAsync(source, start, windowEnd, ct);

            foreach (var ranking in new[] { TopRanking.Cpu, TopRanking.Duration })
            {
                var raw = await ReadRawPageAsync(source, ranking, start, windowEnd, ct);
                Assert.NotEmpty(raw);

                var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, windowEnd, Top, DatabaseFilter.All, ranking, ct);
                Assert.Equal(RetentionTier.Raw, result.Tier);
                Assert.True(result.ServedByHourlyMid, $"{ranking}: the read is served by the io hourly mid");
                Assert.Equal(raw, PageOf(result));
            }
        });

    /// <summary>A raw row sits in a mid hour the io hourly never built for the server: the mid is planned on the io hourly and the read falls back to raw.</summary>
    [Fact]
    public Task AFreshStoresWindowWithAHole_FallsBackToTheRawPage() =>
        WithFreshStoreAsync(SeedSparseAsync, async (source, end, ct) =>
        {
            var start = end.AddHours(-48);
            await AssertFreshShapeAsync(source, start, end, ct);

            await PlantAsync(source, 3, end.AddHours(-20).AddMinutes(10), "usp_Late", 4, 3000, 3500, ct);

            var raw = await ReadRawPageAsync(source, TopRanking.Cpu, start, end, ct);
            Assert.Contains(raw, line => line.Object == "usp_Late");

            var result = await DarlingDataReader.GetTopProceduresByCpuRoutedAsync(source, ServerId, start, end, Top, DatabaseFilter.All, TopRanking.Cpu, ct);
            Assert.Equal(RetentionTier.Raw, result.Tier);
            Assert.False(result.ServedByHourlyMid);
            Assert.Equal(raw, PageOf(result));
        });

    /// <summary>The store is the fresh shape (no interval hourly row, the io hourly reaching the window) and the planner takes the mid on the io hourly.</summary>
    private static async Task AssertFreshShapeAsync(NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct)
    {
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(source, ct);
        Assert.Null(coverage.FloorOf(TimescaleSupport.ProcedureStatsIntervalHourlyView));
        Assert.Null(coverage.FloorOf(TimescaleSupport.ProcedureStatsHourlyView));
        Assert.NotNull(coverage.FloorOf(TimescaleSupport.ProcedureStatsIoHourlyView));

        var mid = DarlingDataReader.PlanProceduresHourlyMid(rollups, coverage, TopRanking.Cpu, start, end);
        Assert.NotNull(mid);
        Assert.Equal(TimescaleSupport.ProcedureStatsIoHourlyView, mid!.View);
    }

    private static List<Line> PageOf(DarlingDataReader.TopProceduresReadResult result) =>
        result.Rows
            .Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType.Trim(), r.TotalExecutions, r.TotalCpuUs, r.TotalElapsedUs,
                r.MinCpuUs, r.MaxCpuUs, r.MinElapsedUs, r.MaxElapsedUs))
            .ToList();

    /// <summary>The plain raw statement over the window, bound as the routed read binds it, the page's columns by name.</summary>
    private static async Task<List<Line>> ReadRawPageAsync(NpgsqlDataSource source, TopRanking ranking, DateTime start, DateTime end, CancellationToken ct)
    {
        var sql = QueryTagReadJoin.Apply(TopRankings.Apply(DarlingDataReader.TopProceduresSql, ranking, hourly: false), ServerId, null);
        await using var command = source.CreateCommand(sql);
        DarlingMcpReadParameters.AddWindow(command, ServerId, start, end);
        DarlingMcpReadParameters.AddInt(command, Top);
        command.Parameters.Add(DatabaseFilter.All.Parameter());
        command.Parameters.Add(DatabaseFilter.All.ExcludeParameter());

        var rows = new List<Line>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            long Value(string name) => reader.IsDBNull(reader.GetOrdinal(name)) ? 0 : reader.GetInt64(reader.GetOrdinal(name));
            rows.Add((
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3).Trim(),
                Value("total_executions"),
                Value("total_cpu_us"),
                Value("total_elapsed_us"),
                Value("min_worker_time"),
                Value("max_worker_time"),
                Value("min_elapsed_time"),
                Value("max_elapsed_time")));
        }

        return rows;
    }

    /// <summary>Mints a scratch TimescaleDB store with the rollups and the name index, seeds it, refreshes only the io hourly, then runs the body.</summary>
    private static async Task WithFreshStoreAsync(
        Func<NpgsqlConnection, DateTime, DateTime, CancellationToken, Task> seed, Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live top procedures fresh store tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The mid route reads a TimescaleDB continuous aggregate.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await ExecAsync(connection, ProcedureStatsNameIndex.CreateSql, ct);

        var end = FloorToHour(DateTime.UtcNow);
        var seedStart = end.AddHours(-48);
        var bodySucceeded = false;
        try
        {
            await seed(connection, seedStart, end, ct);

            await using var refresh = new NpgsqlCommand(
                $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.ProcedureStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart.AddHours(-1));
            refresh.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
            await refresh.ExecuteNonQueryAsync(ct);

            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(source, end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Four procedures (two databases) with a row at several offsets around every hour. Executions, CPU and elapsed differ by procedure and by
    /// hour, and each row carries extremes of its own.</summary>
    private static async Task SeedEveryHourAsync(NpgsqlConnection connection, DateTime seedStart, DateTime end, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                 last_execution_time, sample_interval_seconds)
            SELECT {ServerId}::bigint * 100000 + row_number() OVER (ORDER BY h, o.s, p.n),
                   h + o.s * interval '1 second', {ServerId}, '{ServerName}', p.db, 'dbo', p.name, 'P', '0x' || p.name,
                   1 + ((e + p.n) % 4),
                   100 * p.n + (e % 23) * 3 + (o.s % 7),
                   200 * p.n + (e % 17) * 5 + (o.s % 11),
                   5 + (e % 11) * 3 + p.n,
                   60 + (e % 13) * 7 + p.n * 10 + (o.s % 5),
                   9 + (e % 7) * 2 + p.n,
                   120 + (e % 19) * 6 + p.n * 15 + (o.s % 3),
                   h + o.s * interval '1 second', 300
            FROM generate_series($1::timestamp, $2::timestamp - interval '1 hour', interval '1 hour') AS h,
                 LATERAL (SELECT (extract(epoch FROM h) / 3600)::bigint AS e) AS ev,
                 (VALUES (-1), (0), (1), (900), (1800), (2700)) AS o(s),
                 (VALUES (1, 'Sales', 'usp_A'), (2, 'Sales', 'usp_B'), (3, 'Ops', 'usp_C'), (4, 'Ops', 'usp_D')) AS p(n, db, name)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, seedStart);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, end);
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>An anchor row in the first mid hour and one keyed procedure with a row 36 hours back and a row 6 hours back, so most hours of the
    /// window hold no row of the server.</summary>
    private static async Task SeedSparseAsync(NpgsqlConnection connection, DateTime seedStart, DateTime end, CancellationToken ct)
    {
        _ = seedStart;
        await PlantAsync(connection, 0, end.AddHours(-47).AddMinutes(5), "usp_Anchor", 1, 10, 20, ct);
        await PlantAsync(connection, 1, end.AddHours(-36).AddMinutes(5), "usp_Keyed", 2, 500, 900, ct);
        await PlantAsync(connection, 2, end.AddHours(-6), "usp_Keyed", 3, 700, 1100, ct);
    }

    private static async Task PlantAsync(
        NpgsqlDataSource source, int index, DateTime at, string name, long executions, long cpuUs, long elapsedUs, CancellationToken ct)
    {
        await using var connection = await source.OpenConnectionAsync(ct);
        await PlantAsync(connection, index, at, name, executions, cpuUs, elapsedUs, ct);
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, int index, DateTime at, string name, long executions, long cpuUs, long elapsedUs, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand($"""
            INSERT INTO collect.procedure_stats
                (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type, sql_handle,
                 delta_execution_count, delta_worker_time, delta_elapsed_time, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                 last_execution_time, sample_interval_seconds)
            VALUES ({ServerId}::bigint * 1000 + $1, $2, {ServerId}, '{ServerName}', 'Sales', 'dbo', $3, 'P', $4, $5, $6, $7, $6, $6, $7, $7, $2, 300)
            """, connection);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, (long)index);
        insert.Parameters.AddWithValue(NpgsqlDbType.Timestamp, at);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, name);
        insert.Parameters.AddWithValue(NpgsqlDbType.Text, "0x" + name);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, executions);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, cpuUs);
        insert.Parameters.AddWithValue(NpgsqlDbType.Bigint, elapsedUs);
        await insert.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
