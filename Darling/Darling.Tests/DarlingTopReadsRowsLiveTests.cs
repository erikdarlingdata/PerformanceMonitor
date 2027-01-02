/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>The top reads of the MCP tools group, filter and rank the rows of their window.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DarlingTopReadsRowsLiveTests
{
    private const int Server = 1;
    private const int OtherServer = 2;

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, LiveClock.NowNotAfterReal(), ct);
    }

    [Fact]
    public Task Procedures_GroupByTheirFullName_MostCpuFirst_UnmeasuredCpuLast() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var start = end.AddHours(-1);
        Task Procedure(DateTime at, string database, string schema, string name, string type, long? cpu, long elapsed, int interval = 60, int server = Server) =>
            StoreRowSeed.InsertAsync(connection, "procedure_stats", server, "s" + server, at, ct,
                ("database_name", database), ("schema_name", schema), ("object_name", name), ("object_type", type),
                ("delta_execution_count", 1L), ("delta_worker_time", cpu), ("delta_elapsed_time", elapsed), ("sample_interval_seconds", interval));

        var at = end.AddMinutes(-30);
        await Procedure(at, "Alpha", "dbo", "p", "PROCEDURE", 1000, 10);
        await Procedure(end, "Alpha", "dbo", "p", "PROCEDURE", 2000, 20);
        await Procedure(at, "Beta", "dbo", "p", "PROCEDURE", 400, 30);
        await Procedure(at, "Alpha", "app", "p", "PROCEDURE", 300, 40);
        await Procedure(at, "Alpha", "dbo", "q", "PROCEDURE", 200, 50);
        await Procedure(at, "Alpha", "dbo", "p", "TRIGGER", 100, 60);
        for (var i = 0; i < 12; i++)
        {
            await Procedure(at, "Alpha", "dbo", "unmeasured" + i, "PROCEDURE", null, 1_000_000);
        }

        await Procedure(start, "Beta", "dbo", "p", "PROCEDURE", 50_000, 1);
        await Procedure(end.AddSeconds(1), "Beta", "dbo", "p", "PROCEDURE", 50_000, 1);
        await Procedure(at, "Beta", "dbo", "p", "PROCEDURE", 50_000, 1, interval: 0);
        await Procedure(at, "Beta", "dbo", "p", "PROCEDURE", 50_000, 1, server: OtherServer);

        var rows = await DarlingDataReader.GetTopProceduresByCpuAsync(postgres, Server, start, end, 5, databaseName: null, cancellationToken: ct);
        Assert.Equal(
            new[]
            {
                ("Alpha", "dbo", "p", "PROCEDURE", 3000L, 30L), ("Beta", "dbo", "p", "PROCEDURE", 400L, 30L), ("Alpha", "app", "p", "PROCEDURE", 300L, 40L),
                ("Alpha", "dbo", "q", "PROCEDURE", 200L, 50L), ("Alpha", "dbo", "p", "TRIGGER", 100L, 60L)
            },
            rows.Select(r => (r.DatabaseName, r.SchemaName, r.ObjectName, r.ObjectType, r.TotalCpuUs, r.TotalElapsedUs)));

        var beta = await DarlingDataReader.GetTopProceduresByCpuAsync(postgres, Server, start, end, 50, "Beta", cancellationToken: ct);
        Assert.Equal(("Beta", 400L), Assert.Single(beta.Select(r => (r.DatabaseName, r.TotalCpuUs))));
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Queries_MostCpuFirst_UnmeasuredCpuLast(bool rollUpByHostObject) => RunAsync(async (connection, postgres, end, ct) =>
    {
        Task Query(string hash, long? cpu, long elapsed) =>
            StoreRowSeed.InsertAsync(connection, "query_stats", Server, "s1", end.AddMinutes(-30), ct,
                ("database_name", "Alpha"), ("query_hash", hash), ("query_text", "SELECT " + hash), ("host_object_name", null),
                ("delta_execution_count", 1L), ("delta_worker_time", cpu), ("delta_elapsed_time", elapsed), ("sample_interval_seconds", 60));

        await Query("0xLESS", 5, 900);
        await Query("0xMORE", 9, 1);
        for (var i = 0; i < 12; i++)
        {
            await Query("0xUNMEASURED" + i, null, 1_000_000);
        }

        var rows = await DarlingDataReader.GetTopQueriesByCpuAsync(
            postgres, Server, end.AddHours(-1), end, 2, databaseName: null, rollUpByHostObject: rollUpByHostObject, cancellationToken: ct);

        Assert.Equal(new[] { ("0xMORE", 9L), ("0xLESS", 5L) }, rows.Select(r => (r.QueryHash, r.TotalCpuUs)));
    });

    private static Task StoreQueryAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collected, DateTime intervalStart, long executions, double durationUs = 1000,
        string database = "Alpha", long query = 1, long plan = 1, long interval = 1, int firstExecutionSecond = 0,
        string outcome = "Regular", string role = "PRIMARY", string module = "dbo.m") =>
        StoreRowSeed.InsertAsync(connection, "query_store_stats", Server, "s1", collected, ct,
            ("interval_start_time_utc", intervalStart), ("first_execution_time", intervalStart.AddSeconds(firstExecutionSecond)),
            ("database_name", database), ("query_id", query), ("plan_id", plan), ("query_hash", "0xH"), ("runtime_stats_interval_id", interval),
            ("execution_type_desc", outcome), ("replica_role", role), ("module_name", module), ("execution_count", executions),
            ("avg_duration_us", durationUs));

    [Fact]
    public Task QueryStore_CountsEachIntervalOnce_AtItsNewestSnapshot() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var at = end.AddMinutes(-50);
        await StoreQueryAsync(connection, ct, at.AddMinutes(1), at, 10, 9000, module: "dbo.before");
        await StoreQueryAsync(connection, ct, at.AddMinutes(2), at, 99, 9000, module: "dbo.before");
        await StoreQueryAsync(connection, ct, at.AddMinutes(3), at, 40, 3000, module: "dbo.after");
        await StoreQueryAsync(connection, ct, at.AddMinutes(20), at.AddMinutes(10), 10, 8000, interval: 2, module: "dbo.after");
        for (var i = 0; i < 12; i++)
        {
            await StoreQueryAsync(connection, ct, at.AddMinutes(3), at, 1000, 90_000, query: 100 + i, module: "dbo.heavy");
        }

        Task<System.Collections.Generic.List<DarlingDataReader.QueryStoreRow>> Top(string module) =>
            DarlingDataReader.GetQueryStoreTopAsync(postgres, Server, end.AddHours(-1), end, 1, databaseName: null, executionType: null, moduleName: module, ct);

        var row = Assert.Single(await Top("dbo.after"));
        Assert.Equal((1L, 50L, "dbo.after"), (row.QueryId, row.TotalExecutions, row.ModuleName));
        Assert.Equal(4.0, row.AvgDurationMs, 6);
        Assert.Empty(await Top("dbo.before"));
    });

    [Fact]
    public Task QueryStore_KeepsRowsApartThatDifferInOneKey() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var at = end.AddMinutes(-30);
        var collected = end.AddMinutes(-20);
        await StoreQueryAsync(connection, ct, collected, at, 1);
        await StoreQueryAsync(connection, ct, collected, at, 2, interval: 2);
        await StoreQueryAsync(connection, ct, collected, at, 4, firstExecutionSecond: 1);
        await StoreQueryAsync(connection, ct, collected, at, 8, database: "Beta");
        await StoreQueryAsync(connection, ct, collected, at, 16, query: 2);
        await StoreQueryAsync(connection, ct, collected, at, 32, plan: 2);
        await StoreQueryAsync(connection, ct, collected, at, 64, outcome: "Aborted");
        await StoreQueryAsync(connection, ct, collected, at, 128, role: "SECONDARY");

        async Task<long[]> Executions(string? database = null, string? outcome = null) =>
            (await DarlingDataReader.GetQueryStoreTopAsync(postgres, Server, end.AddHours(-1), end, 50, database, outcome, moduleName: null, ct))
                .Select(r => r.TotalExecutions).ToArray();

        var all = await DarlingDataReader.GetQueryStoreTopAsync(postgres, Server, end.AddHours(-1), end, 50, databaseName: null, ct);
        Assert.Equal(
            new[]
            {
                (128L, "Alpha", 1L, 1L, "Regular", "SECONDARY"), (64L, "Alpha", 1L, 1L, "Aborted", "PRIMARY"), (32L, "Alpha", 1L, 2L, "Regular", "PRIMARY"),
                (16L, "Alpha", 2L, 1L, "Regular", "PRIMARY"), (8L, "Beta", 1L, 1L, "Regular", "PRIMARY"), (7L, "Alpha", 1L, 1L, "Regular", "PRIMARY")
            },
            all.Select(r => (r.TotalExecutions, r.DatabaseName, r.QueryId, r.PlanId, r.ExecutionTypeDesc, r.ReplicaRole!)));
        Assert.Equal(new[] { 8L }, await Executions(database: "Beta"));
        Assert.Equal(new[] { 64L }, await Executions(outcome: "Aborted"));
    });

    [Fact]
    public Task QueryStoreFloor_IsTheOldestRowOfAnyDatabase_AsOneRow() => RunAsync(async (connection, postgres, end, ct) =>
    {
        var oldest = end.AddHours(-3);
        await StoreQueryAsync(connection, ct, oldest, oldest, 1, database: "Beta", module: "dbo.other");
        await StoreQueryAsync(connection, ct, oldest.AddMinutes(5), oldest, 1);
        await StoreQueryAsync(connection, ct, end, end, 1);

        Assert.Equal(oldest, await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, Server, end.AddHours(-1), end, ct));
        Assert.Null(await DarlingDataReader.GetQueryStoreWindowFloorAsync(postgres, Server, end.AddHours(-2), end.AddHours(-1), ct));

        await using var command = new NpgsqlCommand(RawWindowFloor.FloorSql(RawWindowFloor.Table.QueryStoreStats), connection);
        command.Parameters.AddWithValue(Server);
        command.Parameters.AddWithValue(end.AddHours(-1));
        command.Parameters.AddWithValue(end);
        var count = 0;
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            count++;
        }

        Assert.Equal(1, count);
    });
}
