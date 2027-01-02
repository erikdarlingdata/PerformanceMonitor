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
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>Which stored rows the viewer's item timelines, wait drill-down and collection log return.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerItemTimelineRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    [Theory]
    [InlineData("query_stats")]
    [InlineData("procedure_stats")]
    public async Task APlanCacheTimeline_IsOneItemOfOneServer_InTimeOrder(string table)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var procedures = table == "procedure_stats";

        Task Add(int minute, int? work, int server = ServerId, string database = "db", string schema = "dbo", string item = "item")
        {
            (string, object?)[] values =
            [
                ("database_name", database), ("delta_worker_time", work * 1_000), ("delta_elapsed_time", work * 2_000),
                ("delta_logical_reads", work * 3), ("delta_logical_writes", work * 4), ("delta_physical_reads", work * 5),
            ];
            (string, object?)[] key = procedures ? [("schema_name", schema), ("object_name", item)] : [("query_hash", item)];
            return StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                [.. values, .. key]);
        }

        await Add(60, 3);
        await Add(30, null);
        await Add(10, 1);
        await Add(0, 100);
        await Add(61, 100);
        await Add(20, 100, server: OtherServerId);
        await Add(20, 100, database: "other");
        await Add(20, 100, item: "other");
        if (procedures)
        {
            await Add(20, 100, schema: "other");
        }

        var points = procedures
            ? await viewer.GetProcStatsItemTimelineAsync(ServerId, "db", "dbo", "item", Start, End, ct)
            : await viewer.GetQueryStatsItemTimelineAsync(ServerId, "db", "item", Start, End, ct);

        /* The window's own start is out, its end is in. */
        Assert.Equal(
            new ViewerDataService.ItemTimelinePoint[]
            {
                new(Start.AddMinutes(10), 1, 2, 3, 4, 5),
                new(Start.AddMinutes(30), 0, 0, 0, 0, 0),
                new(End, 3, 6, 9, 12, 15),
            },
            points);
    }

    [Fact]
    public async Task AQueryStoreTimeline_HasOnePointPerInterval_FromItsNewestCapture()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(int collected, int? interval, long? intervalId, int executions, int server = ServerId, string database = "db", long query = 7, long plan = 8,
            string type = "Regular", string role = "", int firstExecution = 0) =>
            StoreRowSeed.InsertAsync(connection, "query_store_stats", server, "pm14673-" + server, Start.AddMinutes(collected), ct,
                ("database_name", database), ("query_id", query), ("plan_id", plan), ("runtime_stats_interval_id", intervalId),
                ("interval_start_time_utc", interval is { } i ? (object)Start.AddMinutes(i) : null), ("first_execution_time", Start.AddMinutes(firstExecution)),
                ("execution_type_desc", type), ("replica_role", role), ("execution_count", executions),
                ("avg_cpu_time_us", 1_000), ("avg_duration_us", 2_000), ("avg_logical_io_reads", 3), ("avg_logical_io_writes", 4), ("avg_physical_io_reads", 5));

        /* A row without an interval start takes its capture time. */
        await Add(50, null, null, 50);
        /* One interval, captured three times, twice in the same capture. */
        await Add(15, 10, 1, 12);
        await Add(20, 10, 1, 20);
        await Add(20, 10, 1, 21);
        /* The same interval, for work that is not the same. */
        await Add(20, 10, 1, 30, type: "Aborted");
        await Add(20, 10, 1, 31, role: "SECONDARY");
        await Add(20, 10, 1, 32, firstExecution: 1);
        /* The window's own start is in, its end is out, and the capture time does not decide. */
        await Add(5, 0, 2, 10);
        await Add(70, 59, 3, 60);
        await Add(70, 60, 4, 900);
        await Add(5, -1, 5, 900);
        await Add(20, 20, 6, 900, server: OtherServerId);
        await Add(20, 20, 6, 900, database: "other");
        await Add(20, 20, 6, 900, query: 9);
        await Add(20, 20, 6, 900, plan: 9);

        var points = await viewer.GetQueryStoreItemTimelineAsync(ServerId, "db", 7, 8, Start, End, ct);

        Assert.Equal([0, 10, 10, 10, 10, 50, 59], points.Select(p => (int)(p.PointTime - Start).TotalMinutes));
        Assert.Equal(
            new[] { (0, 10), (10, 21), (10, 30), (10, 31), (10, 32), (50, 50), (59, 60) }
                .Select(p => new ViewerDataService.ItemTimelinePoint(Start.AddMinutes(p.Item1), p.Item2, p.Item2 * 2, p.Item2 * 3, p.Item2 * 4, p.Item2 * 5)),
            points.OrderBy(p => p.PointTime).ThenBy(p => p.CpuMs));
    }

    [Fact]
    public async Task TheWaitDrillDown_ReadsOneServersSessionsOnThatWait()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(int session, int minute, int cpu, string wait = "LCK_M_X", int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "query_snapshots", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("session_id", session), ("database_name", "db"), ("query_text", "SELECT 1"), ("program_name", "app"), ("wait_type", wait), ("cpu_time_ms", cpu));

        await Add(51, 10, 900);
        await Add(52, 60, 1);
        /* SQL Server reports a few names with a trailing space. */
        await Add(53, 60, 2, "LCK_M_X ");
        await Add(54, 0, 999);
        await Add(55, 61, 999);
        await Add(56, 30, 999, "LCK_M_S");
        await Add(57, 30, 999, "LCK_M_X_LOW_PRIORITY");
        await Add(58, 30, 999, server: OtherServerId);

        Assert.Equal([53, 52, 51], (await viewer.GetQuerySnapshotsByWaitTypeAsync(ServerId, "LCK_M_X", Start, End, cancellationToken: ct)).Select(r => r.SessionId));
    }

    [Fact]
    public async Task TheCollectionLog_IsTheNewestRunsOfOneServerInTheWindow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(long id, int minute, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "collection_log", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("log_id", id), ("collector_name", "run" + id), ("status", "SUCCESS"), ("duration_ms", 5), ("sql_duration_ms", 3), ("duckdb_duration_ms", 2));

        await Add(6, 10);
        await Add(1, 20);
        await Add(2, 60);
        await Add(3, 60);
        await Add(4, 0);
        await Add(5, 61);
        await Add(7, 30, OtherServerId);

        var rows = await viewer.GetRecentCollectionLogAsync(ServerId, Start, End, cancellationToken: ct);
        Assert.Equal(["run3", "run2", "run1", "run6"], rows.Select(r => r.CollectorName));
        Assert.All(rows, r => Assert.Equal((5, 3, 2), (r.DurationMs, r.SqlDurationMs, r.DuckDbDurationMs)));
        Assert.Equal(["run3", "run2", "run1"], (await viewer.GetRecentCollectionLogAsync(ServerId, Start, End, 3, ct)).Select(r => r.CollectorName));
    }

    private static async Task<ScratchPostgres> CreateAsync(CancellationToken ct)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live viewer reads.");
        return await ScratchPostgres.CreateAsync(connectionString!, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }
}
