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

/// <summary>Which stored intervals the viewer's Query Store regressions read compares.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerQueryStoreRegressionsRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheRead_ComparesOneServersWindow_WithTheSevenDaysBefore()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task Add(int query, DateTime at, int executions, int cpuUs, int server = ServerId, string database = "appdb", DateTime? collected = null) =>
            StoreRowSeed.InsertAsync(connection, "query_store_stats", server, "pm14673-" + server, at, ct,
                ("collection_time", collected ?? at), ("database_name", database), ("query_id", query), ("plan_id", 1), ("query_text", "SELECT " + query), ("execution_type_desc", "Regular"),
                ("execution_count", executions), ("avg_cpu_time_us", cpuUs), ("avg_duration_us", cpuUs));

        var end = Start.AddHours(1);
        await Add(1, Start.AddMinutes(-1), 4, 1_000);
        await Add(1, Start.AddMinutes(-30), 6, 1_000, collected: Start.AddMinutes(1));    /* ran before the window, collected in it */
        await Add(1, Start, 300, 9_000);                       /* the window's own start is recent */
        await Add(1, end, 200, 9_000);
        await Add(1, end.AddMinutes(1), 700, 9_000);
        await Add(1, Start.AddDays(-8), 50, 1_000);
        await Add(2, Start.AddDays(-8), 50, 1_000);            /* its only baseline is over seven days old */
        await Add(2, Start.AddMinutes(30), 500, 9_000);
        await Add(1, Start.AddMinutes(-1), 40, 1_000, database: "otherdb");               /* the same query id, no slower */
        await Add(1, Start.AddMinutes(30), 800, 1_000, database: "otherdb");
        await Add(1, Start.AddMinutes(-1), 40, 1_000, OtherServerId);
        await Add(1, Start.AddMinutes(30), 800, 9_000, OtherServerId);
        await Add(3, Start.AddMinutes(-1), 40, 1_000, OtherServerId);
        await Add(3, Start.AddMinutes(30), 800, 9_000, OtherServerId);

        var row = Assert.Single(await viewer.GetQueryStoreRegressionsAsync(ServerId, Start, end));
        Assert.Equal(("appdb", 1L, 10L, 500L), (row.DatabaseName, row.QueryId, row.BaselineExecCount, row.RecentExecCount));
        Assert.Equal((1d, 9d), (row.BaselineDurationMs, row.RecentDurationMs));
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
