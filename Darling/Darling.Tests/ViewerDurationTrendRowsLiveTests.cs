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

/// <summary>Which stored work the four performance trend charts count.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class ViewerDurationTrendRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 11, 13, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime End = Start.AddHours(1);

    public enum Chart
    {
        Query,
        Procedure,
        QueryStore,
        ExecutionCount,
    }

    [Theory]
    [InlineData(Chart.Query)]
    [InlineData(Chart.Procedure)]
    [InlineData(Chart.QueryStore)]
    [InlineData(Chart.ExecutionCount)]
    public async Task EachChart_CountsOneServersWindow(Chart chart)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await CreateAsync(ct);
        await using var connection = await OpenAsync(scratch, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        var table = chart switch { Chart.Procedure => "procedure_stats", Chart.QueryStore => "query_store_stats", _ => "query_stats" };

        Task Add(int minute, int executions, int server = ServerId)
        {
            var at = Start.AddMinutes(minute);
            return chart == Chart.QueryStore
                ? StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, at.AddMinutes(5), ct,
                    ("database_name", "appdb"), ("query_id", 1), ("plan_id", 1), ("runtime_stats_interval_id", minute + 100), ("execution_count", executions),
                    ("avg_duration_us", 1_000), ("interval_start_time_utc", at), ("interval_end_time_utc", at.AddMinutes(5)))
                : StoreRowSeed.InsertAsync(connection, table, server, "pm14673-" + server, at, ct,
                    ("database_name", "appdb"), ("sample_interval_seconds", 300), ("delta_execution_count", executions),
                    ("delta_elapsed_time", executions * 1_000L), ("delta_worker_time", executions * 1_000L));
        }

        async Task<(DateTime, double, long)[]> Read()
        {
            var points = chart switch
            {
                Chart.Query => (await viewer.GetQueryDurationTrendAsync(ServerId, Start, End, null, End, ct)).Points,
                Chart.Procedure => (await viewer.GetProcedureDurationTrendAsync(ServerId, Start, End, null, End, ct)).Points,
                Chart.QueryStore => (await viewer.GetQueryStoreDurationTrendAsync(ServerId, Start, End, null, null, ct)).Points,
                _ => (await viewer.GetExecutionCountTrendAsync(ServerId, Start, End, null, End, ct)).Points,
            };
            return points.Select(p => (p.CollectionTime, p.Value, p.ExecutionCount)).ToArray();
        }

        await Add(-10, 600_000);
        await Add(10, 1_200_000);
        await Add(20, 2_400_000);
        await Add(30, 3_600_000);
        await Add(70, 4_800_000);

        var points = await Read();
        Assert.Equal([Start.AddMinutes(10), Start.AddMinutes(20), Start.AddMinutes(30)], points.Select(p => p.Item1));
        Assert.All(points, p => Assert.True(p.Item2 > 0));

        await Add(10, 9_000_000, OtherServerId);
        await Add(15, 9_000_000, OtherServerId);
        Assert.Equal(points, await Read());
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
