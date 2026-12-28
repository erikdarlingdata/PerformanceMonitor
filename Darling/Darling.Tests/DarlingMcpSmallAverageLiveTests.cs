/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */
/// <summary>#13879: an average per execution below 0.005 ms keeps two digits in every tool that serves it.</summary>
public sealed class DarlingMcpSmallAverageLiveTests
{
    [Fact]
    public async Task AnAveragePerExecution_BelowTheSecondDecimal_IsNotZero()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to a Postgres connection string to run the small average live tests.");

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        var connectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString;
        await using (var connection = new NpgsqlConnection(connectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var at = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-90));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES (1, 'small-avg', 'small-avg', TRUE, $1, $1)", at.AddDays(-30));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, query_text, "
                + "delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds) VALUES (1, $1, 1, 'small-avg', 'db', '0xSMALL', '0xP', '0xH', 'SELECT 1', 100000, 312000, 423000, 60)", at);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, query_hash, query_plan_hash, query_text, "
                + "execution_count, avg_duration_us, avg_cpu_time_us, last_execution_time) VALUES (1, $1, 1, 'small-avg', 'db', 1, 1, '0xQS', '0xP', 'SELECT 2', 100000, 4, 3, $1)", at);
        }

        await using var data = NpgsqlDataSource.Create(connectionString);

        var top = Only(await DarlingMcpDataTools.GetTopQueriesByCpu(data, "small-avg", hours_back: 24, cancellationToken: ct), "queries");
        Assert.Equal(0.0031, top.GetProperty("avg_cpu_ms").GetDouble());
        Assert.Equal(0.0042, top.GetProperty("avg_elapsed_ms").GetDouble());

        var fleet = Only(await DarlingMcpQueryFleetSummaryTools.GetQueryFleetSummary(data, "0xSMALL", 24, cancellationToken: ct), "servers");
        Assert.Equal(0.0031, fleet.GetProperty("avg_cpu_ms").GetDouble());
        Assert.Equal(0.0042, fleet.GetProperty("avg_elapsed_ms").GetDouble());
        Assert.Equal(312, fleet.GetProperty("cpu_ms").GetDouble());

        var store = Only(await DarlingMcpDataTools.GetQueryStoreTop(data, "small-avg", hours_back: 24, cancellationToken: ct), "queries");
        Assert.Equal(0.003, store.GetProperty("avg_cpu_ms").GetDouble());
        Assert.Equal(0.004, store.GetProperty("avg_duration_ms").GetDouble());
    }

    private static JsonElement Only(string json, string list)
    {
        using var doc = JsonDocument.Parse(json);
        return Assert.Single(doc.RootElement.GetProperty(list).EnumerateArray().ToList()).Clone();
    }
}
