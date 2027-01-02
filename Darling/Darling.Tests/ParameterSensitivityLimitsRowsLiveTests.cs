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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The fact, its drill-down and the plan-regression flag call the same plans parameter sensitive: each limit is tried
/// at its edge and one step past it, with every other figure inside.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class ParameterSensitivityLimitsRowsLiveTests
{
    private const int ServerId = PlanRegressionRenumberedQueryIdLiveTests.ServerId;
    private static readonly DateTime WindowStart = PlanRegressionRenumberedQueryIdLiveTests.TimeRangeStart;

    /* The statements keep a plan compiled up to an hour into the window, the hour included: the server's offset can change by that
       much. The regression flag then tests the exact compile time. */
    private const string LastRoughPlan = "0xLASTROUGH";

    private static readonly (long Query, string Hash, long Executions, long MinUs, long MaxUs, TimeSpan Compiled, bool IsSensitive)[] Plans =
    [
        (501, "0xEDGE", 20, 25_000, 250_000, TimeSpan.FromHours(-72), true),
        (502, "0xLEASTMIN", 20, 10_000, 250_000, TimeSpan.FromHours(-72), true),
        (503, "0xMIN", 20, 9_999, 250_000, TimeSpan.FromHours(-72), false),
        (504, "0xMAX", 20, 10_000, 249_999, TimeSpan.FromHours(-72), false),
        (505, "0xFEWRUNS", 19, 25_000, 250_000, TimeSpan.FromHours(-72), false),
        (506, "0xRATIO", 20, 25_001, 250_000, TimeSpan.FromHours(-72), false),
        (507, LastRoughPlan, 20, 25_000, 250_000, TimeSpan.FromSeconds(3600), false),
        (508, "0xNEWPLAN", 20, 25_000, 250_000, TimeSpan.FromSeconds(3601), false),
    ];

    [Fact]
    public async Task APlanPastOneLimit_IsSensitiveInNoneOfTheThreeReads()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live parameter-sensitivity limits test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Every query regressed: a cheap plan in the first days and a dear one in the last two. */
        await PlanRegressionRenumberedQueryIdLiveTests.SeedAndBuildAsync(connection, postgres,
            [.. Plans.SelectMany(p => new[] { 1, 2, 3, 8, 9 }.Select(day => day < 8
                ? (day, p.Query, (string?)p.Hash, p.Query * 10, "0xCHEAP", 600L, 400L)
                : (day, p.Query, (string?)p.Hash, p.Query * 10 + 1, "0xDEAR", 20_000L, 1_200L)))], ct);

        foreach (var plan in Plans)
        {
            await StoreRowSeed.InsertAsync(connection, "query_stats", ServerId, "sensitivity-limits", WindowStart.AddHours(2), ct,
                ("database_name", "qsA"), ("query_hash", plan.Hash), ("query_plan_hash", "0xDEAR"), ("query_text", "SELECT 1"),
                ("creation_time", WindowStart + plan.Compiled), ("execution_count", plan.Executions), ("delta_execution_count", plan.Executions),
                ("min_worker_time", plan.MinUs), ("max_worker_time", plan.MaxUs));
        }

        var sensitive = Plans.Where(p => p.IsSensitive).Select(p => p.Hash).Append(LastRoughPlan).Order(StringComparer.Ordinal).ToArray();
        Assert.Equal(sensitive, await HashesAsync(connection, PgFactCollector.ParameterSensitivitySql, ct));
        Assert.Equal(sensitive, await HashesAsync(connection, PgDrillDownCollector.ParameterSensitiveSql, ct));

        foreach (var plan in Plans)
        {
            var row = Assert.Single(await PlanRegressionRenumberedQueryIdLiveTests.DrillDownItemsAsync(postgres, "raw", [plan.Query], ct));
            Assert.Equal((plan.Hash, plan.IsSensitive), (plan.Hash, row.GetProperty("parameter_sensitivity_cofired").GetBoolean()));
        }
    }

    private static async Task<string[]> HashesAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(WindowStart);
        command.Parameters.AddWithValue(WindowStart.AddHours(4));
        var hashes = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            hashes.Add(reader.GetString(reader.GetOrdinal("query_hash")));
        }

        return [.. hashes.Order(StringComparer.Ordinal)];
    }
}
