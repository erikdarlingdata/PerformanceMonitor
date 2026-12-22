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
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11408: a statement whose <c>query_hash</c> moves back and forth under one query_id, plan_id and plan hash is one query, not one query per hash.
/// Query 400 runs a cheap plan (4001, 400 us a call) under statement hash 0xMA and, on a later day of the same four-day block, under 0xMB, and a plan
/// three times as dear (4002) only under 0xMB. Keyed by hash, 0xMA holds only the cheap plan and 0xMB holds the dear plan beside a cheap one that ran 10 times, below
/// the floor, so no read finds a pair. As one query it is a regression, on the raw, interval table, daily and block routes, in the regressed-queries
/// drill-down on each, and in the investigation targets. Query 300 is a steady statement with a real regression, and query 200 is the renumbered
/// query_id of #10262 (two statements that share no plan key) that raises nothing. Every seed has a NULL replica role.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]: each test creates and drops its own database through ScratchPostgres. */
public sealed class PlanRegressionMovingQueryHashLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// Query 400 (day, query, statement hash, plan, plan hash, executions, CPU per call in us): days 1 and 2 hold the cheap plan under 0xMA and day 3 under 0xMB, each
    /// day under one hash, so the totals store a hash per day and the block of days 1 to 4 takes the pick over them, a NULL one.
    /// </summary>
    private static readonly (int Day, long Query, string? QueryHash, long Plan, string Hash, long Executions, long CpuUs)[] Moving =
    [
        (1, 400, "0xMA", 4001, "0xM1", 600, 400),
        (2, 400, "0xMA", 4001, "0xM1", 600, 400), (3, 400, "0xMB", 4001, "0xM1", 10, 400),
        (8, 400, "0xMB", 4002, "0xM2", 20000, 1200), (9, 400, "0xMB", 4002, "0xM2", 20000, 1200),
    ];

    /// <summary>The fact's columns that name the compare: the query, both costs and the factor, both plan ids, both plan hashes and the statement hash.</summary>
    private static string Key(string row)
    {
        var c = row.Split('|');
        string Num(int i) => Math.Round(double.Parse(c[i], CultureInfo.InvariantCulture), 1).ToString(CultureInfo.InvariantCulture);
        return string.Join("|", c[0], Num(1), Num(5), Num(7), c[10], c[11], c[15], c[16], c[17]);
    }

    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    [InlineData("block")]
    public async Task AQueryWhoseStatementHashMoves_IsOneQuery_RaisedOnce_ByTheFactAndTheDrillDown(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await PlanRegressionRenumberedQueryIdLiveTests.SeedAndBuildAsync(connection, postgres, Moving, ct);

        var rows = await PlanRegressionRenumberedQueryIdLiveTests.FactRowsAsync(connection, route, ct);

        /* One row for the query, the dear plan against the cheap one, with no statement hash: the hash moves. */
        Assert.Equal(new[] { "400|1200|400|3|4002|4001|0xM2|0xM1|<null>" }, rows.Select(Key).ToArray());

        /* The drill-down has no block route: it reads the daily rows. */
        if (route != "block")
        {
            Assert.Equal("400|4001|0xM1|0xM2", await PlanRegressionRenumberedQueryIdLiveTests.DrillDownRowsAsync(postgres, route, [400], ct));
        }
    }

    /// <summary>
    /// Query 400's newest statement hash, 0xMB, carries the parameter-sensitivity signature in the plan cache, and 0xMA, the older one, does not. The query's hash is NULL
    /// in the compare, so the flag is looked up by the newest hash of the latest plan, as the daily read always did. Query 300 has no signature and is not flagged.
    /// </summary>
    [Theory]
    [InlineData("raw")]
    [InlineData("table")]
    [InlineData("daily")]
    public async Task AMovingQuery_KeepsItsParameterSensitivityFlag_FromItsNewestStatementHash(string route)
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await PlanRegressionRenumberedQueryIdLiveTests.SeedAndBuildAsync(
            connection, postgres, [.. PlanRegressionRenumberedQueryIdLiveTests.Statements("0xQ"), .. Moving], ct);

        /* The signature's plan was compiled before the window and ran in it, with a cheapest call under 10 ms against a dearest over 250 ms. */
        await using (var cache = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, creation_time,
     execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb, min_spills, max_spills, query_text,
     delta_execution_count)
VALUES ($1, $2, $3, 'moving-11408', 'qsA', '0xMB', '0xM2', $4, 100, 20000, 20000000, 1024, 1024, 0, 0, 'select', 50)", connection))
        {
            cache.Parameters.AddWithValue(CollectionIdGenerator.Next());
            cache.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PlanRegressionRenumberedQueryIdLiveTests.TimeRangeStart.AddHours(2));
            cache.Parameters.AddWithValue(PlanRegressionRenumberedQueryIdLiveTests.ServerId);
            cache.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PlanRegressionRenumberedQueryIdLiveTests.TimeRangeStart.AddDays(-3));
            await cache.ExecuteNonQueryAsync(ct);
        }

        var rows = await PlanRegressionRenumberedQueryIdLiveTests.DrillDownItemsAsync(postgres, route, [300, 400], ct);

        Assert.Equal(new[] { 300L, 400L }, rows.Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.False(rows[0].GetProperty("parameter_sensitivity_cofired").GetBoolean(), "query 300 carries no signature");
        Assert.True(rows[1].GetProperty("parameter_sensitivity_cofired").GetBoolean(), "query 400's newest statement hash carries the signature on the " + route + " read");
    }

    [Fact]
    public async Task TheRawTableDailyAndBlockReads_GiveTheSameRows_OverAMovingQuery_ASteadyRegression_AndARenumberedQueryId()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await PlanRegressionRenumberedQueryIdLiveTests.SeedAndBuildAsync(
            connection, postgres, [.. PlanRegressionRenumberedQueryIdLiveTests.Statements("0xQ"), .. Moving], ct);

        /* Query 300 keeps its statement hash, query 400's hash moves so it has none, and query 200's two statements share no plan key, so each is its own query and none pairs. */
        var expected = new[]
        {
            "300|1000|400|2.5|3002|3001|0xC2|0xC1|0xQC",
            "400|1200|400|3|4002|4001|0xM2|0xM1|<null>",
        };
        foreach (var route in new[] { "raw", "table", "daily", "block" })
        {
            var rows = await PlanRegressionRenumberedQueryIdLiveTests.FactRowsAsync(connection, route, ct);
            Assert.True(expected.SequenceEqual(rows.Select(Key).OrderBy(k => k, StringComparer.Ordinal)), $"the {route} read answered " + string.Join(" ; ", rows.Select(Key)));

            if (route == "block")
            {
                continue;
            }

            /* The drill-down names the same two queries, and never the renumbered one. */
            Assert.Equal("300|3001|0xC1|0xC2\n400|4001|0xM1|0xM2",
                await PlanRegressionRenumberedQueryIdLiveTests.DrillDownRowsAsync(postgres, route, [200, 300, 400], ct));
        }
    }

    [Fact]
    public async Task TheInvestigationRegressionTargets_NameTheMovingQuery_AsTheFactRaisedIt()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11408 test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await PlanRegressionRenumberedQueryIdLiveTests.SeedAndBuildAsync(
            connection, postgres, [.. PlanRegressionRenumberedQueryIdLiveTests.Statements("0xQ"), .. Moving], ct);

        var sql = await QueryStoreSelfKeys.WithStoredTextKeyTestWhenReadyAsync(connection, null, 60, InvestigationEvidenceCapture.RegressionTargetsSql, ct);
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(PlanRegressionRenumberedQueryIdLiveTests.ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PlanRegressionRenumberedQueryIdLiveTests.WindowStart);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PlanRegressionRenumberedQueryIdLiveTests.TimeRangeStart.AddDays(-3));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, PlanRegressionRenumberedQueryIdLiveTests.TimeRangeStart.AddDays(1));
        command.Parameters.Add(new NpgsqlParameter<double> { TypedValue = InvestigationEvidenceCapture.RegressionFactor });
        command.Parameters.AddWithValue(InvestigationEvidenceCapture.SectionRows);

        var targets = new List<string>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            var queryId = reader.GetOrdinal("query_id");
            var goodId = reader.GetOrdinal("good_plan_id");
            var badId = reader.GetOrdinal("bad_plan_id");
            while (await reader.ReadAsync(ct))
            {
                targets.Add(string.Join("|", Convert.ToString(reader.GetValue(queryId), CultureInfo.InvariantCulture),
                    Convert.ToString(reader.GetValue(goodId), CultureInfo.InvariantCulture), Convert.ToString(reader.GetValue(badId), CultureInfo.InvariantCulture)));
            }
        }

        Assert.Equal(new[] { "300|3001|3002", "400|4001|4002" }, targets.OrderBy(t => t, StringComparer.Ordinal).ToArray());
    }
}
