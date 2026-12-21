/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12361 part B: the plan capture reads against a live store holding both sources. An actual plan (<c>auto_explain</c>) beats an estimate (<c>generic</c>) for the
/// same statement, every read returns <c>plan_source</c> with the plan, an estimate has no duration so it ranks last rather than first, and
/// <c>get_pg_plans</c> labels an estimated plan.
/// </summary>
[Collection("live-postgres")]
public sealed class PgPlanSourceReadsLiveTests
{
    private const string ServerName = "darling-pg-plan-source-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const long WantedQueryId = 7_361_000_000_001;
    private static string QueryId => WantedQueryId.ToString(CultureInfo.InvariantCulture);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string ActualPlanOne = """{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":9000,"Actual Loops":1}}""";
    private const string ActualPlanTwo = """{"Plan":{"Node Type":"Index Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":12,"Actual Loops":1}}""";
    private const string EstimatedPlanOne = """{"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10}}""";
    private const string EstimatedPlanTwo = """{"Plan":{"Node Type":"Index Scan","Relation Name":"orders","Plan Rows":10}}""";

    /// <summary>
    /// Three shapes of one statement: <c>aaaa1111</c> ran (auto_explain, 90 minutes ago), <c>cccc3333</c> ran 60 minutes ago and was ALSO estimated 5 minutes ago, and
    /// <c>bbbb2222</c> was only ever estimated, 10 minutes ago. The newest capture of any shape is an estimate, and the newest ACTUAL one is <c>cccc3333</c>.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        await SeedCaptureAsync(connection, ct, now.AddMinutes(-90), "aaaa1111", ActualPlanOne, 100, "auto_explain");
        await SeedCaptureAsync(connection, ct, now.AddMinutes(-60), "cccc3333", ActualPlanTwo, 50, "auto_explain");
        await SeedCaptureAsync(connection, ct, now.AddMinutes(-10), "bbbb2222", EstimatedPlanOne, null, "generic");
        await SeedCaptureAsync(connection, ct, now.AddMinutes(-5), "cccc3333", EstimatedPlanTwo, null, "generic");
    }

    [Fact]
    public async Task TheReaders_ReturnPlanSource_PreferAnActualPlanToAnEstimate_AndRankAnEstimateLast()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan source tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterPostgresAsync(connection, ct);
            await SeedAsync(connection, ct);
            var end = DateTime.UtcNow.AddMinutes(1);
            var start = end.AddHours(-24);

            /* The latest plan of the statement: the newest capture of any shape is generic, and the actual plan wins over it. */
            var latest = await DarlingPgPlanCaptureReader.GetLatestCaptureAsync(postgres, ServerId, start, end, WantedQueryId, null, ct);
            Assert.NotNull(latest);
            Assert.Equal(PgPlanCaptureSource.AutoExplain, latest.PlanSource);
            Assert.Equal("cccc3333", latest.PlanHash);
            Assert.Equal(ActualPlanTwo, latest.PlanJson);

            /* A prefix that only an estimate holds still finds it, and says what it is. */
            var onlyEstimated = await DarlingPgPlanCaptureReader.GetLatestCaptureAsync(postgres, ServerId, start, end, WantedQueryId, "bbbb", ct);
            Assert.NotNull(onlyEstimated);
            Assert.Equal(PgPlanCaptureSource.Generic, onlyEstimated.PlanSource);
            Assert.Null(onlyEstimated.DurationMs);

            /* The grouped read: shapes that ran rank by total duration, the estimate-only shape ranks after them (NULL does not sort first), and a shape
               that was both run and estimated reads auto_explain with the run's own plan and duration. */
            var rows = await DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(postgres, ServerId, start, end, 10, WantedQueryId, ct);
            Assert.Equal(["aaaa1111", "cccc3333", "bbbb2222"], rows.Select(r => r.PlanHash).ToArray());
            Assert.Equal(
                [PgPlanCaptureSource.AutoExplain, PgPlanCaptureSource.AutoExplain, PgPlanCaptureSource.Generic],
                rows.Select(r => r.PlanSource).ToArray());
            Assert.Equal(ActualPlanTwo, rows[1].PlanJson);
            Assert.Equal(50, rows[1].LatestDurationMs);
            Assert.Equal(EstimatedPlanOne, rows[2].PlanJson);
            Assert.Null(rows[2].LatestDurationMs);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task GetPgPlans_LabelsAnEstimatedPlan_AndLeavesAnActualOneUnlabelled()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live plan source tests.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await RegisterPostgresAsync(connection, ct);
            await SeedAsync(connection, ct);

            using var doc = JsonDocument.Parse(await DarlingMcpPgPlanTools.GetPgPlans(postgres, ServerName, 24, 10, QueryId, cancellationToken: ct));
            var plans = doc.RootElement.GetProperty("plans").EnumerateArray().ToDictionary(p => p.GetProperty("plan_hash").GetString()!);
            Assert.Equal(3, plans.Count);

            var estimated = plans["bbbb2222"];
            Assert.Equal("generic", estimated.GetProperty("plan_source").GetString());
            Assert.Equal("estimated plan (EXPLAIN GENERIC_PLAN): no actual rows or timings", estimated.GetProperty("plan_note").GetString());
            Assert.Equal(JsonValueKind.Null, estimated.GetProperty("total_duration_ms").ValueKind);

            var actual = plans["aaaa1111"];
            Assert.Equal("auto_explain", actual.GetProperty("plan_source").GetString());
            Assert.Equal(JsonValueKind.Null, actual.GetProperty("plan_note").ValueKind);
            Assert.Equal(100, actual.GetProperty("total_duration_ms").GetDouble());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task RegisterPostgresAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);
    }

    private static async Task SeedCaptureAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string planHash, string planJson, double? durationMs, string planSource) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture
    (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms,
     node_count, top_node_type, plan_json, plan_source)
VALUES ($1, $2, $3, $4, $5, $6, $7, 1, 'Seeded', $8, $9)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            WantedQueryId, planHash, (object?)durationMs ?? DBNull.Value, planJson, planSource);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture_readiness WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
