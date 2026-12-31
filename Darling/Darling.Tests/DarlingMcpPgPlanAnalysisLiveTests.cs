/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
/// #12275: <c>analyze_pg_plan</c> against a live store. The read picks ONE capture (the plan hash ignores estimates, so a group's
/// captures can disagree), the JIT share divides by that capture's own <c>duration_ms</c>, an oversized caller plan is refused
/// before it is parsed, and a SQL Server target answers <c>not_collected</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgPlanAnalysisLiveTests
{
    private const string ServerName = "darling-pg-plan-analysis-e2e";
    private const string SqlServerName = "darling-pg-plan-analysis-sql-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static readonly int SqlServerId = ServerIdHelper.GetDeterministicHashCode(SqlServerName);

    /// <summary>Past 2^53 and negative, the way real pg_stat_statements ids look (#2548).</summary>
    private const long WantedQueryId = -8126435036642491494;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>A misestimate into a Nested Loop: PGP01 fires on it.</summary>
    private const string Misestimated = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5,"Actual Rows":5000,"Actual Loops":1,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5,"Actual Rows":5000,"Actual Loops":1},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
        """;

    /// <summary>The same statement a few minutes later with estimates that match: nothing fires.</summary>
    private const string Accurate = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Total Cost":120.0,"Plan Rows":5000,"Actual Rows":5000,"Actual Loops":1},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Relation Name":"customers","Total Cost":8.0,"Plan Rows":1,"Actual Rows":1,"Actual Loops":5000}]}}
        """;

    private const string WithJit = """
        {"Plan":{"Node Type":"Seq Scan","Relation Name":"orders","Plan Rows":10,"Actual Rows":10,"Actual Loops":1},
         "JIT":{"Functions":40,"Timing":{"Total":495.0}}}
        """;

    [Fact]
    public async Task TheLatestCaptureIsAnalyzed_NotAMixOfTheGroup_AndAHashPrefixPicksItsOwnShape()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_pg_plan test.");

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
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            /* One plan hash, two captures whose estimates differ: the older one is misestimated, the newer one is not. A rule run over the
               group (or over the older JSON) would report PGP01. */
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-40), "aabb1122", 100, Misestimated);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-10), "aabb1122", 100, Accurate);
            /* A second shape of the same statement, older, with the misestimate and a JIT block. */
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-60), "ccdd3344", 1000, Misestimated);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-70), "eeff5566", 1000, WithJit);
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, ServerName, "pg_plan_capture", DateTime.UtcNow.AddHours(-25), DateTime.UtcNow, ct);

            var newest = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(
                postgres, ServerName, WantedQueryId.ToString(CultureInfo.InvariantCulture))).RootElement;
            Assert.Equal("empty", newest.GetProperty("status").GetString());
            Assert.Equal("aabb1122", newest.GetProperty("plan_hash").GetString());
            Assert.Equal(WantedQueryId.ToString(CultureInfo.InvariantCulture), newest.GetProperty("query_id").GetString());
            Assert.Equal("captured", newest.GetProperty("source").GetString());

            var byPrefix = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(
                postgres, ServerName, WantedQueryId.ToString(CultureInfo.InvariantCulture), plan_hash: "CCDD")).RootElement;
            Assert.Equal("ok", byPrefix.GetProperty("status").GetString());
            Assert.Equal("ccdd3344", byPrefix.GetProperty("plan_hash").GetString());
            Assert.Equal("PGP01", Assert.Single(byPrefix.GetProperty("findings").EnumerateArray().ToArray()).GetProperty("rule_id").GetString());

            /* The JIT share divides by THIS capture's duration_ms: 495 ms of 1,000 ms. */
            var jit = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(
                postgres, ServerName, WantedQueryId.ToString(CultureInfo.InvariantCulture), plan_hash: "eeff")).RootElement;
            var finding = Assert.Single(jit.GetProperty("findings").EnumerateArray().ToArray());
            Assert.Equal("PGP06", finding.GetProperty("rule_id").GetString());
            Assert.Equal(0.495, jit.GetProperty("evidence").GetProperty("jit").GetProperty("share_of_duration").GetDouble(), 6);

            var absent = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(
                postgres, ServerName, WantedQueryId.ToString(CultureInfo.InvariantCulture), plan_hash: "0000")).RootElement;
            Assert.Equal("empty", absent.GetProperty("status").GetString());
            Assert.False(absent.TryGetProperty("findings", out _));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ACaptureThatIsNotJson_IsAPrecondition_AndAnOlderReadableCaptureStillWins()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_pg_plan test.");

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
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            var id = WantedQueryId.ToString(CultureInfo.InvariantCulture);

            await SeedCaptureAsync(connection, ct, now.AddMinutes(-10), "text0001", 50, "Seq Scan on orders  (cost=0.00..10.00 rows=1 width=4)");

            var textOnly = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, id)).RootElement;
            Assert.Equal("precondition", textOnly.GetProperty("status").GetString());

            /* A newer row with no JSON never hides an older readable one: the text row above is older than this JSON one, and a still newer NULL row follows. */
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-3), "json0002", 50, Misestimated);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-1), "null0003", 50, null);
            var readable = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, id)).RootElement;
            Assert.Equal("ok", readable.GetProperty("status").GetString());
            Assert.Equal("json0002", readable.GetProperty("plan_hash").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ACallerPlan_IsAnalyzedInPlace_AndAnOversizedOneIsRefusedBeforeItIsParsed()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_pg_plan test.");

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

            var supplied = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, plan_json: Misestimated)).RootElement;
            Assert.Equal("ok", supplied.GetProperty("status").GetString());
            Assert.Equal("supplied", supplied.GetProperty("source").GetString());
            /* #13734: how the caller made the plan is not known. */
            Assert.False(supplied.TryGetProperty("plan_source", out var origin) && origin.ValueKind != JsonValueKind.Null);

            /* One character over the bound. The padding is inside a JSON string so only the size can refuse it. */
            var oversized = "{\"Plan\":{\"Node Type\":\"Seq Scan\",\"Filter\":\""
                + new string('x', DarlingMcpPgPlanTools.MaxCallerPlanJsonChars) + "\"}}";
            var refused = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, plan_json: oversized)).RootElement;
            Assert.Equal("invalid", refused.GetProperty("status").GetString());
            Assert.Equal("plan_json", refused.GetProperty("hints").GetProperty("parameter").GetString());

            var notAPlan = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, plan_json: "{\"a\":1}")).RootElement;
            Assert.Equal("invalid", notAPlan.GetProperty("status").GetString());

            var neither = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName)).RootElement;
            Assert.Equal("invalid", neither.GetProperty("status").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ASqlServerTarget_AnswersNotCollected()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live analyze_pg_plan test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var postgres = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;

        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, SqlServerId, SqlServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", SqlServerId, MonitoredEngineKind.SqlServer);

            var answer = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(
                postgres, SqlServerName, WantedQueryId.ToString(CultureInfo.InvariantCulture))).RootElement;
            Assert.Equal("not_collected", answer.GetProperty("status").GetString());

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
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string planHash, double durationMs, string? planJson) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture
    (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms,
     node_count, top_node_type, plan_json)
VALUES ($1, $2, $3, $4, $5, $6, $7, 3, 'Seeded', $8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            WantedQueryId, planHash, durationMs, (object?)planJson ?? DBNull.Value);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in new[] { ServerId, SqlServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM collection_log WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture_readiness WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", id);
        }
    }
}
