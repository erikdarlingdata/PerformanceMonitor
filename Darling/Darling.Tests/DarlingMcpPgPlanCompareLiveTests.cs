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
/// #12275 part 3: <c>compare_pg_plans</c> against a live store. Each side's hash prefix resolves to one stored shape (its newest readable capture),
/// to several (<c>ambiguous_prefix</c>) or to none inside the retention (<c>plan_expired</c>).
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgPlanCompareLiveTests
{
    private const string ServerName = "darling-pg-plan-compare-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string SqlServerName = "darling-pg-plan-compare-sql-e2e";
    private static readonly int SqlServerId = ServerIdHelper.GetDeterministicHashCode(SqlServerName);
    private const long WantedQueryId = -8126435036642491494;
    private static string QueryId => WantedQueryId.ToString(CultureInfo.InvariantCulture);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SeqScanPlan = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":100,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":1000.0,"Plans":[
          {"Node Type":"Seq Scan","Parent Relationship":"Outer","Relation Name":"orders","Plan Rows":10,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":200.0},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Index Name":"customers_pkey","Relation Name":"customers","Plan Rows":1,"Actual Rows":1,"Actual Loops":5000,"Actual Total Time":0.15}]}}
        """;

    private const string IndexScanPlan = """
        {"Plan":{"Node Type":"Nested Loop","Join Type":"Inner","Plan Rows":100,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":1000.0,"Plans":[
          {"Node Type":"Index Scan","Parent Relationship":"Outer","Index Name":"orders_created_idx","Relation Name":"orders","Plan Rows":10,"Actual Rows":5000,"Actual Loops":1,"Actual Total Time":200.0},
          {"Node Type":"Index Scan","Parent Relationship":"Inner","Index Name":"customers_pkey","Relation Name":"customers","Plan Rows":1,"Actual Rows":1,"Actual Loops":5000,"Actual Total Time":0.15}]}}
        """;

    [Fact]
    public async Task TwoStoredShapes_AreComparedByPrefix_AndOneShapeAgainstItselfIsTheSameShape()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compare_pg_plans test.");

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
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-90), "1111aaaa", SeqScanPlan);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-30), "2222bbbb", IndexScanPlan);

            var ok = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, QueryId, "1111", "2222BB")).RootElement;
            Assert.Equal("ok", ok.GetProperty("status").GetString());
            Assert.Equal(QueryId, ok.GetProperty("query_id").GetString());
            Assert.Equal("1111aaaa", ok.GetProperty("plan_hash_a").GetString());
            Assert.Equal("2222bbbb", ok.GetProperty("plan_hash_b").GetString());
            var counts = ok.GetProperty("counts");
            Assert.Equal((2, 0, 1, 1), (counts.GetProperty("same").GetInt32(), counts.GetProperty("changed").GetInt32(),
                counts.GetProperty("added").GetInt32(), counts.GetProperty("removed").GetInt32()));
            var nodes = ok.GetProperty("nodes").EnumerateArray().ToArray();
            Assert.Equal(["same", "removed", "same", "added"], nodes.Select(n => n.GetProperty("status").GetString()).ToArray());
            Assert.Equal(JsonValueKind.Null, nodes[1].GetProperty("exclusive_ms").GetProperty("b").ValueKind);
            Assert.Equal(JsonValueKind.Null, nodes[1].GetProperty("exclusive_ms").GetProperty("difference").ValueKind);
            Assert.Equal("orders_created_idx", nodes[3].GetProperty("index").GetString());

            var same = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, QueryId, "1111", "1111aaaa")).RootElement;
            Assert.Equal("same_shape", same.GetProperty("status").GetString());
            Assert.All(same.GetProperty("nodes").EnumerateArray().ToArray(), n => Assert.Equal("same", n.GetProperty("status").GetString()));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task APrefixOfSeveralShapes_IsAmbiguous_AndAnUnstoredOrExpiredOneIsPlanExpired()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compare_pg_plans test.");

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
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-90), "aabb1111", SeqScanPlan);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-60), "aabb2222", IndexScanPlan);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-30), "cccc3333", IndexScanPlan);
            /* Older than the 14 day retention the read searches, and a capture with no JSON: neither can be compared. */
            await SeedCaptureAsync(connection, ct, now.AddDays(-20), "dddd4444", SeqScanPlan);
            await SeedCaptureAsync(connection, ct, now.AddMinutes(-20), "eeee5555", null);

            var ambiguous = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, QueryId, "aabb", "cccc")).RootElement;
            Assert.Equal("ambiguous_prefix", ambiguous.GetProperty("status").GetString());
            var side = Assert.Single(ambiguous.GetProperty("hints").GetProperty("sides").EnumerateArray().ToArray());
            Assert.Equal("a", side.GetProperty("side").GetString());
            Assert.Equal(
                ["aabb2222", "aabb1111"],
                side.GetProperty("candidates").EnumerateArray().Select(c => c.GetProperty("plan_hash").GetString()).ToArray());

            foreach (var missing in new[] { "0000", "dddd", "eeee" })
            {
                var expired = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, QueryId, "cccc", missing)).RootElement;
                Assert.Equal("plan_expired", expired.GetProperty("status").GetString());
                var expiredSide = Assert.Single(expired.GetProperty("hints").GetProperty("sides").EnumerateArray().ToArray());
                Assert.Equal("b", expiredSide.GetProperty("side").GetString());
                Assert.Equal(missing, expiredSide.GetProperty("prefix").GetString());
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task ASqlServerTarget_AnswersNotCollected_NotPlanExpired()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compare_pg_plans test.");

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

            var compared = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, SqlServerName, QueryId, "1111", "2222")).RootElement;
            var analyzed = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, SqlServerName, QueryId)).RootElement;
            Assert.Equal("not_collected", compared.GetProperty("status").GetString());
            Assert.Equal(analyzed.GetProperty("status").GetString(), compared.GetProperty("status").GetString());
            Assert.Equal(analyzed.GetProperty("message").GetString(), compared.GetProperty("message").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task APostgresTargetWhoseCaptureIsNotSetUp_GetsTheReadinessAnswerAnalyzeGives_NotPlanExpired()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compare_pg_plans test.");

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
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture_readiness
    (collection_id, collection_time, server_id, server_name, facet, is_satisfied, observed, detail)
VALUES ($1, $2, $3, $4, 'library_loaded', FALSE, 'not loaded', 'auto_explain is not in shared_preload_libraries')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-2)), ServerId, ServerName);

            var compared = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, QueryId, "1111", "2222")).RootElement;
            var analyzed = JsonDocument.Parse(await DarlingMcpPgPlanTools.AnalyzePgPlan(postgres, ServerName, QueryId)).RootElement;
            Assert.Equal("precondition", analyzed.GetProperty("status").GetString());
            Assert.Equal("precondition", compared.GetProperty("status").GetString());
            Assert.Equal(analyzed.GetProperty("message").GetString(), compared.GetProperty("message").GetString());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task AMissingOrMalformedParameter_IsRefused_ByItsName()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live compare_pg_plans test.");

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

            foreach (var (queryId, a, b, parameter) in new (string?, string?, string?, string)[]
            {
                (null, "aa", "bb", "query_id"),
                ("not a number", "aa", "bb", "query_id"),
                (QueryId, null, "bb", "plan_hash_a"),
                (QueryId, "aa", "xyz", "plan_hash_b"),
                (QueryId, "aa", new string('a', 65), "plan_hash_b"),
            })
            {
                var refused = JsonDocument.Parse(await DarlingMcpPgPlanTools.ComparePgPlans(postgres, ServerName, queryId, a, b)).RootElement;
                Assert.Equal("invalid", refused.GetProperty("status").GetString());
                Assert.Equal(parameter, refused.GetProperty("hints").GetProperty("parameter").GetString());
            }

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
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, string planHash, string? planJson) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_plan_capture
    (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms,
     node_count, top_node_type, plan_json)
VALUES ($1, $2, $3, $4, $5, $6, 100, 3, 'Seeded', $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName,
            WantedQueryId, planHash, (object?)planJson ?? DBNull.Value);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var id in new[] { ServerId, SqlServerId })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_plan_capture_readiness WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", id);
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", id);
        }
    }
}
