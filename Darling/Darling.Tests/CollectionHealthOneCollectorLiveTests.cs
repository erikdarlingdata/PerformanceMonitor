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

/// <summary>#14511: <c>get_collection_health</c> for one collector of one server, and the default answer that only names healthy collectors. #1776 own-store.</summary>
[Collection("live-postgres")]
public sealed class CollectionHealthOneCollectorLiveTests(ITestOutputHelper output)
{
    private const int ServerId = 914_511;
    private const string ServerName = "one-collector-health";

    /// <summary>Healthy throughout, except the collectors named in <paramref name="failing"/>.</summary>
    private static async Task RunAsync(string[] failing, string[] notLogged, Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live one-collector health test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var server = new NpgsqlCommand(@"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 'sqlserver', 17, $3, $3)", connection))
        {
            server.Parameters.AddWithValue(ServerId);
            server.Parameters.AddWithValue(ServerName);
            server.Parameters.AddWithValue(now);
            await server.ExecuteNonQueryAsync(ct);
        }

        foreach (var name in Collectors().Except(notLogged))
        {
            var fails = failing.Contains(name);
            var zero = CollectorHealthClassifier.IsEventCollector(name) || CollectorHealthClassifier.IsZeroNormalCollector(name);
            await using var run = new NpgsqlCommand(@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected, error_message)
SELECT $1 + i, $2 - i * interval '20 minutes', $3, $4, $5, $6, 1200, $7, $8 FROM generate_series(1, 6) AS i", connection);
            run.Parameters.AddWithValue(CollectionIdGenerator.Next() * 10);
            run.Parameters.AddWithValue(now);
            run.Parameters.AddWithValue(ServerId);
            run.Parameters.AddWithValue(ServerName);
            run.Parameters.AddWithValue(name);
            run.Parameters.AddWithValue(fails ? "ERROR" : "SUCCESS");
            run.Parameters.AddWithValue(fails ? DBNull.Value : zero ? 0 : 40);
            run.Parameters.AddWithValue(fails ? "simulated failure" : DBNull.Value);
            await run.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(postgres, ct);
    }

    private static string[] Collectors() =>
        CollectorCatalog.All
            .Where(d => d.TargetEngine == CollectorTargetEngine.SqlServer && !CollectorAddresses.IsNeededBy(d.Name))
            .Select(d => d.Name)
            .ToArray();

    private static string[] Names(JsonElement root, string key) =>
        root.GetProperty(key).EnumerateArray().Select(n => n.GetString()!).ToArray();

    [Fact]
    public Task OneCollector_AnswersItsFullRow_AndNothingAboutTheOthers() => RunAsync(["memory_stats"], [], async (postgres, ct) =>
    {
        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "wait_stats", cancellationToken: ct);
        output.WriteLine($"one collector: {json.Length:N0} characters");
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.Equal(
            ["server", "server_connection", "service", "collectors", "collection_health_age_seconds"],
            root.EnumerateObject().Select(p => p.Name));
        var row = Assert.Single(root.GetProperty("collectors").EnumerateArray());
        Assert.Equal("wait_stats", row.GetProperty("collector").GetString());

        using var all = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(
            postgres, ServerName, full_detail: true, logger: null, collector_name: null, hours_back: null, responseByteBudget: null, ct));
        Assert.Equal(
            all.RootElement.GetProperty("collectors").EnumerateArray().Single(r => r.GetProperty("collector").GetString() == "wait_stats").GetRawText(),
            row.GetRawText());
    });

    [Fact]
    public Task AnUnknownCollector_IsRefusedWithTheClosestNames_AndOneThatNeverRanSaysSo() => RunAsync([], ["tempdb_stats"], async (postgres, ct) =>
    {
        using var refused = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "wait_stat", cancellationToken: ct));
        Assert.Equal("invalid", refused.RootElement.GetProperty("status").GetString());
        Assert.Contains("wait_stats", refused.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);

        using var never = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "tempdb_stats", cancellationToken: ct));
        Assert.Equal("unavailable", never.RootElement.GetProperty("status").GetString());

        /* A PostgreSQL collector never runs on SQL Server, so the answer gives the engine's reason. */
        using var gated = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "pg_database_stats", cancellationToken: ct));
        Assert.Equal("not_collected", Assert.Single(gated.RootElement.GetProperty("collectors").EnumerateArray()).GetProperty("status").GetString());
    });

    [Fact]
    public Task AnEmptyLog_StillGivesTheAskedCollectorsOwnReason() => RunAsync([], Collectors(), async (postgres, ct) =>
    {
        using var gated = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "pg_database_stats", cancellationToken: ct));
        Assert.Equal(
            ["server", "server_connection", "service", "collectors", "collection_health_age_seconds"],
            gated.RootElement.EnumerateObject().Select(p => p.Name));
        var row = Assert.Single(gated.RootElement.GetProperty("collectors").EnumerateArray());
        Assert.Equal("not_collected", row.GetProperty("status").GetString());
        Assert.Contains("PostgreSQL", row.GetProperty("message").GetString(), StringComparison.Ordinal);

        using var never = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "wait_stats", cancellationToken: ct));
        Assert.Equal("unavailable", never.RootElement.GetProperty("status").GetString());
        Assert.Contains("wait_stats", never.RootElement.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.True(never.RootElement.TryGetProperty("service", out _));
    });

    [Fact]
    public Task ACollectorWithNoRow_GivesTheReasonTheStoreKnows() => RunAsync([], ["query_store_hints", "ag_replica_states", "tempdb_stats"], async (postgres, ct) =>
    {
        await using (var connection = await postgres.OpenConnectionAsync(ct))
        {
            var now = DarlingMcpTestData.Naive(DateTime.UtcNow.AddMinutes(-5));
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, is_hadr_enabled)
VALUES ($1, $2, $3, $4, 'Edition', '17.0.1000.7', 'RTM', 3, FALSE)", CollectionIdGenerator.Next(), now, ServerId, ServerName);
            /* readonly_reason 8 is a readable secondary. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, desired_state, readonly_reason, interval_length_minutes)
VALUES ($1, $2, $3, $4, 'db1', 'READ_ONLY', 'READ_WRITE', 8, 60)", CollectionIdGenerator.Next(), now, ServerId, ServerName);
        }

        var answers = new List<string>();
        foreach (var (collector, reason) in new[] { ("query_store_hints", "readable secondary"), ("ag_replica_states", CollectorHealthClassifier.AlwaysOnOffMessage) })
        {
            using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: collector, cancellationToken: ct));
            var root = doc.RootElement;
            var answer = root.TryGetProperty("collectors", out var rows) ? Assert.Single(rows.EnumerateArray()) : root;
            var saysWhy = answer.GetProperty("message").GetString()!.Contains(reason, StringComparison.Ordinal);
            answers.Add($"{collector}: {answer.GetProperty("status").GetString()}, reason given: {saysWhy}");
        }

        Assert.Equal(["query_store_hints: not_collected, reason given: True", "ag_replica_states: not_collected, reason given: True"], answers);

        /* Neither reason is about this one. */
        using var other = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, collector_name: "tempdb_stats", cancellationToken: ct));
        Assert.Equal("unavailable", other.RootElement.GetProperty("status").GetString());
    });

    [Fact]
    public Task AHealthyServer_AnswersUnder8000Characters_AndNamesEveryCollectorOnce() => RunAsync([], [], async (postgres, ct) =>
    {
        var json = await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, cancellationToken: ct);
        output.WriteLine($"{Collectors().Length} healthy collectors: {json.Length:N0} characters");
        Assert.True(json.Length < 8_000, $"the default answer is {json.Length:N0} characters for {Collectors().Length} healthy collectors");
        using var doc = JsonDocument.Parse(json);
        Assert.Empty(doc.RootElement.GetProperty("collectors").EnumerateArray());
        Assert.Equal(
            Collectors().Order(StringComparer.Ordinal),
            Names(doc.RootElement, "healthy_collectors").Concat(Names(doc.RootElement, "healthy_zero_rows_collectors")).Order(StringComparer.Ordinal));
    });

    [Fact]
    public Task AFailingCollector_KeepsItsRow_AndIsInNoHealthyList() => RunAsync(["memory_stats"], [], async (postgres, ct) =>
    {
        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, cancellationToken: ct));
        var root = doc.RootElement;
        var row = Assert.Single(root.GetProperty("collectors").EnumerateArray());
        Assert.Equal("memory_stats", row.GetProperty("collector").GetString());
        Assert.NotEqual("HEALTHY", row.GetProperty("status").GetString());
        Assert.Equal(6, row.GetProperty("errors").GetInt32());
        Assert.Equal("simulated failure", row.GetProperty("last_error").GetString());
        Assert.DoesNotContain("memory_stats", Names(root, "healthy_collectors"));
        Assert.DoesNotContain("memory_stats", Names(root, "healthy_zero_rows_collectors"));
        Assert.Equal("ok", root.GetProperty("skipped_cycles").GetProperty("status").GetString());
    });
}
