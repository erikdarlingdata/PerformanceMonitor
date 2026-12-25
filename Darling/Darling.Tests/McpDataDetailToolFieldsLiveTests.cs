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
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using ModelContextProtocol.Protocol;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13141: tool answers whose collected text is under a name the shared <c>mcp.dataDetail</c> table cannot list.</summary>
[Collection("live-postgres")]
public sealed class McpDataDetailToolFieldsLiveTests
{
    private const string ServerName = "darling-mask-fields-e2e";
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live mask tests.";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static JsonNode Served(string answer, McpDataDetail mode, string tool)
    {
        var result = new CallToolResult { Content = new List<ContentBlock> { new TextContentBlock { Text = answer } } };
        return JsonNode.Parse(((TextContentBlock)McpDataDetailFilter.Mask(result, mode, PseudonymTestKey.Key, tool).Content[0]).Text)!;
    }

    [Fact]
    public async Task TheLogEvents_HideRowValuesAndStatements_UnderDetailContextAndSample()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = LiveClock.AnchoredEndNotAfterNow();
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var rows = new (string Family, string Message, string? Detail, string? Context, long? DurationMs)[]
            {
                ("error", "duplicate key", "Key (email)=(ada-secret) already exists.", "SQL statement \"SELECT 'ctx-secret'\"", null),
                /* The tool can cut a value, so the closing parenthesis can be missing. */
                ("error", "not null", "Failing row contains (7, f(x), row-secret", null, null),
                ("slow_statement", "duration: 5 ms  statement: SELECT 'sample-secret'", null, null, 5),
            };
            for (var i = 0; i < rows.Length; i++)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, detail, context, duration_ms, raw_line_hash)
                      VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $2::timestamp, $5::text, 'ERROR', $6::text, $7::text, $8::text, $9::bigint, $10::text)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-5)), ServerId, ServerName, rows[i].Family, rows[i].Message,
                    (object?)rows[i].Detail ?? DBNull.Value, (object?)rows[i].Context ?? DBNull.Value, (object?)rows[i].DurationMs ?? DBNull.Value, "m" + i);
            }
        }

        var errors = await DarlingMcpPgLogEventTools.GetPgLogEvents(store, ServerName, 1, family: "error", as_of: end.ToString("o"), cancellationToken: ct);
        var slow = await DarlingMcpPgLogEventTools.GetPgLogEvents(store, ServerName, 1, family: "slow_statement", as_of: end.ToString("o"), cancellationToken: ct);
        Assert.Contains("ada-secret", errors, StringComparison.Ordinal);
        Assert.Contains("sample-secret", (string?)JsonNode.Parse(slow)!["by_statement"]![0]!["sample"], StringComparison.Ordinal);

        foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
        {
            var masked = Served(errors, mode, "get_pg_log_events").ToJsonString() + Served(slow, mode, "get_pg_log_events").ToJsonString();
            Assert.DoesNotContain("-secret", masked, StringComparison.Ordinal);
        }

        var details = Served(errors, McpDataDetail.MaskLiterals, "get_pg_log_events")["events"]!.AsArray().Select(e => (string?)e!["detail"]).ToList();
        Assert.Contains("Key (email)=(?) already exists.", details);
    }

    [Fact]
    public async Task ConnectionsAndTheXminHorizon_HideLoginsAndClientAddresses_AndKeepOtherNames()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        var end = LiveClock.AnchoredEndNotAfterNow();
        var at = DarlingMcpTestData.Naive(end.AddMinutes(-5));
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, total_connections, groups_total, sessions_established, state_is_redacted)
                  VALUES (1, $1, $2, $3, TRUE, FALSE, 5, 2, 10, FALSE)", at, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_connection_stats (collection_id, collection_time, server_id, server_name, is_total, is_other, state, database_name, username, application_name, client_addr, connections, new_connections, long_idle_connections, state_is_redacted)
                  VALUES (2, $1, $2, $3, FALSE, FALSE, 'idle', 'sales', 'ada', 'web', '192.0.2.10', 4, 0, 0, FALSE), (3, $1, $2, $3, FALSE, FALSE, 'idle', 'sales', NULL, 'web', NULL, 1, 0, 0, FALSE)",
                at, ServerId, ServerName);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO pg_xmin_horizon (collection_id, collection_time, server_id, server_name, source, xmin_age, holder, detail, is_winner)
                  VALUES (1, $1, $2, $3, 'standby_feedback', 9000000, '192.0.2.10/32', 'state=streaming sync_state=async', TRUE),
                         (1, $1, $2, $3, 'prepared_transaction', 8000000, 'tx1', 'prepared=2031-01-01 owner=ada database=sales', FALSE)", at, ServerId, ServerName);
        }

        async Task<List<string?>> Names(string groupBy) =>
            Served(await DarlingMcpPgConnectionTools.GetPgConnections(store, ServerName, 1, groupBy, as_of: end.ToString("o"), cancellationToken: ct),
                McpDataDetail.MetadataOnly, "get_pg_connections")["groups"]!.AsArray().Select(g => (string?)g!["name"]).ToList();

        var users = await Names("user");
        Assert.DoesNotContain("ada", users);
        Assert.Contains(users, n => n!.StartsWith("login#", StringComparison.Ordinal));
        Assert.Contains("(none)", users);
        var clients = await Names("client");
        Assert.DoesNotContain("192.0.2.10", clients);
        Assert.Contains(clients, n => n!.StartsWith("host#", StringComparison.Ordinal));
        Assert.Contains("(local socket)", clients);
        Assert.Equal(["sales"], await Names("database"));

        var horizon = Served(await DarlingMcpPgXminTools.GetPgXminHorizon(store, ServerName, 24, as_of: end.ToString("o"), cancellationToken: ct),
            McpDataDetail.MetadataOnly, "get_pg_xmin_horizon");
        var text = horizon.ToJsonString();
        Assert.DoesNotContain("192.0.2.10", text, StringComparison.Ordinal);
        Assert.DoesNotContain("owner=ada", text, StringComparison.Ordinal);
        Assert.StartsWith("host#", (string?)horizon["winning_holder"], StringComparison.Ordinal);
        Assert.Contains("tx1", text, StringComparison.Ordinal);
        Assert.Contains("state=streaming", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("get_query_store_hints", """{"hints":[{"query_hint_text":"OPTION(OPTIMIZE FOR (@p = 'secret'))"}]}""", McpDataDetail.MaskLiterals)]
    [InlineData("get_change_watches", """{"watches":[{"changes":[{"kind":"query_store_hint","what":"hint 1 set: OPTION(OPTIMIZE FOR (@p = 'secret'))"}]}]}""", McpDataDetail.MaskLiterals)]
    [InlineData("test_query_tag_rule", """{"samples":[{"matched_field":"text","matched_value":"WHERE name = 'secret'"}]}""", McpDataDetail.MaskLiterals)]
    [InlineData("test_query_tag_rule", """{"samples":[{"matched_field":"login","matched_value":"secret"},{"matched_field":"host","matched_value":"secret"}]}""", McpDataDetail.MetadataOnly)]
    [InlineData("get_store_log", """{"events":[{"sample_line":"ERROR: duplicate key\nDETAIL: Key (email)=(secret) already exists."}]}""", McpDataDetail.MaskLiterals)]
    [InlineData("get_pg_cron_jobs", """{"jobs":[{"run_as":"secret"}]}""", McpDataDetail.MetadataOnly)]
    [InlineData("get_personal_tokens", """{"tokens":[{"subject":"secret","revoked_by":"secret"}]}""", McpDataDetail.MetadataOnly)]
    [InlineData("get_headroom_projection", """{"marks":[{"marked_by":"secret"}],"changes":[{"recorded_by":"secret"}]}""", McpDataDetail.MetadataOnly)]
    public void AToolsOwnFields_AreMasked(string tool, string answer, McpDataDetail mode) =>
        Assert.DoesNotContain("secret", Served(answer, mode, tool).ToJsonString(), StringComparison.Ordinal);

    [Theory]
    [InlineData("get_pg_io_stats", """{"rows":[{"context":"bulkread 32","detail":"d 1","sample":"s 1"}]}""")]
    [InlineData("get_change_watches", """{"watches":[{"changes":[{"kind":"plan_forced","what":"Plan 7 forced on query 9"}]}]}""")]
    [InlineData("test_query_tag_rule", """{"samples":[{"matched_field":"database","matched_value":"sales"}]}""")]
    public void TheSameNames_StayWhereTheyHoldNoCollectedText(string tool, string answer) =>
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(answer), Served(answer, McpDataDetail.MetadataOnly, tool)));
}
