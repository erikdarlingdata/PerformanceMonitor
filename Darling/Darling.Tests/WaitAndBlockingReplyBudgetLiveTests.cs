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
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */
/// <summary>
/// #14510: the reads that return statement or message text stay inside the response budget by default and with <c>full_text</c>, say
/// what was left out, and leave the web page's reply whole. Lite's twins are in <c>SignificantWaitsToolTests</c>.
/// </summary>
public sealed class WaitAndBlockingReplyBudgetLiveTests
{
    private const string ServerName = "wait-blocking-budget";
    private const int ServerId = -914510;
    private const int Rows = 50;

    private static readonly DateTime Newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-5));

    private static string LongText(int i, int length) =>
        $"SELECT {i} AS n ".PadRight(length - 9, 'x') + $" end_{i:0000}";

    [Fact]
    public Task SignificantWaits_ManyLongStatements_StayInTheBudget_AndSayWhatWasLeftOut() => RunAsync(async (connection, postgres, ct) =>
    {
        for (var i = 0; i < Rows; i++)
        {
            await PlantEventAsync(connection, ct, i, SystemHealthParser.WaitInfoEvent,
                "<data name=\"wait_type\"><value>66</value><text>PAGEIOLATCH_SH</text></data><data name=\"duration\"><value>1500</value></data>"
                + "<data name=\"signal_duration\"><value>12</value></data><action name=\"session_id\"><value>57</value></action>"
                + $"<action name=\"sql_text\"><value>{LongText(i, 10_000)}</value></action>");
        }

        await AssertNewestFirstTextReadAsync(
            postgres, ct, "get_health_parser_significant_waits", "waits", "wait_count", "query_text", 10_000,
            fullText => DarlingMcpHealthParserTools.GetSignificantWaits(postgres, ServerName, full_text: fullText, cancellationToken: ct));
    });

    [Fact]
    public Task SevereErrors_ManyLongMessages_StayInTheBudget_AndSayWhatWasLeftOut() => RunAsync(async (connection, postgres, ct) =>
    {
        for (var i = 0; i < Rows; i++)
        {
            await PlantEventAsync(connection, ct, i, SystemHealthParser.ErrorReportedEvent,
                "<data name=\"error_number\"><value>823</value></data><data name=\"severity\"><value>24</value></data>"
                + "<data name=\"state\"><value>2</value></data><data name=\"database_id\"><value>6</value></data>"
                + $"<data name=\"message\"><value>{LongText(i, 2_000)}</value></data>");
        }

        await AssertNewestFirstTextReadAsync(
            postgres, ct, "get_health_parser_severe_errors", "errors", "error_count", "message", 2_000,
            fullText => DarlingMcpHealthParserTools.GetSevereErrors(postgres, ServerName, full_text: fullText, cancellationToken: ct));
    });

    [Fact]
    public Task PgBlocking_ManyChainsAndCycles_StayInTheBudget_AndKeepTheWorstChains() => RunAsync(async (connection, postgres, ct) =>
    {
        for (var i = 0; i < Rows; i++)
        {
            /* Every fifth chain has a second victim, so the worst chains are not the newest ones. */
            var chain = CollectionIdGenerator.Next();
            await PlantEdgeAsync(connection, ct, i, chain, blocked: 1_000 + i, blocking: 2_000 + i, waitMs: 5_000 + i);
            if (i % 5 == 0)
            {
                await PlantEdgeAsync(connection, ct, i, chain, blocked: 3_000 + i, blocking: 2_000 + i, waitMs: 9_000 + i);
            }

            var cycle = CollectionIdGenerator.Next();
            await PlantEdgeAsync(connection, ct, Rows + i, cycle, blocked: 4_000 + i, blocking: 5_000 + i, waitMs: 100);
            await PlantEdgeAsync(connection, ct, Rows + i, cycle, blocked: 5_000 + i, blocking: 4_000 + i, waitMs: 100);
        }

        var web = await WebAsync(postgres, ct, "get_pg_blocking");
        var page = web.GetProperty("chains").EnumerateArray().ToList();
        Assert.Equal(Rows, page.Count);
        Assert.Equal(Rows, web.GetProperty("cycles").GetArrayLength());
        Assert.All(page, c => Assert.Equal(1_000, c.GetProperty("root_query").GetString()!.Length));
        Assert.All(page, c => Assert.False(string.IsNullOrEmpty(c.GetProperty("recommended_action").GetString())));

        foreach (var fullText in new[] { false, true })
        {
            var reply = await DarlingMcpPgBlockingTools.GetPgBlocking(postgres, ServerName, full_text: fullText, cancellationToken: ct);
            AssertInBudget(reply, $"get_pg_blocking full_text {fullText}", web);

            var root = JsonDocument.Parse(reply).RootElement;
            var chains = root.GetProperty("chains").EnumerateArray().ToList();
            Assert.InRange(chains.Count, 2, Rows - 1);
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            Assert.Contains($"{Rows} chains were read; only {chains.Count} fit", root.GetProperty("budget_note").GetString()!, StringComparison.Ordinal);

            string[] kept = ["root_pid", "root_backend_id", "root_username", "root_application", "total_victims", "worst_victim_wait_ms", "root_xact_duration_ms"];
            for (var i = 0; i < chains.Count; i++)
            {
                Assert.All(kept, key => Assert.Equal(page[i].GetProperty(key).GetRawText(), chains[i].GetProperty(key).GetRawText()));
                foreach (var key in new[] { "root_query", "worst_victim_query" })
                {
                    var whole = page[i].GetProperty(key).GetString()!;
                    var shown = chains[i].GetProperty(key).GetString()!;
                    Assert.Equal(!fullText, chains[i].GetProperty(key + "_truncated").GetBoolean());
                    Assert.StartsWith(shown, whole, StringComparison.Ordinal);
                    Assert.Equal(fullText, shown.Length == whole.Length);
                }
            }

            Assert.Contains("IDLE IN TRANSACTION", root.GetProperty("recommended_actions").GetProperty("idle in transaction").GetString()!, StringComparison.Ordinal);

            var cycles = root.GetProperty("cycles").GetArrayLength();
            Assert.InRange(cycles, 1, Rows);
            Assert.Equal(cycles < Rows, root.GetProperty("cycles_budget_truncated").GetBoolean());
            Assert.False(string.IsNullOrEmpty(root.GetProperty("cycles_finding").GetString()));
        }
    });

    /// <summary>#14523: the first chain is returned whole, so the cycles get only the room it leaves, down to none.</summary>
    [Fact]
    public Task PgBlocking_OneVeryLongChainAndManyCycles_StayInTheBudget() => RunAsync(async (connection, postgres, ct) =>
    {
        const int cyclesPlanted = 120;
        var worst = CollectionIdGenerator.Next();
        await PlantEdgeAsync(connection, ct, 0, worst, blocked: 1_000, blocking: 2_000, waitMs: 9_000, textLength: 12_000);
        await PlantEdgeAsync(connection, ct, 0, worst, blocked: 1_001, blocking: 2_000, waitMs: 5_000, textLength: 12_000);
        await PlantEdgeAsync(connection, ct, 1, CollectionIdGenerator.Next(), blocked: 1_002, blocking: 2_002, waitMs: 5_000);
        for (var i = 0; i < cyclesPlanted; i++)
        {
            var cycle = CollectionIdGenerator.Next();
            await PlantEdgeAsync(connection, ct, 2 + i, cycle, blocked: 4_000 + i, blocking: 5_000 + i, waitMs: 100);
            await PlantEdgeAsync(connection, ct, 2 + i, cycle, blocked: 5_000 + i, blocking: 4_000 + i, waitMs: 100);
        }

        var some = await ReadAsync(McpResponseBudget.DefaultBytes);
        Assert.InRange(some["cycles"]!.AsArray().Count, 2, cyclesPlanted - 1);

        /* The same reply without its cycles, and room for less than one of them. */
        some["cycles"] = new JsonArray();
        var none = await ReadAsync(Encoding.UTF8.GetByteCount(some.ToJsonString(McpHelpers.JsonOptions)) + 50);
        Assert.Empty(none["cycles"]!.AsArray());

        async Task<JsonObject> ReadAsync(int budget)
        {
            var reply = await DarlingMcpPgBlockingTools.GetPgBlocking(
                postgres, ServerName, 24, 200, false, null, true, budget, null, ct);
            var bytes = Encoding.UTF8.GetByteCount(reply);
            TestContext.Current.TestOutputHelper?.WriteLine($"{bytes} bytes for a budget of {budget}");
            Assert.True(bytes <= budget, $"{bytes:N0} bytes is over the {budget:N0}-byte budget");

            var root = JsonNode.Parse(reply)!.AsObject();
            var chain = Assert.Single(root["chains"]!.AsArray())!;
            Assert.Equal(12_000, chain["root_query"]!.GetValue<string>().Length);
            Assert.Equal(12_000, chain["worst_victim_query"]!.GetValue<string>().Length);
            Assert.True(root["budget_truncated"]!.GetValue<bool>());
            Assert.Contains("2 chains were read; only 1 fit", root["budget_note"]!.GetValue<string>(), StringComparison.Ordinal);

            Assert.Equal(cyclesPlanted, root["cycles_sampled"]!.GetValue<int>());
            Assert.True(root["cycles_budget_truncated"]!.GetValue<bool>());
            Assert.Contains(
                $"{cyclesPlanted} cycles were read; only {root["cycles"]!.AsArray().Count} fit",
                root["cycles_budget_note"]!.GetValue<string>(), StringComparison.Ordinal);
            return root;
        }
    });

    private static async Task AssertNewestFirstTextReadAsync(
        NpgsqlDataSource postgres, CancellationToken ct, string tool, string rowsKey, string countKey, string textKey, int textLength,
        Func<bool, Task<string>> read)
    {
        var web = await WebAsync(postgres, ct, tool);
        var page = web.GetProperty(rowsKey).EnumerateArray().Select(r => r.GetProperty(textKey).GetString()!).ToList();
        Assert.Equal(Enumerable.Range(0, Rows).Select(i => LongText(i, textLength)), page);

        var preview = await read(false);
        AssertInBudget(preview, tool, web);
        var previewRoot = JsonDocument.Parse(preview).RootElement;
        var previews = previewRoot.GetProperty(rowsKey).EnumerateArray().ToList();
        Assert.Equal(Rows, previews.Count);
        Assert.False(previewRoot.GetProperty("budget_truncated").GetBoolean());
        Assert.All(previews, r =>
        {
            Assert.True(r.GetProperty(textKey + "_truncated").GetBoolean());
            Assert.Equal(textLength, r.GetProperty(textKey + "_length").GetInt32());
        });
        Assert.StartsWith(previews[0].GetProperty(textKey).GetString()!, page[0], StringComparison.Ordinal);

        var full = await read(true);
        AssertInBudget(full, tool + " full_text", web);
        var fullRoot = JsonDocument.Parse(full).RootElement;
        var whole = fullRoot.GetProperty(rowsKey).EnumerateArray().ToList();
        Assert.InRange(whole.Count, 2, Rows - 1);
        Assert.Equal(page.Take(whole.Count), whole.Select(r => r.GetProperty(textKey).GetString()!));
        Assert.All(whole, r => Assert.False(r.GetProperty(textKey + "_truncated").GetBoolean()));
        Assert.True(fullRoot.GetProperty("budget_truncated").GetBoolean());
        Assert.Contains($"only {whole.Count} fit", fullRoot.GetProperty("budget_note").GetString()!, StringComparison.Ordinal);
        Assert.Equal(whole.Count, fullRoot.GetProperty("shown").GetInt32());
        Assert.Equal(Rows, fullRoot.GetProperty(countKey).GetInt32());
    }

    private static void AssertInBudget(string reply, string what, JsonElement web)
    {
        var bytes = Encoding.UTF8.GetByteCount(reply);
        Assert.True(bytes <= McpResponseBudget.DefaultBytes,
            $"{what}: {bytes:N0} bytes is over the {McpResponseBudget.DefaultBytes:N0}-byte budget (the web reply is {Encoding.UTF8.GetByteCount(web.GetRawText()):N0})");
    }

    private static async Task<JsonElement> WebAsync(NpgsqlDataSource postgres, CancellationToken ct, string read)
    {
        var context = new DefaultHttpContext { RequestAborted = ct };
        context.Request.QueryString = new QueryString($"?server={ServerName}&hours=24&limit={Rows}");
        return JsonDocument.Parse(await DarlingWebEndpoints.BuildReadDispatch()[read](context, postgres, null!)).RootElement;
    }

    private static Task PlantEventAsync(NpgsqlConnection connection, CancellationToken ct, int minutesBack, string eventType, string body)
    {
        var at = Newest.AddMinutes(-minutesBack);
        return DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO system_health_events
    (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, DarlingMcpTestData.Naive(at), eventType,
            $"<event name=\"{eventType}\" package=\"sqlserver\" timestamp=\"{at.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", CultureInfo.InvariantCulture)}\">{body}</event>");
    }

    private static Task PlantEdgeAsync(
        NpgsqlConnection connection, CancellationToken ct, int minutesBack, long collectionId, int blocked, int blocking, long waitMs,
        int textLength = 1_000) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_blocking_edges
    (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid,
     database_name, blocked_username, blocked_application_name, blocked_client_addr, blocked_state, blocked_wait_event_type,
     blocked_wait_event, blocked_query, blocked_xact_duration_ms, blocked_query_duration_ms, blocking_username,
     blocking_application_name, blocking_client_addr, blocking_state, blocking_wait_event_type, blocking_wait_event,
     blocking_query, blocking_xact_duration_ms, blocking_query_duration_ms, blocked_pid_count,
     blocking_is_idle_in_transaction, query_text_may_be_truncated)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'appdb', 'user1', 'app', '10.0.0.1', 'active', 'Lock', 'relation', $9,
        $10, $10, 'user2', 'app', '10.0.0.2', 'idle in transaction', NULL, NULL, $11, 200, 200, 1, TRUE, FALSE)",
            collectionId, DarlingMcpTestData.Naive(Newest.AddMinutes(-minutesBack)), ServerId, ServerName,
            (long)blocked, blocked, (long)blocking, blocking, LongText(blocked, textLength), waitMs, LongText(blocking, textLength));

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the reply budget tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
