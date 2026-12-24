/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text;
using System.Text.Json;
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

/* #1776 own-store: a scratch database made through ScratchPostgres. */

/// <summary>
/// #12829: log events, index usage, the memory grant chart and the wait load trend hold their MCP replies to the response budget, and the
/// web reads keep every row.
/// </summary>
public sealed class McpReplyBudget12829LiveTests
{
    private const int ServerId = -1282901;
    private const string ServerName = "reply-budget-e2e";

    [Fact]
    public async Task ALogEventPageWithNoSlowStatement_IsCutToTheBudgetWithANote() => await RunAsync(async (store, source, ct) =>
    {
        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        for (var i = 0; i < 50; i++)
        {
            var at = DarlingMcpTestData.Naive(end.AddMinutes(-60 + i));
            await DarlingMcpTestData.ExecAsync(store, ct,
                @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, pid, message, raw_line_hash)
                  VALUES ($1, $2, $3, $4, $2, 'temp_file', 'LOG', 1, $5, $6)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, "temporary file " + new string('x', 1500), "hash" + i);
        }

        var json = await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 2, as_of: WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(end, DateTimeKind.Utc)), cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var events = root.GetProperty("events").EnumerateArray().ToList();

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.InRange(events.Count, 1, 49);
        Assert.Equal(events.Count, root.GetProperty("events_returned").GetInt32());
        Assert.True(root.GetProperty("truncated").GetBoolean());
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.NotEmpty(root.GetProperty("budget_note").GetString()!);
        Assert.Equal(events[^1].GetProperty("occurred_at").GetDateTime(), root.GetProperty("oldest_returned_at").GetDateTime());
        Assert.Equal(50, await WebCountAsync(source, "get_pg_log_events", $"hours_back=2&as_of={WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(end, DateTimeKind.Utc))}", "events"));
    });

    [Fact]
    public async Task AnEventWiderThanTheBudget_IsCutInTheReply_AndTheEventsAfterItAreStillReached() => await RunAsync(async (store, source, ct) =>
    {
        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var wide = new string('c', 40_000);
        foreach (var (minutes, context) in new[] { (30, "newest"), (20, wide), (10, "oldest") })
        {
            await DarlingMcpTestData.ExecAsync(store, ct,
                @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, pid, message, context, raw_line_hash)
                  VALUES ($1, $2, $3, $4, $2, 'error', 'ERROR', 1, 'failed', $5, $6)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end.AddMinutes(-60 + minutes)), ServerId, ServerName, context, "wide" + minutes);
        }

        var asOf = WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(end, DateTimeKind.Utc));
        var json = await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 2, as_of: asOf, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        var contexts = doc.RootElement.GetProperty("events").EnumerateArray().Select(e => e.GetProperty("context").GetString()!).ToList();

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.Equal(3, contexts.Count);
        Assert.Equal("newest", contexts[0]);
        Assert.InRange(contexts[1].Length, 1, wide.Length - 1);
        Assert.Equal("oldest", contexts[2]);
        Assert.True(doc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.NotEmpty(doc.RootElement.GetProperty("budget_note").GetString()!);

        using var web = JsonDocument.Parse(await WebAsync(source, "get_pg_log_events", $"hours_back=2&as_of={asOf}"));
        Assert.Contains(web.RootElement.GetProperty("events").EnumerateArray(), e => e.GetProperty("context").GetString() == wide);
    });

    [Fact]
    public async Task AnIndexUsageAnswerOverTheBudget_KeepsTheHighestRankedRows_AndTheWebReadKeepsEveryRow() => await RunAsync(async (store, source, ct) =>
    {
        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        for (var i = 0; i < 30; i++)
        {
            foreach (var at in new[] { end.AddHours(-2), end.AddHours(-1) })
            {
                await DarlingMcpTestData.ExecAsync(store, ct,
                    @"INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset)
VALUES ($1,$2,$3,$4,'postgres','public','widget',$5, 0, 0,0,0,0, $6, 20000000, false,false,true,true, false,false,false,false, 'btree', 1, $7, NULL)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, "ix_" + i, 1_000_000L + (i * 10_000L),
                    "CREATE INDEX ix ON public.widget USING btree (" + new string('c', 800) + ")");
            }
        }

        var asOf = WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(end, DateTimeKind.Utc));
        var json = await DarlingMcpPgIndexUsageTools.GetPgIndexUsage(source, ServerName, 24, as_of: asOf, cancellationToken: ct);
        var web = await WebAsync(source, "get_pg_index_usage", $"hours_back=24&as_of={asOf}");

        using var mcpDoc = JsonDocument.Parse(json);
        using var webDoc = JsonDocument.Parse(web);
        var kept = mcpDoc.RootElement.GetProperty("indexes").EnumerateArray().Select(i => i.GetProperty("index").GetString()).ToList();
        var all = webDoc.RootElement.GetProperty("indexes").EnumerateArray().Select(i => i.GetProperty("index").GetString()).ToList();

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.Equal(25, all.Count);
        Assert.InRange(kept.Count, 1, 24);
        Assert.Equal(all.Take(kept.Count), kept);
        Assert.Equal(kept.Count, mcpDoc.RootElement.GetProperty("indexes_returned").GetInt32());
        Assert.True(mcpDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        Assert.NotEmpty(mcpDoc.RootElement.GetProperty("budget_note").GetString()!);
    });

    [Fact]
    public async Task AMemoryGrantSeries_WidensItsBucketForThreePools_AndOnePoolKeepsItsWidth() => await RunAsync(async (store, source, ct) =>
    {
        const int oneId = -1282902;
        const string oneName = "reply-budget-one-pool";
        await DarlingMcpTestData.RegisterServerAsync(store, oneId, oneName, ct);
        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        foreach (var (id, name, pools) in new[] { (ServerId, ServerName, 3), (oneId, oneName, 1) })
        {
            await DarlingMcpTestData.ExecAsync(store, ct,
                @"INSERT INTO memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, target_memory_mb, max_target_memory_mb, total_memory_mb, available_memory_mb, granted_memory_mb, used_memory_mb, grantee_count, waiter_count, timeout_error_count, forced_grant_count, timeout_error_count_delta, forced_grant_count_delta, sample_interval_seconds)
SELECT $1 + g * 10 + p, $2 - g * INTERVAL '5 minutes', $3, $4, 0, p, 8000.55, 12000.55, 8000, 6000.55, 2000.55, 1000.55, 4, 2, 0, 0, 1, 1, 300
FROM generate_series(0, 287) AS g, generate_series(1, $5) AS p",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(end), id, name, pools);
        }

        var asOf = WebDataStartNote.FormatWindowEnd(DateTime.SpecifyKind(end, DateTimeKind.Utc));
        var three = await DarlingMcpMemoryGrantTools.GetMemoryGrants(source, ServerName, 24, asOf, chart: true, cancellationToken: ct);
        using var threeDoc = JsonDocument.Parse(three);
        Assert.True(Encoding.UTF8.GetByteCount(three) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.False(threeDoc.RootElement.TryGetProperty("budget_note", out _), three);

        var one = await DarlingMcpMemoryGrantTools.GetMemoryGrants(source, oneName, 24, asOf, chart: true, cancellationToken: ct);
        using var oneDoc = JsonDocument.Parse(one);
        Assert.Equal(10, oneDoc.RootElement.GetProperty("bucket_minutes").GetInt32());
        Assert.True(Encoding.UTF8.GetByteCount(one) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.True(oneDoc.RootElement.GetProperty("budget_truncated").GetBoolean());
        var newest = oneDoc.RootElement.GetProperty("entries").EnumerateArray().Last().GetProperty("collection_time").GetDateTime();
        Assert.InRange(newest, end.AddMinutes(-10), end);

        var web = await WebCountAsync(source, "get_memory_grants", $"hours_back=24&as_of={asOf}&chart=true&bucket_minutes=10", "entries");
        Assert.True(web >= 3 * 144, $"the web chart keeps every point, got {web}");
    });

    [Fact]
    public async Task AWaitLoadTrendOverTheBudgetAtAnExplicitWidth_KeepsTheNewestPointsWithANote() => await RunAsync(async (store, source, ct) =>
    {
        await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.AuroraPostgres);
        var end = new DateTime(2026, 3, 6, 10, 0, 0);
        var waitType = new[] { "IO", "LWLock", "Lock", "Client", "Timeout" };
        for (var i = 0; i < waitType.Length; i++)
        {
            await DarlingMcpTestData.ExecAsync(store, ct,
                "INSERT INTO pg_wait_stats (collection_id, collection_time, server_id, server_name, wait_type_id, wait_event_id, wait_type, wait_event, waits, wait_time_us, delta_waits, delta_wait_time_us, sample_interval_seconds) "
                + "SELECT $1 + g, $2 - g * INTERVAL '5 minutes', $3, $4, $5, $5, $6, $6, 1000, 50000000, 10, 600000, 300 FROM generate_series(0, 287) AS g",
                CollectionIdGenerator.Next(), end, ServerId, ServerName, i, waitType[i]);
        }

        var json = await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(source, ServerName, 24, "2026-03-06T10:00:00Z", 15, cancellationToken: ct);
        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        var points = root.GetProperty("points").EnumerateArray().ToList();

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, "over the budget");
        Assert.InRange(points.Count, 1, 95);
        Assert.Equal(points.Count, root.GetProperty("point_count").GetInt32());
        Assert.True(root.GetProperty("budget_truncated").GetBoolean());
        Assert.NotEmpty(root.GetProperty("budget_note").GetString()!);
        Assert.StartsWith("2026-03-06T10:00:00", points[^1].GetProperty("collection_time").GetString(), StringComparison.Ordinal);
        Assert.True(await WebCountAsync(source, "get_pg_wait_load_trend", "hours_back=24&as_of=2026-03-06T10:00:00Z&bucket_minutes=15", "points") > 95);

        /* A longer name moves the cut by less than the window notice's size, so some of these replies end within a notice of the budget. */
        for (var i = 1; i <= 12; i++)
        {
            var display = new string('x', 60 * i);
            await DarlingMcpTestData.ExecAsync(store, ct, "UPDATE servers SET display_name = $2 WHERE server_id = $1", ServerId, display);
            var named = await DarlingMcpPgTrendTools.GetPgWaitLoadTrend(source, ServerName, 24, "2026-03-06T10:00:00Z", 15, cancellationToken: ct);
            Assert.Contains(display, named, StringComparison.Ordinal);
            Assert.True(Encoding.UTF8.GetByteCount(named) <= McpResponseBudget.DefaultBytes, $"over the budget with a {display.Length} character name");
        }
    });

    private static Task<string> WebAsync(NpgsqlDataSource source, string tool, string query)
    {
        var context = new DefaultHttpContext();
        context.Request.QueryString = new QueryString($"?server_name={ServerName}&{query}");
        return DarlingWebEndpoints.BuildReadDispatch()[tool](context, source, null!);
    }

    private static async Task<int> WebCountAsync(NpgsqlDataSource source, string tool, string query, string rows)
    {
        using var doc = JsonDocument.Parse(await WebAsync(source, tool, query));
        return doc.RootElement.GetProperty(rows).GetArrayLength();
    }

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var ct = TestContext.Current.CancellationToken;
        var storeConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(storeConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live test.");

        await using var scratch = await ScratchPostgres.CreateAsync(storeConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await PgMigrations.MigrateAsync(store, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);
            await body(store, source, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
