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
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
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
/// #12927: get_pg_top_queries, get_job_history and get_waiting_tasks hold a page to the response budget, and following each
/// cut note (offset, limit, as_of) reads every row of the page once, in order, even when rows are stored in between.
/// </summary>
[Collection("live-postgres")]
public sealed class McpPagedReplyBudget12927LiveTests
{
    private const string ServerName = "mcp-budget-12927";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static async Task WithStoreAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live #12927 tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(connection, postgres, ct);
    }

    /// <summary>Calls the tool by parameter name, holds the answer to the budget and returns its root.</summary>
    private static async Task<JsonElement> CallAsync(MethodInfo method, Dictionary<string, object?> supplied)
    {
        var args = method.GetParameters()
            .Select(p => supplied.TryGetValue(p.Name!, out var value) ? value : p.HasDefaultValue ? p.DefaultValue : null)
            .ToArray();
        var json = await McpReadToolBudgetLiveTests.InvokeAsync(method, args);
        Assert.False(McpHelpers.IsErrorEnvelope(json), json[..Math.Min(json.Length, 400)]);
        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    /// <summary>
    /// Reads the page, then every page its notes name. After the first answer <paramref name="storeMore"/> gets the note's as_of
    /// and stores newer rows. Returns each row's key in the order read.
    /// </summary>
    private static async Task<List<string>> ReadAllAsync(
        MethodInfo method, Dictionary<string, object?> supplied, string arrayKey, Func<JsonElement, string> keyOf, Func<DateTime, Task>? storeMore = null)
    {
        var page = await CallAsync(method, supplied);
        var seen = page.GetProperty(arrayKey).EnumerateArray().Select(keyOf).ToList();
        Assert.True(page.GetProperty("budget_truncated").GetBoolean());
        Assert.True(page.GetProperty("truncated").GetBoolean());

        for (var calls = 0; calls < 30 && page.TryGetProperty("budget_truncated", out var cut) && cut.GetBoolean(); calls++)
        {
            var note = page.GetProperty("budget_note").GetString()!;
            var next = Regex.Match(note, @"offset (\d+), limit (\d+), as_of (\S+Z)");
            Assert.True(next.Success, note);
            var offset = int.Parse(next.Groups[1].Value, CultureInfo.InvariantCulture);
            Assert.Equal((int)(supplied.GetValueOrDefault("offset") ?? 0) + page.GetProperty(arrayKey).GetArrayLength(), offset);

            if (calls == 0 && storeMore is not null)
            {
                await storeMore(DateTime.Parse(next.Groups[3].Value, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal));
            }

            supplied["offset"] = offset;
            supplied["limit"] = int.Parse(next.Groups[2].Value, CultureInfo.InvariantCulture);
            supplied["as_of"] = next.Groups[3].Value;
            page = await CallAsync(method, supplied);
            seen.AddRange(page.GetProperty(arrayKey).EnumerateArray().Select(keyOf));
        }

        return seen;
    }

    private static Task StatementAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, long queryId, long ms) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned, delta_calls, delta_total_exec_time_ms, delta_rows)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE, 100, 5000, 91.5, 250, 10, $6, 100)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, ms);

    [Fact]
    public async Task PgTopQueries_APageOverTheBudget_IsReadWholeThroughItsNotes_ForBothGroupings()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            const int statements = 100;
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            for (var i = 0; i < statements; i++)
            {
                await StatementAsync(connection, ct, at, 1000 + i, (statements - i) * 1000L);
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, statement_fingerprint)
VALUES ($1, $2, $3, $4, $4, gen_random_uuid())",
                    ServerId, 1000L + i, "SELECT " + new string('x', 600) + i.ToString(CultureInfo.InvariantCulture), DarlingMcpTestData.Naive(at));
            }

            var method = typeof(DarlingMcpPgStatementTools).GetMethod(nameof(DarlingMcpPgStatementTools.GetPgTopQueries))!;
            Dictionary<string, object?> Args(string grouping) => new()
            {
                ["postgres"] = postgres,
                ["server_name"] = ServerName,
                ["limit"] = statements,
                ["group_by"] = grouping,
                ["cancellationToken"] = ct,
            };

            var whole = await CallAsync(method, Args("query_id"));
            var share = whole.GetProperty("queries")[0].GetProperty("pct_of_total_time").GetDouble();

            /* A newer and heavier statement than any, stored past the first call's end, must not move the next page. */
            var byId = await ReadAllAsync(method, Args("query_id"), "queries", q => q.GetProperty("queryid").GetString()!,
                end => StatementAsync(connection, ct, end.AddMilliseconds(1), 5000, 10_000_000L));
            Assert.Equal(Enumerable.Range(1000, statements).Select(i => i.ToString(CultureInfo.InvariantCulture)), byId);

            var byFingerprint = await ReadAllAsync(method, Args("fingerprint"), "queries", q => q.GetProperty("statement_fingerprint").GetString()!);
            Assert.Equal(byFingerprint.Count, byFingerprint.Distinct().Count());
            Assert.True(byFingerprint.Count >= statements);

            /* A page that starts past the top and is cut again keeps the window's shares and says where to go on. */
            var later = Args("query_id");
            later["offset"] = 10;
            later["limit"] = 90;
            later["as_of"] = at.AddMinutes(1).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var rest = await ReadAllAsync(method, later, "queries", q => q.GetProperty("queryid").GetString()!);
            Assert.Equal(byId.Skip(10), rest);
            later["offset"] = 0;
            later["limit"] = 1;
            var first = await CallAsync(method, later);
            Assert.Equal(share, first.GetProperty("queries")[0].GetProperty("pct_of_total_time").GetDouble());
            Assert.False(first.TryGetProperty("budget_truncated", out _));

            /* An exact range is named by its two ends, and the page's own share follows the rows kept. */
            var range = Args("query_id");
            range["window_start"] = at.AddHours(-1).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            range["window_end"] = at.AddMinutes(1).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
            var cut = await CallAsync(method, range);
            var kept = cut.GetProperty("queries").GetArrayLength();
            Assert.Equal(kept, cut.GetProperty("queries_returned").GetInt32());
            Assert.Equal(
                Math.Round(100.0 * cut.GetProperty("returned_exec_time_ms").GetInt64() / cut.GetProperty("total_exec_time_ms").GetInt64(), 1),
                cut.GetProperty("returned_pct_of_total").GetDouble());
            var ends = Regex.Match(cut.GetProperty("budget_note").GetString()!, @"offset (\d+), limit (\d+), window_start (\S+Z), window_end (\S+Z)");
            Assert.True(ends.Success);
            range["offset"] = int.Parse(ends.Groups[1].Value, CultureInfo.InvariantCulture);
            range["limit"] = int.Parse(ends.Groups[2].Value, CultureInfo.InvariantCulture);
            range["window_start"] = ends.Groups[3].Value;
            range["window_end"] = ends.Groups[4].Value;
            var next = await CallAsync(method, range);
            Assert.Equal(byId[kept], next.GetProperty("queries")[0].GetProperty("queryid").GetString());

            range["offset"] = statements;
            Assert.Equal("empty", (await CallAsync(method, range)).GetProperty("status").GetString());
        });
    }

    private static Task RunAsync(NpgsqlConnection c, CancellationToken ct, long id, DateTime runUtc, int? serverId = null, string serverName = ServerName) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled,
                         category_name, step_id, step_name, run_status, run_status_desc, run_datetime, run_duration_seconds,
                         retries_attempted, message)
VALUES ($1, $2, $3, $4, $1, 'job-1', 'Nightly', true, 'Maintenance', 0, '(Job outcome)', 1, 'The job succeeded.', $2, 30, 0, $5)",
            id, DarlingMcpTestData.Naive(runUtc), serverId ?? ServerId, serverName, new string('m', 450));

    [Fact]
    public async Task JobHistory_APageOverTheBudget_IsReadWholeThroughItsNotes_WhenRunsLandInBetween()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            const int runs = 100;
            var newest = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            for (var i = 0; i < runs; i++)
            {
                await RunAsync(connection, ct, 1000 + i, newest.AddSeconds(-i * 30));
            }

            var method = typeof(DarlingMcpJobTools).GetMethod(nameof(DarlingMcpJobTools.GetJobHistory))!;
            var args = new Dictionary<string, object?> { ["postgres"] = postgres, ["server_name"] = ServerName, ["limit"] = runs, ["cancellationToken"] = ct };
            var seen = await ReadAllAsync(method, args, "runs", r => r.GetProperty("run_time").GetString()!, async end =>
            {
                for (var i = 0; i < 5; i++)
                {
                    await RunAsync(connection, ct, 9000 + i, end.AddSeconds(i + 1));
                }
            });

            Assert.Equal(Enumerable.Range(0, runs).Select(i => McpHelpers.FormatEffectiveStart(DarlingMcpTestData.Naive(newest.AddSeconds(-i * 30)))), seen);

            args["offset"] = runs;
            Assert.Equal("empty", (await CallAsync(method, args)).GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task JobHistory_RunsThatTieAcrossServers_KeepOneOrderOnEveryPage()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            const int servers = 20;
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            var ids = Enumerable.Range(1, servers).Select(i => ServerIdHelper.GetDeterministicHashCode($"{ServerName}-{i}")).ToList();
            for (var i = 0; i < servers; i++)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, ids[i], $"{ServerName}-{i + 1}", ct);
                await RunAsync(connection, ct, 1000, at, ids[i], $"{ServerName}-{i + 1}");
            }

            var filter = new JobHistoryFilter(UntilUtc: DarlingMcpTestData.Naive(at.AddMinutes(1)));
            for (var limit = 1; limit <= servers; limit++)
            {
                var page = await DarlingJobHistoryReader.GetAsync(postgres, DarlingMcpTestData.Naive(at.AddHours(-1)), null, limit, 30, filter, ct);
                Assert.Equal(ids.Order().Take(limit), page.Select(r => r.ServerId));
            }
        });
    }

    private static Task TaskAsync(NpgsqlConnection c, CancellationToken ct, DateTime at, int session) =>
        DarlingMcpTestData.ExecAsync(c, ct, @"
INSERT INTO waiting_tasks (collection_id, collection_time, server_id, server_name, session_id, wait_type, wait_duration_ms, blocking_session_id, resource_description, database_name)
VALUES ($1, $2, $3, $4, $5, 'PAGEIOLATCH_SH', 500, 0, $6, 'db')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, session, new string('r', 200));

    [Fact]
    public async Task WaitingTasks_APageOverTheBudget_IsReadWholeThroughItsNotes_InOrder()
    {
        await WithStoreAsync(async (connection, postgres, ct) =>
        {
            const int tasks = 200;
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-10);
            /* Two captures of rows that tie on the wait, so only the session id orders them. */
            for (var i = 0; i < tasks; i++)
            {
                await TaskAsync(connection, ct, at.AddSeconds(i < 100 ? 0 : -60), 100 + i);
            }

            var method = typeof(DarlingMcpSessionTools).GetMethods()
                .Single(m => m.Name == nameof(DarlingMcpSessionTools.GetWaitingTasks));
            var args = new Dictionary<string, object?> { ["postgres"] = postgres, ["server_name"] = ServerName, ["limit"] = tasks, ["cancellationToken"] = ct };
            var seen = await ReadAllAsync(method, args, "tasks", r => r.GetProperty("session_id").GetInt32().ToString(CultureInfo.InvariantCulture),
                end => TaskAsync(connection, ct, end.AddMilliseconds(1), 9999));

            Assert.Equal(Enumerable.Range(100, tasks).Select(i => i.ToString(CultureInfo.InvariantCulture)), seen);
        });
    }
}
