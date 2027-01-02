/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12933: the collection log keeps a collector's runs longer than its rows are kept, so the PostgreSQL reads that count captures
/// (blocking, the xmin horizon, session states) speak only for the captures from where the kept rows start.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgBlockingKeptRowsLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /* `Hinted`: the read reports its counts and its finding under `hints` and the status envelope. */
    private sealed record Read(string Collector, string Table, string Count, bool Hinted, Func<NpgsqlDataSource, string, int, string, Task<string>> Call);

    private static Read Of(string tool) => tool switch
    {
        "get_pg_blocking" => new("pg_blocking", "pg_blocking_edges", "captures_total", false, (ds, n, h, end) => DarlingMcpPgBlockingTools.GetPgBlocking(ds, n, h, as_of: end)),
        "get_pg_xmin_horizon" => new("pg_xmin_horizon", "pg_xmin_horizon", "captures_in_window", false, (ds, n, h, end) => DarlingMcpPgXminTools.GetPgXminHorizon(ds, n, h, as_of: end)),
        "get_pg_session_states" => new("pg_session_states", "pg_session_states", "captures_in_window", true, (ds, n, h, end) => DarlingMcpPgSessionStatesTools.GetPgSessionStates(ds, n, h, as_of: end)),
        _ => throw new ArgumentOutOfRangeException(nameof(tool)),
    };

    /* A server monitored for 50 days, so every run is inside the collection log's horizon; the rows are kept 30. */
    private static Task RunAsync(Read read, string name, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [read.Collector], [name], [read.Table], async (c, ds, end) =>
        {
            await WindowFloorLiveHarness.SeedServerAsync(c, name, end.AddDays(-50), read.Collector, null, 60, end, [read.Table], TestContext.Current.CancellationToken);
            await body(c, ds, end);
        });

    private static Task LogAsync(Read read, NpgsqlConnection c, string name, string status, DateTime at, int rows = 0) =>
        WindowFloorLiveHarness.SeedRunAsync(c, name, read.Collector, status, at, TestContext.Current.CancellationToken, rows);

    private static async Task<JsonElement> ReadAsync(Read read, NpgsqlDataSource ds, string name, int hours, DateTime end) =>
        WindowFloorLiveHarness.Parse(await read.Call(ds, name, hours, WebDataStartNote.FormatWindowEnd(end)));

    [Theory]
    [InlineData("get_pg_blocking")]
    [InlineData("get_pg_xmin_horizon")]
    [InlineData("get_pg_session_states")]
    public async Task AWindowWhoseRowsAreAllPastRetention_IsNoAllClear_AgainstDevPostgres(string tool)
    {
        var read = Of(tool);
        var name = "pgkept-none-" + read.Collector.Replace('_', '-');
        await RunAsync(read, name, async (c, ds, end) =>
        {
            var past = end.AddDays(-40);
            await LogAsync(read, c, name, "SUCCESS", past.AddHours(-2), rows: 3);
            await LogAsync(read, c, name, "SUCCESS", past.AddMinutes(-1), rows: 3);

            var root = await ReadAsync(read, ds, name, 24, past);

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.False(hints.TryGetProperty("effective_start", out var start) && start.ValueKind != JsonValueKind.Null, root.ToString());
            Assert.False(root.TryGetProperty(read.Count, out _), root.ToString());
            Assert.False(hints.TryGetProperty(read.Count, out _), root.ToString());
            Assert.Contains("2 successful captures", root.ToString(), StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData("get_pg_blocking")]
    [InlineData("get_pg_xmin_horizon")]
    [InlineData("get_pg_session_states")]
    public async Task APartlyKeptWindow_CountsTheCapturesFromWhereTheRowsStart_AgainstDevPostgres(string tool)
    {
        var read = Of(tool);
        var name = "pgkept-part-" + read.Collector.Replace('_', '-');
        await RunAsync(read, name, async (c, ds, end) =>
        {
            /* A week that ends 25 days ago: its first two runs are older than the 30 days the rows are kept. */
            var until = end.AddDays(-25);
            await LogAsync(read, c, name, "SUCCESS", end.AddDays(-31.5));
            await LogAsync(read, c, name, "SUCCESS", end.AddDays(-31));
            await LogAsync(read, c, name, "SUCCESS", end.AddDays(-28));
            await LogAsync(read, c, name, "SUCCESS", until.AddMinutes(-1));

            var root = await ReadAsync(read, ds, name, 168, until);

            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.True(root.GetProperty("hints").GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.Equal(2, (read.Hinted ? root.GetProperty("hints") : root).GetProperty(read.Count).GetInt64());
        });
    }

    [Theory]
    [InlineData("get_pg_blocking")]
    [InlineData("get_pg_xmin_horizon")]
    [InlineData("get_pg_session_states")]
    public async Task AKeptPartWithOnlyFailedRuns_IsUnavailable_AgainstDevPostgres(string tool)
    {
        var read = Of(tool);
        var name = "pgkept-failed-" + read.Collector.Replace('_', '-');
        await RunAsync(read, name, async (c, ds, end) =>
        {
            var until = end.AddDays(-25);
            await LogAsync(read, c, name, "SUCCESS", end.AddDays(-31.5));
            await LogAsync(read, c, name, "SUCCESS", end.AddDays(-31));
            await LogAsync(read, c, name, "ERROR", end.AddDays(-28));
            await LogAsync(read, c, name, "ERROR", until.AddMinutes(-1));

            var root = await ReadAsync(read, ds, name, 168, until);

            Assert.Equal("unavailable", root.GetProperty("status").GetString());
            Assert.Equal(0, (root.TryGetProperty(read.Count, out _) ? root : root.GetProperty("hints")).GetProperty(read.Count).GetInt64());
            Assert.Contains("the store still holds", root.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.DoesNotContain("Nothing was recorded", root.ToString(), StringComparison.Ordinal);
        });
    }

    /* #13449: pg_blocking_pids() gives 0 for a prepared transaction, and pid 0 has no row in pg_stat_activity. A real pid without a state has gone. */
    [Theory]
    [InlineData(0, true)]
    [InlineData(7001, false)]
    public async Task ABlockerWithPidZero_IsAPreparedTransaction_AndAGoneSessionIsNot_AgainstDevPostgres(int blockingPid, bool prepared)
    {
        var read = Of("get_pg_blocking");
        var name = "pgblock-prepared-" + blockingPid;
        await RunAsync(read, name, async (c, ds, end) =>
        {
            var at = end.AddMinutes(-10);
            await LogAsync(read, c, name, "SUCCESS", at, rows: 1);
            await DarlingMcpTestData.ExecAsync(c, TestContext.Current.CancellationToken, @"
INSERT INTO pg_blocking_edges
    (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid,
     database_name, blocked_state, blocked_wait_event_type, blocked_wait_event, blocked_query, blocked_xact_duration_ms,
     blocked_query_duration_ms, blocking_xact_duration_ms, blocking_query_duration_ms, blocked_pid_count,
     blocking_is_idle_in_transaction, query_text_may_be_truncated)
SELECT $1, $2, s.server_id, s.server_name, 9001001, 9001, 0, $4, 'appdb', 'active', 'Lock', 'transactionid', 'select 1', 100, 1500, -1, -1, 1, FALSE, FALSE
FROM servers AS s WHERE s.server_name = $3",
                PerformanceMonitor.Collectors.CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), name, blockingPid);

            var root = await ReadAsync(read, ds, name, 1, end);

            var chain = Assert.Single(root.GetProperty("chains").EnumerateArray());
            Assert.Equal(blockingPid, chain.GetProperty("root_pid").GetInt32());
            Assert.Equal(prepared ? "prepared transaction" : null, chain.GetProperty("root_state").GetString());
            var action = root.GetProperty("recommended_action").GetString()!;
            Assert.Equal(prepared, action.Contains("pg_prepared_xacts", StringComparison.Ordinal));
            Assert.Equal(prepared, action.Contains("ROLLBACK PREPARED", StringComparison.Ordinal));
        });
    }
}
