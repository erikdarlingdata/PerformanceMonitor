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

    /* `Hinted`: the read reports its counts and its finding (as `message`) under `hints` and the status envelope. */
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

    private static Task LogAsync(Read read, NpgsqlConnection c, string name, string status, DateTime at) =>
        WindowFloorLiveHarness.SeedRunAsync(c, name, read.Collector, status, at, TestContext.Current.CancellationToken);

    private static async Task<JsonElement> ReadAsync(Read read, NpgsqlDataSource ds, string name, int hours, DateTime end) =>
        WindowFloorLiveHarness.Parse(await read.Call(ds, name, hours, WebDataStartNote.FormatWindowEnd(end)));

    private static string Words(Read read, JsonElement root) => root.GetProperty(read.Hinted ? "message" : "finding").GetString()!;

    [Theory]
    [InlineData("get_pg_blocking", "blocking")]
    [InlineData("get_pg_xmin_horizon", "xmin horizon")]
    [InlineData("get_pg_session_states", "session")]
    public async Task AWindowWhoseRowsAreAllPastRetention_IsNoAllClear_AgainstDevPostgres(string tool, string rows)
    {
        var read = Of(tool);
        var name = "pgkept-none-" + read.Collector.Replace('_', '-');
        await RunAsync(read, name, async (c, ds, end) =>
        {
            var past = end.AddDays(-40);
            await LogAsync(read, c, name, "SUCCESS", past.AddHours(-2));
            await LogAsync(read, c, name, "SUCCESS", past.AddMinutes(-1));

            var root = await ReadAsync(read, ds, name, 24, past);

            Assert.Equal("empty", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.False(hints.TryGetProperty("effective_start", out var start) && start.ValueKind != JsonValueKind.Null, root.ToString());
            Assert.False(root.TryGetProperty(read.Count, out _), root.ToString());
            Assert.StartsWith($"The store no longer holds the {rows} rows of this window", Words(read, root), StringComparison.Ordinal);
            Assert.Contains("2 successful captures", Words(read, root), StringComparison.Ordinal);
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
            Assert.Contains("the store holds for this window start at 20", root.GetProperty("message").GetString()!, StringComparison.Ordinal);
        });
    }
}
