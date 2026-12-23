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
/// #12933: the collection log keeps a blocking collector's runs longer than the blocking rows are kept, so <c>get_pg_blocking</c>
/// speaks only for the captures from where the kept rows start.
/// </summary>
[Collection("live-postgres")]
public sealed class DarlingMcpPgBlockingKeptRowsLiveTests
{
    private const string Collector = "pg_blocking";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task RunAsync(string name, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, Task> body) =>
        WindowFloorLiveHarness.RunAsync(ConnectionString, [Collector], [name], ["pg_blocking_edges"], body);

    /* A server monitored for 50 days, so every run below is inside the collection log's horizon; the rows are kept 30. */
    private static Task SeedAsync(NpgsqlConnection c, string name, DateTime end) =>
        WindowFloorLiveHarness.SeedServerAsync(c, name, end.AddDays(-50), Collector, null, 60, end, ["pg_blocking_edges"], TestContext.Current.CancellationToken);

    private static Task RunLoggedAsync(NpgsqlConnection c, string name, DateTime at) =>
        WindowFloorLiveHarness.SeedRunAsync(c, name, Collector, "SUCCESS", at, TestContext.Current.CancellationToken);

    private static async Task<JsonElement> ReadAsync(NpgsqlDataSource ds, string name, int hours, DateTime end) =>
        WindowFloorLiveHarness.Parse(await DarlingMcpPgBlockingTools.GetPgBlocking(ds, name, hours, as_of: WebDataStartNote.FormatWindowEnd(end)));

    [Fact]
    public async Task AWindowWhoseRowsAreAllPastRetention_IsNoAllClear_AndCountsNoCapture_AgainstDevPostgres()
    {
        const string name = "pgblock-kept-none";
        await RunAsync(name, async (c, ds, end) =>
        {
            await SeedAsync(c, name, end);
            var past = end.AddDays(-40);
            await RunLoggedAsync(c, name, past.AddHours(-2));
            await RunLoggedAsync(c, name, past.AddMinutes(-1));

            var root = await ReadAsync(ds, name, 24, past);

            Assert.Equal("empty", root.GetProperty("status").GetString());
            var hints = root.GetProperty("hints");
            Assert.True(hints.GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.False(hints.TryGetProperty("effective_start", out var start) && start.ValueKind != JsonValueKind.Null, root.ToString());
            Assert.False(root.TryGetProperty("captures_total", out _), root.ToString());
            Assert.False(root.TryGetProperty("captures_with_blocking", out _), root.ToString());
            Assert.NotEqual(DarlingMcpPgBlockingTools.NoBlockingFinding(2), root.GetProperty("finding").GetString());
        });
    }

    [Fact]
    public async Task APartlyKeptWindow_CountsTheCapturesFromWhereTheRowsStart_AgainstDevPostgres()
    {
        const string name = "pgblock-kept-part";
        await RunAsync(name, async (c, ds, end) =>
        {
            await SeedAsync(c, name, end);
            /* A week that ends 25 days ago: its first two runs are older than the 30 days the rows are kept. */
            var until = end.AddDays(-25);
            await RunLoggedAsync(c, name, end.AddDays(-31.5));
            await RunLoggedAsync(c, name, end.AddDays(-31));
            await RunLoggedAsync(c, name, end.AddDays(-28));
            await RunLoggedAsync(c, name, until.AddMinutes(-1));

            var root = await ReadAsync(ds, name, 168, until);

            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.True(root.GetProperty("hints").GetProperty("window_truncated").GetBoolean(), root.ToString());
            Assert.Equal(2, root.GetProperty("captures_total").GetInt64());
            Assert.Equal(DarlingMcpPgBlockingTools.NoBlockingFinding(2), root.GetProperty("finding").GetString());
        });
    }
}
