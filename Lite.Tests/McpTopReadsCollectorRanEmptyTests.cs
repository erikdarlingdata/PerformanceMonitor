/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #6226, Lite's twin of Darling's live test: a ranking over a window in which the collector ran successfully and stored no row
/// (nothing executed since its watermark) is <c>empty</c> with the run count; a window with no successful run stays
/// <c>unavailable</c>; #6127's snapshots-without-a-delta answer is unchanged.
/// </summary>
public sealed class McpTopReadsCollectorRanEmptyTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 1;

    public McpTopReadsCollectorRanEmptyTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _tempDir = Path.Combine(Path.GetTempPath(), "McpRanEmpty_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));

        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = "TestServer", DisplayName = "TestServer" };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task QueryStats_RanSuccessfullyAndStoredNothing_IsEmptyWithTheRunCount()
    {
        var now = DateTime.UtcNow;
        for (var minutes = 5; minutes <= 55; minutes += 10)
        {
            await SeedRunAsync("query_stats", now.AddMinutes(-minutes), "SUCCESS", 0);
        }

        var root = await TopQueriesAsync(hoursBack: 1);

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Equal("query_stats ran 6 times in the last 1 hour and found no executed statements to store. This is not a collection gap: collection health showing successful runs that stored no rows is consistent with it.",
            root.GetProperty("message").GetString());
        Assert.Equal(6, root.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
    }

    [Fact]
    public async Task QueryStats_WithNoSuccessfulRunInTheWindow_StaysUnavailable()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("query_stats", now.AddMinutes(-10), "ERROR", 0);
        await SeedRunAsync("query_stats", now.AddHours(-5), "SUCCESS", 0);

        var root = await TopQueriesAsync(hoursBack: 1);

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.Equal("No query stats available for the specified time range.", root.GetProperty("message").GetString());
    }

    [Fact]
    public async Task QueryStats_SnapshotsWithoutADelta_KeepTheSnapshotAnswerEvenWhenTheCollectorRan()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("query_stats", now.AddMinutes(-20), "SUCCESS", 1);
        await SeedSnapshotAsync(now.AddMinutes(-20), "0xFIRST");

        var root = await TopQueriesAsync(hoursBack: 1);

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Contains("none carries a measured delta", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(1, root.GetProperty("hints").GetProperty("snapshots_in_window").GetInt64());
    }

    [Fact]
    public async Task QueryStats_ADatabaseFilter_ClaimsOnlyThatDatabase()
    {
        await SeedRunAsync("query_stats", DateTime.UtcNow.AddMinutes(-10), "SUCCESS", 0);

        var root = await TopQueriesAsync(hoursBack: 1, database: "TestDb");

        Assert.Equal("empty", root.GetProperty("status").GetString());
        Assert.Contains("stored no executed statements for database 'TestDb'", root.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task QueryStoreTop_RanSuccessfullyAndStoredNothing_IsEmptyWithTheRunCount_AndNoRunIsUnavailable()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("query_store", now.AddHours(-5), "SUCCESS", 0);

        var unavailable = JsonDocument.Parse(await McpQueryTools.GetQueryStoreTop(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 1)).RootElement;
        Assert.Equal("unavailable", unavailable.GetProperty("status").GetString());

        await SeedRunAsync("query_store", now.AddMinutes(-30), "SUCCESS", 0);
        await SeedRunAsync("query_store", now.AddMinutes(-15), "SUCCESS", 0);

        var empty = JsonDocument.Parse(await McpQueryTools.GetQueryStoreTop(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 1)).RootElement;
        Assert.Equal("empty", empty.GetProperty("status").GetString());
        Assert.StartsWith("query_store ran 2 times in the last 1 hour and found no Query Store intervals to store.", empty.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal(2, empty.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
    }

    /// <summary>
    /// #9341: the runs in the window stored rows, yet the ranking is empty (the intervals they hold started before the window, or are
    /// not visible). "Found no Query Store intervals to store" is false then: the answer names the rows collected.
    /// </summary>
    [Fact]
    public async Task QueryStoreTop_RunsStoredRowsButTheRankingIsEmpty_SaysRowsWereCollected()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("query_store", now.AddMinutes(-40), "SUCCESS", 22);
        await SeedRunAsync("query_store", now.AddMinutes(-10), "SUCCESS", 233);

        foreach (var database in new string?[] { null, "TestDb" })
        {
            var root = JsonDocument.Parse(await McpQueryTools.GetQueryStoreTop(
                new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 1, database_name: database)).RootElement;

            Assert.Equal("empty", root.GetProperty("status").GetString());
            Assert.Equal(2, root.GetProperty("hints").GetProperty("successful_runs_in_window").GetInt64());
            Assert.Equal(255, root.GetProperty("hints").GetProperty("rows_collected_in_window").GetInt64());
            Assert.DoesNotContain("found no", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #7442: an as_of window that ENDS before the first row the store kept, with the collector running and finding nothing inside it, counts
    /// its runs. The row probe finds no row in the window and the all-time oldest row sits after it, so the old note said "the store holds no
    /// collection of query_stats ... collection may have stopped" beside <c>successful_runs_in_window</c>. The note now measures from the first run.
    /// </summary>
    [Fact]
    public async Task QueryStats_AsOfBeforeTheFirstStoredRow_MeasuresTheWindowFromTheFirstRun_NotFromNoCollection()
    {
        var asOf = RoundedUtcNow().AddHours(-2);
        var firstRun = asOf.AddMinutes(-45);
        await SeedRunAsync("query_stats", firstRun, "SUCCESS", 0);
        await SeedRunAsync("query_stats", asOf.AddMinutes(-25), "SUCCESS", 0);
        await SeedRunAsync("query_stats", asOf.AddMinutes(-5), "SUCCESS", 0);
        await SeedSnapshotAsync(asOf.AddHours(1), "0xLATER");

        var root = JsonDocument.Parse(await McpQueryTools.GetTopQueriesByCpu(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 3, as_of: asOf.ToString("o"))).RootElement;

        AssertWindowStartsAtFirstRun(root, firstRun);
        AssertNamesTheWindowsEnd(root, asOf);
    }

    /// <summary>#7442: the same as_of window on get_query_store_top, which reads the query_store collector's runs.</summary>
    [Fact]
    public async Task QueryStoreTop_AsOfBeforeTheFirstStoredRow_MeasuresTheWindowFromTheFirstRun_NotFromNoCollection()
    {
        var asOf = RoundedUtcNow().AddHours(-2);
        var firstRun = asOf.AddMinutes(-45);
        await SeedRunAsync("query_store", firstRun, "SUCCESS", 0);
        await SeedRunAsync("query_store", asOf.AddMinutes(-25), "SUCCESS", 0);
        await SeedRunAsync("query_store", asOf.AddMinutes(-5), "SUCCESS", 0);
        await SeedQueryStoreRowAsync(asOf.AddHours(1));

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryStoreTop(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 3, as_of: asOf.ToString("o"))).RootElement;

        AssertWindowStartsAtFirstRun(root, firstRun);
        AssertNamesTheWindowsEnd(root, asOf);
    }

    /// <summary>#12948: runs that stop partway through the window are named, and the answer drops its "not a collection gap" claim.</summary>
    [Fact]
    public async Task QueryStats_RunsThatStopPartway_SayWhichPartWasWatched()
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("wait_stats", now.AddMinutes(-1), "SUCCESS", 0);
        for (var minutes = 60; minutes >= 35; minutes -= 5)
        {
            await SeedRunAsync("query_stats", now.AddMinutes(-minutes), "SUCCESS", 0);
        }

        var root = await TopQueriesAsync(hoursBack: 1);

        Assert.Equal("empty", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains(" was watched, and nothing was found in it.", message, StringComparison.Ordinal);
        Assert.DoesNotContain("This is not a collection gap", message, StringComparison.Ordinal);
        var hints = root.GetProperty("hints");
        Assert.Equal("partly_watched", hints.GetProperty("window_state").GetString());
        Assert.NotNull(hints.GetProperty("effective_end").GetString());
    }

    /// <summary>#12948: the empty procedure page claims the whole range only when the runs reach its end. Darling's twin.</summary>
    [Theory]
    [InlineData("SUCCESS", 0, "all_clear")]
    [InlineData("SUCCESS", 35, "partly_watched")]
    [InlineData("ERROR", 0, "every_run_failed")]
    public async Task TopProcedures_EmptyPage_IsAnAllClearOnlyWhenWatchedToItsEnd(string status, int newestMinutesAgo, string state)
    {
        var now = DateTime.UtcNow;
        await SeedRunAsync("wait_stats", now.AddMinutes(-1), "SUCCESS", 0);
        await SeedRunAsync("procedure_stats", now.AddHours(-5), "SUCCESS", 0);
        await SeedRunAsync("procedure_stats", now.AddHours(-4), "SUCCESS", 0);
        for (var minutes = 55; minutes >= newestMinutesAgo; minutes -= 5)
        {
            await SeedRunAsync("procedure_stats", now.AddMinutes(-minutes), status, 0);
        }

        var root = JsonDocument.Parse(await McpQueryTools.GetTopProceduresByCpu(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: 1)).RootElement;

        Assert.Equal(state == "every_run_failed" ? "unavailable" : "empty", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Equal(state == "all_clear", message.EndsWith("in the window and recorded nothing for it.", StringComparison.Ordinal));
        Assert.Equal(state == "partly_watched", message.Contains(" was watched, and nothing was found in it.", StringComparison.Ordinal));
    }

    /// <summary>#12948: the trend's quiet-window sentence needs a range watched to its end.</summary>
    [Theory]
    [InlineData("SUCCESS", 0, "all_clear", "this window is genuinely quiet rather than broken")]
    [InlineData("SUCCESS", 35, "partly_watched", " was watched, and nothing was found in it.")]
    [InlineData("ERROR", 0, "every_run_failed", "no run succeeded")]
    public async Task QueryDurationTrend_EmptyWindow_IsQuietOnlyWhenWatchedToItsEnd(string status, int newestMinutesAgo, string state, string expected)
    {
        var now = DateTime.UtcNow;
        await SeedSnapshotAsync(now.AddHours(-10), "0xOLD");
        await SeedRunAsync("wait_stats", now.AddMinutes(-1), "SUCCESS", 0);
        for (var minutes = 60; minutes >= newestMinutesAgo; minutes -= 5)
        {
            await SeedRunAsync("query_stats", now.AddMinutes(-minutes), status, 0);
        }

        var root = JsonDocument.Parse(await McpQueryTools.GetQueryDurationTrend(
            new LocalDataService(_duckDb), _serverManager, "TestServer", 1)).RootElement;

        Assert.Equal(state is "all_clear" or "partly_watched" ? "empty" : "unavailable", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        Assert.Contains(expected, message, StringComparison.Ordinal);
        Assert.Equal(state == "all_clear", message.Contains("genuinely quiet", StringComparison.Ordinal));
        Assert.Equal(state, root.GetProperty("window_state").GetString());
    }

    /// <summary>#12963: the sentence names the past window it is about.</summary>
    private static void AssertNamesTheWindowsEnd(JsonElement root, DateTime asOf) =>
        Assert.Contains(asOf.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture), root.GetProperty("message").GetString(), StringComparison.Ordinal);

    private static DateTime RoundedUtcNow()
    {
        var now = DateTime.UtcNow;
        return new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerSecond, DateTimeKind.Utc);
    }

    private static void AssertWindowStartsAtFirstRun(JsonElement root, DateTime firstRun)
    {
        Assert.Equal("empty", root.GetProperty("status").GetString());
        var hints = root.GetProperty("hints");
        Assert.Equal(3, hints.GetProperty("successful_runs_in_window").GetInt64());
        Assert.True(hints.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(firstRun, DateTimeOffset.Parse(hints.GetProperty("effective_start").GetString()!, System.Globalization.CultureInfo.InvariantCulture).UtcDateTime);
        Assert.DoesNotContain("holds no collection", hints.GetProperty("truncation_note").GetString(), StringComparison.Ordinal);
    }

    private async Task SeedQueryStoreRowAsync(DateTime collectedUtc)
    {
        var collected = DateTime.SpecifyKind(collectedUtc, DateTimeKind.Unspecified);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestServer" });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestDb" });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<JsonElement> TopQueriesAsync(int hoursBack, string? database = null) =>
        JsonDocument.Parse(await McpQueryTools.GetTopQueriesByCpu(
            new LocalDataService(_duckDb), _serverManager, "TestServer", hours_back: hoursBack, database_name: database)).RootElement;

    private async Task SeedRunAsync(string collector, DateTime atUtc, string status, long rows)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, $6, $7)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestServer" });
        cmd.Parameters.Add(new DuckDBParameter { Value = collector });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(atUtc, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = status });
        cmd.Parameters.Add(new DuckDBParameter { Value = rows });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedSnapshotAsync(DateTime collectedUtc, string queryHash)
    {
        var collected = DateTime.SpecifyKind(collectedUtc, DateTimeKind.Unspecified);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_hash, sql_handle, last_execution_time, delta_execution_count,
     delta_worker_time, delta_elapsed_time, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0, 0, 0, $9)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestServer" });
        cmd.Parameters.Add(new DuckDBParameter { Value = "TestDb" });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = "0xH" + queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = collected });
        cmd.Parameters.Add(new DuckDBParameter { Value = "SELECT 1" });
        await cmd.ExecuteNonQueryAsync();
    }
}
