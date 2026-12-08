/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #10959: <c>get_query_store_top</c> places a row by its interval start and bounded the read with <c>collection_time &gt;= start - 1 day</c>. A
/// monitored server whose clock runs more than a day ahead of the store's writes intervals that start more than a day after they were collected,
/// so the bound dropped its newest rows without a word. The read probes the server's newest rows and, for such a server, moves the bound down by
/// the measured skew and says so in <c>clock_ahead_note</c>. Every assertion goes through the tool's JSON.
/// </summary>
public sealed class QueryStoreClockAheadTests : IDisposable
{
    private const string Skewed = "ClockAheadServer";
    private const string Straight = "ClockOnTimeServer";

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QueryStoreClockAhead_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly Dictionary<string, int> _ids = new();
    private readonly DateTime _now = DateTime.SpecifyKind(DateTime.UtcNow.AddTicks(-(DateTime.UtcNow.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
    private long _nextId = 1;

    public QueryStoreClockAheadTests()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "clock.duckdb"));
        _duckDb.InitializeAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_tempDir);
        foreach (var name in new[] { Skewed, Straight })
        {
            var connection = new ServerConnection { ServerName = name, DisplayName = name };
            _serverManager.AddServer(connection);
            _ids[name] = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(connection));
        }
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    /// <summary>One Query Store interval, collected at <paramref name="collected"/> and starting <paramref name="startsAfterCollection"/> after it
    /// (negative for the usual interval that started before the collector read it).</summary>
    private async Task SeedAsync(string server, long queryId, DateTime collected, TimeSpan startsAfterCollection)
    {
        var intervalStart = collected + startsAfterCollection;
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText =
            "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, "
            + "first_execution_time, last_execution_time, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, is_forced_plan, "
            + "force_failure_count, runtime_stats_interval_id, interval_start_time_utc) VALUES "
            + string.Create(CultureInfo.InvariantCulture,
                $"({_nextId++}, $1, {_ids[server]}, 'srv', 'db0', {queryId}, {queryId}, 'Regular', $2, $2, '0xQH{queryId}', 5, 100, 100, '0xPH{queryId}', false, 0, {queryId}, $2)");
        command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collected });
        command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = intervalStart });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<JsonElement> TopAsync(string server, DateTime windowEnd)
    {
        var asOf = windowEnd.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
        return JsonDocument.Parse(await McpQueryTools.GetQueryStoreTop(_service, _serverManager, server, 24, 10, as_of: asOf)).RootElement;
    }

    private static List<long> QueryIds(JsonElement root) =>
        root.TryGetProperty("queries", out var queries) ? queries.EnumerateArray().Select(q => q.GetProperty("query_id").GetInt64()).ToList() : [];

    [Fact]
    public async Task AServerWhoseClockRunsTwoDaysAhead_KeepsItsRows_AndTheAnswerNamesTheServer()
    {
        /* Collected 100 and 99 hours ago, starting two days after they were collected: 52 and 51 hours ago. The window [72 h, 48 h) ago holds both
           intervals, and its collection floor, 96 hours ago, is after both collection times. */
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));
        await SeedAsync(Skewed, 778, _now.AddHours(-99), TimeSpan.FromDays(2));

        var root = await TopAsync(Skewed, _now.AddHours(-48));

        var ids = QueryIds(root);
        Assert.Contains(777L, ids);
        Assert.Contains(778L, ids);
        Assert.Contains(Skewed, root.GetProperty("clock_ahead_note").GetString());
    }

    [Fact]
    public async Task ASkewedServer_ReadKeepsALowerBound_MovedDownBySkew()
    {
        /* The newest row is two days ahead, so the floor is the window's start less a day and less those two days: 144 hours ago. The old row was
           collected 200 hours ago, before the floor, and starts six days after that, 56 hours ago, inside the window [72 h, 48 h) ago only because
           its skew is far larger than the probe measured. A floor moved down by the measured skew excludes it, which keeps the read off every
           archive file collected before the floor (#10959). The row inside the floor is still served. */
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));
        await SeedAsync(Skewed, 779, _now.AddHours(-200), TimeSpan.FromDays(6));

        var root = await TopAsync(Skewed, _now.AddHours(-48));

        var ids = QueryIds(root);
        Assert.Contains(777L, ids);
        Assert.DoesNotContain(779L, ids);
    }

    [Fact]
    public async Task AServerWithNoSkew_CarriesNoClockNote()
    {
        await SeedAsync(Straight, 801, _now.AddHours(-3), TimeSpan.FromMinutes(-20));
        await SeedAsync(Straight, 802, _now.AddHours(-2), TimeSpan.FromMinutes(-20));

        var root = await TopAsync(Straight, _now);

        Assert.Equal([801L, 802L], QueryIds(root).Order().ToList());
        Assert.False(root.TryGetProperty("clock_ahead_note", out _));
    }

    [Fact]
    public async Task AServerWhoseClockRunsHoursAheadButUnderADay_KeepsItsRows_WithNoNote()
    {
        /* Twenty hours ahead: the collection floor (a day below the window's start) still holds the rows, so the bounded read serves them. */
        await SeedAsync(Straight, 811, _now.AddHours(-100), TimeSpan.FromHours(20));

        var root = await TopAsync(Straight, _now.AddHours(-70));

        Assert.Equal([811L], QueryIds(root));
        Assert.False(root.TryGetProperty("clock_ahead_note", out _));
    }

    [Fact]
    public async Task ASkewedServer_DoesNotLeakItsNote_ToAnotherServer()
    {
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));
        await SeedAsync(Straight, 801, _now.AddHours(-3), TimeSpan.FromMinutes(-20));

        var root = await TopAsync(Straight, _now);

        Assert.Equal([801L], QueryIds(root));
        Assert.False(root.TryGetProperty("clock_ahead_note", out _));
    }
}
