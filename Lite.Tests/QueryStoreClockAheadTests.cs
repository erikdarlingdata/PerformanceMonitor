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
using PerformanceMonitorLite.Tests;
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
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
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
    private async Task SeedAsync(string server, long queryId, DateTime collected, TimeSpan startsAfterCollection, TimeSpan? ranAfterCollection = null)
    {
        var intervalStart = collected + startsAfterCollection;
        var lastRan = collected + (ranAfterCollection ?? startsAfterCollection);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText =
            "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, "
            + "first_execution_time, last_execution_time, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, is_forced_plan, "
            + "force_failure_count, runtime_stats_interval_id, interval_start_time_utc) VALUES "
            + string.Create(CultureInfo.InvariantCulture,
                $"({_nextId++}, $1, {_ids[server]}, 'srv', 'db0', {queryId}, {queryId}, 'Regular', $2, $3, '0xQH{queryId}', 5, 100, 100, '0xPH{queryId}', false, 0, {queryId}, $2)");
        command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = collected });
        command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = intervalStart });
        command.Parameters.Add(new DuckDB.NET.Data.DuckDBParameter { Value = lastRan });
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
    public async Task AClockJustOverADayAhead_ProbedLateInAnInterval_KeepsTheWindowsFirstRows()
    {
        /* #12690: 24.5 hours ahead with 60 minute intervals. Row 777 was collected 5 minutes into the window's first interval. Row 778 was
           collected 50 minutes into a later one, so its interval starts only 23 hours 40 minutes after its collection, under the day of slack,
           though it last ran 24 hours 29 minutes after it. */
        var skew = TimeSpan.FromHours(24.5);
        var first = _now.AddHours(-100);
        await SeedAsync(Skewed, 777, first, skew - TimeSpan.FromMinutes(5), skew - TimeSpan.FromMinutes(1));
        await SeedAsync(Skewed, 778, first.AddMinutes(165), skew - TimeSpan.FromMinutes(50), skew - TimeSpan.FromMinutes(1));
        var firstIntervalStart = first + skew - TimeSpan.FromMinutes(5);

        var root = await TopAsync(Skewed, firstIntervalStart.AddHours(24).AddMinutes(-1));

        Assert.Contains(777L, QueryIds(root));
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

    [Fact]
    public async Task ASkewedServer_WithNothingInTheWindow_StillCarriesTheNoteOnItsEmptyAnswer()
    {
        /* The interval sits 52 hours ago; the window [124 h, 100 h) ago holds none of it. The answer is empty and still names the skew (#10959). */
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));

        var root = await TopAsync(Skewed, _now.AddHours(-100));

        Assert.Empty(QueryIds(root));
        Assert.Contains(Skewed, root.GetProperty("clock_ahead_note").GetString());
    }

    [Fact]
    public async Task ASkewedServersStrip_KeepsItsBars_AndAServerWithNoSkewLosesNoneOfItsOwn()
    {
        /* The strip places a bar by the interval's start and bounded the read with the same one-day collection floor (#10959). Collected 100 hours
           ago and starting two days later, the interval sits 52 hours ago, inside the window [72 h, 48 h) ago and below that window's floor, 96 hours ago. */
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));
        await SeedAsync(Straight, 801, _now.AddHours(-60), TimeSpan.FromMinutes(-20));

        var skewed = await _service.GetQueryStoreSlicerDataAsync(_ids[Skewed], 24, _now.AddHours(-72), _now.AddHours(-48));
        var straight = await _service.GetQueryStoreSlicerDataAsync(_ids[Straight], 24, _now.AddHours(-72), _now.AddHours(-48));

        Assert.Equal(1, skewed.Sum(b => b.SessionCount));
        Assert.Equal(1, straight.Sum(b => b.SessionCount));
    }

    [Fact]
    public async Task ASkewedServerWhoseRowsAreAllArchived_IsProbedByItsOwnNewestArchivedRow_NotAnotherServers()
    {
        /* Both servers are archived and the hot table is empty. The archive's newest row, 3 hours ago, is the other server's, later than this
           server's last archived row, 100 hours ago. A probe bounded at the archive's newest time finds none of this server's rows, measures no
           skew, and the read drops the row below its one-day floor with no note (#10959). */
        await SeedAsync(Skewed, 777, _now.AddHours(-100), TimeSpan.FromDays(2));
        await SeedAsync(Straight, 801, _now.AddHours(-3), TimeSpan.FromMinutes(-20));
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            /* The file is named for the day of its newest row, as the archive writer names it: a read over the archive files keeps a file by that day (#11695). */
            var parquetPath = Path.Combine(_duckDb.ArchivePath, string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{_now.AddHours(-3):yyyyMMdd}_0000_query_store_stats.parquet")).Replace("\\", "/");
            foreach (var sql in new[] { $"COPY query_store_stats TO '{parquetPath}' (FORMAT PARQUET)", "DELETE FROM query_store_stats" })
            {
                using var command = connection.CreateCommand();
                command.CommandText = sql;
                await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            }
        }

        await _duckDb.CreateArchiveViewsAsync();

        var root = await TopAsync(Skewed, _now.AddHours(-48));

        Assert.Contains(777L, QueryIds(root));
        Assert.Contains(Skewed, root.GetProperty("clock_ahead_note").GetString());
    }
}
