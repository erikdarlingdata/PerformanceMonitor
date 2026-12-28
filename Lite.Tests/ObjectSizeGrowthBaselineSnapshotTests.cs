/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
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
/// Lite's get_table_index_sizes names the snapshot each nominal-window baseline was read from in its history block
/// (<c>baseline_7d_snapshot</c>, <c>baseline_30d_snapshot</c>), null when the store holds no snapshot that old. With a
/// snapshot every day the two stamps are a week and a month before the latest snapshot, so two figures that agree are
/// visibly two measurements; a store with a gap names the one snapshot both cutoffs resolved to; a store younger than
/// the windows carries both keys as null. Darling's twin is pinned by its live test.
/// </summary>
public sealed class ObjectSizeGrowthBaselineSnapshotTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "GrowthBaselineSnapshotSrv";
    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public ObjectSizeGrowthBaselineSnapshotTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-growth-baseline-snapshot-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(),
            ServerName = ServerName,
            IsEnabled = true,
        };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task DailySnapshots_NameTwoDifferentBaselineSnapshots_AWeekAndAMonthBeforeTheLatest()
    {
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        foreach (var age in Enumerable.Range(0, 35))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age), 100m + 3m * (34 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.True(history.GetProperty("covers_7d").GetBoolean());
        Assert.True(history.GetProperty("covers_30d").GetBoolean());
        Assert.Equal(Utc(latest.AddDays(-7)), BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-30)), BaselineSnapshot(history, "baseline_30d_snapshot"));

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(21, a.GetProperty("growth_7d_mb").GetDecimal());
        Assert.Equal(90, a.GetProperty("growth_30d_mb").GetDecimal());
    }

    /// <summary>#13890: the marks count back from the newest snapshot, so a server that stopped 60 hours ago keeps its 7-day and 30-day growth.</summary>
    [Fact]
    public async Task AServerThatStopped60HoursAgo_KeepsItsGrowthOverExactly7And30Days()
    {
        var latest = Truncate(DateTime.UtcNow.AddHours(-60));
        foreach (var age in Enumerable.Range(0, 41))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age), 220m - 3m * age);

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.Equal(Utc(latest.AddDays(-7)), BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-30)), BaselineSnapshot(history, "baseline_30d_snapshot"));
        Assert.Equal(JsonValueKind.Null, history.GetProperty("note").ValueKind);

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(21, a.GetProperty("growth_7d_mb").GetDecimal());
        Assert.Equal(90, a.GetProperty("growth_30d_mb").GetDecimal());
        Assert.Equal(3, a.GetProperty("daily_growth_rate_mb").GetDecimal());
        Assert.Equal(JsonValueKind.Null, a.GetProperty("growth_note").ValueKind);
    }

    [Fact]
    public async Task AGapBetweenTheRecentSnapshotsAndTheRest_LeavesThe7DayBaselineNull_AndNamesThe30DayOne()
    {
        /* The last five days and from 30 days back; nothing between. No snapshot lies within a day of the 7-day cutoff, so that
           baseline is null rather than the 30-day-old snapshot under another name; the snapshot 30 days before
           the latest is the 30-day baseline. */
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        foreach (var age in Enumerable.Range(0, 35).Where(age => age < 5 || age >= 30))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age), 100m + 3m * (34 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.False(history.GetProperty("covers_7d").GetBoolean());
        Assert.True(history.GetProperty("covers_30d").GetBoolean());
        Assert.Null(BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-30)), BaselineSnapshot(history, "baseline_30d_snapshot"));
        Assert.Contains("no snapshot lies within a day of 7 days before the newest", history.GetProperty("note").GetString(), StringComparison.Ordinal);

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(JsonValueKind.Null, a.GetProperty("growth_7d_mb").ValueKind);
        Assert.Equal(90, a.GetProperty("growth_30d_mb").GetDecimal());
    }

    [Fact]
    public async Task AMissedRunAtEachMark_TakesTheSnapshotADayInsideIt_AndTheFigureStands()
    {
        /* Daily snapshots that drift by 5 s, none 7 or 30 days before the latest: those six and eight days before it are each 5 s more than a day
           from the 7-day mark, and the later one is the baseline; the same at 30. */
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        foreach (var age in Enumerable.Range(0, 41).Where(age => age != 7 && age != 30))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age).AddSeconds(age is 6 or 29 ? 5 : age is 8 or 31 ? -5 : 0), 100m + 3m * (40 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.True(history.GetProperty("covers_7d").GetBoolean());
        Assert.True(history.GetProperty("covers_30d").GetBoolean());
        Assert.Equal(Utc(latest.AddDays(-6).AddSeconds(5)), BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-29).AddSeconds(5)), BaselineSnapshot(history, "baseline_30d_snapshot"));
        Assert.Equal(JsonValueKind.Null, history.GetProperty("note").ValueKind);

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(18, a.GetProperty("growth_7d_mb").GetDecimal());
        Assert.Equal(87, a.GetProperty("growth_30d_mb").GetDecimal());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(-1)]
    public async Task ARunAMinuteEitherSideOfTheCutoff_IsTheBaselineEitherWay(int jitterMinutes)
    {
        /* The 7-day run's stamp lands a minute after or a minute before the mark (seven days before the latest snapshot): the
           figure is the same 21 MB either way, never the eight-day figure because the stamp fell on the far side. */
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        var atTheMark = latest.AddDays(-7).AddMinutes(jitterMinutes);
        foreach (var age in Enumerable.Range(0, 41))
            await SeedTableAsync("Hist", "TableA", age == 7 ? atTheMark : latest.AddDays(-age), 100m + 3m * (40 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.True(history.GetProperty("covers_7d").GetBoolean());
        Assert.Equal(Utc(atTheMark), BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-30)), BaselineSnapshot(history, "baseline_30d_snapshot"));

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(21, a.GetProperty("growth_7d_mb").GetDecimal());
        Assert.Equal(90, a.GetProperty("growth_30d_mb").GetDecimal());
    }

    [Fact]
    public async Task AGapWiderThanADayOnBothSidesOfTheCutoff_RefusesTheFigure_AndSaysNoSnapshotLiesWithinADay()
    {
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        foreach (var age in Enumerable.Range(0, 41).Where(age => age <= 4 || age >= 10))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age), 100m + 3m * (40 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.False(history.GetProperty("covers_7d").GetBoolean());
        Assert.True(history.GetProperty("covers_30d").GetBoolean());
        Assert.Null(BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Equal(Utc(latest.AddDays(-30)), BaselineSnapshot(history, "baseline_30d_snapshot"));
        var note = history.GetProperty("note").GetString()!;
        Assert.Contains("40 days of index snapshots", note, StringComparison.Ordinal);
        Assert.Contains("no snapshot lies within a day of 7 days before the newest", note, StringComparison.Ordinal);

        var a = Assert.Single(doc.RootElement.GetProperty("tables").EnumerateArray());
        Assert.Equal(JsonValueKind.Null, a.GetProperty("growth_7d_mb").ValueKind);
        Assert.Equal(90, a.GetProperty("growth_30d_mb").GetDecimal());
        Assert.Contains("no snapshot lies within a day of 7 days before the newest", a.GetProperty("growth_note").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task AStoreYoungerThanTheWindows_CarriesBothBaselineSnapshotsAsNull()
    {
        var latest = Truncate(DateTime.UtcNow.AddHours(-2));
        foreach (var age in Enumerable.Range(0, 3))
            await SeedTableAsync("Hist", "TableA", latest.AddDays(-age), 100m + 3m * (2 - age));

        using var doc = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        var history = doc.RootElement.GetProperty("history");
        Assert.False(history.GetProperty("covers_7d").GetBoolean());
        Assert.False(history.GetProperty("covers_30d").GetBoolean());
        Assert.Null(BaselineSnapshot(history, "baseline_7d_snapshot"));
        Assert.Null(BaselineSnapshot(history, "baseline_30d_snapshot"));
    }

    /// <summary>#11216: a stored snapshot time is written as a UTC instant ending in Z.</summary>
    private static string Utc(DateTime stored) =>
        DateTime.SpecifyKind(stored, DateTimeKind.Utc).ToString("o", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>The named baseline snapshot stamp from the history block, which must carry the key even when its value is null.</summary>
    private static string? BaselineSnapshot(JsonElement history, string key)
    {
        Assert.True(history.TryGetProperty(key, out var value), $"history has no {key}");
        return value.ValueKind == JsonValueKind.Null ? null : value.GetString();
    }

    private static DateTime Truncate(DateTime t) =>
        new(t.Year, t.Month, t.Day, t.Hour, t.Minute, t.Second, DateTimeKind.Unspecified);

    private async Task ExecAsync(string sql, params object[] args)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var a in args)
            cmd.Parameters.Add(new DuckDBParameter { Value = a });
        await cmd.ExecuteNonQueryAsync();
    }

    private Task SeedTableAsync(string databaseName, string tableName, DateTime collectionTime, decimal reservedMb) =>
        ExecAsync(@"
INSERT INTO index_object_stats
    (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id,
     schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows,
     user_seeks, user_scans, user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
VALUES ($1, $2, $3, $4, $5, $6, 7, 'dbo', 100, $7, 1, 'IX', 'NONCLUSTERED', $8, $8, 10, 0, 0, 0, 0, 0, 0)",
            _nextId++, collectionTime, _serverId, ServerName, Truncate(DateTime.UtcNow.AddDays(-60)), databaseName, tableName, reservedMb);
}
