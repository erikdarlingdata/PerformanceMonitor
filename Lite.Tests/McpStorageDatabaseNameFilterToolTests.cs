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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #5244 (PR5, Lite twins): <c>database_name</c>, appended LAST, on <c>get_database_sizes</c>, <c>get_table_index_sizes</c>,
/// <c>get_pvs_stats</c> and <c>get_file_io_stats</c>. Each tool is read through a real DuckDB store holding three databases (A, B, C):
/// the chosen name returns only that database's rows, an omitted, empty or whitespace name returns every database (a blank is "no
/// filter", never an error), the newest snapshot never moves with the filter, the cap follows the filter, and a name nothing was
/// recorded for is an <c>empty</c> status that names the database (Darling's words) while a server with no data at all keeps its
/// <c>unavailable</c> answer.
/// </summary>
public sealed class McpStorageDatabaseNameFilterToolTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "StorageNameFilterSrv";

    private static readonly string?[] BlankNames = [null, "", "   "];

    private readonly int _serverId;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public McpStorageDatabaseNameFilterToolTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-storage-name-filter-" + Guid.NewGuid().ToString("N"));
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

    // ── get_database_sizes ──

    [Fact]
    public async Task DatabaseSizes_DatabaseName_LimitsTheFilesToThatDatabaseAtTheSameSnapshot()
    {
        var older = Truncate(DateTime.UtcNow.AddHours(-3));
        var newest = Truncate(DateTime.UtcNow.AddHours(-1));
        await SeedDatabaseSizeAsync("DbC", older);
        foreach (var db in new[] { "DbA", "DbB", "DbC" })
            await SeedDatabaseSizeAsync(db, newest);

        var all = await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName);
        var one = await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "DbA");
        using var allDoc = JsonDocument.Parse(all);
        using var oneDoc = JsonDocument.Parse(one);
        Assert.Equal(3, allDoc.RootElement.GetProperty("databases").GetArrayLength());
        Assert.Equal("DbA", Assert.Single(oneDoc.RootElement.GetProperty("databases").EnumerateArray()).GetProperty("database_name").GetString());
        Assert.Equal(1, oneDoc.RootElement.GetProperty("file_count").GetInt32());
        Assert.Equal(allDoc.RootElement.GetProperty("captured_at").GetString(), oneDoc.RootElement.GetProperty("captured_at").GetString());

        foreach (var blank in BlankNames)
            Assert.Equal(all, await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: blank));
    }

    [Fact]
    public async Task DatabaseSizes_DatabaseName_NoRowsInTheNewestSnapshotIsEmptyAndNamesTheDatabase()
    {
        /* DbC is only in an OLDER snapshot: the snapshot never moves with the filter, so it is not found. */
        await SeedDatabaseSizeAsync("DbC", Truncate(DateTime.UtcNow.AddHours(-3)));
        await SeedDatabaseSizeAsync("DbA", Truncate(DateTime.UtcNow.AddHours(-1)));

        var none = await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "DbC");
        Assert.False(McpHelpers.IsErrorEnvelope(none), $"tool returned an error: {none}");
        using var doc = JsonDocument.Parse(none);
        Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
        Assert.Contains("for database 'DbC'", doc.RootElement.GetProperty("message").GetString());
    }

    [Fact]
    public async Task DatabaseSizes_DatabaseName_ServerWithNoSnapshotStaysUnavailable()
    {
        var none = await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "DbA");
        using var doc = JsonDocument.Parse(none);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
    }

    // ── get_table_index_sizes ──

    [Fact]
    public async Task TableIndexSizes_DatabaseName_LimitsTheTablesAndKeepsTheServersHistory()
    {
        /* The oldest snapshot holds only DbC, so the history block proves the span is not narrowed by the filter. */
        var oldest = Truncate(DateTime.UtcNow.AddDays(-9));
        var newest = Truncate(DateTime.UtcNow.AddHours(-1));
        await SeedTableAsync("DbC", "tc", oldest, 5m);
        foreach (var db in new[] { "DbA", "DbB", "DbC" })
            await SeedTableAsync(db, "t" + db[^1], newest, 10m + (db[^1] - 'A'));

        var all = await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName);
        var one = await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA");
        using var allDoc = JsonDocument.Parse(all);
        using var oneDoc = JsonDocument.Parse(one);
        Assert.Equal(3, allDoc.RootElement.GetProperty("tables_returned").GetInt32());
        Assert.Equal("DbA", Assert.Single(oneDoc.RootElement.GetProperty("tables").EnumerateArray()).GetProperty("database_name").GetString());
        Assert.Equal(allDoc.RootElement.GetProperty("history").GetProperty("earliest_snapshot").GetString(),
            oneDoc.RootElement.GetProperty("history").GetProperty("earliest_snapshot").GetString());
        Assert.Equal(allDoc.RootElement.GetProperty("history").GetProperty("latest_snapshot").GetString(),
            oneDoc.RootElement.GetProperty("history").GetProperty("latest_snapshot").GetString());

        foreach (var blank in BlankNames)
            Assert.Equal(all, await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: blank));
    }

    [Fact]
    public async Task TableIndexSizes_DatabaseName_TheCapFollowsTheFilter()
    {
        var newest = Truncate(DateTime.UtcNow.AddHours(-1));
        for (var i = 0; i < 105; i++)
            await SeedTableAsync("DbC", $"big{i}", newest, 1000m + i);
        await SeedTableAsync("DbA", "small", newest, 1m);

        using var all = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName));
        Assert.True(all.RootElement.GetProperty("truncated").GetBoolean());
        Assert.DoesNotContain(all.RootElement.GetProperty("tables").EnumerateArray(), t => t.GetProperty("database_name").GetString() == "DbA");

        using var one = JsonDocument.Parse(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA"));
        Assert.False(one.RootElement.GetProperty("truncated").GetBoolean());
        Assert.Equal("small", Assert.Single(one.RootElement.GetProperty("tables").EnumerateArray()).GetProperty("table_name").GetString());
    }

    [Fact]
    public async Task TableIndexSizes_DatabaseName_NoMatchIsEmptyAndNoDataStaysUnavailable()
    {
        var unavailable = await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA");
        using (var doc = JsonDocument.Parse(unavailable))
            Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());

        await SeedTableAsync("DbB", "tb", Truncate(DateTime.UtcNow.AddHours(-1)), 10m);
        var none = await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA");
        Assert.False(McpHelpers.IsErrorEnvelope(none), $"tool returned an error: {none}");
        using var noneDoc = JsonDocument.Parse(none);
        Assert.Equal("empty", noneDoc.RootElement.GetProperty("status").GetString());
        Assert.Contains("for database 'DbA'", noneDoc.RootElement.GetProperty("message").GetString());
    }

    // ── get_pvs_stats ──

    [Fact]
    public async Task PvsStats_DatabaseName_LimitsTheRowsAndTheTrendToThatDatabase()
    {
        foreach (var minutes in new[] { 30, 5 })
            foreach (var db in new[] { "DbA", "DbB", "DbC" })
                await SeedPvsAsync(db, minutes, 10);

        var all = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: 1);
        var one = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: 1, database_name: "DbB");
        using var allDoc = JsonDocument.Parse(all);
        using var oneDoc = JsonDocument.Parse(one);
        Assert.Equal(3, allDoc.RootElement.GetProperty("databases").GetArrayLength());
        Assert.Equal("DbB", Assert.Single(oneDoc.RootElement.GetProperty("databases").EnumerateArray()).GetProperty("database_name").GetString());
        Assert.Equal("DbB", Assert.Single(oneDoc.RootElement.GetProperty("trend").EnumerateArray()).GetProperty("database_name").GetString());
        Assert.Equal(allDoc.RootElement.GetProperty("as_of").GetString(), oneDoc.RootElement.GetProperty("as_of").GetString());

        foreach (var blank in BlankNames)
            Assert.Equal(all, await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, trend_hours_back: 1, database_name: blank));
    }

    [Fact]
    public async Task PvsStats_DatabaseName_NoMatchIsEmptyForTheDatabaseAndNoDataKeepsTheServerSentence()
    {
        var noData = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbA");
        Assert.Contains("No PVS data collected for this server", noData);
        /* #10204: no run of the collector was ever logged, so the answer is unavailable, and it keeps the read's own sentence. */
        using (var noDataDoc = JsonDocument.Parse(noData))
            Assert.Equal("unavailable", noDataDoc.RootElement.GetProperty("status").GetString());

        await SeedPvsAsync("DbB", 5, 10);
        await SeedPvsAsync("DbC", 5, 10);
        var none = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbA");
        Assert.False(McpHelpers.IsErrorEnvelope(none), $"tool returned an error: {none}");
        using var doc = JsonDocument.Parse(none);
        Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
        var message = doc.RootElement.GetProperty("message").GetString();
        Assert.Contains("No PVS rows for database 'DbA'", message);
        Assert.Contains("2 other databases", message);
        Assert.DoesNotContain("No PVS data collected for this server", none);
    }

    // ── get_file_io_stats ──

    [Fact]
    public async Task FileIoStats_DatabaseName_LimitsTheFilesToThatDatabaseAtTheSameCapture()
    {
        await SeedFileIoAsync("DbC", "c.mdf", 30);
        foreach (var db in new[] { "DbA", "DbB", "DbC" })
            await SeedFileIoAsync(db, db + ".mdf", 5);

        var all = await McpIoTools.GetFileIoStats(_dataService, _serverManager, ServerName);
        var one = await McpIoTools.GetFileIoStats(_dataService, _serverManager, ServerName, database_name: "DbA");
        using var allDoc = JsonDocument.Parse(all);
        using var oneDoc = JsonDocument.Parse(one);
        Assert.Equal(3, allDoc.RootElement.GetProperty("files").GetArrayLength());
        var file = Assert.Single(oneDoc.RootElement.GetProperty("files").EnumerateArray());
        Assert.Equal("DbA", file.GetProperty("database_name").GetString());
        Assert.Equal("DbA", oneDoc.RootElement.GetProperty("database_name").GetString());
        Assert.Equal(allDoc.RootElement.GetProperty("captured_at").GetString(), oneDoc.RootElement.GetProperty("captured_at").GetString());

        foreach (var blank in BlankNames)
            Assert.Equal(all, await McpIoTools.GetFileIoStats(_dataService, _serverManager, ServerName, database_name: blank));
    }

    [Fact]
    public async Task FileIoStats_DatabaseName_NewestCaptureWithoutTheDatabaseIsEmptyNotUnavailable()
    {
        await SeedFileIoAsync("DbC", "c.mdf", 30);
        await SeedFileIoAsync("DbA", "a.mdf", 5);

        /* DbC was only in an older capture: the capture never moves with the filter. */
        var none = await McpIoTools.GetFileIoStats(_dataService, _serverManager, ServerName, database_name: "DbC");
        Assert.False(McpHelpers.IsErrorEnvelope(none), $"tool returned an error: {none}");
        using var doc = JsonDocument.Parse(none);
        Assert.Equal("empty", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("DbC", doc.RootElement.GetProperty("database_name").GetString());
        Assert.Contains("holds no files for the database DbC", none);
    }

    [Fact]
    public async Task FileIoStats_DatabaseName_NeverCollectedStaysUnavailableAndEchoesTheName()
    {
        var none = await McpIoTools.GetFileIoStats(_dataService, _serverManager, ServerName, database_name: "DbA");
        using var doc = JsonDocument.Parse(none);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("DbA", doc.RootElement.GetProperty("database_name").GetString());
    }

    [Fact]
    public async Task FileIoTrend_DatabaseName_IsNotTrimmed_AndABlankIsEveryDatabase()
    {
        foreach (var minutes in new[] { 90, 60, 30 })
            foreach (var db in new[] { "DbA", "DbB" })
                await SeedFileIoAsync(db, db + ".mdf", minutes);

        var all = await McpIoTools.GetFileIoTrend(_dataService, _serverManager, ServerName);
        foreach (var blank in BlankNames)
            Assert.Equal(all, await McpIoTools.GetFileIoTrend(_dataService, _serverManager, ServerName, database_name: blank));

        var exact = await McpIoTools.GetFileIoTrend(_dataService, _serverManager, ServerName, database_name: "DbA");
        Assert.DoesNotContain("\"status\"", exact);

        /* A padded name is a different name: it matches nothing and says so, as on Darling. */
        var padded = await McpIoTools.GetFileIoTrend(_dataService, _serverManager, ServerName, database_name: " DbA ");
        using var doc = JsonDocument.Parse(padded);
        Assert.Equal("unavailable", doc.RootElement.GetProperty("status").GetString());   /* no run is logged, so nothing was watched (#12948) */
    }

    /// <summary>#5244 PR5: every answer shape of the storage tools says which database it was limited to (null for every database).</summary>
    [Fact]
    public async Task TheStorageAnswers_EchoDatabaseName_OnTheDataTheEmptyAndTheNoDataShapes()
    {
        static string? Echo(string json) =>
            JsonDocument.Parse(json).RootElement.TryGetProperty("database_name", out var e) && e.ValueKind == JsonValueKind.String ? e.GetString() : "<absent>";
        static bool HasKey(string json) => JsonDocument.Parse(json).RootElement.TryGetProperty("database_name", out _);

        /* No data at all: the unavailable answers carry the key (null for every database, the name for one). */
        Assert.True(HasKey(await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName)));
        Assert.Equal("DbA", Echo(await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "DbA")));
        Assert.True(HasKey(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName)));
        Assert.Equal("DbA", Echo(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA")));
        Assert.True(HasKey(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));
        Assert.Equal("DbA", Echo(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbA")));

        /* Data: the answer carries the echo, and an empty filtered answer names the database. */
        await SeedDatabaseSizeAsync("DbA", Truncate(DateTime.UtcNow.AddHours(-1)));
        await SeedTableAsync("DbA", "ta", Truncate(DateTime.UtcNow.AddHours(-1)), 10m);
        await SeedPvsAsync("DbA", 5, 10);
        Assert.True(HasKey(await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName)));
        Assert.Equal("DbA", Echo(await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "DbA")));
        Assert.Equal("DbA", Echo(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "DbA")));
        Assert.Equal("DbA", Echo(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbA")));
        Assert.Equal("NoSuch", Echo(await McpServerInfoTools.GetDatabaseSizes(_dataService, _serverManager, ServerName, database_name: "NoSuch")));
        Assert.Equal("NoSuch", Echo(await McpObjectStatsTools.GetTableIndexSizes(_dataService, _serverManager, ServerName, database_name: "NoSuch")));
        Assert.Equal("NoSuch", Echo(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "NoSuch")));
    }

    [Fact]
    public void TheFourStorageTools_TakeDatabaseNameLast_WithTheSharedSentence()
    {
        const string Sentence = "Limit to one database. Omit for all databases.";
        foreach (var (type, method) in new[]
        {
            (typeof(McpServerInfoTools), nameof(McpServerInfoTools.GetDatabaseSizes)),
            (typeof(McpObjectStatsTools), nameof(McpObjectStatsTools.GetTableIndexSizes)),
            (typeof(McpPvsTools), nameof(McpPvsTools.GetPvsStats)),
            (typeof(McpIoTools), nameof(McpIoTools.GetFileIoStats)),
        })
        {
            var parameters = type.GetMethod(method)!.GetParameters();
            var last = parameters.Last(p => p.Name != "as_of");
            Assert.Equal("database_name", last.Name);
            Assert.Equal(Sentence, ((System.ComponentModel.DescriptionAttribute)last.GetCustomAttributes(typeof(System.ComponentModel.DescriptionAttribute), false).Single()).Description);
        }
    }

    // ── Seeding helpers (raw INSERT through one shared connection) ──

    private static DateTime Truncate(DateTime t) =>
        new(t.Year, t.Month, t.Day, t.Hour, t.Minute, t.Second, DateTimeKind.Unspecified);

    // One clock read per test instance (cut to the minute). Reading the clock on every call split rows
    // seeded together across two minutes whenever a minute boundary passed mid-seed.
    private readonly DateTime _minuteAnchor = MinuteOf(DateTime.UtcNow);

    private static DateTime MinuteOf(DateTime now) =>
        new(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified);

    private DateTime Minute(int minutesAgo) => _minuteAnchor.AddMinutes(-minutesAgo);

    private async Task ExecAsync(string sql, params object[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        await cmd.ExecuteNonQueryAsync();
    }

    private Task SeedDatabaseSizeAsync(string databaseName, DateTime collectionTime) =>
        ExecAsync(@"
INSERT INTO database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id,
     file_id, file_type_desc, file_name, physical_name, total_size_mb)
VALUES ($1, $2, $3, $4, $5, 5, 1, 'ROWS', 'data', 'D:\data\x.mdf', 1024.00)",
            _nextId++, collectionTime, _serverId, ServerName, databaseName);

    private Task SeedTableAsync(string databaseName, string tableName, DateTime collectionTime, decimal reservedMb) =>
        ExecAsync(@"
INSERT INTO index_object_stats
    (collection_id, collection_time, server_id, server_name, sqlserver_start_time, database_name, database_id,
     schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, used_mb, total_rows,
     user_seeks, user_scans, user_lookups, user_updates, row_lock_wait_in_ms, index_lock_promotion_count)
VALUES ($1, $2, $3, $4, $5, $6, 7, 'dbo', 100, $7, 1, 'IX', 'NONCLUSTERED', $8, $8, 10, 0, 0, 0, 0, 0, 0)",
            _nextId++, collectionTime, _serverId, ServerName, Minute(60 * 24 * 12), databaseName, tableName, reservedMb);

    private Task SeedPvsAsync(string databaseName, int minutesAgo, double pvsMb) =>
        ExecAsync(@"
INSERT INTO pvs_stats
    (collection_id, collection_time, server_id, server_name, database_name, database_id,
     is_accelerated_database_recovery_on, persistent_version_store_size_mb, database_data_size_mb)
VALUES ($1, $2, $3, $4, $5, 5, true, $6, 1000)",
            _nextId++, Minute(minutesAgo), _serverId, ServerName, databaseName, pvsMb);

    private Task SeedFileIoAsync(string databaseName, string fileName, int minutesAgo) =>
        ExecAsync(@"
INSERT INTO file_io_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
     delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms,
     sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, 'ROWS', '', 100, 10, 10, 81920, 81920, 20, 30, 60)",
            _nextId++, Minute(minutesAgo), _serverId, ServerName, databaseName, fileName);

    // ── get_pvs_stats: secondary_replica_note (#7706) ──

    /// <summary>The node is the local SECONDARY of AG1 for each named database, as of six minutes ago: before the PVS snapshot (five minutes ago) the note is judged at.</summary>
    private async Task SeedSecondaryAsync(params string[] databases)
    {
        const string Replica = "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG1',$5,$6,$7)";
        await ExecAsync(Replica, _nextId++, Minute(6), _serverId, ServerName, "NODE1", "SECONDARY", true);
        await ExecAsync(Replica, _nextId++, Minute(6), _serverId, ServerName, "NODE2", "PRIMARY", false);
        const string Db = "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG1',$5,'NODE1',true)";
        foreach (var database in databases)
            await ExecAsync(Db, _nextId++, Minute(6), _serverId, ServerName, database);
    }

    /// <summary>#10204: one logged run of the pvs_stats collector, so a miss reads as a collector that ran and found nothing.</summary>
    private Task LogPvsRunAsync() =>
        ExecAsync(@"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
            VALUES ($1, $2, $3, 'pvs_stats', $4, 'SUCCESS', 0)",
            _nextId++, _serverId, ServerName, Minute(2));

    private static string? SecondaryNoteOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.TryGetProperty("secondary_replica_note", out var note) && note.ValueKind == JsonValueKind.String ? note.GetString() : null;
    }

    [Fact]
    public async Task PvsStats_ASecondaryCopyWithNoPvsRow_CarriesTheNote_AndOnlyThen()
    {
        await SeedPvsAsync("DbA", 5, 10);
        await SeedPvsAsync("DbB", 5, 10);

        // No availability group snapshot: nothing is a secondary copy here, so there is no note.
        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        // A secondary copy that has no PVS row at the snapshot: the one shared sentence, on the rows reply.
        await SeedSecondaryAsync("DbSecondary");
        var expected = PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, new[] { "DbA", "DbB" });
        Assert.StartsWith("1 database has no row here:", expected, StringComparison.Ordinal);
        Assert.Equal(expected, SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        // A database filter that leaves the secondary copy out says nothing about it.
        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbA")));
    }

    [Fact]
    public async Task PvsStats_ASecondaryCopyThatHasItsOwnPvsRow_CarriesNoNote()
    {
        await SeedPvsAsync("DbA", 5, 10);
        await SeedPvsAsync("DbSecondary", 5, 10);
        await SeedSecondaryAsync("DbSecondary");

        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));
    }

    [Fact]
    public async Task PvsStatsLatestWithNote_TheDesktopGridStripIsFedTheSameSentence()
    {
        // The grid strip shows exactly the text this read returns (FinOpsTab.LoadPvsStatsAsync); the WPF control itself is not constructed here.
        await SeedPvsAsync("DbA", 5, 10);
        await SeedSecondaryAsync("DbSecondary");

        var (rows, note) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager);
        Assert.Equal("DbA", Assert.Single(rows).DatabaseName);
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, new[] { "DbA" }), note);

        var (_, filtered) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager, new[] { "DbA" });
        Assert.Null(filtered);
    }

    [Fact]
    public async Task PvsStats_AFilterThatPicksOnlyASecondaryCopy_GetsTheNoteOnTheEmptyReply()
    {
        await SeedPvsAsync("DbA", 5, 10);

        // No availability group snapshot: a filter that matches nothing is empty and carries no note.
        var plain = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbSecondary");
        Assert.Equal("empty", StatusOf(plain));
        Assert.Null(SecondaryNoteOf(plain));

        // The filter picked only the secondary copy, which has no PVS row: the empty reply carries the sentence.
        await SeedSecondaryAsync("DbSecondary");
        var empty = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbSecondary");
        Assert.Equal("empty", StatusOf(empty));
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, Array.Empty<string>(), new[] { "DbSecondary" }), SecondaryNoteOf(empty));

        // The desktop grid strip is fed the same sentence for the empty row set.
        var (rows, note) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager, new[] { "DbSecondary" });
        Assert.Empty(rows);
        Assert.Equal(SecondaryNoteOf(empty), note);
    }

    [Fact]
    public async Task PvsStats_TheReplicaRolesAreJudgedAtTheSnapshotsOwnTime_NotTodays()
    {
        // The newest PVS snapshot is five hours old. DbSecondary was a secondary copy then; the node has since become its primary.
        await SeedPvsAsync("DbA", 5 * 60, 10);
        const string Replica = "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG1','NODE1',$5,true)";
        const string Db = "INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG1','DbSecondary','NODE1',true)";
        foreach (var (role, minutesAgo) in new[] { ("SECONDARY", 5 * 60 + 1), ("PRIMARY", 1) })
        {
            await ExecAsync(Replica, _nextId++, Minute(minutesAgo), _serverId, ServerName, role);
            await ExecAsync(Db, _nextId++, Minute(minutesAgo), _serverId, ServerName);
        }

        var expected = PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, new[] { "DbA" });
        Assert.Equal(expected, SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        var empty = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbSecondary");
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, Array.Empty<string>(), new[] { "DbSecondary" }), SecondaryNoteOf(empty));
    }

    private void SetServerMajorVersion(int major) =>
        _serverManager.GetConnectionStatus(_serverManager.GetEnabledServers()[0].Id).SqlMajorVersion = major;

    [Fact]
    public async Task PvsStats_ASql2017Secondary_SaysTheVersionHasNoPvs_AndNeverTellsYouToCheckThePrimary()
    {
        // SQL Server 2017 has no persistent version store, so no database has a row and the primary has none either (#7822).
        SetServerMajorVersion(14);
        await SeedSecondaryAsync("DbSecondary");

        foreach (var database in new string?[] { null, "DbSecondary" })
        {
            var reply = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: database);
            Assert.Equal("not_collected", StatusOf(reply));
            using var doc = JsonDocument.Parse(reply);
            var message = doc.RootElement.GetProperty("message").GetString();
            Assert.Contains("SQL Server 2017", message, StringComparison.Ordinal);
            Assert.Contains("SQL Server 2019 or later", message, StringComparison.Ordinal);
            Assert.DoesNotContain("primary", message, StringComparison.OrdinalIgnoreCase);
            Assert.Null(SecondaryNoteOf(reply));
        }
    }

    [Fact]
    public async Task PvsStats_ASql2019SecondaryWithNoRowForADatabase_StillGetsTheNote()
    {
        SetServerMajorVersion(15);
        await SeedPvsAsync("DbA", 5, 10);
        await SeedSecondaryAsync("DbSecondary");

        var expected = PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, new[] { "DbA" });
        Assert.NotNull(expected);
        Assert.Equal(expected, SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        var filtered = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "DbSecondary");
        Assert.Equal("empty", StatusOf(filtered));
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, Array.Empty<string>(), new[] { "DbSecondary" }), SecondaryNoteOf(filtered));
    }

    [Fact]
    public async Task PvsStats_ASql2019SecondaryWithNoPvsRowsAtAll_KeepsTheNoteOnTheNoRowsReply()
    {
        SetServerMajorVersion(15);
        await SeedSecondaryAsync("DbSecondary");
        /* #10204: the collector ran on the secondary and had no row to write, so the store holds a run of it. */
        await LogPvsRunAsync();

        var reply = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName);
        Assert.Equal("empty", StatusOf(reply));
        Assert.Equal(PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, Array.Empty<string>()), SecondaryNoteOf(reply));
    }

    [Fact]
    public async Task PvsStatsLatestWithNote_TheDesktopGridOnASql2017Secondary_HasNoNote()
    {
        // #7822: SQL Server 2017 has no persistent version store, so the primary has none either and "check the primary" is wrong. The grid
        // strip is fed by this read, so the gate has to be here and not only in the MCP tool.
        SetServerMajorVersion(14);
        await SeedSecondaryAsync("DbSecondary");

        var (rows, note) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager);
        Assert.Empty(rows);
        Assert.Null(note);

        var (_, filtered) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager, new[] { "DbSecondary" });
        Assert.Null(filtered);
    }

    [Fact]
    public async Task PvsStatsLatestWithNote_TheDesktopGridOnASql2019Secondary_KeepsTheNote()
    {
        SetServerMajorVersion(15);
        await SeedSecondaryAsync("DbSecondary");

        var (rows, note) = await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager);
        Assert.Empty(rows);
        var expected = PvsSecondaryNote.WithoutRow(new[] { "DbSecondary" }, Array.Empty<string>());
        Assert.NotNull(expected);
        Assert.Equal(expected, note);
    }

    private static string StatusOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.TryGetProperty("status", out var status) ? status.GetString() ?? "" : "rows";
    }

    // ── get_pvs_stats: a distributed group's forwarder and a name on the newest list of databases (#13738) ──

    private static string MessageOf(string json)
    {
        using var doc = JsonDocument.Parse(json);
        return doc.RootElement.GetProperty("message").GetString() ?? "";
    }

    [Fact]
    public async Task PvsStats_ADistributedGroupsForwarder_CarriesTheNote_UntilItIsTheGlobalPrimary()
    {
        await SeedPvsAsync("master", 5, 10);
        await ExecAsync("INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG1','NODE1','PRIMARY',true)",
            _nextId++, Minute(8), _serverId, ServerName);
        await ExecAsync("INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG1','AgDb','NODE1',true)",
            _nextId++, Minute(8), _serverId, ServerName);
        const string Link = "INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'DAG1','AG1',$5,true)";

        // A group's own primary with no distributed group holds no secondary copy.
        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        await ExecAsync(Link, _nextId++, Minute(8), _serverId, ServerName, "SECONDARY");
        var note = SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName));
        Assert.StartsWith("1 database", note, StringComparison.Ordinal);
        Assert.Equal(note, (await _dataService.GetPvsStatsLatestWithNoteAsync(_serverId, _serverManager)).SecondaryNote);

        var empty = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "AgDb");
        Assert.Equal("empty", StatusOf(empty));
        Assert.Equal(note, SecondaryNoteOf(empty));
        Assert.DoesNotContain("Check the database", MessageOf(empty), StringComparison.Ordinal);

        // After a failover of the distributed group the newest snapshot decides.
        await ExecAsync(Link, _nextId++, Minute(6), _serverId, ServerName, "PRIMARY");
        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        // A forwarder that is also a plain secondary of a second group: each copy's sentence names its own server.
        await ExecAsync(Link, _nextId++, Minute(5), _serverId, ServerName, "SECONDARY");
        await ExecAsync("INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG2','NODE1','SECONDARY',true)",
            _nextId++, Minute(8), _serverId, ServerName);
        await ExecAsync("INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG2','PlainDb','NODE1',true)",
            _nextId++, Minute(8), _serverId, ServerName);
        var plain = SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "PlainDb"));
        Assert.Contains("primary replica", plain, StringComparison.Ordinal);
        Assert.DoesNotContain("global primary", plain, StringComparison.Ordinal);
        Assert.Contains("global primary", note, StringComparison.Ordinal);
        Assert.DoesNotContain("primary replica", note, StringComparison.Ordinal);
        Assert.Equal(plain + " " + note, SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));
    }

    /// <summary>#13879: the first empty link run after the newest link row ends the note. A failed run and a run that wrote rows do not.</summary>
    [Fact]
    public async Task PvsStats_ARemovedDistributedGroup_LosesTheNote_WithTheNextEmptyLinkRun()
    {
        await SeedPvsAsync("master", 5, 10);
        await ExecAsync("INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'AG1','NODE1','PRIMARY',true)",
            _nextId++, Minute(12), _serverId, ServerName);
        await ExecAsync("INSERT INTO ag_database_replica_states (collection_id, collection_time, server_id, server_name, ag_name, database_name, replica_server_name, is_local) VALUES ($1,$2,$3,$4,'AG1','AgDb','NODE1',true)",
            _nextId++, Minute(12), _serverId, ServerName);
        await ExecAsync("INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) VALUES ($1,$2,$3,$4,'DAG1','AG1','SECONDARY',true)",
            _nextId++, Minute(12), _serverId, ServerName);
        const string Log = "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected) VALUES ($1,$2,$3,$4,'dag_link_states',$5,900,$6)";
        await ExecAsync(Log, _nextId++, Minute(13), _serverId, ServerName, "SUCCESS", 0);
        await ExecAsync(Log, _nextId++, Minute(11), _serverId, ServerName, "SUCCESS", 2);
        await ExecAsync(Log, _nextId++, Minute(10), _serverId, ServerName, "ERROR", 0);
        Assert.NotNull(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));

        await ExecAsync(Log, _nextId++, Minute(9), _serverId, ServerName, "SUCCESS", 0);
        Assert.Null(SecondaryNoteOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName)));
    }

    [Fact]
    public async Task PvsStats_AChosenDatabaseOnTheNewestList_IsNotQuestioned_AndOneThatLeftItIs()
    {
        await SeedPvsAsync("master", 5, 10);
        const string Config = "INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, state_desc, is_accelerated_database_recovery_on) VALUES ($1,$2,$3,$4,$5,CASE WHEN $5 = 'OfflineDb' THEN 'OFFLINE' ELSE 'ONLINE' END,$6)";
        await ExecAsync(Config, _nextId++, Minute(60), _serverId, ServerName, "OfflineDb", false);
        await ExecAsync(Config, _nextId++, Minute(120), _serverId, ServerName, "GoneDb", true);
        await ExecAsync(Config, _nextId++, Minute(60), _serverId, ServerName, "AdrOffDb", false);
        await ExecAsync(Config, _nextId++, Minute(60), _serverId, ServerName, "AdrOnDb", true);

        foreach (var (database, questioned) in new[] { ("AdrOffDb", false), ("AdrOnDb", false), ("OfflineDb", false), ("GoneDb", true), ("adronDB", true) })
        {
            var reply = await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: database);
            Assert.Equal("empty", StatusOf(reply));
            Assert.Null(SecondaryNoteOf(reply));
            Assert.Equal(questioned, MessageOf(reply).Contains("Check the database name", StringComparison.Ordinal));
            Assert.Equal(database == "AdrOffDb", MessageOf(reply).Contains("recovery is off", StringComparison.Ordinal));
            Assert.Equal(database == "OfflineDb", MessageOf(reply).Contains("OFFLINE", StringComparison.Ordinal));
        }

        // A name that the server's exclusion list covers is told as such, listed or not.
        _serverManager.GetEnabledServers()[0].ExcludedDatabases = ["Excl*"];
        var excluded = MessageOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: "ExclDb"));
        Assert.Contains("excluded databases", excluded, StringComparison.Ordinal);
        Assert.DoesNotContain("Check the database", excluded, StringComparison.Ordinal);

        // At a time before the newest list, the list of that time answers.
        await SeedPvsAsync("master", 100, 10);
        var asOf = Minute(90).ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", System.Globalization.CultureInfo.InvariantCulture);
        foreach (var (database, questioned) in new[] { ("GoneDb", false), ("AdrOnDb", true) })
            Assert.Equal(questioned, MessageOf(await McpPvsTools.GetPvsStats(_dataService, _serverManager, ServerName, database_name: database, as_of: asOf)).Contains("Check the database name", StringComparison.Ordinal));
    }
}
