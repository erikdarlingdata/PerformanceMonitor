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
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13973: the Locking &amp; Contention reads and the per-table index list take the live table when it can answer, and the
/// archive only when it cannot.</summary>
public sealed class IndexLockingHotFirstTests : IDisposable
{
    private const int ServerId = 13973;

    private static readonly DateTime NowUtc = DateTime.UtcNow;

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private long _nextId = 1;
    private int _archiveFiles;

    public IndexLockingHotFirstTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private async Task ExecuteAsync(params string[] statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    /// <summary>One contended index of <c>dbo.Orders</c> and the database's optimized locking flag, both at <paramref name="at"/>.</summary>
    private Task CaptureAsync(DateTime at, string database, long lockWaitMs, bool optimizedLocking) => ExecuteAsync(
        $"INSERT INTO index_object_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, schema_name, object_id, table_name, index_id, index_name, index_type_desc, reserved_mb, total_rows, row_lock_wait_in_ms) VALUES ({_nextId++}, {Ts(at)}, {ServerId}, 'Srv', '{database}', 5, 'dbo', 100, 'Orders', 1, 'PK_Orders', 'CLUSTERED', 10, 100, {lockWaitMs})",
        $"INSERT INTO database_config (config_id, capture_time, server_id, server_name, database_name, is_optimized_locking_on) VALUES ({_nextId++}, {Ts(at)}, {ServerId}, 'Srv', '{database}', {(optimizedLocking ? "true" : "false")})");

    /// <summary>Moves every live row of both tables into one new archive file each, then rebuilds the views.</summary>
    private async Task<string[]> ArchiveAsync()
    {
        _archiveFiles++;
        var paths = new[] { "index_object_stats", "database_config" }.Select(table =>
        {
            var path = Path.Combine(_archiveDir, $"2026010{_archiveFiles}_000000_{table}.parquet").Replace("\\", "/");
            return (table, path);
        }).ToArray();
        foreach (var (table, path) in paths)
            await ExecuteAsync($"COPY (SELECT * FROM {table}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)", $"DELETE FROM {table}");
        await _duckDb.CreateArchiveViewsAsync();
        return paths.Select(p => p.path).ToArray();
    }

    private async Task AssertPageShowsAsync(string database, long lockWaitMs, bool noteShown)
    {
        Assert.Equal(database, Assert.Single(await _service.GetIndexLockingDatabasesAsync(ServerId)));
        var row = Assert.Single(await _service.GetIndexLockingAsync(ServerId));
        Assert.Equal((database, lockWaitMs), (row.DatabaseName, row.RowLockWaitInMs));
        Assert.Equal(noteShown, await _service.GetOptimizedLockingNoteAsync(ServerId) is not null);
        Assert.Single(await _service.GetObjectIndexDetailAsync(ServerId, database, "dbo", "Orders"));
    }

    [Fact]
    public async Task WithLiveRows_NoReadOpensTheArchive()
    {
        await CaptureAsync(NowUtc.AddDays(-9), "AppDb", 111, optimizedLocking: false);
        var files = await ArchiveAsync();
        await CaptureAsync(NowUtc.AddHours(-1), "AppDb", 222, optimizedLocking: true);

        /* A read that still opens an archive file throws. */
        foreach (var file in files)
            File.WriteAllText(file, "not a parquet file");

        await AssertPageShowsAsync("AppDb", 222, noteShown: true);
    }

    [Fact]
    public async Task WithArchivedRowsOnly_TheNewestCaptureOfTheNewestFileAnswers()
    {
        await CaptureAsync(NowUtc.AddDays(-30), "AppDb", 111, optimizedLocking: false);
        await ArchiveAsync();
        await CaptureAsync(NowUtc.AddDays(-9), "AppDb", 222, optimizedLocking: true);
        await ArchiveAsync();

        await AssertPageShowsAsync("AppDb", 222, noteShown: true);
    }

    [Fact]
    public async Task TheIndexList_OfADatabaseOnlyTheArchiveHolds_ShowsItsArchivedRows()
    {
        await CaptureAsync(NowUtc.AddDays(-9), "OldName", 111, optimizedLocking: false);
        await ArchiveAsync();
        await CaptureAsync(NowUtc.AddHours(-1), "NewName", 222, optimizedLocking: false);

        var row = Assert.Single(await _service.GetObjectIndexDetailAsync(ServerId, "OldName", "dbo", "Orders"));
        Assert.Equal("OldName", row.DatabaseName);
    }
}
