/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13953: a merge of archive files changes no rows, so the kept watermarks and spans stay. Rows that came or went make the table they
/// belong to read its archive again, and no other table. The archive reads are counted, not timed.
/// </summary>
/* The archive service's lock and the store's write lock are one per process. */
[Collection("CollectionResetGate")]
public sealed class ArchiveRowsGenerationTests : IDisposable
{
    private static readonly DateTime T0 = new(2026, 8, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-archive-rows-tests-").FullName;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;

    public ArchiveRowsGenerationTests()
    {
        _archiveDir = Path.Combine(_dir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private sealed class Reads(DuckDbInitializer duckDb) : RemoteCollectorService(duckDb, serverManager: null!, scheduleManager: null!)
    {
        public Task<DateTime?> NewestAsync(string table) =>
            GetLastCollectedTimeAsync(1, table, "collection_time", CancellationToken.None);
    }

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private static string InsertSql(string table, int minute) => table == "collection_log"
        ? $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES ({minute}, 1, 'S1', 'wait_stats', TIMESTAMP '{T0:yyyy-MM-dd HH:mm:ss}' + INTERVAL {minute} MINUTE, 'SUCCESS')"
        : $"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type) VALUES ({minute}, TIMESTAMP '{T0:yyyy-MM-dd HH:mm:ss}' + INTERVAL {minute} MINUTE, 1, 'S1', 'SOS_SCHEDULER_YIELD')";

    /// <summary>Two per-cycle files of one month for each table, a row in each: the wait stats at minutes 1 and 2, the log at 3 and 4.</summary>
    private async Task<ArchiveService> OpenWithFilesToMergeAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();
        foreach (var (table, first) in new[] { ("wait_stats", 1), ("collection_log", 3) })
        {
            for (var n = 0; n < 2; n++)
            {
                var path = Path.Combine(_archiveDir, $"20260801_0{n}00_{table}.parquet").Replace("\\", "/");
                await ExecAsync(InsertSql(table, first + n));
                await ExecAsync($"COPY {table} TO '{path}' (FORMAT PARQUET)");
                await ExecAsync($"DELETE FROM {table}");
            }
        }

        await _duckDb.CreateArchiveViewsAsync();
        return new ArchiveService(_duckDb, _archiveDir) { WriteLockBudget = TimeSpan.FromSeconds(10), TimestampForTests = "20260901_0000" };
    }

    private static async Task AssertNewestAsync(Reads reads, int waitStatsMinute, int logMinute)
    {
        Assert.Equal(T0.AddMinutes(waitStatsMinute), await reads.NewestAsync("wait_stats"));
        Assert.Equal(T0.AddMinutes(logMinute), await reads.NewestAsync("collection_log"));
    }

    private void AssertMerged(string table) =>
        Assert.True(File.Exists(Path.Combine(_archiveDir, $"202608_{table}.parquet")), $"the files of {table} were merged");

    [Fact]
    public async Task AMerge_LeavesTheKeptWatermarksAndSpans()
    {
        var service = await OpenWithFilesToMergeAsync();
        var reads = new Reads(_duckDb);
        await AssertNewestAsync(reads, 2, 4);
        var span = await _duckDb.GetArchiveSpanAsync("wait_stats", "collection_time", TestContext.Current.CancellationToken);
        Assert.Equal(2, reads.ArchiveViewReadsForTests);

        service.CompactParquetFiles();

        AssertMerged("wait_stats");
        AssertMerged("collection_log");
        await AssertNewestAsync(reads, 2, 4);
        Assert.Equal(2, reads.ArchiveViewReadsForTests);
        using var tally = ReadLockWaitTally.Begin();
        Assert.Equal(span, await _duckDb.GetArchiveSpanAsync("wait_stats", "collection_time", TestContext.Current.CancellationToken));
        Assert.Equal(0L, tally.ArchiveFiles);
    }

    /// <summary>A whole pass: it exports new wait stats and merges the files of both tables.</summary>
    [Fact]
    public async Task AnExport_ReadsTheArchiveAgain_ForItsOwnTableAlone()
    {
        var service = await OpenWithFilesToMergeAsync();
        var reads = new Reads(_duckDb);
        await AssertNewestAsync(reads, 2, 4);
        await ExecAsync(InsertSql("wait_stats", 9));

        await service.ArchiveOldDataAsync(cancellationToken: TestContext.Current.CancellationToken);

        AssertMerged("collection_log");
        await AssertNewestAsync(reads, 9, 4);
        Assert.Equal(3, reads.ArchiveViewReadsForTests);
    }

    /// <summary>A rebuild leaves the wait stats' files out of their view, and a later one takes them in again.</summary>
    [Fact]
    public async Task AViewThatLeftFilesOut_ReadsTheArchiveAgain_ForItsOwnTableAlone()
    {
        var service = await OpenWithFilesToMergeAsync();
        var reads = new Reads(_duckDb);
        await AssertNewestAsync(reads, 2, 4);

        _duckDb.BeforeArchiveViewForTests = (_, table) =>
        {
            if (table == "wait_stats") throw new IOException("held");
        };
        service.CompactParquetFiles();
        _duckDb.BeforeArchiveViewForTests = null;
        await _duckDb.RefreshArchiveViewsAfterPassAsync();

        AssertMerged("collection_log");
        await AssertNewestAsync(reads, 2, 4);
        Assert.Equal(3, reads.ArchiveViewReadsForTests);
    }

    /// <summary>The seam puts another file of one row in an input's place, as an import does. The merge that read the old one is dropped, and the next
    /// pass merges the new one.</summary>
    [Fact]
    public async Task AFileReplacedDuringItsMerge_KeepsItsNewRows()
    {
        var service = await OpenWithFilesToMergeAsync();
        var reads = new Reads(_duckDb);
        await AssertNewestAsync(reads, 2, 4);
        var replaced = Path.Combine(_archiveDir, "20260801_0100_wait_stats.parquet").Replace("\\", "/");
        await ExecAsync(InsertSql("wait_stats", 7));
        await ExecAsync($"COPY wait_stats TO '{replaced}.new' (FORMAT PARQUET)");
        await ExecAsync("DELETE FROM wait_stats");
        service.OnCompactionTempsReadyForTests = temps =>
        {
            if (temps.Any(t => t.Contains("_wait_stats", StringComparison.Ordinal)))
            {
                File.Move(replaced + ".new", replaced, overwrite: true);
                _duckDb.CreateArchiveViewsAsync().GetAwaiter().GetResult();
            }
        };

        Assert.False(service.CompactParquetFiles(), "a pass that left a group says so");

        AssertMerged("collection_log");
        Assert.False(File.Exists(Path.Combine(_archiveDir, "202608_wait_stats.parquet")));
        await AssertNewestAsync(new Reads(_duckDb), 7, 4);
        Assert.Empty(Directory.GetFiles(_archiveDir, "*.tmp"));

        service.OnCompactionTempsReadyForTests = null;
        Assert.True(service.CompactParquetFiles());
        AssertMerged("wait_stats");
        await AssertNewestAsync(new Reads(_duckDb), 7, 4);
    }

    /// <summary>#13998: a merge put off for a changed input stays put off when its temporary file cannot be deleted. A folder of that name
    /// stands in for the file another program holds.</summary>
    [Fact]
    public async Task AMergePutOff_WithATempThatCannotBeDeleted_HasNotFailed()
    {
        await OpenWithFilesToMergeAsync();
        var log = new CapturingLogger();
        var service = new ArchiveService(_duckDb, _archiveDir, log) { WriteLockBudget = TimeSpan.FromSeconds(10), TimestampForTests = "20260901_0000" };
        service.OnCompactionTempsReadyForTests = temps =>
        {
            if (temps.SingleOrDefault(t => t.Contains("_wait_stats", StringComparison.Ordinal)) is { } temp)
            {
                File.SetLastWriteTimeUtc(Path.Combine(_archiveDir, "20260801_0100_wait_stats.parquet"), T0);
                File.Delete(temp);
                Directory.CreateDirectory(temp);
            }
        };

        Assert.False(service.CompactParquetFiles(), "a pass that left a group says so");

        AssertMerged("collection_log");
        Assert.DoesNotContain(log.Entries, entry => entry.Level >= LogLevel.Error);
    }

    private sealed class CapturingLogger : ILogger<ArchiveService>
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => Entries.Add((logLevel, formatter(state, exception)));
    }

    /// <summary>The seam takes a row out of the merged wait stats file, as a merge that removes copies would.</summary>
    [Fact]
    public async Task AMergeThatDropsRows_ReadsTheArchiveAgain_ForItsOwnTableAlone()
    {
        var service = await OpenWithFilesToMergeAsync();
        var reads = new Reads(_duckDb);
        await AssertNewestAsync(reads, 2, 4);
        service.OnCompactionTempsReadyForTests = temps =>
        {
            if (temps.SingleOrDefault(t => t.Contains("_wait_stats", StringComparison.Ordinal)) is not { } temp)
            {
                return;
            }

            /* Closed before the move: Windows refuses to replace a file that is open. */
            using (var connection = new DuckDBConnection("DataSource=:memory:"))
            {
                connection.Open();
                using var cmd = connection.CreateCommand();
                cmd.CommandText = $"COPY (SELECT * FROM read_parquet('{temp}') WHERE collection_id = 1) TO '{temp}.fewer' (FORMAT PARQUET)";
                cmd.ExecuteNonQuery();
            }

            File.Move(temp + ".fewer", temp, overwrite: true);
        };

        service.CompactParquetFiles();

        AssertMerged("wait_stats");
        AssertMerged("collection_log");
        await AssertNewestAsync(reads, 1, 4);
        Assert.Equal(3, reads.ArchiveViewReadsForTests);
    }
}
