/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12596: a store or archive file that is locked or damaged. Real DuckDB and parquet files. A file is held with a handle that
/// shares read and write but not delete, as another process's can.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class LiteStoreRecoveryTests : IDisposable
{
    private const string RestoreMarker = PreservedTableRestore.RestoreMarkerFileName;
    private const string ExportMarker = PreservedTableRestore.ResetExportMarkerFileName;

    private readonly string _tempDir;
    private readonly string _dbPath;
    private readonly string _archiveDir;
    private readonly HeldDeleteLogger _logger = new();
    private readonly List<DuckDbInitializer> _initializers = [];
    private readonly List<FileStream> _handles = [];

    public LiteStoreRecoveryTests()
    {
        CollectionResetGate.ResetForTests();
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _dbPath = Path.Combine(_tempDir, "monitor.duckdb");
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
    }

    public void Dispose()
    {
        Release();
        foreach (var initializer in _initializers) initializer.Dispose();
        CollectionResetGate.ResetForTests();
        try
        {
            Directory.Delete(_tempDir, recursive: true);
        }
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    /* Runs the action on the retry warning, so a handle is let go between two attempts without a timer. */
    private sealed class HeldDeleteLogger : ILogger<DuckDbInitializer>
    {
        public Action? OnDeleteRetry { get; set; }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).StartsWith("Could not delete", StringComparison.Ordinal)) OnDeleteRetry?.Invoke();
        }
    }

    private async Task<DuckDbInitializer> OpenStoreAsync()
    {
        var duckDb = new DuckDbInitializer(_dbPath, _logger)
        {
            FileDeleteRetryDelay = TimeSpan.FromMilliseconds(20),
            /* The store lock is shared by the whole process, so with no wait a class running beside this one makes the trim cycle skip. */
            TrimLockWaitForTests = TimeSpan.FromSeconds(30)
        };
        _initializers.Add(duckDb);
        await duckDb.InitializeAsync();
        return duckDb;
    }

    private ArchiveService Archive(DuckDbInitializer duckDb) => new(duckDb, _archiveDir, NullLogger<ArchiveService>.Instance);

    private void Hold(string path) => _handles.Add(new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite));

    private void Release()
    {
        foreach (var handle in _handles) handle.Dispose();
        _handles.Clear();
    }

    private static void Execute(DuckDbInitializer duckDb, params string[] statements)
    {
        using var connection = duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }

    private static object? Scalar(DuckDbInitializer duckDb, string sql)
    {
        using var connection = duckDb.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    private static long Count(DuckDbInitializer duckDb, string relation) =>
        Convert.ToInt64(Scalar(duckDb, $"SELECT COUNT(*) FROM {relation}"));

    /* The deadlocks view has no dedup key, so a row that is in two places is counted twice. */
    private static string Deadlock(long id) =>
        $"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time) VALUES ({id}, TIMESTAMP '2026-05-01 10:00:00', 1, 'S1', TIMESTAMP '2026-05-01 10:00:00')";

    private async Task<DuckDbInitializer> OpenStoreWithFourDeadlocksAsync()
    {
        var duckDb = await OpenStoreAsync();
        Execute(duckDb, Deadlock(1), Deadlock(2), Deadlock(3), Deadlock(4));
        return duckDb;
    }

    private string PromotedDeadlocks(string? except = null) =>
        Directory.GetFiles(_archiveDir, "*_deadlocks.parquet").Single(f => Path.GetFileName(f) != except);

    private void AssertNoResetLeftovers()
    {
        Assert.False(File.Exists(Path.Combine(_archiveDir, RestoreMarker)), "the restore marker must be gone");
        Assert.False(File.Exists(Path.Combine(_archiveDir, ExportMarker)), "the export marker must be gone");
        Assert.Empty(Directory.GetDirectories(_archiveDir, PreservedTableRestore.PreserveDirectoryPrefix + "*"));
    }

    [Fact]
    public async Task ADatabaseFileHeldForOneAttempt_IsDeletedOnTheNext_AndTheResetFinishes()
    {
        var duckDb = await OpenStoreWithFourDeadlocksAsync();
        var retries = 0;
        duckDb.BeforeDatabaseFileDeleteForTests = () => Hold(_dbPath);
        _logger.OnDeleteRetry = () => { retries++; Release(); };

        Assert.True(await Archive(duckDb).ArchiveAllAndResetAsync(TestContext.Current.CancellationToken));

        Assert.Equal(1, retries);
        Assert.Equal(0, Count(duckDb, "deadlocks"));
        Assert.Equal(4, Count(duckDb, "v_deadlocks"));
        AssertNoResetLeftovers();
    }

    [Fact]
    public async Task ADatabaseFileThatStaysHeld_UndoesTheResetAtOnce_AndCountsNoRowTwice()
    {
        var duckDb = await OpenStoreWithFourDeadlocksAsync();
        duckDb.BeforeDatabaseFileDeleteForTests = () => Hold(_dbPath);

        Assert.False(await Archive(duckDb).ArchiveAllAndResetAsync(TestContext.Current.CancellationToken));

        /* Still held here: the undo does not wait for the other process to let go. */
        Assert.Empty(Directory.GetFiles(_archiveDir, "*.parquet"));
        AssertNoResetLeftovers();

        Release();
        duckDb.RunMemoryTrimCycle();

        Assert.True(duckDb.SentinelOpenForTests);
        Assert.Equal(4, Count(duckDb, "deadlocks"));
        Assert.Equal(4, Count(duckDb, "v_deadlocks"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnUndoThatCouldNotRemoveAFile_IsLeftAloneByCompaction_AndFinishedLater(bool byRestart)
    {
        var duckDb = await OpenStoreAsync();

        /* An older file of the same month, so compaction has two deadlocks files it would merge. */
        var olderName = $"{DateTime.UtcNow:yyyyMM}01_0000_deadlocks.parquet";
        Execute(duckDb,
            Deadlock(100),
            $"COPY (SELECT * FROM deadlocks) TO '{Path.Combine(_archiveDir, olderName).Replace("'", "''")}' (FORMAT PARQUET)",
            "DELETE FROM deadlocks",
            Deadlock(1), Deadlock(2), Deadlock(3), Deadlock(4));
        string? promoted = null;
        duckDb.BeforeDatabaseFileDeleteForTests = () =>
        {
            promoted = PromotedDeadlocks(except: olderName);
            Hold(_dbPath);
            Hold(promoted);
        };
        var service = Archive(duckDb);

        Assert.False(await service.ArchiveAllAndResetAsync(TestContext.Current.CancellationToken));
        Assert.True(File.Exists(Path.Combine(_archiveDir, RestoreMarker)));
        Release();

        service.CompactParquetFiles(cancellationToken: TestContext.Current.CancellationToken);
        Assert.True(File.Exists(promoted), "compaction must leave the file of an unfinished reset under its own name");

        if (byRestart)
        {
            duckDb.Dispose();
            duckDb = await OpenStoreAsync();
        }
        else
        {
            await service.ArchiveOldDataAsync(cancellationToken: TestContext.Current.CancellationToken);
        }

        Assert.False(File.Exists(promoted));
        Assert.Equal(5, Count(duckDb, "v_deadlocks"));
        AssertNoResetLeftovers();
    }

    [Fact]
    public async Task AFailedAttemptThatLeftAFile_KeepsItsMarker_AndDefersTheNextReset()
    {
        var duckDb = await OpenStoreWithFourDeadlocksAsync();
        var service = Archive(duckDb);
        service.BeforeDatabaseResetForTests = () =>
        {
            Hold(PromotedDeadlocks());
            throw new InvalidOperationException("the attempt fails before the database is reset");
        };

        Assert.False(await service.ArchiveAllAndResetAsync(TestContext.Current.CancellationToken));
        Assert.True(File.Exists(Path.Combine(_archiveDir, ExportMarker)), "the marker names the file that is left");

        service.BeforeDatabaseResetForTests = null;
        service.ResetRetryNotBeforeUtc = DateTime.MinValue;
        Assert.False(await service.ArchiveAllAndResetAsync(TestContext.Current.CancellationToken));
        Assert.Equal(4, Count(duckDb, "deadlocks"));

        Release();
        await service.ArchiveOldDataAsync(cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(4, Count(duckDb, "v_deadlocks"));
        AssertNoResetLeftovers();
    }

    [Fact]
    public async Task AnUnreadableArchiveFile_LeavesTheQueryTextOfCurrentRows()
    {
        const string text = "SELECT 1 /* kept */";
        var duckDb = await OpenStoreAsync();
        var digest = LiteTextDimensions.DigestSql($"'{text}'");
        Execute(duckDb,
            $"INSERT INTO query_text_dim VALUES ({digest}, '{text}')",
            $"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, query_text, query_text_digest) VALUES (1, TIMESTAMP '2026-05-01 10:00:00', 1, 'S1', NULL, {digest})");
        File.WriteAllText(Path.Combine(_archiveDir, "20260101_0000_query_stats.parquet"), "not a parquet file");

        await duckDb.CreateArchiveViewsAsync();

        Assert.Equal(text, Scalar(duckDb, "SELECT query_text FROM v_query_stats"));
    }

    [Fact]
    public async Task AnUnreadableArchiveFile_CostsOnlyItsOwnRows()
    {
        var duckDb = await OpenStoreAsync();
        var readable = Path.Combine(_archiveDir, "20260501_0000_deadlocks.parquet").Replace("'", "''");
        Execute(duckDb, Deadlock(1), Deadlock(2), $"COPY (SELECT * FROM deadlocks) TO '{readable}' (FORMAT PARQUET)", "DELETE FROM deadlocks", Deadlock(3));
        var damaged = Path.Combine(_archiveDir, "20260101_0000_deadlocks.parquet");
        File.WriteAllText(damaged, "not a parquet file");

        await duckDb.CreateArchiveViewsAsync();
        Assert.Equal(3, Count(duckDb, "v_deadlocks"));

        /* With the damaged file gone, the next rebuild is back on the globs. */
        File.Delete(damaged);
        await duckDb.CreateArchiveViewsAsync();
        Assert.Equal(3, Count(duckDb, "v_deadlocks"));
    }

    [Fact]
    public async Task AFatalErrorFromACheckpointOfACutStore_ReopensTheDatabase()
    {
        var fatal = FatalCheckpointErrorWithTheEndOfFileText();
        var duckDb = await OpenStoreAsync();
        duckDb.ReopenDelays = [TimeSpan.FromMilliseconds(10)];

        duckDb.ReportFailure(fatal);

        Assert.NotNull(duckDb.ReopenForTests);
        await duckDb.ReopenForTests!;
        Assert.True(duckDb.ReopenAttemptsForTests > 0);
        Assert.Equal(LocalDatabaseState.Healthy, duckDb.LocalDatabaseHealth.State);
    }

    /* DuckDB's own error: a store is cut short, then changed and checkpointed. Which cut leaves the store openable and makes the
       checkpoint read a missing block depends on the file's layout, so cuts are tried from the smallest. */
    private DuckDBException FatalCheckpointErrorWithTheEndOfFileText()
    {
        var source = Path.Combine(_tempDir, "source", "monitor.duckdb");
        Directory.CreateDirectory(Path.GetDirectoryName(source)!);
        long totalBlocks;
        long blockSize;
        using (var connection = new DuckDBConnection($"Data Source={source}"))
        {
            connection.Open();
            using var command = connection.CreateCommand();
            /* The empty table is checkpointed first, so the catalog blocks sit at the start and a cut file still opens. */
            foreach (var sql in new[]
            {
                "CREATE TABLE cut_probe (i BIGINT, s VARCHAR)",
                "CHECKPOINT",
                "INSERT INTO cut_probe SELECT i, CAST(random() AS VARCHAR) FROM range(400000) r(i)",
                "CHECKPOINT",
            })
            {
                command.CommandText = sql;
                command.ExecuteNonQuery();
            }

            command.CommandText = "SELECT total_blocks::BIGINT, block_size::BIGINT FROM pragma_database_size()";
            using var reader = command.ExecuteReader();
            Assert.True(reader.Read());
            totalBlocks = reader.GetInt64(0);
            blockSize = reader.GetInt64(1);
        }

        string[] changes =
        [
            "DELETE FROM cut_probe WHERE rowid % 3 = 0",
            "DELETE FROM cut_probe WHERE rowid >= 200000 AND rowid % 2 = 0",
            "INSERT INTO cut_probe SELECT i, 'x' FROM range(1000) r(i)",
        ];
        var seen = new SortedSet<string>(StringComparer.Ordinal);
        var attempt = 0;
        for (var keep = totalBlocks - 1; keep > 0; keep--)
        {
            foreach (var change in changes)
            {
                var folder = Path.Combine(_tempDir, "cut" + attempt++);
                Directory.CreateDirectory(folder);
                var cut = Path.Combine(folder, "monitor.duckdb");
                File.Copy(source, cut);
                using (var stream = new FileStream(cut, FileMode.Open, FileAccess.Write, FileShare.None))
                {
                    stream.SetLength(DuckDbInitializer.StoreHeaderBytes + keep * blockSize);
                }

                var step = "open";
                try
                {
                    using var connection = new DuckDBConnection($"Data Source={cut}");
                    connection.Open();
                    using var command = connection.CreateCommand();
                    step = "change";
                    command.CommandText = change;
                    command.ExecuteNonQuery();
                    step = "checkpoint";
                    command.CommandText = "CHECKPOINT";
                    command.ExecuteNonQuery();
                }
                catch (DuckDBException ex)
                {
                    var endOfFile = ex.Message.Contains(DuckDbInitializer.ReachedEndOfFileText, StringComparison.Ordinal);
                    seen.Add($"step={step} type={ex.ErrorType} endOfFile={endOfFile}");
                    if (step == "checkpoint" && endOfFile && ex.ErrorType == DuckDB.NET.Native.DuckDBErrorType.Fatal)
                    {
                        Assert.Contains("monitor.duckdb", ex.Message, StringComparison.Ordinal);
                        return ex;
                    }
                }
            }
        }

        throw new Xunit.Sdk.XunitException("SEEN " + string.Join(" | ", seen));
    }
}
