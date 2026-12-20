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
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12229: the first analysis comparison after a start read the archive footers and spans cold. The start-up step reads the footer ranges
/// of the Query Store archive files a compare cuts and the span of each table the fact passes plan, so the first compare finds them kept.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ArchiveReadWarmTests : IDisposable
{
    private const string Table = "query_store_stats";
    private const string StepName = "archive_read_warm";

    private static readonly DateTime NowUtc = DateTime.UtcNow;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public ArchiveReadWarmTests()
    {
        Directory.CreateDirectory(_tempDir);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Floor => NowUtc.AddDays(-21);

    private static string DayName(int n) => $"{NowUtc:yyyyMMdd}_{n:0000}_{Table}.parquet";

    private string Row() =>
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, is_forced_plan, force_failure_count, plan_forcing_type, last_force_failure_reason) " +
        $"VALUES ({_nextId++}, TIMESTAMP '{NowUtc.AddHours(-1):yyyy-MM-dd HH:mm:ss}', 1, 'S1', 'SalesDb', 11, 22, true, 0, 'MANUAL', 'GENERAL_FAILURE')";

    /// <summary>Writes an archive file of <paramref name="rows"/> rows with ids no other file holds, and leaves the hot table empty.</summary>
    private async Task WriteArchiveFileAsync(string name, int rows)
    {
        var path = Path.Combine(_archiveDir, name).Replace("\\", "/");
        var statements = Enumerable.Range(0, rows).Select(_ => Row()).ToList();
        statements.Add($"COPY (SELECT * FROM query_store_stats) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)");
        statements.Add("DELETE FROM query_store_stats");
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

    /// <summary>Writes <paramref name="count"/> files named for today and returns the files a compare's cost read cuts for them.</summary>
    private async Task<List<ArchiveFileStamp>> WriteFilesAsync(int count)
    {
        for (var n = 1; n <= count; n++)
        {
            await WriteArchiveFileAsync(DayName(n), rows: n);
        }

        var picked = _duckDb.ArchiveFilesPickedAt(Table, Floor);
        Assert.NotNull(picked);
        Assert.Equal(count, picked.Count);
        return picked;
    }

    private CollectionBackgroundService.HousekeepingStep NewStep()
    {
        var archive = new ArchiveService(_duckDb, _archiveDir);
        var service = new CollectionBackgroundService(null!, _duckDb, archiveService: archive);
        return service.BuildHousekeepingLoops().Single(l => l.Name == "maintenance").Steps.Single(s => s.Name == StepName);
    }

    [Fact]
    public async Task ReadMissing_ReturnsHowManyFootersItRead_AndNoneOnceTheyAreKept()
    {
        var files = await WriteFilesAsync(3);

        Assert.Equal(3, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
        Assert.All(files, f => Assert.True(ArchiveIdBounds.IsKept(f)));
        Assert.Equal(0, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TheStartupStep_KeepsTheRangesOfEveryFileACompareCuts_AndARewrittenFileIsReadAgain()
    {
        var files = await WriteFilesAsync(3);
        /* A file named for a day before the longest cut is not one a compare reads, so the warm leaves it. */
        await WriteArchiveFileAsync($"20200101_0001_{Table}.parquet", rows: 1);
        Assert.All(files, f => Assert.False(ArchiveIdBounds.IsKept(f)));

        await NewStep().Run(TestContext.Current.CancellationToken);

        Assert.All(files, f => Assert.True(ArchiveIdBounds.IsKept(f)));
        Assert.Equal(0, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
        var tooOld = _duckDb.ArchiveParquetFiles(Table).Single(f => f.Name.StartsWith("2020", StringComparison.Ordinal));
        Assert.False(ArchiveIdBounds.IsKept(tooOld));

        /* A file written again has a new length and write time, so its kept ranges no longer hold for it. */
        File.Delete(Path.Combine(_archiveDir, files[0].Name));
        await WriteArchiveFileAsync(files[0].Name, rows: 7);
        var after = _duckDb.ArchiveFilesPickedAt(Table, Floor)!;
        Assert.Equal(1, after.Count(f => !ArchiveIdBounds.IsKept(f)));
        Assert.Equal(1, await ArchiveIdBounds.ReadMissingAsync(_duckDb, after, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AFooterThatCannotBeRead_IsSkipped_AndTheOtherFilesAreKept()
    {
        var files = await WriteFilesAsync(2);
        File.WriteAllText(Path.Combine(_archiveDir, DayName(9)), "not a parquet file");
        var unreadable = _duckDb.ArchiveFilesPickedAt(Table, Floor)!.Single(f => f.Name == DayName(9));

        var read = await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken);

        Assert.Equal(2, read);
        Assert.All(files, f => Assert.True(ArchiveIdBounds.IsKept(f)));
        Assert.False(ArchiveIdBounds.IsKept(unreadable));
    }

    [Fact]
    public async Task TheWarm_ReadsEachFooterUnderASlotOfTheLimiter_AndEndsQuietlyOnCancellation()
    {
        var files = await WriteFilesAsync(2);
        var limiter = new ArchiveReadLimiter(1);
        var held = await limiter.EnterAsync(TestContext.Current.CancellationToken);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);

        /* The only slot is held, so no footer can be read until it is let go. A cancellation ends the warm without a fault. */
        var blocked = ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, cts.Token, limiter);
        await cts.CancelAsync();
        Assert.Equal(0, await blocked);
        Assert.All(files, f => Assert.False(ArchiveIdBounds.IsKept(f)));

        held.Dispose();
        Assert.Equal(2, await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter));
        Assert.All(files, f => Assert.True(ArchiveIdBounds.IsKept(f)));
        Assert.Equal(limiter.Width, limiter.Available);
    }

    [Fact]
    public async Task AfterTheSpanWarm_ASpanReadOfAWarmedTable_TakesNoReadLockAndOpensNoFile()
    {
        await WriteFilesAsync(2);
        await _duckDb.CreateArchiveViewsAsync();
        const string column = "last_execution_time";

        using (var cold = ReadLockWaitTally.Begin())
        {
            await _duckDb.GetArchiveSpanAsync(Table, column, TestContext.Current.CancellationToken);
            Assert.True(cold.Connections > 0);
            Assert.Equal(2L, cold.ArchiveFiles);
        }

        /* A new archive view generation makes every span cold again, as an archive pass does. */
        await _duckDb.CreateArchiveViewsAsync();
        var warmed = await _duckDb.WarmArchiveSpansAsync(DuckDbInitializer.FactPassArchiveSpans, TestContext.Current.CancellationToken);
        Assert.Equal(DuckDbInitializer.FactPassArchiveSpans.Count, warmed);

        using var after = ReadLockWaitTally.Begin();
        await _duckDb.GetArchiveSpanAsync(Table, column, TestContext.Current.CancellationToken);
        Assert.Equal(0, after.Connections);
        Assert.Equal(0L, after.ArchiveFiles);
    }
}
