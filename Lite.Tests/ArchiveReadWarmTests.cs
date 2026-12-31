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
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12229: the first analysis comparison after a start read the archive footers and spans cold. The start-up step reads the footer ranges
/// of the Query Store archive files a compare cuts and the span of each table the fact passes plan, so the first compare finds them kept.
/// The kept footer ranges are process-wide and the cache empties itself at a size bound, so a check that a file is kept stands directly
/// after the call that kept it, and a count is asserted from what a call returns where it can be. The class is in the collection that runs
/// alone, so no other test fills those caches or holds a slot of the shared limiter while these run, and a test that calls the footer warm
/// directly passes a limiter of its own.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class ArchiveReadWarmTests : IDisposable
{
    private const string Table = "query_store_stats";
    private const string SpanColumn = "last_execution_time";
    private const string StepName = "archive_read_warm";
    private const string AfterPassStepName = "archive_read_warm_after_pass";

    /// <summary>A guard against a hang, not a limit under test: a wait that reaches it fails the test.</summary>
    private static readonly TimeSpan HangBackstop = TimeSpan.FromSeconds(10);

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
        return StepOf(service, StepName);
    }

    private static CollectionBackgroundService.HousekeepingStep StepOf(CollectionBackgroundService service, string name) =>
        service.BuildHousekeepingLoops().Single(l => l.Name == "maintenance").Steps.Single(s => s.Name == name);

    /// <summary>Whether the span of <see cref="Table"/>'s <see cref="SpanColumn"/> is cached for the table's current rows number, which only a read of it makes so.</summary>
    private bool SpanIsRead() =>
        _duckDb.ArchiveSpans.IsCurrent(DuckDbInitializer.SpanKey(Table, SpanColumn), _duckDb.ArchiveRowsGeneration(Table));

    private async Task ExecAsync(string sql)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Takes the store's write lock on a thread of its own (the lock belongs to the thread that took it) until the returned action is called.</summary>
    private Action HoldWriteLockOnThread(ManualResetEventSlim held)
    {
        var release = new ManualResetEventSlim(false);
        var thread = new Thread(() =>
        {
            using (_duckDb.AcquireWriteLock())
            {
                held.Set();
                release.Wait(HangBackstop);
            }
        })
        { IsBackground = true };
        thread.Start();
        return () =>
        {
            release.Set();
            thread.Join(HangBackstop);
        };
    }

    [Fact]
    public async Task ReadMissing_ReturnsHowManyFootersItRead_AndNoneOnceTheyAreKept()
    {
        var files = await WriteFilesAsync(3);

        Assert.Equal(3, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
        Assert.Equal(0, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TheStartupStep_KeepsTheRangesOfEveryFileACompareCuts_AndARewrittenFileIsReadAgain()
    {
        var files = await WriteFilesAsync(3);
        /* A file named for a day before the longest cut is not one a compare reads, so the warm leaves it. */
        await WriteArchiveFileAsync($"20200101_0001_{Table}.parquet", rows: 1);
        Assert.All(files, f => Assert.False(ArchiveIdBounds.IsKept(f)));
        await _duckDb.CreateArchiveViewsAsync();

        await NewStep().Run(TestContext.Current.CancellationToken);

        Assert.Equal(0, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
        Assert.True(SpanIsRead(), "the step reads the spans of the tables the fact passes plan");
        var tooOld = _duckDb.ArchiveParquetFiles(Table).Single(f => f.Name.StartsWith("2020", StringComparison.Ordinal));
        Assert.False(ArchiveIdBounds.IsKept(tooOld));

        /* A file written again has a new length and write time, so its kept ranges no longer hold for it. */
        File.Delete(Path.Combine(_archiveDir, files[0].Name));
        await WriteArchiveFileAsync(files[0].Name, rows: 7);
        var rewritten = _duckDb.ArchiveFilesPickedAt(Table, Floor)!.Single(f => f.Name == files[0].Name);
        Assert.NotEqual(files[0], rewritten);
        Assert.False(ArchiveIdBounds.IsKept(rewritten));
        Assert.Equal(1, await ArchiveIdBounds.ReadMissingAsync(_duckDb, [rewritten], TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AFooterThatCannotBeRead_IsSkipped_AndTheOtherFilesAreKept()
    {
        await WriteFilesAsync(2);
        File.WriteAllText(Path.Combine(_archiveDir, DayName(9)), "not a parquet file");
        var unreadable = _duckDb.ArchiveFilesPickedAt(Table, Floor)!.Single(f => f.Name == DayName(9));

        var limiter = new ArchiveReadLimiter(1);

        var read = await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter);

        Assert.Equal(2, read);
        Assert.False(ArchiveIdBounds.IsKept(unreadable));
        /* The two readable files are kept, so only the unreadable one is tried again, and it fails again. */
        Assert.Equal(0, await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter));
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
        Assert.Equal(0, await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter));
        Assert.Equal(limiter.Width, limiter.Available);
    }

    /// <summary>
    /// The footer warm reads each footer under the store's read lock, so it waits for a writer that holds the write lock, as a writer that
    /// replaces or deletes archive files relies on. The test stops waiting on a read that has reached the lock wait, not on a clock: with
    /// the write lock held the warm is parked on the lock holding its limiter slot, a cancel ends it having read nothing and returned the
    /// slot, and once the lock is free a warm reads every footer.
    /// </summary>
    [Fact]
    public async Task TheFooterWarm_WaitsForTheWriteLock_ReadsNoFooterWhileItIsHeld_AndReadsThemOnceItIsFree()
    {
        await WriteFilesAsync(2);
        var limiter = new ArchiveReadLimiter(1);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var held = new ManualResetEventSlim(false);
        var release = HoldWriteLockOnThread(held);
        try
        {
            Assert.True(held.Wait(HangBackstop), "the holder never took the write lock");

            var warm = Task.Run(
                () => ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, cts.Token, limiter), TestContext.Current.CancellationToken);
            /* A warm that took no store lock finishes with both footers read, and the wait ends on that instead. */
            Assert.True(
                SpinWait.SpinUntil(() => _duckDb.WaitingReaderCountForTests > 0 || warm.IsCompleted, HangBackstop),
                "the warm neither reached the store lock nor finished");
            Assert.False(warm.IsCompleted, "the warm finished while the write lock was held, so it took no store read lock");
            Assert.Equal(1, _duckDb.WaitingReaderCountForTests);
            Assert.Equal(0, limiter.Available);

            await cts.CancelAsync();
            Assert.Equal(0, await warm.WaitAsync(HangBackstop, TestContext.Current.CancellationToken));
            Assert.Equal(limiter.Width, limiter.Available);
            Assert.Equal(0, _duckDb.WaitingReaderCountForTests);
        }
        finally
        {
            release();
        }

        /* Nothing was kept while the lock was held, so the first warm after it goes reads both footers. */
        Assert.Equal(2, await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter));
        Assert.Equal(0, await ArchiveIdBounds.WarmAsync(_duckDb, Table, Floor, TestContext.Current.CancellationToken, limiter));
        Assert.Equal(limiter.Width, limiter.Available);

        /* The warm holds nothing once it ends: the write lock is free for a writer. */
        using (_duckDb.AcquireWriteLock(HangBackstop))
        {
            Assert.True(DuckDbInitializer.IsWriteLockHeldForTests);
        }
    }

    [Fact]
    public async Task AfterTheSpanWarm_ASpanReadOfAWarmedTable_TakesNoReadLockAndOpensNoFile()
    {
        await WriteFilesAsync(2);
        await _duckDb.CreateArchiveViewsAsync();

        using (var cold = ReadLockWaitTally.Begin())
        {
            await _duckDb.GetArchiveSpanAsync(Table, SpanColumn, TestContext.Current.CancellationToken);
            Assert.True(cold.Connections > 0);
            Assert.Equal(2L, cold.ArchiveFiles);
        }

        /* A new archive view generation makes every span cold again, as an archive pass does. */
        await _duckDb.CreateArchiveViewsAsync();
        var warmed = await _duckDb.WarmArchiveSpansAsync(DuckDbInitializer.FactPassArchiveSpans, TestContext.Current.CancellationToken);
        Assert.Equal(DuckDbInitializer.FactPassArchiveSpans.Count(p => !DuckDbInitializer.ArchiveViewDedups(p.Table)), warmed);

        using var after = ReadLockWaitTally.Begin();
        await _duckDb.GetArchiveSpanAsync(Table, SpanColumn, TestContext.Current.CancellationToken);
        Assert.Equal(0, after.Connections);
        Assert.Equal(0L, after.ArchiveFiles);
    }

    [Fact]
    public async Task TheSpanWarm_CountsTheSpansItRead_NotTheOnesTheCacheAlreadyHeld()
    {
        await WriteFilesAsync(2);
        await _duckDb.CreateArchiveViewsAsync();
        var pairs = new (string Table, string Column)[] { ("query_store_stats", "last_execution_time"), ("wait_stats", "collection_time") };
        Assert.All(pairs, p => Assert.False(DuckDbInitializer.ArchiveViewDedups(p.Table)));

        /* One of the two is read already, so the warm reads the other and counts one. */
        await _duckDb.GetArchiveSpanAsync(pairs[0].Table, pairs[0].Column, TestContext.Current.CancellationToken);
        Assert.Equal(1, await _duckDb.WarmArchiveSpansAsync(pairs, TestContext.Current.CancellationToken));
        Assert.Equal(0, await _duckDb.WarmArchiveSpansAsync(pairs, TestContext.Current.CancellationToken));

        /* A new view generation makes both cold again. */
        await _duckDb.CreateArchiveViewsAsync();
        Assert.Equal(2, await _duckDb.WarmArchiveSpansAsync(pairs, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task TheWarm_ReportsTheFootersAndSpansItRead_AndNoneTheSecondTime()
    {
        await WriteFilesAsync(3);
        await _duckDb.CreateArchiveViewsAsync();
        var archive = new ArchiveService(_duckDb, _archiveDir);

        var first = await archive.WarmArchiveReadsAsync(TestContext.Current.CancellationToken);

        Assert.Equal(3, first.Footers);
        Assert.Equal(DuckDbInitializer.FactPassArchiveSpans.Count(p => !DuckDbInitializer.ArchiveViewDedups(p.Table)), first.Spans);
        Assert.Equal((0, 0), await archive.WarmArchiveReadsAsync(TestContext.Current.CancellationToken));
    }

    /// <summary>
    /// The warm after an archive pass follows retention in the tick: retention's rebuild of the views makes the spans cold again, and a warm
    /// that ran before it would be undone. A tick that changed nothing reads nothing, before the first warm and after it: once the step has
    /// warmed, a file that appears without a view rebuild leaves its footer unread, and a view rebuild makes the step read it.
    /// </summary>
    [Fact]
    public async Task TheWarmAfterAPass_RunsAfterRetentionHasRebuiltTheViews_AndNotInATickThatChangedNothing()
    {
        await WriteFilesAsync(2);
        /* A file named for a year long past: retention deletes it and rebuilds the views. */
        var expired = $"20200101_0001_{Table}.parquet";
        await WriteArchiveFileAsync(expired, rows: 1);
        await _duckDb.CreateArchiveViewsAsync();
        var service = new CollectionBackgroundService(
            null!, _duckDb, archiveService: new ArchiveService(_duckDb, _archiveDir), retentionService: new RetentionService(_archiveDir));
        var names = service.BuildHousekeepingLoops().Single(l => l.Name == "maintenance").Steps.Select(s => s.Name).ToList();
        bool RunsBefore(string first, string second) =>
            names.Contains(first) && names.Contains(second) && names.IndexOf(first) < names.IndexOf(second);

        Assert.True(RunsBefore("archival", "retention"));
        Assert.True(RunsBefore("retention", StepName), "the start-up warm runs after the tick's archival and retention");
        Assert.True(RunsBefore(StepName, AfterPassStepName));
        Assert.True(RunsBefore("retention", AfterPassStepName), "the warm after a pass runs after retention");

        var afterPass = StepOf(service, AfterPassStepName);
        await afterPass.Run(TestContext.Current.CancellationToken);
        Assert.False(SpanIsRead(), "nothing changed the archive yet, so the step reads nothing");

        await StepOf(service, "retention").Run(TestContext.Current.CancellationToken);
        Assert.False(File.Exists(Path.Combine(_archiveDir, expired)), "retention deleted the expired file");
        Assert.False(SpanIsRead(), "retention's rebuild of the views made the spans cold");

        await afterPass.Run(TestContext.Current.CancellationToken);
        Assert.True(SpanIsRead(), "the step after retention read the spans at the generation retention left");

        /* The archive is now as the last warm left it. A file added next moves no view generation, so a step that is not due reads no
           footer: the new file's stays unread. A view rebuild then makes the step due. */
        await WriteArchiveFileAsync(DayName(3), rows: 3);
        var added = _duckDb.ArchiveFilesPickedAt(Table, Floor)!.Single(f => f.Name == DayName(3));
        Assert.False(ArchiveIdBounds.IsKept(added));
        await afterPass.Run(TestContext.Current.CancellationToken);
        Assert.False(ArchiveIdBounds.IsKept(added), "nothing changed since the last warm, so the step does not warm again");

        await _duckDb.CreateArchiveViewsAsync();
        await afterPass.Run(TestContext.Current.CancellationToken);
        Assert.True(ArchiveIdBounds.IsKept(added), "a view rebuild makes the step due, and it reads the footer");
    }

    /// <summary>An archive pass that moved rows is not followed by a warm of its own: the step after retention does it.</summary>
    [Fact]
    public async Task TheWarmAfterAPass_FollowsAnArchivePassThatMovedRows_NotTheArchivalStepItself()
    {
        await _duckDb.CreateArchiveViewsAsync();
        await ExecAsync(
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) " +
            "SELECT i, 1, 'S1', 'wait_stats', TIMESTAMP '2026-09-01 00:00:00' + INTERVAL (i) MINUTE, 'SUCCESS' FROM range(1, 6) t(i)");
        var archive = new ArchiveService(_duckDb, _archiveDir) { WriteLockBudget = TimeSpan.FromSeconds(10) };
        var service = new CollectionBackgroundService(null!, _duckDb, archiveService: archive);
        typeof(CollectionBackgroundService).GetField("_lastArchiveTime", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(service, DateTime.UtcNow.AddDays(-2));
        var generationBefore = _duckDb.ArchiveViewGeneration;

        await StepOf(service, "archival").Run(TestContext.Current.CancellationToken);

        Assert.True(_duckDb.ArchiveViewGeneration > generationBefore, "the pass moved rows, which made the spans cold");
        Assert.False(SpanIsRead(), "the archival step reads no span itself");
        await StepOf(service, AfterPassStepName).Run(TestContext.Current.CancellationToken);
        Assert.True(SpanIsRead());
    }

    /// <summary>
    /// #12240: on the first tick retention deletes a file and rebuilds the views, which makes the spans cold. The start-up warm runs after
    /// that, so the tick reads the span of a table once, at the files the archive holds when the tick ends, and the step after it reads
    /// nothing more. The files a span read opens are counted: a warm ahead of retention would open the deleted file too, and a second warm
    /// would open the files again.
    /// </summary>
    [Fact]
    public async Task TheFirstTick_WarmsOnce_AfterRetentionHasDeletedAFile()
    {
        var files = await WriteFilesAsync(2);
        var expired = $"20200101_0001_{Table}.parquet";
        await WriteArchiveFileAsync(expired, rows: 1);
        await _duckDb.CreateArchiveViewsAsync();
        var service = new CollectionBackgroundService(
            null!, _duckDb, archiveService: new ArchiveService(_duckDb, _archiveDir), retentionService: new RetentionService(_archiveDir));
        var tickSteps = new[] { "archival", "retention", StepName, AfterPassStepName };
        var tick = service.BuildHousekeepingLoops().Single(l => l.Name == "maintenance").Steps.Where(s => tickSteps.Contains(s.Name)).ToList();
        Assert.Equal(tickSteps.Length, tick.Count);

        using var tally = ReadLockWaitTally.Begin();
        foreach (var step in tick)
        {
            await step.Run(TestContext.Current.CancellationToken);
        }

        Assert.False(File.Exists(Path.Combine(_archiveDir, expired)), "retention deleted the expired file");
        Assert.Equal((long)files.Count, tally.ArchiveFiles);
        Assert.True(SpanIsRead());
        Assert.Equal(0, await ArchiveIdBounds.ReadMissingAsync(_duckDb, files, TestContext.Current.CancellationToken));
    }

    /// <summary>
    /// #12240: the archival step re-cuts a file in place and then rebuilds the views, which moves the view generation and leaves the file with
    /// no kept footer ranges. The step after retention reads them.
    /// </summary>
    [Fact]
    public async Task TheWarmAfterAPass_ReadsTheFootersOfAFileTheArchivalStepRecut()
    {
        var dayFile = $"{NowUtc.AddDays(-3):yyyyMMdd}_{Table}.parquet";
        await WriteSmallGroupFileAsync(dayFile, rows: 30_000);
        var archive = new ArchiveService(_duckDb, _archiveDir) { SortedRowGroupSizeOverride = 4096, WriteLockBudget = TimeSpan.FromSeconds(10) };
        var service = new CollectionBackgroundService(null!, _duckDb, archiveService: archive);
        await StepOf(service, StepName).Run(TestContext.Current.CancellationToken);
        var before = Assert.Single(_duckDb.ArchiveFilesPickedAt(Table, Floor)!);
        Assert.True(ArchiveIdBounds.IsKept(before), "the start-up warm kept the footer ranges of the file");
        var generation = _duckDb.ArchiveViewGeneration;
        typeof(CollectionBackgroundService).GetField("_lastArchiveTime", BindingFlags.NonPublic | BindingFlags.Instance)!
            .SetValue(service, DateTime.UtcNow.AddDays(-2));

        await StepOf(service, "archival").Run(TestContext.Current.CancellationToken);

        var after = Assert.Single(_duckDb.ArchiveFilesPickedAt(Table, Floor)!);
        Assert.NotEqual(before, after);
        Assert.True(_duckDb.ArchiveViewGeneration > generation, "the archival step rebuilt the views after it re-cut the file");
        Assert.False(ArchiveIdBounds.IsKept(after), "the re-cut file has no kept ranges yet");

        await StepOf(service, AfterPassStepName).Run(TestContext.Current.CancellationToken);

        Assert.True(ArchiveIdBounds.IsKept(after), "the step after retention read the footer ranges of the re-cut file");
    }

    /// <summary>#12240: a view rebuild nothing in the maintenance loop asked for (an import, a repair) makes every span cold, and the next tick reads them again.</summary>
    [Fact]
    public async Task TheWarmAfterAPass_FollowsAViewRebuildOutsideTheMaintenanceLoop()
    {
        await WriteFilesAsync(2);
        await _duckDb.CreateArchiveViewsAsync();
        var service = new CollectionBackgroundService(null!, _duckDb, archiveService: new ArchiveService(_duckDb, _archiveDir));
        await StepOf(service, StepName).Run(TestContext.Current.CancellationToken);
        Assert.True(SpanIsRead());

        await _duckDb.CreateArchiveViewsAsync();
        Assert.False(SpanIsRead(), "the rebuild made the spans cold");

        await StepOf(service, AfterPassStepName).Run(TestContext.Current.CancellationToken);

        Assert.True(SpanIsRead(), "the step read the spans again at the generation the rebuild made");
    }

    /// <summary>
    /// #12240: a warm that read only spans (a start with no archived statement stats) is logged, so the start still shows the warm ran. The
    /// test counts the entries the warm writes at the Information level and pins no wording.
    /// </summary>
    [Fact]
    public async Task TheWarm_IsLogged_WhenItReadSpansAndNoFooters()
    {
        await _duckDb.CreateArchiveViewsAsync();
        var logger = new CountingLogger();
        var archive = new ArchiveService(_duckDb, _archiveDir, logger);

        var warmed = await archive.WarmArchiveReadsAsync(TestContext.Current.CancellationToken);

        Assert.Equal(0, warmed.Footers);
        Assert.True(warmed.Spans > 0, "the spans of the tables the fact passes plan are read");
        Assert.Equal(1, logger.Information);
    }

    /// <summary>Writes a file of <paramref name="rows"/> rows in the small row groups a re-cut rewrites, with ids no other file holds.</summary>
    private async Task WriteSmallGroupFileAsync(string name, int rows)
    {
        var path = Path.Combine(_archiveDir, name).Replace("\\", "/");
        await ExecAsync(
            $"COPY (SELECT ({_nextId}::BIGINT + i) AS collection_id, TIMESTAMP '2026-09-28 00:00:00' + to_seconds(((i * 7919) % {rows})::BIGINT) AS collection_time, " +
            $"(1 + i % 6)::INTEGER AS server_id, md5(i::VARCHAR) || md5((i + 1)::VARCHAR) AS payload FROM range({rows}) t(i)) " +
            $"TO '{DuckDbInitializer.EscapeSqlPath(path)}' ({ParquetCompaction.BuildArchiveCopyOptions(ParquetCompaction.ArchiveRowGroupSize)})");
        _nextId += rows;
    }

    /// <summary>A logger that counts the entries written at the Information level.</summary>
    private sealed class CountingLogger : ILogger<ArchiveService>
    {
        private int _information;

        public int Information => Volatile.Read(ref _information);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Information)
            {
                Interlocked.Increment(ref _information);
            }
        }
    }
}
