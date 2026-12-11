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
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11264: the post-collection CHECKPOINT takes the store lock's upgradeable-read level, which keeps out every write-lock holder and
/// admits readers. A few writers run at the read level on purpose (the object usage chain, the old-findings DELETE, the Query Store
/// backfill), so a transaction that has deleted rows can be open when the CHECKPOINT starts, and DuckDB refuses a plain CHECKPOINT then
/// with "other write transactions active". The CHECKPOINT retries once and otherwise skips the round and says so at Info with a count.
///
/// <para>The open transaction here is held by a <see cref="ManualResetEventSlim"/>, so the overlap is the test's and not the machine's.</para>
///
/// <para>Collection <c>app-logger-statics</c>: the assertions drain the process-wide log buffer.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class PostCollectionCheckpointOverlapTests : IDisposable
{
    private const string SkipMarker = "Post-collection CHECKPOINT skipped";

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-checkpoint-overlap-tests-").FullName;
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<RemoteCollectorService> OpenAsync()
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var create = connection.CreateCommand();
            create.CommandText = "CREATE TABLE overlap_probe (id INTEGER); INSERT INTO overlap_probe SELECT range FROM range(10)";
            await create.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        return new RemoteCollectorService(_duckDb, new ServerManager(_dir), new ScheduleManager(_dir))
        {
            /* The wait is one second in the product. The writer here stays open through both tries, so a short one costs the test nothing. */
            CheckpointOverlapRetryDelay = TimeSpan.FromMilliseconds(10),
        };
    }

    /// <summary>
    /// Opens a transaction at the store's read level that has deleted rows and holds it at the gate. It runs on its own thread from the
    /// read lock to the release, because the lock is thread-affine.
    /// </summary>
    private Task ReadLevelDeleteHeldOpenAsync(ManualResetEventSlim deleted, ManualResetEventSlim gate) =>
        Task.Factory.StartNew(() =>
        {
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            connection.Open();
            using var begin = connection.CreateCommand();
            begin.CommandText = "BEGIN TRANSACTION";
            begin.ExecuteNonQuery();
            using var delete = connection.CreateCommand();
            delete.CommandText = "DELETE FROM overlap_probe WHERE id < 5";
            delete.ExecuteNonQuery();
            deleted.Set();
            gate.Wait();
            using var rollback = connection.CreateCommand();
            rollback.CommandText = "ROLLBACK";
            rollback.ExecuteNonQuery();
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    [Fact]
    public async Task AReadLevelWriterOpenAcrossBothTries_SkipsTheRoundWithAnInfoLineAndACount_AndTheNextRoundRuns()
    {
        var collector = await OpenAsync();
        var deleted = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var writer = ReadLevelDeleteHeldOpenAsync(deleted, gate);
        try
        {
            await Task.Run(() => Assert.True(deleted.Wait(TimeSpan.FromSeconds(30)), "the writer never opened its transaction"), TestContext.Current.CancellationToken);
            AppLogger.DrainBufferedLines();

            var ran = await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken);

            Assert.False(ran);
            Assert.Equal(1, collector.ConsecutiveSkippedCheckpoints);
            var line = Assert.Single(AppLogger.DrainBufferedLines().Where(l => l.Contains(SkipMarker, StringComparison.Ordinal)));
            Assert.Contains("(1 skipped in a row)", line);
            Assert.Contains("The next round retries", line);
        }
        finally
        {
            gate.Set();
        }

        await writer;

        /* The writer's transaction is gone: the next round runs, and the count starts again. */
        Assert.True(await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken));
        Assert.Equal(0, collector.ConsecutiveSkippedCheckpoints);
    }

    [Fact]
    public async Task AReadLevelWriterThatFinishesBetweenTheTries_LetsTheRetryRun()
    {
        var collector = await OpenAsync();
        var deleted = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var writer = ReadLevelDeleteHeldOpenAsync(deleted, gate);
        await Task.Run(() => Assert.True(deleted.Wait(TimeSpan.FromSeconds(30)), "the writer never opened its transaction"), TestContext.Current.CancellationToken);
        AppLogger.DrainBufferedLines();

        /* The first try fails with the writer still open. The seam of the second try, which runs inside that try's hold and before its
           statement, releases the writer and waits until its transaction is gone, so the retry finds nothing open and has to succeed. */
        var tries = 0;
        collector.InsideCheckpointHoldForTests = () =>
        {
            if (Interlocked.Increment(ref tries) == 2)
            {
                gate.Set();
                writer.Wait(TimeSpan.FromSeconds(30));
            }
        };

        var ran = await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken);

        Assert.True(ran);
        Assert.Equal(2, tries);
        Assert.Equal(0, collector.ConsecutiveSkippedCheckpoints);
        Assert.Empty(AppLogger.DrainBufferedLines().Where(l => l.Contains(SkipMarker, StringComparison.Ordinal)));
    }
}
