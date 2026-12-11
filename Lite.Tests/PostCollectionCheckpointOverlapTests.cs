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
/// admits readers. A few writers run at the read level on purpose (the object usage chain, the Query Store backfill), so a transaction that has updated rows can be open when the CHECKPOINT starts, and DuckDB refuses a plain CHECKPOINT then
/// with "other write transactions active". The CHECKPOINT retries once and otherwise skips the round and says so at Info with a count.
///
/// <para>The open transaction here is held by a <see cref="ManualResetEventSlim"/>, so the overlap is the test's and not the machine's.</para>
///
/// <para>#11264: a DELETE or INSERT that is open and uncommitted does not make DuckDB refuse the CHECKPOINT, so it runs beside one. The
/// last test commits or rolls back that writer after the CHECKPOINT returned, reopens the store from its file and asserts the rows
/// exactly, which is what the #218 "Reached the end of the file" report would have broken.</para>
///
/// <para>Collection <c>CollectionResetGate</c>, like the other checkpoint classes: the read lock is held across both tries and the
/// checkpoint lock is the single upgradeable slot, so no class of another collection runs beside these. A collection that runs alone
/// also leaves the process-wide log buffer to the running test, which the assertions drain.</para>
/// </summary>
[Collection("CollectionResetGate")]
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
    /// Opens a transaction at the store's read level that has run <paramref name="statement"/> and holds it at the gate, then ends it
    /// with <paramref name="finish"/> (COMMIT or ROLLBACK). It runs on its own thread from the read lock to the release, because the
    /// lock is thread-affine.
    /// </summary>
    private Task ReadLevelWriteHeldOpenAsync(string statement, string finish, ManualResetEventSlim updated, ManualResetEventSlim gate) =>
        Task.Factory.StartNew(() =>
        {
            using var readLock = _duckDb!.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            connection.Open();
            using var begin = connection.CreateCommand();
            begin.CommandText = "BEGIN TRANSACTION";
            begin.ExecuteNonQuery();
            using var write = connection.CreateCommand();
            write.CommandText = statement;
            write.ExecuteNonQuery();
            updated.Set();
            gate.Wait();
            using var end = connection.CreateCommand();
            end.CommandText = finish;
            end.ExecuteNonQuery();
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private Task ReadLevelUpdateHeldOpenAsync(ManualResetEventSlim updated, ManualResetEventSlim gate) =>
        ReadLevelWriteHeldOpenAsync("UPDATE overlap_probe SET id = id + 100 WHERE id = 7", "ROLLBACK", updated, gate);

    [Fact]
    public async Task AReadLevelWriterOpenAcrossBothTries_SkipsTheRoundWithAnInfoLineAndACount_AndTheNextRoundRuns()
    {
        var collector = await OpenAsync();
        var updated = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var writer = ReadLevelUpdateHeldOpenAsync(updated, gate);
        try
        {
            await Task.Run(() => Assert.True(updated.Wait(TimeSpan.FromSeconds(30)), "the writer never opened its transaction"), TestContext.Current.CancellationToken);
            AppLogger.DrainBufferedLines();

            var ran = await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken);

            Assert.False(ran);
            Assert.Equal(1, collector.ConsecutiveSkippedCheckpoints);
            var line = Assert.Single(AppLogger.DrainBufferedLines(), l => l.Contains(SkipMarker, StringComparison.Ordinal));
            Assert.Contains("(1 skipped in a row)", line);
            Assert.Contains("The next round retries", line);
        }
        finally
        {
            gate.Set();
            await writer;
        }

        /* The writer's transaction is gone: the next round runs, and the count starts again. */
        Assert.True(await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken));
        Assert.Equal(0, collector.ConsecutiveSkippedCheckpoints);
    }

    [Fact]
    public async Task AReadLevelWriterThatFinishesBetweenTheTries_LetsTheRetryRun()
    {
        var collector = await OpenAsync();
        var updated = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var writer = ReadLevelUpdateHeldOpenAsync(updated, gate);
        await Task.Run(() => Assert.True(updated.Wait(TimeSpan.FromSeconds(30)), "the writer never opened its transaction"), TestContext.Current.CancellationToken);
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

        bool ran;
        try
        {
            ran = await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken);
        }
        finally
        {
            gate.Set();
            await writer;
        }

        Assert.True(ran);
        Assert.Equal(2, tries);
        Assert.Equal(0, collector.ConsecutiveSkippedCheckpoints);
        Assert.DoesNotContain(AppLogger.DrainBufferedLines(), l => l.Contains(SkipMarker, StringComparison.Ordinal));
    }

    /// <summary>
    /// #11264: no write lock keeps a read-level DELETE or INSERT out of the CHECKPOINT, and DuckDB runs the CHECKPOINT beside either
    /// while the transaction is open and uncommitted. The CHECKPOINT returns true, the writer then ends, and the store reopened from
    /// its file holds exactly the rows the writer's outcome calls for: none lost, none doubled, none brought back.
    /// </summary>
    [Theory]
    [InlineData("DELETE FROM overlap_probe WHERE id IN (3, 4)", "COMMIT", "0,1,2,5,6,7,8,9")]
    [InlineData("DELETE FROM overlap_probe WHERE id IN (3, 4)", "ROLLBACK", "0,1,2,3,4,5,6,7,8,9")]
    [InlineData("INSERT INTO overlap_probe VALUES (100), (101)", "COMMIT", "0,1,2,3,4,5,6,7,8,9,100,101")]
    [InlineData("INSERT INTO overlap_probe VALUES (100), (101)", "ROLLBACK", "0,1,2,3,4,5,6,7,8,9")]
    public async Task AnOpenReadLevelDeleteOrInsert_DoesNotStopTheCheckpoint_AndTheReopenedStoreHoldsExactlyTheCommittedRows(string statement, string finish, string expectedIds)
    {
        var collector = await OpenAsync();
        var opened = new ManualResetEventSlim();
        var gate = new ManualResetEventSlim();
        var writer = ReadLevelWriteHeldOpenAsync(statement, finish, opened, gate);
        try
        {
            await Task.Run(() => Assert.True(opened.Wait(TimeSpan.FromSeconds(30)), "the writer never opened its transaction"), TestContext.Current.CancellationToken);

            var ran = await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken);
            Assert.True(ran, "the CHECKPOINT did not run beside the open " + statement.Split(' ')[0]);
        }
        finally
        {
            gate.Set();
            await writer;
        }

        /* A CHECKPOINT after the writer ended folds its outcome into the file as well. */
        Assert.True(await Task.Run(() => collector.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), CancellationToken.None), TestContext.Current.CancellationToken));

        _duckDb!.Dispose();
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();

        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var select = connection.CreateCommand();
        select.CommandText = "SELECT id FROM overlap_probe ORDER BY id";
        var ids = new System.Collections.Generic.List<string>();
        using (var reader = await select.ExecuteReaderAsync(TestContext.Current.CancellationToken))
        {
            while (await reader.ReadAsync(TestContext.Current.CancellationToken))
            {
                ids.Add(Convert.ToInt32(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture).ToString(System.Globalization.CultureInfo.InvariantCulture));
            }
        }

        Assert.Equal(expectedIds, string.Join(",", ids));
    }
}
