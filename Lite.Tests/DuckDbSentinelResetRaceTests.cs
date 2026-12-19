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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #4343: ten <c>RemoteCollectorService</c>/<c>DeltaCalculator</c> call sites open a transient DuckDB
/// connection with no lock at all, so with the sentinel live (#4262) one of those connections can attach
/// to an instance <see cref="DuckDbInitializer.ResetDatabaseAsync"/> is tearing down mid-reset. Every site
/// now takes the read or write lock first. These tests exercise the two shapes the review round asked for
/// that #4339's first pass left undone: a real collection-cycle write racing a real reset, and the
/// thread-pool retry branch <c>OpenDatabaseAsync</c> takes on a transient file lock.
/// </summary>
[Collection("CollectionResetGate")]
public class DuckDbSentinelResetRaceTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public DuckDbSentinelResetRaceTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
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

    /// <summary>Exposes the runner's protected state accessors — the same seam <c>CollectorStateStoreTests</c>
    /// uses — so these tests drive the real <see cref="RemoteCollectorService.SaveCollectorStateAsync"/> and
    /// <see cref="RemoteCollectorService.GetCollectorStateAsync"/> rather than a stand-in that merely copies
    /// their lock-and-connect shape.</summary>
    private sealed class CollectorStateAccess(DuckDbInitializer duckDb)
        : RemoteCollectorService(duckDb, serverManager: null!, scheduleManager: null!)
    {
        public Task SaveAsync(int serverId, string collector, IReadOnlyDictionary<string, string> state) =>
            SaveCollectorStateAsync(serverId, collector, state, CancellationToken.None);

        public Task<Dictionary<string, string>> LoadAsync(int serverId, string collector) =>
            GetCollectorStateAsync(serverId, collector, CancellationToken.None);
    }

    /// <summary>How long the test waits for the racing write to put its first row in the table before it fails
    /// the run. The write takes its lock and writes that row within milliseconds of starting, so this is a hang
    /// bound only.</summary>
    private static readonly TimeSpan WriteStartGuard = TimeSpan.FromSeconds(30);

    private static long RacerRowCount(DuckDB.NET.Data.DuckDBConnection connection)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = "SELECT COUNT(*) FROM collector_state WHERE collector_name = 'racer'";
        return Convert.ToInt64(cmd.ExecuteScalar());
    }

    /// <summary>
    /// #4343's core claim for the collection-write sites: a reset that starts while a collection-cycle
    /// write holds its connection must wait for it rather than race it, and the next cycle's write must
    /// land in the file the reset actually produced.
    ///
    /// <para><b>Why the reset starts on a signal, not after a delay (#12125).</b> The exclusivity of
    /// <see cref="ReaderWriterLockSlim"/> serializes <see cref="RemoteCollectorService.SaveCollectorStateAsync"/>
    /// and <see cref="DuckDbInitializer.ResetDatabaseAsync"/> (both take <c>s_dbLock</c>), but it does not choose
    /// which one goes first. This test's claim is about the order write first, reset second, so the reset must
    /// not start until the write has provably begun. A fixed 25 ms head start did not prove that: a loaded runner
    /// can take longer than that to run the write's first line, the reset then took the lock first, and the whole
    /// write landed in the fresh file afterwards (the "found 1000 key(s)" failure). The test now waits until the
    /// write's first row is visible from a second, lock-free connection. A row exists only after the write took its
    /// lock (the fixed shape), opened its connection and ran a statement, so the reset starts while the
    /// write still holds its connection whatever the runner's speed. The 1,000-entry state dict keeps the write in
    /// its loop for a real slice of wall-clock time, which is what lets the BROKEN shape (the write with no lock at
    /// all) still have its connection open when the reset's <c>ReleaseSentinel()</c>/<c>File.Delete</c> runs, the
    /// exact precondition #4343 exists to make safe. Reverting <c>SaveCollectorStateAsync</c>'s
    /// <c>AcquireWriteLock()</c> call turns this test red.</para>
    /// </summary>
    [Fact]
    public async Task ResetDatabaseAsync_StartingWhileACollectionCycleWriteHoldsItsConnection_WaitsAndTheNextWriteLandsInTheNewFile()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeAsync();
        var writer = new CollectorStateAccess(initializer);

        /* Big enough that the upsert loop's connection stays open for a real slice of wall-clock time —
           the fixed shape does not need this width (the lock makes the order exact either way), but the
           broken shape does, to make the race land inside the still-open connection's window.

           The loop holds the process-wide write lock for its whole length, about 3 ms per key, so every other
           test's database read queues behind it: at 4,000 keys that was a 12 s hold on a laptop and the longest
           single one in the suite (#5208). 1,000 keys hold it for about 3 s. Measured with the write lock
           removed from SaveCollectorStateAsync (the broken shape), this test fails every time at 1,000 keys, and
           at 400 and at 150 (three runs each), so 1,000 keeps a wide margin over the window the race needs. */
        var racingState = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = 0; i < 1000; i++)
            racingState[$"key_{i}"] = $"value_{i}";

        var writeTask = Task.Run(async () => { await Task.Delay(300); await writer.SaveAsync(serverId: 1, "racer", racingState); });

        /* The reset starts only once the write is inside its loop with its connection open (#12125). The poll
           reads through a connection of its own that takes no lock, so it neither waits behind the writer's
           lock nor takes part in it, and it is closed again before the reset runs: an open connection here
           would keep the instance alive across the reset's file delete, which is the thing under test. The
           guard bounds a write that never starts, it is not a wait the test relies on. */
        using (var probe = initializer.CreateConnection())
        {
            probe.Open();
            Assert.True(
                SpinWait.SpinUntil(() => RacerRowCount(probe) > 0, WriteStartGuard),
                "The collection-cycle write never wrote its first row, so the reset was not started against it.");
        }

        var resetTask = Task.Run(() => initializer.ResetDatabaseAsync());

        await Task.WhenAll(writeTask, resetTask);

        /* The racer started first and (fixed shape) holds the write lock for its whole loop, so the reset
           can only run after it releases — the racer's state must not have survived into the fresh table.
           A reset that ran WHILE the racer's connection was still open (broken shape) can instead leave the
           racer's row sitting in the reinitialized database (attached to the same live handle) or throw
           partway through the loop and leave the store in whatever partial state that produced. */
        var racerState = await writer.LoadAsync(1, "racer");
        Assert.True(racerState.Count == 0,
            $"Expected the racer's pre-reset state to be gone after ResetDatabaseAsync, found {racerState.Count} key(s) — " +
            "the reset did not wait for the collection-cycle write that held the connection.");

        /* The next cycle's write, issued only once the race has settled, must land in the file the
           sentinel is now actually serving. */
        await writer.SaveAsync(serverId: 2, "after-reset", new Dictionary<string, string> { ["k"] = "v" });
        var readBack = await writer.LoadAsync(2, "after-reset");
        Assert.True(readBack.TryGetValue("k", out var value) && value == "v",
            "The write issued after ResetDatabaseAsync settled did not land in the new file.");

        initializer.Dispose();
    }

    [Fact]
    public async Task TempOldShapeWithALateWriter()
    {
        using var initializer = new DuckDbInitializer(_dbPath);
        await initializer.InitializeAsync();
        var writer = new CollectorStateAccess(initializer);
        var racingState = new Dictionary<string, string>(StringComparer.Ordinal);
        for (var i = 0; i < 1000; i++)
            racingState[$"key_{i}"] = $"value_{i}";

        var writeTask = Task.Run(async () => { await Task.Delay(300); await writer.SaveAsync(serverId: 1, "racer", racingState); });
        await Task.Delay(25);
        var resetTask = Task.Run(() => initializer.ResetDatabaseAsync());
        await Task.WhenAll(writeTask, resetTask);

        var racerState = await writer.LoadAsync(1, "racer");
        Assert.True(racerState.Count == 0, $"OLD SHAPE LATE WRITER: found {racerState.Count} key(s)");
        initializer.Dispose();
    }

    /// <summary>
    /// The thread-pool retry branch round 1 asked for: <c>OpenDatabaseAsync</c> retries a transient DuckDB
    /// open failure with a blocking <c>Thread.Sleep</c>, not <c>await Task.Delay</c> (#4262 round 1 finding
    /// 4), specifically so the retry loop keeps the SAME thread identity across every attempt even with no
    /// <c>SynchronizationContext</c> to pin it — the shape <c>Task.Run</c> produces. A real Windows
    /// sharing violation (<see cref="FileShare.None"/>, proven to conflict with any other opener regardless
    /// of the other opener's own requested share mode by this file's sibling class's own
    /// <c>InitializeAsync_WithPendingSchemaMigration_MigratesThenOpensSentinel</c>) forces the retry branch
    /// for real, rather than asserting against a mocked exception.
    /// </summary>
    [Fact]
    public async Task InitializeAsync_TransientSharingViolationOnThreadPoolThread_RetriesAndReleasesTheWriteLock()
    {
        using var seed = new DuckDbInitializer(_dbPath);
        await seed.InitializeAsync();
        seed.Dispose();

        var blocker = File.Open(_dbPath, FileMode.Open, FileAccess.Read, FileShare.None);
        try
        {
            using var initializer = new DuckDbInitializer(_dbPath);

            /* Task.Run: no SynchronizationContext, exactly the shape the Thread.Sleep-not-Task.Delay
               comment on OpenDatabaseAsync is about. */
            var initTask = Task.Run(() => initializer.InitializeAsync());

            /* Past the retry loop's 1s Thread.Sleep, so at least one retry attempt runs while the file is
               still locked and a later one finds it free — proving the loop, not just a lucky first
               attempt. */
            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            blocker.Dispose();

            await initTask;

            /* Proves the write lock InitializeAsync took on the thread-pool thread was released by the
               SAME thread that entered it, not leaked on a stranded thread identity (#2463) — a leaked
               lock would make this throw TimeoutException instead of returning immediately. */
            using (initializer.AcquireWriteLock(TimeSpan.FromSeconds(2)))
            {
            }

            initializer.Dispose();
        }
        finally
        {
            blocker.Dispose();
        }
    }
}
