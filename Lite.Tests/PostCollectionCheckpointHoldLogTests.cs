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
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11264: the CHECKPOINT after a collection round holds the store's write lock (#12041), and every store read and write waits behind it. A hold of
/// <see cref="RemoteCollectorService.CheckpointHoldLogThreshold"/> or longer writes one line with the hold and the lock wait, so a field log
/// says how long a reader or writer could have waited. The clock is a scripted <see cref="TimeProvider"/> that hands out the instants the test chose,
/// so no assertion reads a measured time and the outcome does not depend on how fast the machine is.
///
/// <para>Collection <c>app-logger-statics</c>: the assertions drain the process-wide log buffer.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class PostCollectionCheckpointHoldLogTests : IDisposable
{
    private const string LineMarker = "Post-collection CHECKPOINT held";

    private readonly string _dir = Directory.CreateTempSubdirectory("pm-lite-checkpoint-hold-log-tests-").FullName;
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    /// <summary>Hands out the given instants in order, one per call, at 1000 ticks a second so one tick is one millisecond.</summary>
    private sealed class ScriptedClock : TimeProvider
    {
        private readonly Queue<long> _instants;

        public ScriptedClock(params long[] instants) => _instants = new Queue<long>(instants);

        public override long TimestampFrequency => 1000;

        public override long GetTimestamp() => _instants.Dequeue();
    }

    private async Task<List<string>> RunCheckpointAsync(long lockWaitMs, long holdMs)
    {
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "pm.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        var service = new RemoteCollectorService(_duckDb, new ServerManager(_dir), new ScheduleManager(_dir))
        {
            /* The wait starts at 0, the lock is taken at lockWaitMs, and the CHECKPOINT ends holdMs later. */
            CheckpointClockForTests = new ScriptedClock(0, lockWaitMs, lockWaitMs + holdMs),
        };
        AppLogger.DrainBufferedLines();

        Assert.True(await service.RunPostCollectionCheckpointAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));

        return AppLogger.DrainBufferedLines().Where(l => l.Contains(LineMarker, StringComparison.Ordinal)).ToList();
    }

    [Fact]
    public async Task AHoldAtTheThreshold_LogsTheHoldAndTheLockWait()
    {
        var threshold = (long)RemoteCollectorService.CheckpointHoldLogThreshold.TotalMilliseconds;

        var line = Assert.Single(await RunCheckpointAsync(lockWaitMs: 40, holdMs: threshold));

        Assert.Contains($"write lock for {threshold} ms after waiting 40 ms", line);
        Assert.Contains("Store reads and writes wait for the hold", line);
    }

    [Fact]
    public async Task ALockWaitPastASecond_LogsTheLineWithTheHoldersItQueuedBehind_WhateverTheHold()
    {
        /* A read hold registered five minutes ago sorts ahead of any hold another test class has open. */
        var fiveMinutes = 5 * 60 * TimeProvider.System.TimestampFrequency;
        var holder = StoreLockHolders.Register("ReadForTest", "FakeReader.cs", write: false, TimeProvider.System.GetTimestamp() - fiveMinutes);
        try
        {
            var line = Assert.Single(await RunCheckpointAsync(lockWaitMs: 1500, holdMs: 10));

            Assert.Contains(StoreLockHolders.Name("ReadForTest", "FakeReader.cs"), line);
        }
        finally
        {
            StoreLockHolders.Unregister(holder);
        }
    }

    [Fact]
    public async Task AHoldUnderTheThreshold_LogsNothing()
    {
        var threshold = (long)RemoteCollectorService.CheckpointHoldLogThreshold.TotalMilliseconds;

        Assert.Empty(await RunCheckpointAsync(lockWaitMs: 40, holdMs: threshold - 1));
    }
}
