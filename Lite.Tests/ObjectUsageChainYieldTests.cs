/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12738: a writer that polls for the lock (the post-collection CHECKPOINT, the database-state pass) is not a waiting writer to the lock,
/// so it lands between a chain pass's read-lock holds only when the pass yields to it. A polling writer held off by another reader takes
/// the lock at a yield, and the chain the pass builds is the chain of a pass with no writer.
/// </summary>
/* The lock is process wide and its polling-writer counts are static, so the class runs with no other class beside it. */
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class ObjectUsageChainYieldTests : IDisposable
{
    private const int ServerId = 4242;
    private const string Database = "Sales";
    private const int Snapshots = 6;
    private const string TableEnd = "====";
    private static readonly DateTime Now = ObjectUsageChainHistory.Now;

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public ObjectUsageChainYieldTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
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
        catch (IOException)
        {
            /* Best-effort cleanup */
        }
    }

    /// <summary>The newest <see cref="Snapshots"/> days of the shared history, one snapshot a day.</summary>
    private async Task SeedAsync()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var rows = ObjectUsageChainHistory.Generate().Where(r => r.CollectionTime >= ObjectUsageChainHistory.Day(Snapshots - 1)).ToList();
        Assert.Equal(Snapshots, rows.Select(r => r.CollectionTime).Distinct().Count());
        await ObjectUsageChainHistory.SeedAsync(_duckDb, ServerId, "YieldSrv", Database, rows);
    }

    private async Task<string> ChainAsync()
    {
        var token = TestContext.Current.CancellationToken;
        var text = new StringBuilder();
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        foreach (var sql in new[]
        {
            "SELECT * EXCLUDE (built_at) FROM object_usage_snapshots ORDER BY ALL",
            "SELECT * FROM object_usage_deltas ORDER BY ALL",
            "SELECT * FROM object_usage_runs ORDER BY ALL",
        })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            using var reader = await cmd.ExecuteReaderAsync(token);
            while (await reader.ReadAsync(token))
            {
                for (var i = 0; i < reader.FieldCount; i++)
                {
                    text.Append(Convert.ToString(reader.GetValue(i), CultureInfo.InvariantCulture)).Append('|');
                }

                text.AppendLine();
            }

            text.AppendLine(TableEnd);
        }

        return text.ToString();
    }

    private async Task ClearChainAsync()
    {
        using var writeLock = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(10));
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        foreach (var table in new[] { "object_usage_deltas", "object_usage_snapshots", "object_usage_runs" })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "DELETE FROM " + table;
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    /// <summary>
    /// A poll clock that never times out: a writer asks again when the pass's yield raises its wake, or at once when the yield is already
    /// counted. <paramref name="asked"/> shows the writer queued after a failed ask, and <paramref name="onYield"/> runs once, before the
    /// writer's next ask, so that ask finds the lock free.
    /// </summary>
    private sealed class WakeOnlyPollClock(Func<bool> yielded, Action onYield, Task stop, Action asked) : IWritePollClock
    {
        private bool _released;

        public long NowTicks() => 0;

        public void WaitForWakeOrTime(Task wake, TimeSpan duration)
        {
            asked();
            if (_released || !yielded())
            {
                Task.WaitAny(new[] { wake, stop }, TimeSpan.FromSeconds(30));
            }

            if (!_released && yielded())
            {
                _released = true;
                onYield();
            }
        }
    }

    /// <summary>Another reader's hold and a writer on a thread of its own: the hold fails the writer's first ask, so the writer is polling.</summary>
    private sealed class PollingWriterRig(DuckDbInitializer store)
    {
        private static readonly TimeSpan Hang = TimeSpan.FromSeconds(30);
        private readonly ManualResetEventSlim _writerAsked = new(false);
        private readonly ManualResetEventSlim _otherHeld = new(false);
        private readonly ManualResetEventSlim _otherRelease = new(false);
        private readonly ManualResetEventSlim _writerHeld = new(false);
        private readonly TaskCompletionSource _stop = new();
        private Thread? _otherReader;
        private Thread? _writer;

        internal Exception? WriterFailure { get; private set; }

        internal Task Stop => _stop.Task;

        internal void StartWriterBehindAnotherReader()
        {
            _otherReader = new Thread(() =>
            {
                using (store.AcquireReadLock())
                {
                    _otherHeld.Set();
                    _otherRelease.Wait(Hang);
                }
            }) { IsBackground = true };
            _otherReader.Start();
            if (!_otherHeld.Wait(Hang))
            {
                throw new TimeoutException("the other reader never took the read lock");
            }

            _writer = new Thread(() =>
            {
                try
                {
                    using (store.AcquireWriteLock(Hang))
                    {
                        _writerHeld.Set();
                    }
                }
                catch (Exception ex)
                {
                    WriterFailure = ex;
                }
            }) { IsBackground = true };
            _writer.Start();
            if (!_writerAsked.Wait(Hang))
            {
                throw new TimeoutException("the writer never asked for the lock");
            }
        }

        /// <summary>Raised by the poll clock when the writer's ask has failed and it is about to wait.</summary>
        internal void WriterAsked() => _writerAsked.Set();

        internal bool WriterHoldsTheLock() => _writerHeld.Wait(Hang);

        internal void ReleaseOtherReader()
        {
            _otherRelease.Set();
            _otherReader?.Join(Hang);
        }

        internal void Finish()
        {
            _stop.TrySetResult();
            ReleaseOtherReader();
            _writer?.Join(Hang);
        }
    }

    /// <summary>
    /// One pass with a writer that polls from the start and never gets the lock: another reader holds it for the whole pass, so every yield
    /// of the pass finds the writer polling. The yield's wait is cut short so the pass does not spend its bound at each one.
    /// </summary>
    private async Task<(int Built, int Yields)> BuildWithAWriterThatNeverGetsTheLockAsync(int groupRowLimit = ObjectUsageChainBuilder.MaxGroupRows)
    {
        var store = _duckDb;
        var yieldsBefore = store.PollingWriterYieldCountForTests;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > yieldsBefore, () => { }, rig.Stop, rig.WriterAsked);
        var shippedBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromMilliseconds(5);
        try
        {
            rig.StartWriterBehindAnotherReader();
            var builder = new ObjectUsageChainBuilder(store, () => Now) { GroupRowLimit = groupRowLimit };
            var built = await builder.BuildPassAsync(int.MaxValue, TestContext.Current.CancellationToken);
            return (built, store.PollingWriterYieldCountForTests - yieldsBefore);
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedBound;
            rig.Finish();
        }
    }

    /// <summary>
    /// A writer already polling when a step ends (held off by another reader until the pass's yield wakes it) holds the lock before the
    /// next step ends. Without the yield nothing wakes the writer while the pass runs, so it is still polling at the next step.
    /// </summary>
    [Fact]
    public async Task AWriterPollingWhenAStepEnds_GetsTheLockBeforeTheNextStepEnds()
    {
        await SeedAsync();
        var store = _duckDb;
        store.WriteLockParkTail = DuckDbInitializer.DefaultWriteLockParkTail;
        store.NotesNoMeasuredReadHoldForTests = true;
        var rig = new PollingWriterRig(store);
        store.WritePollClockForTests = new WakeOnlyPollClock(() => store.PollingWriterYieldCountForTests > 0, rig.ReleaseOtherReader, rig.Stop, rig.WriterAsked);
        var completed = 0;
        var yields = -1;
        var heldBeforeNextStep = false;
        var builder = new ObjectUsageChainBuilder(store, () => Now)
        {
            StepCompletedForTests = _ =>
            {
                completed++;
                if (completed == 1)
                {
                    rig.StartWriterBehindAnotherReader();
                }
                else if (completed == 2)
                {
                    yields = store.PollingWriterYieldCountForTests;
                    heldBeforeNextStep = yields > 0 && rig.WriterHoldsTheLock();
                }

                return Task.CompletedTask;
            },
        };

        /* The writer polls on the virtual clock, so the yield's real-time bound is raised to outlast it (DuckDbInitializer's yield bound). */
        var shippedBound = DuckDbInitializer.PollingWriterYieldBoundForTests;
        DuckDbInitializer.PollingWriterYieldBoundForTests = TimeSpan.FromSeconds(30);
        int built;
        try
        {
            built = await builder.BuildPassAsync(int.MaxValue, TestContext.Current.CancellationToken);
        }
        finally
        {
            DuckDbInitializer.PollingWriterYieldBoundForTests = shippedBound;
            rig.Finish();
        }

        Assert.Null(rig.WriterFailure);
        Assert.Equal(Snapshots, built);
        Assert.True(yields > 0, "the pass did not yield to the writer that was polling when its step ended");
        Assert.True(heldBeforeNextStep, "the writer did not hold the lock before the next step ended");
    }

    /// <summary>The yields only open gaps: the chain a pass builds while a writer polls is the chain of a pass with no writer.</summary>
    [Fact]
    public async Task APassThatYieldsToAPollingWriter_BuildsTheChainOfAPassWithNoWriter()
    {
        await SeedAsync();
        var noWriterBuilt = await new ObjectUsageChainBuilder(_duckDb, () => Now).BuildPassAsync(int.MaxValue, TestContext.Current.CancellationToken);
        var noWriterChain = await ChainAsync();
        Assert.Equal(Snapshots, noWriterBuilt);
        Assert.Equal(3, noWriterChain.Split(TableEnd).Count(table => table.Contains('|')));
        await ClearChainAsync();

        var (built, yields) = await BuildWithAWriterThatNeverGetsTheLockAsync();

        Assert.True(yields > 0, "the pass did not yield to the polling writer, so it proves nothing about the chain a yielding pass builds");
        Assert.Equal(Snapshots, built);
        Assert.Equal(noWriterChain, await ChainAsync());
    }

    /// <summary>The step's write and the chain count of every step are two holds and each group's raw read is one (#14041), and each is followed by a yield.</summary>
    [Fact]
    public async Task APassWithAPollingWriterInTheWay_YieldsAtLeastOncePerHoldOfEveryStep()
    {
        await SeedAsync();

        var (built, yields) = await BuildWithAWriterThatNeverGetsTheLockAsync();

        Assert.Equal(Snapshots, built);
        var groups = (Snapshots + ObjectUsageChainBuilder.MaxGroupSnapshots - 1) / ObjectUsageChainBuilder.MaxGroupSnapshots;
        Assert.True(yields >= (2 * Snapshots) + groups, $"the pass yielded {yields} times for {Snapshots} steps of two holds each and {groups} raw reads");

        /* The same pass with one raw read per snapshot differs only in its raw reads, so the difference counts the yields that follow them. */
        await ClearChainAsync();
        var (singleBuilt, singleYields) = await BuildWithAWriterThatNeverGetsTheLockAsync(groupRowLimit: 1);

        Assert.Equal(Snapshots, singleBuilt);
        Assert.Equal(Snapshots - groups, singleYields - yields);
    }

    /// <summary>The yield returns at once when no writer polls, so a pass with no writer waiting waits for nothing between its holds.</summary>
    [Fact]
    public async Task APassWithNoWriterWaiting_WaitsForNothingBetweenItsHolds()
    {
        await SeedAsync();

        var built = await new ObjectUsageChainBuilder(_duckDb, () => Now).BuildPassAsync(int.MaxValue, TestContext.Current.CancellationToken);

        Assert.Equal(Snapshots, built);
        Assert.Equal(0, _duckDb.PollingWriterYieldCountForTests);
    }
}
