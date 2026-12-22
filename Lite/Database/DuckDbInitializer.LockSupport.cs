using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

public partial class DuckDbInitializer
{
    /* Test seam (#4720): whether the calling thread holds the write lock. It is per thread, so a test reads it
       from inside the code under test (see OnArchiveViewRebuildForTests), not from a thread of its own. */
    internal static bool IsWriteLockHeldForTests => s_dbLock.IsWriteLockHeld;

    /* Test seam (#9994): whether the calling thread holds the read lock, read from inside the code under test as the one above is. */
    internal static bool IsReadLockHeldForTests => s_dbLock.IsReadLockHeld;

    /* Test seam (#5371): how many threads are parked waiting for a read lock right now. A test that holds the write lock reads it
       to know a read has reached the lock wait, instead of sleeping and hoping the pool started it. */
    internal static int WaitingReadCountForTests => s_dbLock.WaitingReadCount;

    /* Test seam (#5691): how many threads are parked waiting for the write lock right now. A test that queues a writer while
       a read hold is open reads it to know the writer has reached the lock wait before the hold ends. */
    internal static int WaitingWriteCountForTests => s_dbLock.WaitingWriteCount;

    /* Test seam (#7256): how many budgeted writers are between asking for the write lock and holding it, polling or parked.
       The lock's own waiting-writer count sees a parked writer only, and a budgeted writer polls for most of its budget. */
    internal static int PendingWriteCountForTests => s_dbLock.WaitingWriteCount + Volatile.Read(ref s_pollingWriters);

    /// <summary>
    /// A signal that completes the task every waiter holds at the moment of <see cref="CompleteAndRenew"/> and gives the next waiter a new one, so a
    /// waiter that takes <see cref="Upcoming"/> before it checks its condition cannot miss a raise that follows the check.
    /// </summary>
    private sealed class PollSignal
    {
        private TaskCompletionSource _current = New();

        public Task Upcoming => Volatile.Read(ref _current).Task;

        public void CompleteAndRenew() => Interlocked.Exchange(ref _current, New()).TrySetResult();

        private static TaskCompletionSource New() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class StopwatchPollClock : IWritePollClock
    {
        public long NowTicks() => Stopwatch.GetTimestamp();

        public void WaitForWakeOrTime(Task wake, TimeSpan duration) => wake.Wait(duration);
    }

    /* #10673 test seam: how many times a read of this initializer waited for a polling writer. A read with no writer polling waits for none. */
    internal int PollingWriterYieldCountForTests => Volatile.Read(ref _pollingWriterYields);

    /* Test seam (#8490): this initializer's own budgeted writers between asking for the write lock and holding it, by mode:
       polling with no queue position, or parked as a waiting writer. Per instance, unlike PendingWriteCountForTests, so a test
       reads its own writers whatever the other initializers in the process are doing. */
    internal int PollingWriterCountForTests => Volatile.Read(ref _pollingWriters);

    internal int ParkedWriterCountForTests => Volatile.Read(ref _parkedWriters);

    /* Test seam (#9994): runs on the budgeted writer's own thread as it becomes a parked writer, after it is counted in
       ParkedWriterCountForTests and before it waits for the lock. A test waits on what it signals rather than sampling the count,
       which is above zero only for the length of the tail, a window a starved sampler can miss. Null in the product. */
    internal Action? WriterParkedForTests { get; set; }

    /* Test seam (#8490): this initializer's own readers between asking for the read lock and holding it. Per instance, unlike
       WaitingReadCountForTests, for the same reason as the writer counts above. */
    internal int WaitingReaderCountForTests => Volatile.Read(ref _waitingReaders);

    /// <summary>True while a writer of this initializer polls or parks for the write lock (#12565).</summary>
    internal bool WriterIsWaiting =>
        Volatile.Read(ref _pollingWriters) > 0 || Volatile.Read(ref _parkedWriters) > 0 || Volatile.Read(ref _blockedWriters) > 0;

    private static long ToTimestampTicks(TimeSpan duration) => (long)(duration.TotalSeconds * Stopwatch.Frequency);

    /* Two counter reads: all a read with no writer waiting pays. The parking count is raised before the polling count drops, so a writer
       moving from one to the other is never missed. */
    private static bool AWriterIsPollingOrParking() =>
        Volatile.Read(ref s_pollingWriters) > 0 || Volatile.Read(ref s_parkingWriters) > 0;

    /// <summary>
    /// #10673: a split read calls this between releasing its read lock and asking for the next hold. A read that re-asks
    /// within a millisecond leaves a polling writer no gap, and the writer parks past its budget. With a writer polling or
    /// parking this waits until it holds the lock or its park returned, bounded by the token or
    /// <see cref="PollingWriterYieldBoundForTests"/>.
    /// </summary>
    internal async Task YieldToPollingWriterAsync(CancellationToken cancellationToken)
    {
        if (!AWriterIsPollingOrParking())
        {
            return;
        }

        Interlocked.Increment(ref _pollingWriterYields);
        s_writerWake.CompleteAndRenew();
        var give = Stopwatch.GetTimestamp() + ToTimestampTicks(PollingWriterYieldBoundForTests);
        while (AWriterIsPollingOrParking())
        {
            /* Taken before the count is read again, so a writer that leaves between the two ends the wait. */
            var ended = s_pollEnded.Upcoming;
            if (!AWriterIsPollingOrParking())
            {
                return;
            }

            var left = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), give);
            if (left <= TimeSpan.Zero)
            {
                return;
            }

            try
            {
                await ended.WaitAsync(left, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// #9196: the tail a budgeted writer parks for. The longer of <see cref="WriteLockParkTail"/> and
    /// <see cref="ReadHoldTailFactor"/> times the longest read hold seen within <see cref="ReadHoldMemory"/>, capped at
    /// <see cref="MaxAdaptiveTailShare"/> of the budget so the writer still polls first (#7256).
    /// A hold longer than the cap is ignored: it cannot be outwaited inside the budget and would only hold tab reads back.
    /// </summary>
    internal TimeSpan EffectiveWriteLockParkTail(TimeSpan timeout)
    {
        var configured = ConfiguredWriteLockParkTail(timeout);
        var cap = timeout * MaxAdaptiveTailShare;
        var longest = LongestRecentReadHoldWithin(cap);
        if (longest <= TimeSpan.Zero)
        {
            return configured;
        }

        var wanted = longest * ReadHoldTailFactor;
        var adaptive = wanted < cap ? wanted : cap;
        return adaptive > configured ? adaptive : configured;
    }

    /// <summary>
    /// The least tail a budgeted writer parks for: <see cref="WriteLockParkTail"/>, or the whole budget when shorter.
    /// No read hold moves it, so a writer still polling when a hold ends has at least this much budget left (#10330).
    /// </summary>
    internal TimeSpan ConfiguredWriteLockParkTail(TimeSpan timeout) => WriteLockParkTail < timeout ? WriteLockParkTail : timeout;

    /// <summary>
    /// Whether this initializer's read locks note no measured hold time on release (#10330). A test that notes holds
    /// itself with <see cref="RecordReadHold"/> sets it, so the park tail follows only the times it gives.
    /// </summary>
    internal bool NotesNoMeasuredReadHoldForTests { get; set; }

    /// <summary>
    /// Notes how long a read lock was held, in a ring of the last <see cref="ReadHoldRingSize"/> holds. Called when a read
    /// lock is released: one lock and one slot write, no allocation.
    /// </summary>
    internal void RecordReadHold(TimeSpan held)
    {
        var ticks = ToTimestampTicks(held);
        if (ticks <= 0)
        {
            return;
        }

        var now = Stopwatch.GetTimestamp();
        lock (_readHoldLock)
        {
            _readHoldTicks[_readHoldNext] = ticks;
            _readHoldSeenAt[_readHoldNext] = now;
            _readHoldNext = (_readHoldNext + 1) % ReadHoldRingSize;
        }
    }

    /// <summary>The longest hold within <see cref="ReadHoldMemory"/> that is no longer than <paramref name="cap"/>, or zero.</summary>
    private TimeSpan LongestRecentReadHoldWithin(TimeSpan cap)
    {
        var capTicks = ToTimestampTicks(cap);
        var memoryTicks = ToTimestampTicks(ReadHoldMemory);
        var now = Stopwatch.GetTimestamp();
        long longest = 0;
        lock (_readHoldLock)
        {
            for (var i = 0; i < ReadHoldRingSize; i++)
            {
                var ticks = _readHoldTicks[i];
                if (ticks > longest && ticks <= capTicks && now - _readHoldSeenAt[i] < memoryTicks)
                {
                    longest = ticks;
                }
            }
        }

        return longest == 0 ? TimeSpan.Zero : Stopwatch.GetElapsedTime(0, longest);
    }

    private sealed class NoOpDisposable : IDisposable
    {
        public static readonly NoOpDisposable Instance = new();
        public void Dispose() { }
    }

    /// <summary>
    /// Releases the lock entry its constructor was handed.
    /// <para>Thread affinity is a latent hazard (#2463): <c>ExitReadLock</c> throws <see cref="SynchronizationLockException"/>
    /// on a thread that did not enter, and these locks are held across <c>await</c>. It holds because DuckDB.NET 1.5.5's
    /// async methods complete synchronously. <c>DuckDbLockModelTests.DuckDbAsyncStillCompletesOnTheCallingThread</c> is the
    /// tripwire after a driver bump.</para>
    /// <para>Do not add an <c>IsReadLockHeld</c> guard: on the wrong thread it is false, the exit is skipped and the entry
    /// is held forever, which wedges every maintenance operation. The loud exception is the better failure.</para>
    /// </summary>
    private sealed class LockReleaser : IDisposable
    {
        private readonly ReaderWriterLockSlim _lock;
        private readonly bool _write;
        private readonly long _holdId;
        private readonly long _acquiredAt = Stopwatch.GetTimestamp();
        private readonly TimeSpan _warnAfter;
        private readonly DuckDbInitializer? _readOwner;
        private bool _disposed;

        public LockReleaser(ReaderWriterLockSlim rwLock, bool write, long holdId, TimeSpan warnAfter = default, DuckDbInitializer? readOwner = null)
        {
            _lock = rwLock;
            _write = write;
            _holdId = holdId;
            _warnAfter = warnAfter;
            _readOwner = readOwner;
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            /* #5731: write holds only, so a read pays one timestamp and nothing else. Logged before the release so
               the registry still names the holder, and guarded because Dispose must never throw past the unlock. */
            if (_write && _warnAfter > TimeSpan.Zero)
            {
                try
                {
                    var held = Stopwatch.GetElapsedTime(_acquiredAt);
                    if (held > _warnAfter)
                    {
                        AppLogger.Warn("DuckDb", string.Create(CultureInfo.InvariantCulture,
                            $"{StoreLockHolders.HolderName(_holdId)} held the local database write lock for {held.TotalSeconds:0.#} s (warns past {_warnAfter.TotalSeconds:0.#} s); collectors were held off for that long (#5731)"));
                    }
                }
                catch (Exception)
                {
                    /* The warning is measurement only. */
                }
            }
            /* #12779: the MCP call's tally keeps its longest read hold. */
            if (!_write) ReadLockWaitTally.Current?.RecordHold(Stopwatch.GetElapsedTime(_acquiredAt));
            /* #9196: how long reads hold the lock sets how long a budgeted writer must park to get past one in flight. */
            if (_readOwner is { NotesNoMeasuredReadHoldForTests: false } owner) owner.RecordReadHold(Stopwatch.GetElapsedTime(_acquiredAt));
            StoreLockHolders.Unregister(_holdId);
            if (_write) _lock.ExitWriteLock();
            else _lock.ExitReadLock();
        }
    }
}
