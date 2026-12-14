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

/// <summary>
/// Initializes the DuckDB database and creates tables on first run.
/// </summary>
public partial class DuckDbInitializer : IDisposable
{
    private readonly string _databasePath;
    private readonly ILogger<DuckDbInitializer>? _logger;

    /// <summary>
    /// The sentinel connection (#4262): one <see cref="DuckDBConnection"/> held open on
    /// <see cref="ConnectionString"/> for the life of this instance. DuckDB.NET's connection manager
    /// dedups by connection string onto one native handle per string, so every other caller's
    /// <see cref="CreateConnection"/> (an identical string) attaches to the handle this field pins open
    /// instead of paying DuckDB's full open/close cost on every call — that cost, not any query, was the
    /// bulk of an Overview tick's latency. No caller other than this class changes: they keep creating
    /// their own <see cref="DuckDBConnection"/> exactly as before.
    ///
    /// <para><b>The hazard this trades in: with the sentinel open, a fresh connection cannot see a file
    /// deleted out from under it.</b> DuckDB.NET hands the fresh connection the SAME cached native handle
    /// rather than reopening the path, so <see cref="ResetDatabaseAsync"/> deleting <c>_databasePath</c>
    /// became a silent no-op — a "new" connection kept reading the deleted file's rows. Every path that
    /// deletes, moves or replaces the database file or its <c>.wal</c> MUST call <see cref="ReleaseSentinel"/>
    /// before doing so and <see cref="ReopenSentinel"/> after, both while still holding the write lock, so
    /// no caller can open in the gap between the file coming down and the sentinel reflecting it.</para>
    /// </summary>
    private DuckDBConnection? _sentinel;

    /// <summary>
    /// Trims the sentinel's memory back down periodically (#4262 round 1 finding 1). The sentinel keeps
    /// DuckDB's buffer pool resident for the app's life — up to <c>memory_limit</c> in <see cref="ConnectionString"/>
    /// — where a pre-sentinel <see cref="CreateConnection"/> released it back to the OS on every close.
    /// Measured on a 1,049 MB store: one full-width 7-day read left the process at 1,074 MB, still 1,067 MB
    /// after 60s idle, versus 56 MB with no sentinel. Self-rescheduling (<c>Change</c> at the end of each
    /// tick, not a repeating period) so a slow cycle can never overlap the next one and touch the shared
    /// <see cref="_sentinel"/> connection from two threads at once. Created in the constructor so
    /// <see cref="Dispose"/> can always stop it, whether or not <see cref="InitializeAsync"/> ever ran.
    /// </summary>
    private readonly Timer _trimTimer;

    /// <summary>
    /// The sentinel's memory usage, in bytes, above which the trim timer takes the write lock and cycles
    /// <c>memory_limit</c> down and back up (#4262 round 1 finding 1). Not const — a test lowers this so a
    /// database with only a few MB of real data still crosses it, instead of needing to manufacture 256 MB
    /// of actual buffer-pool pressure. Mutable, process-wide state: a test that lowers it must restore the
    /// original value when done.
    /// </summary>
    internal static long TrimThresholdBytes = 256L * 1024 * 1024;

    /// <summary>
    /// What the trim cycle sets <c>memory_limit</c> to before setting it back to the value parsed out of
    /// <see cref="ConnectionString"/> (#4262 round 1 finding 1) — low enough that DuckDB's buffer manager
    /// actually evicts pages rather than merely capping future growth. The review's own repro used 32MB and
    /// measured 169ms round-trip; 64MB is used here to leave more headroom for a database with genuinely
    /// large working metadata.
    /// </summary>
    internal const string TrimTargetMemoryLimit = "64MB";

    /// <summary>
    /// Count of trim cycles whose SET-based reset actually ran to completion (#4262 round 3). Instance
    /// state, not static — each test constructs its own <see cref="DuckDbInitializer"/>, so there is
    /// nothing to restore afterward, unlike <see cref="TrimThresholdBytes"/>. Internal so a test can read
    /// it directly instead of inferring "did the cycle run" from a side effect that holds either way.
    /// </summary>
    internal int CompletedTrimCycleCount;

    /// <summary>
    /// How long <see cref="RunMemoryTrimCycle"/>'s two lock tries wait. <see cref="TimeSpan.Zero"/> in production:
    /// a trim cycle never blocks a real caller, so a busy lock is a skipped cycle and the next tick gets another
    /// try. The store lock is process-wide, so a test that must see one cycle complete sets this to a hang guard,
    /// and the cycle then defers to whatever else in the process holds the lock at that instant instead of
    /// skipping. Instance state, like <see cref="CompletedTrimCycleCount"/>, so there is nothing to restore.
    /// </summary>
    internal TimeSpan TrimLockWaitForTests = TimeSpan.Zero;

    /// <summary>
    /// #8535: a test's way to make the lowering fail, since the real target is built to be accepted. When set, the trim lowers
    /// <c>memory_limit</c> to this instead of <see cref="TrimTargetFor"/>. Null outside tests.
    /// </summary>
    internal string? TrimTargetOverrideForTests;

    /* #5650: a busy-skipped trim cycle used to log only at Debug. RecordTrimSkip counts both skip paths and writes
       one Information line at most an hour, counted from the first skip; the line resets the count and the hour. */
    private static readonly TimeSpan TrimSkipLogInterval = TimeSpan.FromHours(1);
    private readonly object _trimSkipGate = new();
    private int _trimSkipCount;
    private DateTime? _trimSkipSinceUtc;

    /// <summary>
    /// How often the trim timer checks the sentinel's memory usage (#4262 round 1 finding 1). Not const —
    /// read fresh by the constructor, so a test can lower it before constructing a
    /// <see cref="DuckDbInitializer"/>; most tests instead call <see cref="RunMemoryTrimCycle"/> directly
    /// rather than waiting on the real timer.
    /// </summary>
    internal static TimeSpan TrimInterval = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Test-only hooks for holding a trim tick "in flight" past <see cref="Dispose"/>'s 1s wait (#4262
    /// round 4), so a test can force that exact race deterministically instead of needing real timing luck.
    /// Both null in production. <see cref="TestTrimTickEntered"/> is set the moment a tick starts, so a test
    /// knows it is safe to call <see cref="Dispose"/>; <see cref="TestTrimTickHoldGate"/> is waited on before
    /// the tick returns, so a test controls exactly when the tick finishes.
    /// </summary>
    internal static ManualResetEventSlim? TestTrimTickEntered;
    internal static ManualResetEventSlim? TestTrimTickHoldGate;

    /// <summary>
    /// Coordinates every DuckDB caller in the process against MAINTENANCE — CHECKPOINT, the archive
    /// export and its DELETEs, compaction, the in-place parquet swap, schema migration — each of which
    /// reorganizes the database file, or the paths under it, while other statements are running. Read
    /// locks allow unlimited concurrent holders. Write locks are exclusive and wait for every reader to
    /// drain first.
    ///
    /// <para>ONE lock for the whole process, deliberately: Lite constructs several
    /// <see cref="DuckDbInitializer"/> instances over the same file (MainWindow,
    /// DatabaseStateOverridesWindow, DuckDbAlertHistoryStore), and making it per-instance would trade a
    /// slow test suite for a real data race.</para>
    ///
    /// <para><b>WHICH LOCK A CALLER TAKES IS DECIDED BY WHAT IT MUST EXCLUDE, NOT BY WHETHER IT READS OR
    /// WRITES (#2463).</b> That one sentence is the rule, and it is written here because the answer had
    /// drifted into looking like two rival conventions: <c>FindingStore</c>'s three write paths take the
    /// READ lock (#2455/#2464), while <c>DuckDbAlertHistoryStore</c> (6), <c>DuckDbMuteRuleStore</c> (5)
    /// and the fourteen callers of <c>LocalDataService.OpenWriteConnectionAsync</c> take the WRITE lock —
    /// twenty-five sites against three, with no note anywhere saying why either was right. They are not
    /// two answers to one question. They are answers to two questions, and the axis that separates them
    /// belongs to DuckDB rather than to anything in this file.</para>
    ///
    /// <para><b>Take the READ lock when all you need is "the file must not be reorganized under me."</b>
    /// That covers every ordinary statement, SELECT and INSERT alike. It is shared, so it costs other
    /// readers nothing, and a held read lock blocks <c>EnterWriteLock</c> — which means holding one IS how
    /// a write says "not while I am in flight", and is the whole of the exclusion an append needs.</para>
    ///
    /// <para><b>Take the WRITE lock when you need one of two stronger things.</b> (1) <b>You ARE the
    /// maintenance</b> — you reorganize the file or the paths under it. <c>ArchiveService</c>,
    /// this class's own re-key, and <c>QueryStoreSliceRepairService</c>'s hot collapse and file promotion.
    /// Never in question. <c>RemoteCollectorService</c>'s post-collection CHECKPOINT is maintenance too, but it takes the
    /// lock's upgradeable-read level (<see cref="AcquireCheckpointLock"/>, #11264): it excludes every write-lock holder and admits
    /// readers, because the engine's checkpoint does not need the readers gone. A writer that runs at the read level on purpose
    /// can still overlap it, and the CHECKPOINT then retries once and skips with an Info line. (2)
    /// <b>Your statement can COLLIDE with another writer of the same rows.</b> DuckDB's concurrency
    /// control is optimistic: it does not queue the second writer, it FAILS it. An UPDATE, an upsert, or
    /// a delete-then-reinsert compound can lose that race; an append of new rows cannot. So the write
    /// lock buys serialization exactly where DuckDB would otherwise hand somebody an exception.</para>
    ///
    /// <para>Measured on DuckDB.NET 1.5.5 with the two transactions strictly interleaved — the second
    /// statement runs while the first transaction is still open and uncommitted, which is the only
    /// arrangement that measures anything (let the connections merely start together and one commits
    /// before the other begins, and every case reads as "both committed"):</para>
    ///
    /// <list type="table">
    /// <item><description>two APPENDS of brand-new rows — <b>both commit</b></description></item>
    /// <item><description>a retention DELETE overlapping a disjoint append — <b>both commit</b></description></item>
    /// <item><description>two UPDATEs of the same row — second fails, <c>Conflict on update!</c></description></item>
    /// <item><description>two upserts of the same key — second fails, <c>Conflict on update!</c></description></item>
    /// <item><description>two delete-all-then-reinsert compounds — second fails, <c>Conflict on tuple deletion!</c></description></item>
    /// </list>
    ///
    /// <para><b>That rule describes the code as it stands, with two known exceptions</b>, both appends
    /// holding the write lock: <c>DuckDbAlertHistoryStore.RecordAlertAsync</c> (an INSERT into
    /// <c>config_alert_log</c>) and <c>DuckDbMuteRuleStore.InsertAsync</c> (an INSERT of a fresh rule id).
    /// Neither can collide, so by clause (2) neither needs exclusivity. They are left alone on purpose:
    /// each is one method on a store whose siblings genuinely do need it, both are operator- or
    /// alert-frequency rather than hot, and making two of eleven different would cost more in legibility
    /// than it recovers in lock time. Recorded as over-locked so the next reader knows it was seen.</para>
    ///
    /// <para>It also answers the pair that made the split look like a contradiction.
    /// <c>DuckDbMuteRuleStore.InsertAsync</c> writing <c>config_mute_rules</c> under a write lock and
    /// <c>FindingStore.MuteStoryAsync</c> writing <c>analysis_muted</c> under a read lock are NOT the same
    /// species: <c>analysis_muted</c> only ever gets appends of new rows, while
    /// <c>config_mute_rules</c> is UPDATEd by an operator and DELETEd by a timer-driven expiry purge that
    /// can be running at the same moment. The one DELETE <c>analysis_muted</c> has,
    /// <c>FindingStore.UnmuteStoryAsync</c>, is the second kind of statement and takes the write lock for
    /// the same reason the rule store's deletes do.</para>
    ///
    /// <para><b>The WAIT is a separate question from the lock.</b> <c>AcquireWriteLock()</c> with no
    /// timeout waits behind an archival for however long the archival takes. Eleven current callers do
    /// that, and can: they are alert-sweep and mute-CRUD paths whose failures are caught, logged and
    /// non-fatal. <c>LocalDataService.OpenWriteConnectionAsync</c> is the one that cannot, because it is on
    /// the path the UI thread awaits, so it passes <c>LocalDataService.WriteLockBudget</c> — five seconds
    /// in the shipped app, and whatever a host with no dispatcher to protect states instead — and #2208's
    /// maintenance block treats the timeout as "skip this cycle". If you are adding a caller, decide which
    /// of those two you are.</para>
    /// </summary>
    private static readonly ReaderWriterLockSlim s_dbLock = new(LockRecursionPolicy.NoRecursion);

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

    /* #10673: how many budgeted writers are polling for the lock right now, on any initializer, because the lock is one per process. A
       writer is registered from its ask until it holds the lock or gives up its poll (it parks, or its budget ends), so a split read
       about to ask for its next hold reads it to know a writer is waiting for a gap (YieldToPollingWriterAsync). */
    private static int s_pollingWriters;

    /* #10673: reader to writers. A split read raises it when a hold has ended, and a polling writer waits between its asks on it, so the
       writer asks again at once instead of at its next 50 ms tick. */
    private static readonly PollSignal s_writerWake = new();

    /* #10673: budgeted writers that have ended their poll to park, from the moment the poll's count drops until the park's lock wait
       returns. The yield waits while this or the polling count is above zero, so no instant exists between the poll's end and the writer's
       queue position at which a read sees no writer and takes its next hold ahead of it. */
    private static int s_parkingWriters;

    /* #10673: writers to readers. A writer raises it when it leaves its poll, holding the lock or parked, and a read that yielded to it
       waits on it. */
    private static readonly PollSignal s_pollEnded = new();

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

    internal IWritePollClock WritePollClockForTests { get; set; } = new StopwatchPollClock();

    /* #10673 test seam: how many times a read of this initializer waited for a polling writer. A read with no writer polling waits for none. */
    internal int PollingWriterYieldCountForTests => Volatile.Read(ref _pollingWriterYields);

    private int _pollingWriterYields;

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

    private int _pollingWriters;
    private int _parkedWriters;
    private int _waitingReaders;

    /* Fires in ResetDatabaseCoreAsync after the database and WAL files are deleted and before the schema is
       recreated: a test throws from it to stand in for a process kill with no database file on disk. */
    internal static Action? AfterDatabaseFilesDeletedForTests { get; set; }

    /// <summary>
    /// Acquires a read lock on the database. Multiple readers can hold this concurrently.
    /// Dispose the returned object to release the lock.
    /// If the current thread already owns a read lock (e.g., leaked by an unhandled exception),
    /// returns a no-op disposable to allow the operation to proceed.
    /// </summary>
    public IDisposable AcquireReadLock(
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
        => AcquireReadLock(CancellationToken.None, holderMember, holderFile);

    /// <summary>
    /// The same read lock, abandonable (#2443). <see cref="AcquireWriteLock"/> has taken a timeout
    /// since it was written and this one took nothing, which left a real hole in the analysis budget:
    /// every store read on the pass takes this lock BEFORE it opens its connection, so a pass queued
    /// behind a long archival or a compaction sat in an uninterruptible <c>EnterReadLock()</c> however
    /// carefully its reads were threaded. Cancellation reached the reads and stopped at the door.
    ///
    /// <para>A token rather than a timeout, because a timeout would need a NUMBER and there is no
    /// honest one to pick — the right budget for waiting on this lock is exactly the caller's remaining
    /// budget, which the caller already holds. A poll is the only way to say that to
    /// <see cref="ReaderWriterLockSlim"/>, which has no token-taking overload; the interval is only
    /// reached under contention, since an uncontended <c>TryEnterReadLock</c> returns immediately.
    /// <see cref="CancellationToken.None"/> takes the original uninterruptible path, so the fourteen
    /// callers outside the analysis pass are unchanged rather than quietly re-timed.</para>
    /// </summary>
    public IDisposable AcquireReadLock(
        CancellationToken cancellationToken,
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        /* Counted as this initializer's waiting reader from the ask to the hold (#8490). */
        Interlocked.Increment(ref _waitingReaders);
        /* #9195: the wait is added to the MCP call's tally when one is open. Outside a call this is one null check. */
        var tally = ReadLockWaitTally.Current;
        var waitStarted = tally is null ? 0 : Stopwatch.GetTimestamp();
        try
        {
            return AcquireReadLockCore(holderMember, holderFile, cancellationToken);
        }
        finally
        {
            Interlocked.Decrement(ref _waitingReaders);
            if (tally is not null)
            {
                var waitEnded = Stopwatch.GetTimestamp();
                tally.RecordAcquire(waitEnded - waitStarted);
                /* #11654: a wait past the floor is split among the writers that held or queued for the lock while it ran. */
                tally.RecordHolders(StoreLockWaitHistory.Attribute(waitStarted, waitEnded));
            }
        }
    }

    private IDisposable AcquireReadLockCore(string? holderMember, string? holderFile, CancellationToken cancellationToken)
    {
        try
        {
            if (!cancellationToken.CanBeCanceled)
            {
                s_dbLock.EnterReadLock();
            }
            else
            {
                while (!s_dbLock.TryEnterReadLock(ReadLockPollInterval))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }
            }
        }
        catch (LockRecursionException)
        {
            /* The current thread already owns a read lock — likely leaked by an unhandled exception
               that prevented Dispose() — OR already owns the write lock (#4262 round 1 finding 3): a
               writer already has every guarantee a reader would get, so this is the same "already
               protected" case, not a bug to surface. Either way, return a no-op disposable so the caller
               proceeds normally. */
            return NoOpDisposable.Instance;
        }
        return new LockReleaser(s_dbLock, write: false, StoreLockHolders.Register(holderMember, holderFile, write: false), readOwner: this);
    }

    /// <summary>
    /// How long a cancellable read-lock wait blocks before re-checking its token. Only reached under
    /// contention, so it costs nothing on the normal path; 50 ms keeps the worst-case overshoot far
    /// below the smallest budget anyone would set while leaving the wait almost entirely in the kernel
    /// rather than spinning.
    /// </summary>
    private static readonly TimeSpan ReadLockPollInterval = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// The read lock for a caller that would rather have NO answer than wait for one — returns null if
    /// the lock is not free within <paramref name="timeout"/>, instead of blocking.
    ///
    /// <para>This exists for the status bar (#2594). Every other read here takes the lock and waits,
    /// which is right when the caller needs the data; the status-bar size figure is cosmetic, refreshed
    /// on a 30-second UI timer, and runs on the dispatcher thread — so waiting on a lock held by a long
    /// archival would freeze the window to render a number nobody is reading. The two honest options for
    /// that caller are "skip the lock" and "skip the read", and skipping the lock is how a connection
    /// ends up open against a file the reset path deletes.</para>
    ///
    /// <para>A timeout rather than a token here, unlike <see cref="AcquireReadLock(CancellationToken)"/>,
    /// because this caller genuinely has a number to pick: it is bounded by what a UI thread may spend,
    /// not by a caller's remaining budget.</para>
    /// </summary>
    public IDisposable? TryAcquireReadLock(
        TimeSpan timeout, [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        try
        {
            if (!s_dbLock.TryEnterReadLock(timeout))
            {
                return null;
            }
        }
        catch (LockRecursionException)
        {
            /* Already held by this thread — same reasoning as AcquireReadLock: we are protected, so
               hand back a no-op rather than reporting a failure the caller cannot act on. */
            return NoOpDisposable.Instance;
        }

        return new LockReleaser(s_dbLock, write: false, StoreLockHolders.Register(holderMember, holderFile, write: false), readOwner: this);
    }

    /// <summary>
    /// How long the status bar will wait for the read lock before giving up and reporting no used-size
    /// figure. Short on purpose: this runs on the dispatcher thread, and the caller already renders the
    /// file size alone when this returns null, so the degraded answer is a smaller status bar rather
    /// than a stalled window.
    /// </summary>
    private static readonly TimeSpan StatusBarReadLockTimeout = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// <see cref="TryAcquireReadLock"/> for a wait long enough that a stop must be able to end it (#11410). A token that cannot be
    /// cancelled takes the single timed wait. Otherwise the wait runs in <see cref="ReadLockPollInterval"/> slices and checks the token
    /// between them, so a cancelled token ends it within a slice.
    /// </summary>
    private IDisposable? TryAcquireReadLockCancellable(
        TimeSpan timeout, CancellationToken cancellationToken, [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        if (!cancellationToken.CanBeCanceled)
        {
            return TryAcquireReadLock(timeout, holderMember, holderFile);
        }

        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var remaining = timeout - Stopwatch.GetElapsedTime(started);
            if (remaining <= TimeSpan.Zero)
            {
                return null;
            }

            var readLock = TryAcquireReadLock(remaining < ReadLockPollInterval ? remaining : ReadLockPollInterval, holderMember, holderFile);
            if (readLock is not null)
            {
                return readLock;
            }
        }
    }

    /// <summary>
    /// Acquires an exclusive write lock on the database. Blocks until all readers finish.
    /// Dispose the returned object to release the lock.
    /// When a timeout is specified, throws <see cref="TimeoutException"/> if the lock
    /// cannot be acquired within the given duration (e.g., archival is in progress). A budgeted
    /// wait polls for the lock first and parks only for its tail: <see cref="TryEnterWriteLockPollingFirst"/>.
    /// </summary>
    public IDisposable AcquireWriteLock(
        TimeSpan? timeout = null, [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        if (timeout.HasValue)
        {
            var clock = WritePollClockForTests;
            var waitStarted = clock.NowTicks();
            var held = TryEnterWriteLockPollingFirst(timeout.Value, waitStarted, holderMember, holderFile);
            if (held is null)
            {
                /* #5650: say who holds the lock and for how long, from the registry every acquisition writes
                   to. The old text named "archival or maintenance" whatever the holder was. */
                throw new StoreLockTimeoutException(
                    Stopwatch.GetElapsedTime(waitStarted, clock.NowTicks()),
                    StoreLockHolders.Snapshot(),
                    StoreLockHolders.Name(holderMember, holderFile));
            }

            return held;
        }

        /* #11654: a writer queued here keeps new readers out, so its wait is a span a read's wait can be attributed to. */
        var queuedAt = Stopwatch.GetTimestamp();
        s_dbLock.EnterWriteLock();
        StoreLockWaitHistory.RecordQueued(holderMember, holderFile, queuedAt, Stopwatch.GetTimestamp());
        return new LockReleaser(s_dbLock, write: true, StoreLockHolders.Register(holderMember, holderFile, write: true), WriteHoldWarnAfter);
    }

    /// <summary>
    /// #7256: a budgeted writer's wait, in two parts. For all but the last <see cref="WriteLockParkTail"/> of its budget
    /// it asks for the lock with no wait, once every <see cref="WriteLockPollInterval"/>, and takes it the moment no
    /// reader holds it. Only for that tail does it park in <c>TryEnterWriteLock</c> as a waiting writer.
    ///
    /// <para>The difference is what a waiting writer does to readers. <see cref="ReaderWriterLockSlim"/> admits no new
    /// reader while a writer waits, so a writer parked for its whole budget behind one long archive read holds every
    /// tab read of that time at the door for the rest of the read: on a store with hundreds of archive files, a tab
    /// switch of over a second at the median against a few milliseconds alone. A polling writer is not waiting as far
    /// as the lock knows, so readers keep flowing around it.</para>
    ///
    /// <para>The tail is the bound on starvation (its length is <see cref="EffectiveWriteLockParkTail(TimeSpan)"/>). A writer polling against readers that never leave a gap never finds
    /// the lock free; once parked, no new reader gets in ahead of it, and it has the lock as soon as the readers in
    /// flight finish. So a reader is held behind a budgeted writer for at most the tail, plus the writer's own hold,
    /// and the writer keeps the whole budget it was given: the deadline is the same, and a budget no longer than the
    /// tail parks at once. A writer whose budget runs out still throws <see cref="StoreLockTimeoutException"/>, and
    /// every budgeted caller treats that as "skip this cycle".</para>
    ///
    /// <para>Returns the releaser for the hold, registered with the holder registry the moment the lock is taken
    /// on either path, or null when the budget ran out. Disposing the releaser unregisters the holder and exits the
    /// lock, as for every other acquisition.</para>
    /// </summary>
    private LockReleaser? TryEnterWriteLockPollingFirst(TimeSpan timeout, long waitStarted, string? holderMember, string? holderFile)
    {
        var clock = WritePollClockForTests;
        var deadline = waitStarted + ToTimestampTicks(timeout);
        Interlocked.Increment(ref s_pollingWriters);
        Interlocked.Increment(ref _pollingWriters);
        try
        {
            while (true)
            {
                /* #10673: taken before the ask, so a read that raises the wake after a failed ask, as its hold ends, ends the wait below at
                   once and the writer asks again. A hold that ends before the ask is the ask's to find free. */
                var wake = s_writerWake.Upcoming;
                if (s_dbLock.TryEnterWriteLock(0))
                {
                    return new LockReleaser(s_dbLock, write: true, StoreLockHolders.Register(holderMember, holderFile, write: true), WriteHoldWarnAfter);
                }

                /* Asked again each pass: a read that finishes while the writer polls can lengthen the tail (#9196). */
                var parkAt = deadline - ToTimestampTicks(EffectiveWriteLockParkTail(timeout));
                var now = clock.NowTicks();
                if (now >= parkAt)
                {
                    /* #10673: counted as a parking writer before the polling count drops, so a read in its yield sees a writer without a gap
                       from the poll's first ask until the park's lock wait returns. */
                    Interlocked.Increment(ref s_parkingWriters);
                    break;
                }

                var untilPark = Stopwatch.GetElapsedTime(now, parkAt);
                clock.WaitForWakeOrTime(wake, untilPark < WriteLockPollInterval ? untilPark : WriteLockPollInterval);
            }
        }
        finally
        {
            Interlocked.Decrement(ref s_pollingWriters);
            Interlocked.Decrement(ref _pollingWriters);
            s_pollEnded.CompleteAndRenew();
        }

        Interlocked.Increment(ref _parkedWriters);
        var parkedAt = Stopwatch.GetTimestamp();
        try
        {
            var remaining = Stopwatch.GetElapsedTime(clock.NowTicks(), deadline);
            if (remaining < TimeSpan.Zero)
            {
                remaining = TimeSpan.Zero;
            }

            WriterParkedForTests?.Invoke();
            if (!s_dbLock.TryEnterWriteLock(remaining))
            {
                return null;
            }
        }
        finally
        {
            /* #11654: parked, the writer holds new readers out whether it got the lock or ran out of budget. */
            StoreLockWaitHistory.RecordQueued(holderMember, holderFile, parkedAt, Stopwatch.GetTimestamp());
            Interlocked.Decrement(ref _parkedWriters);
            /* #10673: the writer stops being counted on every exit of the park, holding the lock, timed out or thrown, and a read waiting in
               its yield is woken to see it. */
            Interlocked.Decrement(ref s_parkingWriters);
            s_pollEnded.CompleteAndRenew();
        }

        return new LockReleaser(s_dbLock, write: true, StoreLockHolders.Register(holderMember, holderFile, write: true), WriteHoldWarnAfter);
    }

    /// <summary>
    /// #11264: the lock the post-collection CHECKPOINT takes. It is the lock's upgradeable-read level: exclusive against every holder of
    /// the write lock (<see cref="AcquireWriteLock"/>, so archive, compaction, the store-lock UPDATE and DELETE writers and a second
    /// CHECKPOINT still wait for it) and shared with readers, so a UI read that starts inside the CHECKPOINT does not wait for it.
    ///
    /// <para>What it does not exclude: a writer that runs at the read level. <c>ObjectUsageChainBuilder</c> (UPDATE and DELETE),
    /// <c>FindingStore.CleanupOldFindingsAsync</c> (DELETE, #2455), the Query Store backfill (DELETE and UPDATE) and the Query Store
    /// slice repair's marker tables (CREATE TABLE IF NOT EXISTS) do, on purpose, so a transaction of theirs can be open when the CHECKPOINT
    /// starts. Measured on DuckDB.NET 1.5.5 with the other transaction held open: an UPDATE or any CREATE TABLE (also with IF NOT EXISTS on a
    /// table that exists) makes DuckDB refuse the CHECKPOINT with "other write transactions active", and an INSERT or a DELETE does not.
    /// <c>RemoteCollectorService.RunPostCollectionCheckpointAsync</c> then releases this lock, waits one second, retries once and otherwise
    /// skips the round with an Info line that counts the skips in a row.</para>
    ///
    /// <para>Why that is enough for this statement: a plain DuckDB <c>CHECKPOINT</c> takes the engine's exclusive checkpoint lock, which only
    /// a transaction that updates rows, changes the catalog or uses a sequence holds (the write-lock writers this level excludes, and the
    /// read-level ones above, which the retry covers). A read transaction
    /// holds neither that lock nor anything the checkpoint waits for except, per table, a scan of the table being written, and the engine
    /// runs a concurrent-type checkpoint when a reader started before the last commit. Appends from a reader-level holder are the same
    /// case the engine's own automatic checkpoint handles on commit. The "Reached the end of the file" read failure that put the write
    /// lock around this statement (#218, DuckDB 1.4.4) was a theory from one report, not a reproduction, and the stress test of
    /// <c>PostCollectionCheckpointReadersTests</c> runs reads through checkpoints that follow appends and DELETEs.</para>
    ///
    /// <para>Not for a DELETE or a file move: those still take <see cref="AcquireWriteLock"/>, because the engine only keeps the old
    /// file image readable for a checkpoint, not for a swap of the files under it. A caller that waits more than
    /// <paramref name="timeout"/> gets a <see cref="StoreLockTimeoutException"/>, as a budgeted writer does.</para>
    /// </summary>
    public IDisposable AcquireCheckpointLock(
        TimeSpan timeout, [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        var waitStarted = Stopwatch.GetTimestamp();
        if (!s_dbLock.TryEnterUpgradeableReadLock(timeout))
        {
            throw new StoreLockTimeoutException(
                Stopwatch.GetElapsedTime(waitStarted),
                StoreLockHolders.Snapshot(),
                StoreLockHolders.Name(holderMember, holderFile));
        }

        return new LockReleaser(s_dbLock, write: false, StoreLockHolders.Register(holderMember, holderFile, write: true, upgradeable: true), upgradeable: true);
    }

    private static long ToTimestampTicks(TimeSpan duration) => (long)(duration.TotalSeconds * Stopwatch.Frequency);

    /// <summary>
    /// How often a budgeted writer asks for the lock while it polls (#7256). Only reached under contention, like
    /// <see cref="ReadLockPollInterval"/>, and the same 50 ms: the writer joins at most that long after the last
    /// reader leaves, and the wait stays in the kernel between asks rather than spinning.
    /// </summary>
    private static readonly TimeSpan WriteLockPollInterval = TimeSpan.FromMilliseconds(50);

    /* #10673 test seam: how long YieldToPollingWriterAsync waits for a polling writer to hold the lock or park, 100 ms (two poll
       intervals) in the product. The wait ends the moment the writer leaves its poll, so a longer bound costs a test nothing when the
       writer arrives. A test that runs its writer on the virtual poll clock raises it, because that clock does not move real time and a
       thread-pool or GC stall past 100 ms of real time would otherwise end the wait before the writer took the lock. The test restores
       the default in a finally. */
    internal static TimeSpan PollingWriterYieldBoundForTests { get; set; } = 2 * WriteLockPollInterval;

    /* Two counter reads: all a read with no writer waiting pays. The parking count is raised before the polling count drops, so a writer
       moving from one to the other is never missed. */
    private static bool AWriterIsPollingOrParking() =>
        Volatile.Read(ref s_pollingWriters) > 0 || Volatile.Read(ref s_parkingWriters) > 0;

    /// <summary>
    /// #10673: for a split read to call after it has let go of its read lock and before it asks for the next hold's. A polling writer
    /// (<see cref="TryEnterWriteLockPollingFirst"/>) is not a waiting writer as far as the lock knows, and it asks once every
    /// <see cref="WriteLockPollInterval"/>, so a read that asks for its next hold well under a millisecond after the last one ended
    /// leaves it no gap to land in: a writer that arrived as a short hold began polled through that hold, found the next hold's lock taken
    /// at once, and parked behind a hold of seconds, past its budget. With a writer polling, this raises the writers' wake, so the writer
    /// asks for the lock now, and waits until no writer is polling or parking, that is until the writer holds the lock or its park's lock
    /// wait has returned, so the read's own ask for the next hold queues behind it and not ahead of it. A writer is counted from its first
    /// ask to the end of that wait with no gap between the two, because a gap at the end of the poll let a read take its next hold before
    /// the writer queued. The wait ends at the token or after <see cref="PollingWriterYieldBoundForTests"/> (two poll intervals in the product), which is what a writer held off
    /// by another reader's hold costs it, so it is bounded whatever else holds the lock. With no writer polling it returns at once and
    /// raises nothing.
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
    /// The last part of a budgeted writer's wait, spent parked as a waiting writer that holds new readers back
    /// (#7256). One second: long enough for the ordinary store reads in flight at the park, which take milliseconds,
    /// to finish inside it so the writer gets its turn. It is the floor: <see cref="EffectiveWriteLockParkTail(TimeSpan)"/> lengthens
    /// it when reads have been holding the lock longer than that (#9196).
    /// An instance value rather than a static so a test can set it on its own initializer; a tail no shorter than the
    /// writer's budget makes it park at once.
    /// </summary>
    internal TimeSpan WriteLockParkTail { get; set; } = InitialWriteLockParkTail;

    internal static readonly TimeSpan DefaultWriteLockParkTail = TimeSpan.FromSeconds(1);

    /// <summary>
    /// #9196: the tail a budgeted writer really parks for. A parked writer gets the lock when the reads already in flight
    /// finish, so a tail shorter than a read that is in flight at the park times the writer out: one MCP client reading tool
    /// after tool, each read holding the lock for 1.3 to 2.6 s, left a writer with a 5 s budget and a 1 s tail parked behind
    /// a read that outlasted its budget. The tail is therefore the longer of <see cref="WriteLockParkTail"/> and
    /// <see cref="ReadHoldTailFactor"/> times the longest counted read hold seen within <see cref="ReadHoldMemory"/>, but
    /// never more than <see cref="MaxAdaptiveTailShare"/> of the budget, so a writer always polls for the first part of
    /// its budget and a tab read still flows around it then (#7256).
    /// <para>A hold counts only when it is no longer than that cap (<see cref="MaxAdaptiveTailShare"/> times the writer's budget).
    /// A longer read, such as an archive read of minutes, cannot be outwaited by any park inside the budget, so letting it
    /// move the tail would only make each writer park at the cap, hold new tab reads there for the rest of its budget and
    /// still time out. The budget is the writer's, so the holds are kept and each call filters them against its own budget.
    /// With no counted hold the tail is the configured one, so the ordinary store reads, which take milliseconds, still see
    /// a writer park for one second at most.</para>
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
    /// The least tail a budgeted writer with <paramref name="timeout"/> parks for: <see cref="WriteLockParkTail"/>, or the whole budget when
    /// that is shorter. <see cref="EffectiveWriteLockParkTail(TimeSpan)"/> never returns less. No read hold moves it, so a writer that is
    /// still polling when a hold ends has at least this much of its budget left (#10330).
    /// </summary>
    internal TimeSpan ConfiguredWriteLockParkTail(TimeSpan timeout) => WriteLockParkTail < timeout ? WriteLockParkTail : timeout;

    /// <summary>The margin on the longest read: a read in flight at the park may be a little longer than the longest one seen.</summary>
    private const double ReadHoldTailFactor = 1.25;

    /// <summary>The most of a writer's budget the longest-read tail may take, so the writer always polls for the first part of it.</summary>
    internal const double MaxAdaptiveTailShare = 0.8;

    /// <summary>How long a read hold is remembered. A test sets it on its own initializer.</summary>
    internal TimeSpan ReadHoldMemory { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>How many recent read holds are kept. Reads past this many displace the oldest, and they are the current load.</summary>
    private const int ReadHoldRingSize = 64;

    /// <summary>
    /// Whether this initializer's read locks note no measured hold time when they are released (#10330): a test that gives its reads'
    /// holds their times notes them itself with <see cref="RecordReadHold"/>, so the park tail follows only the times it gives and none
    /// of the wall clock's. False outside tests.
    /// </summary>
    internal bool NotesNoMeasuredReadHoldForTests { get; set; }

    private readonly object _readHoldLock = new();
    private readonly long[] _readHoldTicks = new long[ReadHoldRingSize];
    private readonly long[] _readHoldSeenAt = new long[ReadHoldRingSize];
    private int _readHoldNext;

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

    /// <summary>
    /// The tail every new initializer starts with: <see cref="DefaultWriteLockParkTail"/> in the product, where nothing sets it.
    /// A test host whose budgets are bounds on the wait rather than polling windows sets this once, before any initializer is
    /// built, to the budget its writers use, so every budgeted writer in that process parks at once and the budget is the only
    /// bound (#8490); a test whose subject is the shipped tail sets <see cref="WriteLockParkTail"/> on its own initializer.
    /// </summary>
    internal static TimeSpan InitialWriteLockParkTail { get; set; } = DefaultWriteLockParkTail;

    /// <summary>
    /// #5731 hold watchdog: a WRITE hold that lasts longer than this logs one warning naming the holder when it
    /// is released. A waiting writer makes every new reader (every collector's log append) wait, and a writer's
    /// hold keeps them out, so a long write hold is the number the housekeeping budgets are tuned against. The
    /// same five seconds as <c>LocalDataService.WriteLockBudget</c>, the longest a writer will wait for the
    /// lock. An instance value rather than a static so a test can lower it on its own initializer.
    /// </summary>
    internal TimeSpan WriteHoldWarnAfter { get; set; } = TimeSpan.FromSeconds(5);

    private sealed class NoOpDisposable : IDisposable
    {
        public static readonly NoOpDisposable Instance = new();
        public void Dispose() { }
    }

    /// <summary>
    /// Releases the lock entry its constructor was handed.
    ///
    /// <para><b>Thread affinity is a LATENT hazard here, and the obvious mitigation is worse than the
    /// hazard (#2463).</b> <see cref="ReaderWriterLockSlim"/> is thread-affine: <c>ExitReadLock</c> throws
    /// <see cref="SynchronizationLockException"/> when called from a thread that did not enter. Every one
    /// of these locks is held across <c>await</c> — <c>AcquireReadLock</c>, then <c>OpenAsync</c>, then the
    /// reads — and the analysis pass runs under <c>Task.Run</c> with no <c>SynchronizationContext</c>, so a
    /// continuation is free to resume on a different pool thread. It does not, and the reason is measured
    /// rather than lucky: <b>DuckDB.NET 1.5.5's async methods complete synchronously</b>, so no await ever
    /// yields and the entering thread is always the exiting thread. Thread id across <c>OpenAsync</c>, a
    /// DDL statement, 200 <c>ExecuteNonQueryAsync</c> calls and a reader drain: <c>4, 4, 4, 4, 4</c>.</para>
    ///
    /// <para><b>Do not "harden" this with an <c>IsReadLockHeld</c> guard.</b> It looks like the cheap fix
    /// and it is a bug amplifier, measured: on a thread that did not enter, <c>IsReadLockHeld</c> is
    /// <c>false</c>, so the guard SKIPS the exit — and the entry the original thread took is then held
    /// forever. With it still held, <c>TryEnterWriteLock(400 ms)</c> fails. So the guard would convert a
    /// loud, attributable <see cref="SynchronizationLockException"/> into a silently leaked reader that
    /// permanently wedges every maintenance operation in the process: no CHECKPOINT, no archival, no
    /// compaction, for the life of the app. Throwing is the better failure.</para>
    ///
    /// <para>A real fix would have to make the releaser not thread-affine at all — replacing
    /// <see cref="ReaderWriterLockSlim"/> with something like a <c>SemaphoreSlim</c>, which would also
    /// retire <see cref="AcquireReadLock(CancellationToken)"/>'s poll — and that is a change to the lock
    /// primitive, not to this class. It is not worth doing while the premise holds. What would break the
    /// premise is a DuckDB.NET release whose async genuinely yields, so
    /// <c>DuckDbLockModelTests.DuckDbAsyncStillCompletesOnTheCallingThread</c> is a tripwire on exactly
    /// that: if it goes red after a driver bump, this paragraph is where to start.</para>
    /// </summary>
    private sealed class LockReleaser : IDisposable
    {
        private readonly ReaderWriterLockSlim _lock;
        private readonly bool _write;
        private readonly long _holdId;
        private readonly long _acquiredAt = Stopwatch.GetTimestamp();
        private readonly TimeSpan _warnAfter;
        private readonly DuckDbInitializer? _readOwner;
        private readonly bool _upgradeable;
        private bool _disposed;

        public LockReleaser(ReaderWriterLockSlim rwLock, bool write, long holdId, TimeSpan warnAfter = default, DuckDbInitializer? readOwner = null, bool upgradeable = false)
        {
            _lock = rwLock;
            _write = write;
            _holdId = holdId;
            _warnAfter = warnAfter;
            _readOwner = readOwner;
            _upgradeable = upgradeable;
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
            /* #9196: how long reads hold the lock sets how long a budgeted writer must park to get past one in flight. */
            if (_readOwner is { NotesNoMeasuredReadHoldForTests: false } owner) owner.RecordReadHold(Stopwatch.GetElapsedTime(_acquiredAt));
            StoreLockHolders.Unregister(_holdId);
            if (_write) _lock.ExitWriteLock();
            else if (_upgradeable) _lock.ExitUpgradeableReadLock();
            else _lock.ExitReadLock();
        }
    }

    /// <summary>
    /// Current schema version. Increment this when schema changes require table rebuilds.
    /// </summary>
    internal const int CurrentSchemaVersion = 94;

    /* #9425: what this instance's start did to the schema, for the build history row. The version stamp the file carried before
       the first open (0 for a fresh file), the stamp after the last one, and the milliseconds the migration steps took. A start
       that opens the store more than once (the headless retry, a rebuild) keeps the first "before" and sums the migration time. */
    private int? _startupSchemaBefore;
    private int _startupSchemaAfter;
    private long _startupMigrationMs;

    /// <summary>The schema version stamped in the store file before this start's first open. Null until a start has run.</summary>
    internal int? StartupSchemaBefore => _startupSchemaBefore;

    /// <summary>The schema version stamped in the store file after this start's last open.</summary>
    internal int StartupSchemaAfter => _startupSchemaAfter;

    /// <summary>Milliseconds the schema migration steps took across this start. Zero when none ran.</summary>
    internal long StartupMigrationMs => _startupMigrationMs;

    private readonly string _archivePath;

    /// <summary>The archive folder; the restore marker lives at its top level.</summary>
    internal string ArchivePath => _archivePath;

    /// <summary>The database file's path; its folder is Lite's data folder, the one whose volume must have room (#5377).</summary>
    internal string DatabasePath => _databasePath;

    /// <summary>
    /// Free bytes on the volume holding a path, or null when unknown (#5377). A test replaces it to stand in for
    /// a nearly full disk; production reads the drive.
    /// </summary>
    internal Func<string, long?> AvailableFreeBytesProvider { get; set; } = DataVolumeSpace.GetAvailableFreeBytes;

    /// <summary>The clock the volume warning's cadence and the trim skip log read (#5650); a test replaces it.</summary>
    internal Func<DateTime> UtcNow { get; set; } = () => DateTime.UtcNow;

    /// <summary>How long a volume that stays low goes without repeating its warning.</summary>
    internal static readonly TimeSpan DataVolumeWarningRepeat = TimeSpan.FromHours(24);

    private readonly object _volumeWarningLock = new();
    private DateTime? _lastVolumeWarningUtc;

    /// <summary>
    /// Warns when the volume holding the data folder has less free space than the larger of
    /// <paramref name="compactionNeedBytes"/> (the biggest merge the archive's next compaction needs, 0 when not
    /// known yet) and the database file's size (a CHECKPOINT can grow the file by up to that much). Called at
    /// startup and once per archive pass (#5377), but it speaks on a cadence: when the volume enters the low
    /// state, again at most every <see cref="DataVolumeWarningRepeat"/> while it stays low, and one information
    /// line when it recovers. <paramref name="atStartup"/> always warns when low. Never throws: a failed disk
    /// check must not stop the store or the archive. Returns whether it warned.
    /// </summary>
    internal bool WarnIfDataVolumeLow(long compactionNeedBytes, bool atStartup = false)
    {
        try
        {
            var folder = Path.GetDirectoryName(Path.GetFullPath(_databasePath)) ?? ".";
            var databaseBytes = File.Exists(_databasePath) ? new FileInfo(_databasePath).Length : 0;
            var reason = compactionNeedBytes > databaseBytes
                ? $"the archive's next compaction ({DataVolumeSpace.FormatBytes(compactionNeedBytes)} of merged output)"
                : $"a CHECKPOINT (the database file is {DataVolumeSpace.FormatBytes(databaseBytes)})";
            var needed = Math.Max(databaseBytes, compactionNeedBytes);

            lock (_volumeWarningLock)
            {
                var observed = AvailableFreeBytesProvider(folder);
                if (!DataVolumeSpace.IsLow(folder, needed, _ => observed, out var free))
                {
                    if (_lastVolumeWarningUtc is not null && observed is long recovered)
                    {
                        _lastVolumeWarningUtc = null;
                        _logger?.LogInformation(
                            "The Lite data folder {Folder} has enough free disk space again: {FreeBytes} bytes free ({Free})",
                            folder, recovered, DataVolumeSpace.FormatBytes(recovered));
                    }

                    return false;
                }

                var at = UtcNow();
                if (!atStartup && _lastVolumeWarningUtc is DateTime last && at - last < DataVolumeWarningRepeat)
                {
                    return false;
                }

                _lastVolumeWarningUtc = at;
                return DataVolumeSpace.WarnIfLow(_logger, folder, needed, reason, _ => free);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Could not check the free space on the data folder's volume");
            return false;
        }
    }

    public DuckDbInitializer(string databasePath, ILogger<DuckDbInitializer>? logger = null)
    {
        _databasePath = databasePath;
        _logger = logger;
        _archivePath = Path.Combine(Path.GetDirectoryName(databasePath) ?? ".", "archive");

        /* #4262 round 1 finding 1. The callback no-ops while _sentinel is null (before InitializeAsync,
           or after Dispose), so starting this here rather than in ReopenSentinel costs nothing and keeps
           Dispose's "stop the timer" guarantee unconditional. */
        _trimTimer = new Timer(OnTrimTimerTick, null, TrimInterval, Timeout.InfiniteTimeSpan);
    }

    private void OnTrimTimerTick(object? state)
    {
        TestTrimTickEntered?.Set();
        try
        {
            RunMemoryTrimCycle();
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Trim cycle failed");
        }
        finally
        {
            /* Test-only (#4262 round 4): block here until a test releases the gate, so Dispose's 1s wait
               can be made to time out on a real, still-running tick on demand. No-op in production. */
            TestTrimTickHoldGate?.Wait();

            /* Self-reschedule rather than a repeating period — see _trimTimer's doc comment. Dispose may
               have already disposed the timer from another thread while this tick was running. */
            try
            {
                _trimTimer.Change(TrimInterval, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    /// <summary>
    /// Checks the sentinel's current memory usage less the memory a trim cannot free (#8535) and, if that is over <see cref="TrimThresholdBytes"/>,
    /// cycles <c>memory_limit</c> down to <see cref="TrimTargetMemoryLimit"/> and back up to force DuckDB's
    /// buffer manager to release cached pages (#4262 round 1 finding 1). Internal so a test can call this
    /// directly instead of waiting on <see cref="_trimTimer"/>'s real interval.
    /// </summary>
    /// <param name="closedServerName">
    /// Null for the timer's tick. A server tab close passes the closed server's name (#8535), which only tags the log lines so a
    /// reader can tell a close-triggered trim from a tick. The cycle is the same one and never waits on a lock, so the close
    /// never waits on it; a busy store means the next tick takes the trim.
    /// </param>
    internal void RunMemoryTrimCycle(string? closedServerName = null)
    {
        /* Snapshot rather than repeated field reads: a concurrent ResetDatabaseAsync/Dispose can set
           _sentinel to null (or a new instance) between any two reads here, and ObjectDisposedException
           from a torn read is expected, not a bug — this cycle just skips and tries again in
           TrimInterval. */
        var sentinel = _sentinel;
        if (sentinel is null)
            return;

        /* #4262 round 3 finding 3: take the read lock around the memory read, unlike round 1's unlocked
           read. Unlocked, this call could run on the sentinel at the exact moment a reset or Dispose
           (both under the write lock) closes it out from under it — a native call on a disposed DuckDB
           connection can take the whole process down, not just throw a catchable exception. Never wait
           (same "a trim cycle must never block a real caller" rule as the write lock below): if the read
           lock is busy, skip this cycle and try again in TrimInterval. Released before the write-lock
           attempt below so the trim never holds both locks at once. The wait is TrimLockWaitForTests: zero
           outside tests. */
        if (!s_dbLock.TryEnterReadLock(TrimLockWaitForTests))
        {
            RecordTrimSkip();
            if (closedServerName is not null)
            {
                /* #8535: a tick writes nothing here (the hourly skip line covers it), but a close asked for this trim, so say it waits. */
                _logger?.LogInformation("{Trigger}: the local database was busy, so the trim was skipped and waits for the next tick.",
                    TrimTriggerLabel(closedServerName));
            }
            return;
        }
        var readHoldId = StoreLockHolders.Register(nameof(RunMemoryTrimCycle), "DuckDbInitializer.cs", write: false);

        double? beforeBytes;
        IReadOnlyList<MemoryTag>? beforeTags = null;
        try
        {
            beforeBytes = ReadSentinelMemoryUsageBytes(sentinel);
            beforeTags = TryReadMemoryTags(sentinel);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Trim cycle: could not read sentinel memory usage");
            return;
        }
        finally
        {
            s_dbLock.ExitReadLock();
            StoreLockHolders.Unregister(readHoldId);
        }

        /* #8535: the threshold counts only what a trim can free. The pinned tags (ART indexes and the rest) stay resident through a
           limit change, so a store whose indexes alone pass the threshold would trip the trim every minute, and each trim empties the
           two caches the tabs then read again, for no memory gained. A tick under the threshold writes no line: the open and close
           lines carry the numbers, and a line a minute that says "nothing" only buries the ticks that did something. */
        if (beforeBytes is null || ReclaimableBytes(beforeBytes.Value, beforeTags) < TrimThresholdBytes)
            return;

        /* Never wait — a reader must never block behind the trim (#4262 round 1 finding 1). If the write
           lock is busy, skip this cycle; the next one TrimInterval later gets another try. The wait is
           TrimLockWaitForTests: zero outside tests. */
        /* Counted as this initializer's parked writer while it waits (#8490), so a test that holds the lock against the cycle can
           tell this cycle's wait from another initializer's. Zero wait outside tests, so the count is never raised there. */
        Interlocked.Increment(ref _parkedWriters);
        try
        {
            if (!s_dbLock.TryEnterWriteLock(TrimLockWaitForTests))
            {
                RecordTrimSkip();
                _logger?.LogDebug(
                    "Trim cycle: skipped, write lock unavailable ({BeforeMb:F0} MiB in use)",
                    beforeBytes.Value / (1024.0 * 1024.0));
                LogTrimTick(beforeTags, $"Over the {Mb(TrimThresholdBytes)} MB trim threshold, but the local database was busy, so the trim was skipped.", closedServerName);
                return;
            }
        }
        finally
        {
            Interlocked.Decrement(ref _parkedWriters);
        }
        var writeHoldId = StoreLockHolders.Register(nameof(RunMemoryTrimCycle), "DuckDbInitializer.cs", write: true);

        var stopwatch = Stopwatch.StartNew();
        try
        {
            /* Re-read under the lock: _sentinel can't change underneath us now (s_dbLock is exclusive),
               but Dispose could have released it between the unlocked read above and taking this lock. */
            var lockedSentinel = _sentinel;
            if (lockedSentinel is null)
                return;

            var configuredMemoryLimit = ConfiguredMemoryLimit;

            /* #8535: the target sits above the memory the buffer manager cannot give up (ART indexes, the object cache and the
               other tags that are not a cache of the database file), because DuckDB refuses a limit below what it holds
               that cannot be evicted. A 64 MB target failed every minute once the indexes alone held more than that, and the
               failure only reached a Debug line, so the trim never ran and nothing said so. */
            var target = TrimTargetOverrideForTests ?? TrimTargetFor(TryReadMemoryTags(lockedSentinel));
            string? lowerFailure = null;
            try
            {
                using var lower = lockedSentinel.CreateCommand();
                lower.CommandText = $"SET memory_limit='{target}'";
                lower.ExecuteNonQuery();
            }
            catch (DuckDBException ex)
            {
                lowerFailure = ex.Message.Split('\n')[0].Trim();
            }
            finally
            {
                /* The limit goes back whether or not it came down: DuckDB keeps the old limit when a lowering fails, and
                   putting it back anyway costs nothing and never leaves a trim's limit behind. */
                using var restore = lockedSentinel.CreateCommand();
                restore.CommandText = $"SET memory_limit='{configuredMemoryLimit}'";
                restore.ExecuteNonQuery();
            }

            if (lowerFailure is not null)
            {
                LogTrimTick(TryReadMemoryTags(lockedSentinel),
                    $"Over the {Mb(TrimThresholdBytes)} MB trim threshold, but DuckDB would not lower memory_limit to {target}: {lowerFailure}",
                    closedServerName);
                return;
            }

            /* #4262 round 3: only incremented once both SET statements above actually ran, so a test can
               assert the cycle really executed instead of asserting side effects that hold whether or not
               it did (memory_limit round-trips either way if nothing touched it; process working set
               drifts down from GC noise alone around a bare GC.Collect()). Plain increment, not
               Interlocked: only reachable while this thread holds s_dbLock's write lock, which already
               serializes every writer against this field. */
            CompletedTrimCycleCount++;

            stopwatch.Stop();
            var afterBytes = ReadSentinelMemoryUsageBytes(lockedSentinel);
            _logger?.LogDebug(
                "Trim cycle: {BeforeMb:F0} MiB -> {AfterMb:F0} MiB in {ElapsedMs}ms (memory_limit {Target} -> {Configured})",
                beforeBytes.Value / (1024.0 * 1024.0),
                (afterBytes ?? 0) / (1024.0 * 1024.0),
                stopwatch.ElapsedMilliseconds,
                target,
                configuredMemoryLimit);
            LogTrimTick(TryReadMemoryTags(lockedSentinel),
                $"Trimmed from {Mb((long)beforeBytes.Value)} MB to {Mb((long)(afterBytes ?? 0))} MB in {stopwatch.ElapsedMilliseconds} ms " +
                $"(memory_limit {target}, then {configuredMemoryLimit}).",
                closedServerName);
        }
        finally
        {
            s_dbLock.ExitWriteLock();
            StoreLockHolders.Unregister(writeHoldId);
        }
    }

    /// <summary>
    /// Counts one busy-skipped trim cycle and writes the hourly Information line (#5650). Locked because the
    /// read-lock skip runs with no lock held, so two callers can reach it at once.
    /// </summary>
    private void RecordTrimSkip()
    {
        lock (_trimSkipGate)
        {
            var now = UtcNow();
            _trimSkipSinceUtc ??= now;
            _trimSkipCount++;
            var span = now - _trimSkipSinceUtc.Value;
            if (span < TrimSkipLogInterval)
                return;

            _logger?.LogInformation(
                "Memory trim skipped {Count} time(s) in the last {Minutes:F0} min because the local database was busy",
                _trimSkipCount, span.TotalMinutes);
            _trimSkipCount = 0;
            _trimSkipSinceUtc = null;
        }
    }

    /// <summary>
    /// Reads the sentinel's current memory usage in bytes (#4262 round 1 finding 1). Returns null if the
    /// read fails — a busy or torn connection is a "skip this cycle", not an error.
    ///
    /// <para><b>Casts the sum to BIGINT in SQL rather than converting in C# (#4262 round 3, my ruling).</b>
    /// <c>sum(memory_usage_bytes)</c> is a DuckDB <c>SUM</c> over a <c>BIGINT</c> column, which DuckDB
    /// always promotes to <c>HUGEINT</c> — regardless of the summed magnitude, not just on overflow — and
    /// DuckDB.NET maps <c>HUGEINT</c> to <see cref="System.Numerics.BigInteger"/>, which does not implement
    /// <see cref="IConvertible"/>. <c>Convert.ToDouble(object)</c> requires that interface and threw
    /// <see cref="InvalidCastException"/> on every call before this fix, confirmed empirically (a 3.2MB
    /// sentinel: "Unable to cast object of type 'System.Numerics.BigInteger' to type
    /// 'System.IConvertible'") — always caught by the try/catch below and logged at Debug, so
    /// <see cref="RunMemoryTrimCycle"/> always saw <c>beforeBytes is null</c> and returned before ever
    /// taking the write lock. The <c>CAST(... AS BIGINT)</c> here keeps the result a plain <c>long</c>,
    /// which <see cref="Convert.ToDouble(object)"/> handles directly. <c>duckdb_memory()</c> exists on the
    /// DuckDB version Lite ships, so there is no fallback to an older, table-function-less build.</para>
    ///
    /// <para>Internal so a test can drive it against a real connection instead of unit-testing a
    /// conversion helper in isolation — the isolated version passed while the real read always failed,
    /// which is exactly how the original bug went unnoticed.</para>
    /// </summary>
    internal double? ReadSentinelMemoryUsageBytes(DuckDBConnection connection)
    {
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT CAST(sum(memory_usage_bytes) AS BIGINT) FROM duckdb_memory()";
            var result = cmd.ExecuteScalar();
            if (result != null && result != DBNull.Value)
                return Convert.ToDouble(result);
        }
        catch (Exception ex)
        {
            _logger?.LogDebug(ex, "Trim cycle: could not read sentinel memory usage");

            /* The backstop for a fatal error that no collector reports (every server paused, say): this read
               runs on the sentinel every TrimInterval, and on an invalidated database it fails like any other. */
            ReportFailure(ex);
        }

        return null;
    }

    /// <summary>
    /// The <c>memory_limit</c> the trim cycle restores after trimming — parsed out of
    /// <see cref="ConnectionString"/> rather than repeated as a second literal, so the two can never
    /// drift apart (#4262 round 1 finding 1).
    /// </summary>
    private string ConfiguredMemoryLimit
    {
        get
        {
            foreach (var part in ConnectionString.Split(';'))
            {
                var eq = part.IndexOf('=');
                if (eq > 0 && part[..eq].Trim().Equals("memory_limit", StringComparison.OrdinalIgnoreCase))
                    return part[(eq + 1)..].Trim();
            }
            return MainConnectionMemoryLimit; // unreachable — ConnectionString always sets memory_limit
        }
    }

    /// <summary>
    /// Closes the sentinel (#4262) so the next open genuinely re-reads <c>_databasePath</c> from disk
    /// instead of reattaching to DuckDB.NET's cached handle for the file that is about to come down.
    /// Only safe under the write lock — a live reader could otherwise still be attached when the caller
    /// deletes the file right after this returns. A no-op if the sentinel was never opened (a fresh
    /// install's first <see cref="InitializeAsync"/>) or is already closed (a repeat call).
    /// </summary>
    private void ReleaseSentinel()
    {
        _sentinel?.Dispose();
        _sentinel = null;
    }

    /// <summary>
    /// Opens the sentinel (#4262) once the on-disk file reflects what callers should now see — after
    /// <see cref="InitializeCoreAsync"/> has finished creating tables (including any storage-version
    /// migration) or rebuilding them for a reset. Must run before the write lock guarding that rebuild is
    /// released, or a caller could open in the gap between the file landing and the sentinel pinning it.
    /// </summary>
    private void ReopenSentinel()
    {
        var connection = NewMainConnection();
        connection.Open();
        _sentinel = connection;
    }

    /// <summary>
    /// Closes the sentinel connection so the database file is free to move or delete once the app is
    /// shutting down (#4262). Safe to call more than once and safe to call before the sentinel was ever
    /// opened — both collapse to <see cref="ReleaseSentinel"/>'s existing no-op cases.
    ///
    /// <para><b>Never throws, and never waits unboundedly (#4262 round 1 finding 2).</b> This runs on the
    /// UI thread from <c>MainWindow_Closing</c>, so the old unbounded <c>AcquireWriteLock()</c> could hang
    /// the window close behind an in-flight archival or compaction. Bounded to
    /// <see cref="DisposeWriteLockTimeout"/>, and on a timeout the sentinel is released anyway — a closing
    /// app has nobody left to protect from a torn read, and a leaked handle would block the file from ever
    /// being deleted or moved. Calls <see cref="s_dbLock"/> directly rather than <see cref="AcquireWriteLock"/>,
    /// which throws <see cref="TimeoutException"/> on its own timeout path — exactly what Dispose must not do.</para>
    /// </summary>
    public void Dispose()
    {
        /* A reopen after a fatal error must not leave a sentinel open for an app that is closing: no new reopen
           starts once this is set, a waiting attempt gives up, and an attempt that was running when it was set closes
           the sentinel it opened (MarkReopened). */
        MarkDisposed();

        /* A plan regression bucket build in flight is cancelled and waited for, so none runs a hold against the closing store. Bounded
           and never throwing, like the rest of Dispose. */
        try
        {
            PerformanceMonitorLite.Analysis.DuckDbFactCollector.BucketCache.StopForClose(this, BucketBuildStopWait);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Dispose failed while stopping the plan regression bucket builds");
        }

        /* Stop the trim timer (#4262 round 1) and wait briefly for an in-flight tick to finish, before
           the lock attempt below (#4262 round 3 finding 3). Timer.Dispose() alone only stops FUTURE
           callbacks — a callback already running on a thread pool thread keeps running after this call
           returns, so without waiting here an in-flight tick could still be reading through, or writing
           through, the sentinel while ReleaseSentinel(WithoutLock) below closes it out from under it. A
           tick's own read- or write-lock-held section is a handful of quick queries — milliseconds — so
           1s is generous, not a real wait in the common case; never unbounded, same "Dispose must never
           hang" reasoning as DisposeWriteLockTimeout below. Its own try/catch: this must never throw
           either, same reason as the rest of Dispose. */
        try
        {
            var trimTimerStopped = new ManualResetEvent(false);
            if (_trimTimer.Dispose(trimTimerStopped) && trimTimerStopped.WaitOne(TimeSpan.FromSeconds(1)))
            {
                trimTimerStopped.Dispose();
            }
            /* else: a tick outlived the wait (or the timer was already disposed) - the runtime still signals
               this handle when the tick ends, so it must stay open; the finalizer reclaims it (#4262). */
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Dispose failed while stopping the trim timer");
        }

        try
        {
            /* If this thread already holds a read lock, TryEnterWriteLock does not return false — it
               throws LockRecursionException immediately, since s_dbLock is NoRecursion. Check first and
               release without the lock in that case: nothing else can be reorganizing the file while this
               thread holds a read lock, because a write can't be in flight at the same time. */
            if (s_dbLock.IsReadLockHeld)
            {
                ReleaseSentinelWithoutLock();
                return;
            }

            /* #5650: not registered with StoreLockHolders, because Dispose runs at shutdown only. */
            if (s_dbLock.TryEnterWriteLock(DisposeWriteLockTimeout))
            {
                try
                {
                    ReleaseSentinel();
                }
                finally
                {
                    s_dbLock.ExitWriteLock();
                }
            }
            else
            {
                _logger?.LogWarning(
                    "Dispose timed out after {Timeout} waiting for the write lock; releasing the sentinel without it",
                    DisposeWriteLockTimeout);
                ReleaseSentinelWithoutLock();
            }
        }
        catch (Exception ex)
        {
            /* Dispose must never throw — this runs on the UI thread's Closing handler, where an exception
               would abort shutdown (#4262 round 1 finding 2). */
            _logger?.LogError(ex, "Dispose failed while releasing the DuckDB sentinel");
        }
    }

    /// <summary>
    /// How long <see cref="Dispose"/> waits for the write lock before giving up and releasing the sentinel
    /// unprotected (#4262 round 1 finding 2). Short and fixed: unlike <see cref="LocalDataService"/>'s
    /// configurable write-lock budget, there is no host to declare a different number for — this is the
    /// one caller that runs on a UI thread during shutdown, where the app is going away either way.
    /// </summary>
    private static readonly TimeSpan DisposeWriteLockTimeout = TimeSpan.FromSeconds(2);

    /// <summary>
    /// How long <see cref="Dispose"/> waits for a plan regression bucket build to end after cancelling it (#9994). A build ends at the
    /// end of the hold it is in, a few seconds at most, and a close that outlasts this goes on without it.
    /// </summary>
    private static readonly TimeSpan BucketBuildStopWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Cancels the plan regression bucket builds of this store and completes once each has ended (#9994). Called before the write lock is
    /// taken, since the wait is an await and the lock is thread-affine. No build starts until the reset has ended (<see cref="ResetDatabaseCoreAsync"/>
    /// resumes them), so none begins a hold against the store while its files are replaced.
    /// </summary>
    internal Task StopBucketBuildsAsync() => PerformanceMonitorLite.Analysis.DuckDbFactCollector.BucketCache.StopAsync(this);

    /// <summary>Lets bucket builds start again after a reset, with the old store's kept buckets dropped. A store that was not stopped is left as it is.</summary>
    internal void ResumeBucketBuilds() => PerformanceMonitorLite.Analysis.DuckDbFactCollector.BucketCache.Resume(this);

    /// <summary>Drops the plan regression buckets kept for a server the app removed (#9994), so a removed server leaves no kept rows behind.</summary>
    internal void ForgetBucketServer(int serverId) => PerformanceMonitorLite.Analysis.DuckDbFactCollector.BucketCache.DropServer(this, serverId);

    /// <summary>
    /// Releases the sentinel without the write lock (#4262 round 1 finding 2) — used when this thread
    /// already holds the read lock, or when the write lock wait timed out. <see cref="Interlocked"/> rather
    /// than the plain null-then-dispose <see cref="ReleaseSentinel"/> uses, because without the write lock
    /// excluding other threads, a plain check-then-dispose could race a concurrent <see cref="ReopenSentinel"/>
    /// and dispose the wrong connection. This path only runs at shutdown or on a rare read-lock-held
    /// re-entry, so the residual race (this thread and a reset both touching <see cref="_sentinel"/>
    /// without a shared lock) is accepted rather than engineered away.
    /// </summary>
    private void ReleaseSentinelWithoutLock()
    {
        var connection = Interlocked.Exchange(ref _sentinel, null);
        connection?.Dispose();
    }

    /* Tables that have parquet archives — views are created to UNION hot data with archived parquet files.
       Catalog-driven: every collector table (from CollectorCatalog) plus the two non-collector time-series
       tables (config_alert_log, collection_log). Adding a collector to the catalog gives it an archive view
       for free — no hand-maintained list to keep in sync. Mirrors ArchiveService.ArchivableTables (same set,
       same derivation); a test pins the two against each other and against the catalog. */
    internal static readonly string[] ArchivableTables =
        /* StoredCollectors, not CollectorCatalog.All: Lite does not CREATE the PostgreSQL collectors' tables
           (it has no PostgreSQL target and cannot get one), so an archive view over them would reference a
           table that does not exist. */
        DuckDbSchemaGenerator.StoredCollectors.Select(c => c.TargetTable)
            .Concat(["config_alert_log", "collection_log"])
            .ToArray();

    /* Archive views for these tables must DEDUP the hot∪parquet union on a server-side natural key.
       The 512MB emergency reset (ArchiveService.ArchiveAllAndResetAsync) archives all hot data to parquet
       AND wipes collection_log, so the next cycle re-collects recent history into the hot store while the
       parquet tier still holds it — the plain UNION ALL would then show each re-collected event twice.
       The local surrogate prefix id (job_history_id / default_trace_event_id) is a per-process counter
       (CollectionIdGenerator), so it is NOT stable across re-collection and cannot be the key — only the
       SQL-Server-side identity is. Normal archival keeps hot and parquet disjoint, and the watermark reads
       take the greater of the live and the archived maximum (see RemoteCollectorService.GetLastCollectedTimeAsync
       and its siblings), so a reset does not send a collector back to its fallback window. Builds before that
       read stored the fallback window's events again after a reset, and those copies stay in the archive; a
       watermark read that fails still takes the fallback window. Tables with no entry keep the plain union.
       Value = the PARTITION BY column list for the QUALIFY ROW_NUMBER dedup. */
    private static readonly Dictionary<string, string> ArchiveViewDedupKeys =
        new(StringComparer.Ordinal)
        {
            /* No key for blocked_process_reports, long_query_completions or system_health_events, though copies
               that a cycle after a reset stored again stay in their archives: a rule in the view would run over
               the whole archive on every read, because collection_time, which some of their readers filter on, is
               not part of an event's identity and cannot run below it. Their readers drop those copies after their
               own filter instead (StoredEventCopies). */
            /* No key for memory_pressure_events: no later batch stored any of its rows again. Its identical rows
               come from one batch: distinct events whose ring-buffer time lost its milliseconds before #2751. */
            /* No key for cpu_utilization_stats: an exact copy of a sample changes no average, maximum or chart
               line, and a window over the largest table would cost every read of it. */
            /* No key for query_store_stats: its rows are cumulative snapshots of an interval, the open interval is
               read again every cycle by design, and every reader takes the latest snapshot per interval or plan.
               QueryStoreTextFiles.SourceFor builds a copy of this plain-union source shape, so a change here changes it there too (#11245). */
            /* sysjobhistory.instance_id: a unique monotonic IDENTITY per server that survives
               sp_purge_jobhistory — JobHistoryCollector's exact-and-complete dedup watermark.
               run_datetime is in the key so DuckDB can run a reader's run_datetime filter BELOW the window
               (#5457): DuckDB moves a filter under a window only when the filter reads nothing but PARTITION BY
               columns. Keyed on (server_id, instance_id) alone, every Job History read sorted the server's whole
               archive, message text included, before it could drop a row: on a 30-server store that took a
               per-server read from 0.7 s to 11 s and ran Lite's 1 GB cap out of memory. It does not change
               which copies collapse: run_datetime is worked out on the server from the msdb row's own run_date
               and run_time, which never change for an instance_id, so every copy of a run carries the same value. */
            ["job_history"] = "server_id, instance_id, run_datetime",
            /* The default trace's EventSequence is unique within a trace; pairing it with event_time
               (the StartTime watermark) keeps events distinct across the server restarts that reset
               EventSequence, and groups identical re-collected rows (NULLs included) for dedup. */
            ["default_trace_events"] = "server_id, event_time, event_sequence",
            /* No key for deadlocks: a window over the archive carries every row's graph, which averages tens of
               kilobytes, through the operator on every read, and a read that filters on collection_time cannot run
               its filter below it. Their readers hide a stored copy after their own filter instead, keeping the
               copy the startup cleanup keeps (StoredEventCopies.Deadlocks). */
        };

    /* Tables whose dedup keeps the EARLIEST collected copy instead of the newest (the default). No table needs it
       now that deadlocks are hidden per read, but the rule stays for a table that does. */
    private static readonly HashSet<string> ArchiveViewDedupKeepsEarliest = new(StringComparer.Ordinal);

    /// <summary>
    /// The oldest DuckDB release whose files the main store must stay readable by (#6523). Without it, DuckDB 2.0 writes a new store
    /// with storage version 999, which DuckDB 1.5.6.1 refuses to open ("we can only read versions between 64 and 68"). With it, 2.0
    /// writes storage version 68, and 1.5.6.1 opens the file read-write and read-only, so rolling back to an earlier Lite keeps the
    /// history. DuckDB 1.5 accepts the setting too. Drop it a release or two after the first release on DuckDB 2.0 ships.
    /// </summary>
    internal const string StorageCompatibilityVersion = "v1.5.0";

    /// <summary>
    /// Gets the connection string for the DuckDB database.
    /// - checkpoint_threshold=1GB: disables automatic WAL checkpoints to prevent
    ///   2-3s stop-the-world stalls during collector writes. Manual CHECKPOINT
    ///   runs between collection cycles instead.
    /// - memory_limit=<see cref="MainConnectionMemoryLimit"/> (2GB, #5381; was 1GB): caps the resting buffer pool so it doesn't grow
    ///   unbounded as the archive directory fills with parquet files (the
    ///   ".tmp dir caching" path is the actual driver of #933's titled
    ///   complaint — uncapped, buffer pool grows toward 80% of system RAM).
    ///   ArchiveService raises this temporarily for parquet COPY operations,
    ///   which need more headroom due to a DuckDB pre-reservation behavior.
    /// - threads=<see cref="MainConnectionThreads"/> (min(8, processors, memory limit / 256 MB), #5381, #5457): bounds the per-thread buffers of a wide read.
    /// - parquet_metadata_cache is deliberately left at DuckDB's default, off (#5377). Measured on DuckDB
    ///   1.5.5, turning it on cut the bind of a 518-file union_by_name read from about 140 ms to about 45 ms,
    ///   and a file replaced at the same path (compaction's swap, the Query Store repair) still read its new
    ///   bytes on a fresh connection of the same instance. But the cache lives in the OBJECT_CACHE, which the
    ///   buffer manager cannot evict and which counts against memory_limit: 38 MB for those 518 files, growing
    ///   with every 8192-row group of every file. Once it is over the trim cycle's 64 MB target, the trim's
    ///   `SET memory_limit` fails with "could not free up enough memory" and the trim stops working. The file
    ///   count is the real cost of a bind, and compaction (this issue) is what keeps that count down.
    /// - prefetch_all_parquet_files=true (#9362): DuckDB's default reads a local Parquet file one column chunk at a time. With the
    ///   archive's 2,048-row row groups (#5381, kept) a wide scan of many files becomes tens of thousands of small serial reads, and
    ///   that is where the 168 hour Query Store regressions and top queries reads spent nearly all their time. With the setting on,
    ///   each column chunk the scan needs is fetched whole. It is NOT in this string: the win-arm64 DuckDB library rejects the
    ///   option at open ("options were not recognized") and Lite would not start (#9553). <see cref="NewMainConnection"/> sets it
    ///   with <c>SET</c> right after every open instead. Only this main connection takes it: the archive service and compaction
    ///   open their own in-memory connections, and the memory limit still bounds what a read may hold (the #5381 memory tests run
    ///   through this connection string).
    /// - storage_compatibility_version=<see cref="StorageCompatibilityVersion"/>: a store that DuckDB 2.0 creates stays readable by DuckDB 1.5, so a user who rolls
    ///   back to an earlier Lite keeps their history (#6523).
    /// </summary>
    public string ConnectionString =>
        $"Data Source={_databasePath};memory_limit={MainConnectionMemoryLimit};threads={MainConnectionThreads};checkpoint_threshold=1GB;storage_compatibility_version={StorageCompatibilityVersion}";

    /// <summary>
    /// The main connection's resting <c>memory_limit</c> (#5381, owner ruling 2026-10-06). It was 1 GB, which
    /// failed five measured wide reads (Query Store and query stats text over a multi-day archive) with
    /// out-of-memory; at 2 GB and <see cref="MainConnectionThreads"/> threads every measured read passes and the
    /// worst peak is 1,100 MB. Every place that puts the limit back after lowering or raising it (the trim
    /// cycle, <c>ArchiveService.WithRaisedCopyMemoryLimit</c>) restores to THIS property (the user's setting), never a literal.
    /// Compaction's own in-memory 4 GB instance and the data importer's plain connection are separate DuckDB
    /// instances and do not use it.
    /// </summary>
    internal static string MainConnectionMemoryLimit => $"{ConfiguredMemoryLimitGb}GB";

    /// <summary>
    /// The user's DuckDB memory limit in whole GB (#5457, owner ruling 2026-10-08), set once at startup from
    /// settings.json by <c>DuckDbMemoryLimitSetting.LoadAtStartup</c>. Defaults to
    /// <see cref="DuckDbMemoryLimitSetting.DefaultGb"/> (2 GB, #5381). <c>memory_limit</c> belongs to a DuckDB
    /// instance, so a value changed in Settings takes effect at the next start.
    /// </summary>
    internal static int ConfiguredMemoryLimitGb { get; set; } = Services.DuckDbMemoryLimitSetting.DefaultGb;

    /// <summary>
    /// The main connection's <c>threads</c> (#5381, #5457): derived from the memory setting by
    /// <see cref="ThreadsFor"/>, min(8, logical processors, memory limit / 256 MB), at least 1. Unset, DuckDB used
    /// every core, and on a 32-core machine five reads that pass at 8 threads ran out of memory at 1 GB because
    /// each thread holds its own buffers. It follows <see cref="ConfiguredMemoryLimitGb"/> (the resting limit),
    /// so it is fixed for the life of the process: the trim cycle (which only moves memory_limit to 64 MB and
    /// back) and the COPY raise (memory_limit up to the larger of 4 GB and the setting, then back) never touch it.
    /// </summary>
    internal static int MainConnectionThreads =>
        ThreadsFor(ConfiguredMemoryLimitGb, Environment.ProcessorCount);

    /// <summary>The most threads the main connection uses, whatever the memory setting or core count.</summary>
    internal const int MainConnectionThreadCap = 8;

    /// <summary>
    /// Memory each DuckDB thread gets at the limit (256 MB, double DuckDB's documented 125 MB per-thread minimum),
    /// so the 2 GB default is exactly the 8-thread cap and the 1 GB minimum runs 4 threads. Measured on the
    /// Lite store (Job History over 20 weeks and the top-queries read over 90 days, 32 cores, 1 GB and 4 GB):
    /// 4 and 8 threads took the same time, while 16 and 32 threads were slower and peaked 20-70% higher in
    /// memory, so a raised memory setting does not raise the thread count past the cap.
    /// </summary>
    internal const int MainConnectionMemoryPerThreadMb = 256;

    internal static int ThreadsFor(int memoryGb, int cores) =>
        Math.Max(1, Math.Min(Math.Min(MainConnectionThreadCap, cores), memoryGb * 1024 / MainConnectionMemoryPerThreadMb));

    /// <summary>
    /// Ensures the database exists and all tables are created, then opens the sentinel (#4262).
    /// Handles DuckDB version mismatches by exporting data to Parquet, recreating the database, and importing.
    ///
    /// <para>Takes the write lock for its whole body — including <see cref="ResetDatabaseAsync"/>'s
    /// destructive path calling the lock-free <see cref="InitializeCoreAsync"/> directly instead of this
    /// method, since <see cref="s_dbLock"/> is <see cref="LockRecursionPolicy.NoRecursion"/> and a second
    /// <c>AcquireWriteLock</c> on the same (already-holding) thread would throw rather than nest.</para>
    /// </summary>
    public async Task InitializeAsync()
    {
        using var writeLock = AcquireWriteLock();

        /* A repeat call (a test re-initializing the same instance, say) must not leak the previous
           sentinel — ReleaseSentinel is a no-op the first time, when there is nothing to release yet. */
        ReleaseSentinel();

        await InitializeCoreAsync();

        /* An interrupted reset's preserved rows go back before the sentinel opens, so no caller can read or
           write the preserved tables while they are still missing rows. */
        await RecoverPendingPreservedRestoreCoreAsync();

        /* Only now, with tables created (or migrated) and archive views/analysis schema in place, is the
           on-disk file what callers should see. Opening here — still under the write lock — means no
           caller can attach to a partially-initialized file. */
        ReopenSentinel();

        /* Once per start (#5377): a nearly full volume is the cause behind a compaction or CHECKPOINT that
           fails part way, so it is named up front rather than inferred from the I/O error. */
        WarnIfDataVolumeLow(compactionNeedBytes: 0, atStartup: true);
    }

    /// <summary>
    /// Test seam (#5208): takes over a database file a test copied from one that <see cref="InitializeAsync"/>
    /// had already built, instead of rebuilding the schema. <see cref="InitializeAsync"/> holds the one
    /// process-wide write lock for its whole ~80-statement body, and a suite that runs it once per test class
    /// or per test queues every other test's database read behind it. Only the sentinel is opened here, which
    /// is what <see cref="InitializeAsync"/> ends with for a file that needs no migration. Production never
    /// calls it.
    ///
    /// <para>The write lock covers only the hand-over of the sentinel. The copy is a file no other code has
    /// open, so opening a connection on it needs no lock, and doing that inside the lock cost every copy
    /// about 40 ms of exclusive hold, measured, which queued every other test's read behind it (#5208). The
    /// copy's own <c>store_identity</c> row is renewed by <c>PreinitializedDuckDb.CopyTo</c> before this runs,
    /// also without the lock.</para>
    /// </summary>
    internal void AdoptInitializedFileForTests()
    {
        var connection = NewMainConnection();
        try
        {
            connection.Open();
            using var writeLock = AcquireWriteLock();
            ReleaseSentinel();
            _sentinel = connection;
            connection = null!;
            BumpArchiveViewGeneration();
        }
        finally
        {
            connection?.Dispose();
        }
    }

    private bool _identityReadFailed;

    /// <summary>
    /// The exact C2 branch of the interrupted-reset recovery. The marker's identity equals the database file's
    /// own, so the file is the one the preserved copy was taken from and holds every row, the promoted archive
    /// files included. Deletes the promoted files, rebuilds the archive views (the Core form: the caller holds
    /// the write lock), then the marker and the directory, in that order, so a crash part-way repeats safely.
    /// Returns false, having changed nothing, when the identities differ; sets <c>_identityReadFailed</c> when
    /// the identity could not be read.
    /// </summary>
    private async Task<bool> TryFinishUnchangedDatabaseResetAsync(
        string markerIdentity, IReadOnlyList<string> promotedNames, string restoreMarkerPath, string dirPath)
    {
        _identityReadFailed = false;
        string? currentIdentity;
        try
        {
            using var connection = NewMainConnection();
            await connection.OpenAsync();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT id FROM store_identity LIMIT 1";
            currentIdentity = (await cmd.ExecuteScalarAsync()) as string;
        }
        catch (Exception ex)
        {
            _identityReadFailed = true;
            _logger?.LogError(ex, "Could not read the database identity to finish an interrupted reset; nothing was changed. The next start retries.");
            return false;
        }

        if (!string.Equals(currentIdentity, markerIdentity, StringComparison.Ordinal)) return false;

        foreach (var name in promotedNames)
        {
            if (name != Path.GetFileName(name) || !name.EndsWith(".parquet", StringComparison.OrdinalIgnoreCase)) continue;
            var file = Path.Combine(_archivePath, name);
            if (File.Exists(file)) File.Delete(file);
        }

        await CreateArchiveViewsCoreAsync();
        File.Delete(restoreMarkerPath);
        if (Directory.Exists(dirPath)) Directory.Delete(dirPath, recursive: true);
        _logger?.LogInformation(
            "Finished an interrupted reset: the database file was never replaced, so {Count} promoted archive files were removed and nothing was restored",
            promotedNames.Count);
        return true;
    }

    /// <summary>
    /// Finishes a reset restore that a crash interrupted, and removes the leftovers of one that did not need
    /// finishing. Runs inside <see cref="InitializeAsync"/>, after the schema exists and before the sentinel
    /// opens, because every reader and writer of the preserved tables needs <see cref="InitializeAsync"/> first:
    /// <c>MainWindow.xaml.cs</c> awaits it before the collectors start, and the alert engine's seeding, the mute
    /// rules and the MCP server all sit behind that same call. It takes no lock of its own; the caller holds the
    /// write lock (<see cref="s_dbLock"/> does not allow recursion). <see cref="InitializeCoreAsync"/> does not
    /// call it, since the reset path runs that method and does its own restore.
    ///
    /// <para>It is idempotent: the restore inserts with conflict-ignoring SQL, and the marker is deleted before
    /// its directory, so a crash at any point leaves a state the next start handles the same way.</para>
    ///
    /// <para>It only READS the reset export marker. The archive service's removal of unfinished reset exports
    /// runs in the archival path, about an hour after start, so it has not run yet at this point; the export
    /// marker's presence is what tells this method that the reset never started.</para>
    ///
    /// <para>The crash points: C0 and C6 leave no restore marker (orphan sweep); C1 leaves both markers (drop the
    /// copy, restore nothing); C2 is a marker whose identity equals the database file's own (the file was never
    /// replaced: remove the promoted files, restore nothing); C3-C5 and the legacy marker with no identity line
    /// restore and keep the promoted files. A marker file that is unreadable (empty, garbage, or naming a
    /// directory that is not a preserve directory) is its own case: it is logged as an error and nothing is
    /// restored or deleted. While a marker file is still there after the pass (a failed restore, an unreadable
    /// identity or an unreadable marker), the orphan sweep is skipped.</para>
    ///
    /// <para>It never throws. Any failure is logged with the marker and directory paths and startup continues;
    /// the next start tries again.</para>
    /// </summary>
    private async Task RecoverPendingPreservedRestoreCoreAsync()
    {
        string? markerDir = null;
        try
        {
            if (!Directory.Exists(_archivePath)) return;

            var resetMarkerPath = Path.Combine(_archivePath, PreservedTableRestore.ResetExportMarkerFileName);
            var restoreMarkerPath = Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerFileName);
            var writingPath = Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerWritingFileName);

            /* A leftover .writing file means the crash came before the marker was complete. It is never
               trusted: the marker only appears through the atomic rename. */
            if (File.Exists(writingPath)) File.Delete(writingPath);

            var hasMarker = PreservedTableRestore.TryReadMarker(
                _archivePath, out var dirName, out var tables, out var markerIdentity, out var promotedNames);

            if (!hasMarker && File.Exists(restoreMarkerPath))
            {
                /* The marker file is there but holds nothing usable (empty or garbage). It is a pending
                   restore this start cannot read, so nothing is restored, nothing is deleted and the orphan
                   sweep is skipped: every preserve directory may be the only copy of the saved settings. */
                var preserved = Directory.EnumerateDirectories(_archivePath, PreservedTableRestore.PreserveDirectoryPrefix + "*").ToList();
                _logger?.LogError(
                    "Restore marker {Marker} is unreadable; nothing was restored or deleted. Preserved copies: {Directories}. Deleting the marker discards the saved settings and unlocks them.",
                    restoreMarkerPath, preserved.Count == 0 ? "(none)" : string.Join(", ", preserved));
                return;
            }

            if (hasMarker)
            {
                var dirPath = Path.Combine(_archivePath, dirName);
                var dirIsValid = dirName == Path.GetFileName(dirName)
                    && dirName.StartsWith(PreservedTableRestore.PreserveDirectoryPrefix, StringComparison.Ordinal);
                markerDir = dirIsValid ? dirName : null;

                if (!dirIsValid)
                {
                    /* The marker names a directory that is not a preserve directory: nothing is restored, and
                       the sweep below is skipped so no preserved copy is deleted. */
                    var preserved = Directory.EnumerateDirectories(_archivePath, PreservedTableRestore.PreserveDirectoryPrefix + "*").ToList();
                    _logger?.LogError(
                        "Restore marker {Marker} names {Directory}, which is not a preserve directory; nothing was restored or deleted. Preserved copies: {Directories}. Deleting the marker discards the saved settings and unlocks them.",
                        restoreMarkerPath, dirName, preserved.Count == 0 ? "(none)" : string.Join(", ", preserved));
                    return;
                }
                else if (File.Exists(resetMarkerPath))
                {
                    /* C1: the reset export marker is present, so the reset never started and the live tables
                       were never emptied. The copy is stale; drop it without restoring. */
                    File.Delete(restoreMarkerPath);
                    if (Directory.Exists(dirPath)) Directory.Delete(dirPath, recursive: true);
                    markerDir = null;
                }
                else if (markerIdentity != null && await TryFinishUnchangedDatabaseResetAsync(
                    markerIdentity, promotedNames, restoreMarkerPath, dirPath))
                {
                    /* C2 (exact): the database file is the one the copy was taken from, so it holds every row
                       and the promoted files were removed, with no restore. */
                    markerDir = null;
                }
                else if (markerIdentity != null && _identityReadFailed)
                {
                    /* The identity could not be read: nothing was touched, and the next start retries. */
                }
                else
                {
                    /* C3-C5, and a marker with no identity line (the legacy format, whose C2 cannot be told
                       from the others): the copy is complete and the reset's export marker is gone, so the
                       reset started or finished. Put every listed table back and keep the promoted files; rows
                       already present win. */
                    var restored = 0;
                    var failed = false;
                    var connection = NewMainConnection();
                    try
                    {
                        await connection.OpenAsync();
                        foreach (var table in tables)
                        {
                            var parquet = Path.Combine(dirPath, table + ".parquet");
                            if (!File.Exists(parquet))
                            {
                                failed = true;
                                _logger?.LogError("Preserved table {Table} is listed in the restore marker but its copy {File} is missing", table, parquet);
                                continue;
                            }
                            try
                            {
                                if (!IsPlainIdentifier(table)) throw new InvalidDataException($"Not a table name: {table}");
                                await PreservedTableRestore.RestoreTableAsync(connection, table, parquet);
                                restored++;
                            }
                            catch (Exception ex)
                            {
                                failed = true;
                                _logger?.LogError(ex, "Could not restore preserved table {Table} from {File}", table, parquet);
                            }
                        }
                    }
                    catch (Exception ex)
                    {
                        failed = true;
                        _logger?.LogError(ex, "Could not open the database to restore the preserved tables from {Directory}", dirPath);
                    }
                    finally
                    {
                        connection.Dispose();
                    }

                    if (failed)
                    {
                        _logger?.LogError(
                            "Interrupted reset restore did not finish. The preserved copy is kept for manual recovery: marker {Marker}, directory {Directory}. The next start retries. Deleting the marker discards the saved settings and unlocks them.",
                            restoreMarkerPath, dirPath);
                    }
                    else
                    {
                        /* C6 after a restore: marker first, so a crash between the two deletes leaves an
                           orphan directory for the sweep below rather than a marker with no data. */
                        File.Delete(restoreMarkerPath);
                        if (Directory.Exists(dirPath)) Directory.Delete(dirPath, recursive: true);
                        markerDir = null;
                        _logger?.LogInformation(
                            "Finished an interrupted reset: restored {Count} preserved tables from {Directory}",
                            restored, dirPath);
                    }
                }
            }

            /* C0/C6: any preserve directory the marker does not name is an orphan (a crash before the marker
               was written, or between the marker delete and the directory delete). The reset export marker is
               left alone; the first archival run handles it. */
            if (File.Exists(restoreMarkerPath)) return; /* a pending restore: every preserve directory may be its only copy */

            foreach (var orphan in Directory.EnumerateDirectories(_archivePath, PreservedTableRestore.PreserveDirectoryPrefix + "*"))
            {
                if (markerDir != null && string.Equals(Path.GetFileName(orphan), markerDir, StringComparison.Ordinal)) continue;
                try
                {
                    Directory.Delete(orphan, recursive: true);
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning(ex, "Could not remove the orphan preserve directory {Directory}", orphan);
                }
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex,
                "Startup recovery of the reset's preserved tables failed. Marker {Marker}, archive folder {Directory}. The next start retries.",
                Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerFileName), _archivePath);
        }
    }

    private static bool IsPlainIdentifier(string name) =>
        name.Length > 0 && name.All(c => char.IsAsciiLetterOrDigit(c) || c == '_');

    /// <summary>
    /// The body of <see cref="InitializeAsync"/>, split out so <see cref="ResetDatabaseAsync"/> can run it
    /// while it is already holding the write lock itself. Takes no lock of its own — every caller must
    /// already hold the write lock before calling this.
    /// </summary>
    private async Task InitializeCoreAsync()
    {
        _logger?.LogInformation("Initializing DuckDB database at {Path}", _databasePath);

        var directory = Path.GetDirectoryName(_databasePath);
        if (!string.IsNullOrEmpty(directory) && !Directory.Exists(directory))
        {
            Directory.CreateDirectory(directory);
            _logger?.LogInformation("Created database directory: {Directory}", directory);
        }

        var archivePath = Path.Combine(directory ?? ".", "archive");
        if (!Directory.Exists(archivePath))
        {
            Directory.CreateDirectory(archivePath);
            _logger?.LogInformation("Created archive directory: {ArchivePath}", archivePath);
        }

        /* Whether the file was there before this open creates it, for the declared index statements below
           (CreateDeclaredIndexAsync). Not the schema version: GetSchemaVersionAsync reads any failure as 0, which
           would treat an existing file as a fresh one. */
        _openedExistingFile = File.Exists(_databasePath);

        /* Open the database. Only a genuine storage-version mismatch triggers the
           destructive Parquet rebuild; transient lock contention is retried instead. */
        Helpers.StartupTimeline.MarkPhase("store init before the first DuckDB open");
        DuckDBConnection connection = await OpenDatabaseAsync(archivePath);
        /* #9853: the first open loads DuckDB's native library, so on a first start after Setup this phase is where a scan of that
           DLL would show. A later InitializeAsync (a reset) finds no timeline and marks nothing. */
        Helpers.StartupTimeline.MarkPhase("first DuckDB open (native library load)");

        using (connection)
        {
            /* #4727: read the stamp BEFORE anything is created, and refuse a file stamped newer than this build
               (an older Lite on the shared data root after a rollback). Versions 60 to 66 added columns to 14
               tables, so carrying on would fail every batch for them with only a log line to show for it. A
               missing schema_version table reads as version 0 here, so a fresh file still takes the create path. */
            var existingVersion = await GetSchemaVersionAsync(connection);
            if (existingVersion > CurrentSchemaVersion)
            {
                _logger?.LogError(
                    "Refusing to open {Path}: schema v{FileVersion} is newer than this build's v{AppVersion}",
                    _databasePath, existingVersion, CurrentSchemaVersion);
                throw new SchemaVersionTooNewException(_databasePath, existingVersion, CurrentSchemaVersion);
            }

            /* Before anything can delete or update an indexed row: the open may have replayed a WAL, and the
               indexes must hold every replayed row first (duckdb#26106, see the method). It stays above the
               schema's index statements, which try again for a declared index it dropped and could not create. */
            await CheckpointAndRebuildIndexesAsync(connection);

            await ExecuteNonQueryAsync(connection,
                "CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)");

            /* A per-FILE identity. A reset deletes the file, so the re-init writes a new GUID; an existing file
               gets one on its first start and keeps it, and an EXPORT/IMPORT migration copies the row. The
               interrupted-reset recovery compares it with the one the restore marker recorded. Not part of the
               schema statements, and neither archived nor preserved. */
            await ExecuteNonQueryAsync(connection,
                "CREATE TABLE IF NOT EXISTS store_identity (id VARCHAR NOT NULL)");
            await ExecuteNonQueryAsync(connection,
                "INSERT INTO store_identity SELECT CAST(uuid() AS VARCHAR) WHERE NOT EXISTS (SELECT 1 FROM store_identity)");

            /* On a fresh/reset database (v0), skip migrations entirely — they DROP tables
               expecting CREATE TABLE to follow, which is destructive on a blank DB.
               Just create tables with the current schema and stamp the version. */
            _versionHeldBackAt = null;
            _newestTablesReadyAfterCreate = false;
            _startupSchemaBefore ??= existingVersion;
            if (existingVersion > 0 && existingVersion < CurrentSchemaVersion)
            {
                _logger?.LogInformation("Schema upgrade needed: v{Old} -> v{New}", existingVersion, CurrentSchemaVersion);
                var migrationClock = System.Diagnostics.Stopwatch.StartNew();
                await RunMigrationsAsync(connection, existingVersion);
                _startupMigrationMs += migrationClock.ElapsedMilliseconds;
            }

            /* #9994 part 2: the newest-row tables are created after the columns below are healed, not here: their statements copy the column
               types of query_store_stats, so a file stamped without a column the later passes add would fail the whole start on them. */
            var newestTableStatements = Schema.QueryStoreIntervalNewestTableStatements().ToHashSet(StringComparer.Ordinal);
            foreach (var tableStatement in Schema.GetAllTableStatements())
            {
                if (!newestTableStatements.Contains(tableStatement))
                {
                    await ExecuteNonQueryAsync(connection, tableStatement);
                }
            }

            /* On an existing file, an index that cannot be created logs an Error and the start continues: the
               index repair above can drop an index that then cannot be built again (see CreateDeclaredIndexAsync). */
            foreach (var indexStatement in Schema.GetAllIndexStatements())
            {
                await CreateDeclaredIndexAsync(connection, indexStatement, existingFile: _openedExistingFile);
            }

            /* #4727: re-apply the columns versions 60 to 66 added on EVERY start of an existing file, after the
               table and index statements. A step whose ALTER failed (a transient fault during the one start that
               ran it) is stamped done all the same, and a file can also carry the stamp without the column; without
               this the table's batches fail on every start from then on. The stamp is not held back: the pass
               below heals a stamped file, and a column that still cannot be added logs an Error and lets the
               start continue, so the next start retries it. A fresh file gets the columns from the table
               statements above. */
            if (existingVersion > 0)
            {
                await AddMissingColumnsAsync(connection, AddedColumns);
            }

            /* #9241: the Lite-only digest columns, on EVERY start and a fresh file too: the generated table statements do not carry
               them, and they sit outside AddedColumns (the payload order shared with Darling). A fresh file and an upgraded one end
               with the same columns in the same order, the digest last. */
            await AddMissingColumnsAsync(connection, LiteTextDimensions.DigestColumns(85));

            /* #11244: the Lite-only stored columns, on EVERY start and a fresh file too, for the same reason as the digest columns: the generated
               table statements do not carry them and they sit outside AddedColumns (the payload order shared with Darling). */
            await AddMissingColumnsAsync(connection, LiteOnlyColumns);

            /* #9994 part 2: now that query_store_stats has its columns. A failure here is non-fatal on a store the v89 step has not stamped:
               the stamp stays at v88, the tables stay absent or not ready, and the next start retries (a store at v89 or later, or a fresh
               one, has no such state, so a failure there still stops the start). */
            var newestTablesCreated = false;
            try
            {
                foreach (var statement in newestTableStatements)
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }

                newestTablesCreated = true;
            }
            catch (DuckDBException ex) when (existingVersion > 0 && existingVersion < 89)
            {
                _versionHeldBackAt = Math.Min(_versionHeldBackAt ?? 88, 88);
                _logger?.LogWarning("Creating the Query Store newest-row tables failed (non-fatal; the version stays at v88 and the next start retries): {Error}", ex.Message);
            }

            /* A fresh or reset store has no query_store_stats rows, so the tables are exact from the start. A start that cannot say it
               holds none, because the version read failed (it reads 0 on any failure) or a rebuild's IMPORT loaded only part of the old
               file, marks the tables not ready, and the housekeeping refresh rebuilds them. An existing file is marked by the v89
               migration's rebuild instead. */
            if (newestTablesCreated)
            {
                if (RebuildOutcome is null && (existingVersion == 0 || _newestTablesReadyAfterCreate) && !await TableHasRowsAsync(connection, "query_store_stats"))
                {
                    QueryStoreIntervalNewest.MarkFreshStoreReady(connection);
                }
                else if (RebuildOutcome is not null || existingVersion == 0 || _newestTablesReadyAfterCreate)
                {
                    QueryStoreIntervalNewest.MarkNotReady(connection);
                }
            }

            if (existingVersion < CurrentSchemaVersion)
            {
                await SetSchemaVersionAsync(connection, _versionHeldBackAt ?? CurrentSchemaVersion);
            }

            _startupSchemaAfter = existingVersion < CurrentSchemaVersion ? _versionHeldBackAt ?? CurrentSchemaVersion : existingVersion;

            /* Exact duplicate deadlock rows an older build stored twice (a master-registered Azure database's own
               session and the server's telemetry): removed on every start, keeping the earliest of each. A no-op
               when there are none, and it never fails the start. */
            await DeadlockDuplicateCleanup.RemoveAsync(connection, _logger);

            /* Table count on the init connection — makes a failed reset (schema not persisting to the
               file for the next connection to see) diagnosable from the log alone. */
            using (var tableCountCmd = connection.CreateCommand())
            {
                tableCountCmd.CommandText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'main'";
                var tableCount = Convert.ToInt64(await tableCountCmd.ExecuteScalarAsync());
                _logger?.LogInformation("Schema initialization created {Count} tables", tableCount);
            }

            _logger?.LogInformation("Database initialization complete. Schema version: {Version}", CurrentSchemaVersion);
        }

        /* CreateArchiveViewsCoreAsync, not CreateArchiveViewsAsync: this thread already holds the write
           lock (#4262 round 1 finding 3), and s_dbLock's NoRecursion policy makes a nested read lock
           throw. */
        await CreateArchiveViewsCoreAsync();

        await InitializeAnalysisSchemaAsync();
    }

    /// <summary>
    /// Opens the DuckDB database, handling the two failure modes distinctly:
    /// a genuine storage-version mismatch is migrated via Parquet export/import,
    /// while transient lock contention (e.g. an instance that was just killed,
    /// or antivirus holding the file) is retried before giving up.
    /// Any other open failure is rethrown — it must NOT trigger the destructive
    /// Parquet rebuild, which would move the live database aside (Issue #977).
    /// </summary>
    private async Task<DuckDBConnection> OpenDatabaseAsync(string archivePath)
    {
        const int maxLockRetries = 5;
        const int lockRetryDelayMs = 1000;

        for (int attempt = 1; ; attempt++)
        {
            var connection = NewMainConnection();
            try
            {
                await connection.OpenAsync();
                return connection;
            }
            catch (Exception ex) when (IsStorageVersionError(ex))
            {
                connection.Dispose();
                _logger?.LogWarning("DuckDB storage version mismatch detected. Migrating data via Parquet export/import.");
                await MigrateViaParquetAsync(archivePath);

                var migrated = NewMainConnection();
                await migrated.OpenAsync();
                return migrated;
            }
            catch (Exception ex) when (IsTransientLockError(ex) && attempt < maxLockRetries)
            {
                connection.Dispose();
                _logger?.LogWarning(
                    "DuckDB database is locked (attempt {Attempt}/{Max}); retrying in {Delay}ms. {Error}",
                    attempt, maxLockRetries, lockRetryDelayMs, ex.Message);
                /* Thread.Sleep, not await Task.Delay (#4262 round 1 finding 4): this loop runs inside
                   InitializeCoreAsync while the caller's write lock is held, and that lock is thread-affine
                   (ReaderWriterLockSlim). On a thread with no SynchronizationContext — the archive reset
                   path is one — an awaited Task.Delay is free to resume on a different pool thread, and
                   ExitWriteLock from a thread that never entered throws SynchronizationLockException,
                   leaking the lock for the rest of the process's life. This was already true before #4262;
                   the sentinel didn't create it. A blocking sleep keeps the same thread the whole way
                   through, at the cost of tying up one pool thread for the retry delay — affordable for a
                   five-retry, one-second-apart file-lock retry. */
                Thread.Sleep(lockRetryDelayMs);
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }
    }

    /// <summary>
    /// Checks if an exception is a genuine DuckDB storage-version mismatch — an
    /// incompatible on-disk format that cannot be opened as-is and must be
    /// rebuilt. Deliberately narrow: generic open failures and lock contention
    /// must NOT match, or the destructive Parquet rebuild fires on a database
    /// that is merely locked or recovering a WAL from an unclean shutdown.
    /// </summary>
    internal static bool IsStorageVersionError(Exception ex)
    {
        /* DuckDB reports a genuine version mismatch as one of:
           - "Serialization Error: Failed to deserialize: ..." (incompatible storage format)
           - "IO Error: Trying to read a database file with version number X,
              but we can only read version Y"
           Since DuckDB v0.10+, newer libraries read older files, so this almost
           always means an older library was pointed at a newer file. */
        var message = DuckDbFailureText.Of(ex);
        return message.Contains("failed to deserialize")
            || message.Contains("trying to read a database file with version")
            || message.Contains("storage version");
    }

    /// <summary>
    /// Checks if an exception is transient lock contention on the database file —
    /// another process (a just-killed prior instance, antivirus) is holding it.
    /// These are safe to retry and must never trigger the Parquet rebuild.
    /// </summary>
    internal static bool IsTransientLockError(Exception ex)
    {
        var message = DuckDbFailureText.Of(ex);
        return message.Contains("conflicting lock")
            || message.Contains("could not set lock")
            || message.Contains("being used by another process");
    }

    /* Test seam (#7769): a test replaces the file move to make the backup rename fail. Production leaves it null
       and the move is File.Move. */
    internal Action<string, string>? MoveFileForTests { get; set; }

    /// <summary>#7812: set when a rebuild left the new database without all of the old data, null otherwise. The window
    /// shows it once after the database is open at start. A database reset that reaches the same rebuild sets it too, but
    /// nothing shows it then: it is a once-at-start notice.</summary>
    internal DatabaseRebuildOutcome? RebuildOutcome { get; private set; }

    private void MoveFile(string source, string destination)
    {
        if (MoveFileForTests is { } move)
            move(source, destination);
        else
            File.Move(source, destination);
    }

    /// <summary>
    /// Exports all tables from the old database to Parquet, deletes the database, and reimports.
    /// Uses DuckDB's EXPORT DATABASE which writes one Parquet file per table.
    /// </summary>
    internal async Task MigrateViaParquetAsync(string archivePath)
    {
        var exportDir = Path.Combine(archivePath, $"upgrade_{DateTime.Now:yyyyMMdd_HHmmss}");
        Directory.CreateDirectory(exportDir);

        /* Step 1: Try to export from the old database using EXPORT DATABASE.
           Since DuckDB v0.10+, newer versions can read older files (backward compat),
           so upgrading DuckDB should normally open the file without hitting this path.
           This mainly handles edge cases (e.g., downgrade, corruption).
           If the file is truly unreadable, the backup preserves it for manual recovery
           using the original DuckDB version's CLI: duckdb old.db "EXPORT DATABASE 'dir'" */
        var exported = false;
        try
        {
            /* Attempt read-only open — some version mismatches allow read but not write */
            var readOnlyConnStr = $"Data Source={_databasePath};ACCESS_MODE=READ_ONLY";
            using (var oldConn = new DuckDBConnection(readOnlyConnStr))
            {
                await oldConn.OpenAsync();

                /* Export all tables to Parquet */
                using var cmd = oldConn.CreateCommand();
                cmd.CommandText = $"EXPORT DATABASE '{exportDir.Replace("'", "''")}' (FORMAT PARQUET)";
                await cmd.ExecuteNonQueryAsync();
                exported = true;
                _logger?.LogInformation("Exported old database to {ExportDir}", exportDir);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogWarning(ex, "Could not export old database — data will be preserved as backup file only");
        }

        /* Step 2: Move the old database file (and its .wal) aside as a backup.
           #7769: when the move fails the file is NEVER deleted. With the export failed too, it is the only copy of the
           collected history. Both files stay where they are and the start stops with a message that names the file.
           The .wal moves first: if it fails nothing has moved, and if the main file then fails the .wal goes back, so a
           backup never ends up without its .wal and a stale .wal never sits beside a fresh database. */
        var backupPath = _databasePath + $".backup_{DateTime.Now:yyyyMMdd_HHmmss}";
        var walPath = _databasePath + ".wal";
        var walMoved = false;
        try
        {
            if (File.Exists(walPath))
            {
                MoveFile(walPath, backupPath + ".wal");
                walMoved = true;
            }

            MoveFile(_databasePath, backupPath);
            _logger?.LogInformation("Backed up old database to {BackupPath}", backupPath);
            if (!exported)
            {
                /* The old file is unreadable here and is not imported: the new database starts empty, so say where the old
                   one went (#7769). */
                _logger?.LogWarning("The old database could not be read. Lite is starting with a new empty database. " +
                    "The old file is preserved at {BackupPath}.", backupPath);
            }
        }
        catch (Exception ex)
        {
            var walRestoreFailed = false;
            if (walMoved)
            {
                try
                {
                    MoveFile(backupPath + ".wal", walPath);
                }
                catch (Exception restoreEx)
                {
                    walRestoreFailed = true;
                    _logger?.LogError(restoreEx, "Could not put the write-ahead log back at {WalPath}; it is at {BackupWalPath}",
                        walPath, backupPath + ".wal");
                }
            }

            /* When the export worked, a full Parquet copy of the data is in exportDir: say so, it is the way out if the
               rename keeps failing. Each retried start writes another upgrade_<time> folder and nothing removes the old
               ones (#7769), which is why the message names the folder. */
            var copyNote = exported
                ? $"A full copy of its data was written to {exportDir}. "
                : "";
            _logger?.LogError(ex, "Failed to back up old database {DatabasePath}; leaving it in place and not starting. " +
                "Export succeeded: {Exported}, export folder: {ExportDir}", _databasePath, exported, exportDir);
            throw new InvalidOperationException(
                $"Lite could not move the database file {_databasePath} aside to back it up before rebuilding it, so it was left in place and not deleted. " +
                copyNote +
                (walRestoreFailed ? $"Its write-ahead log is at {backupPath}.wal. " : "") +
                $"Close any other copy of Lite, check that the folder allows renaming files, and start Lite again. ({ex.Message})", ex);
        }

        /* The old file moved aside and nothing will be imported from it: record where it went (#7812). */
        if (!exported)
            RebuildOutcome = new DatabaseRebuildOutcome(backupPath, null);

        /* Step 3: If we exported successfully, import into the fresh database */
        if (exported)
        {
            try
            {
                using var newConn = NewMainConnection();
                await newConn.OpenAsync();

                using var cmd = newConn.CreateCommand();
                cmd.CommandText = $"IMPORT DATABASE '{exportDir.Replace("'", "''")}' ";
                await cmd.ExecuteNonQueryAsync();
                _logger?.LogInformation("Imported data from Parquet export into new database");
            }
            catch (Exception ex)
            {
                /* Import may fail if schema changed between versions — that's okay,
                   the normal initialization will create any missing tables. IMPORT DATABASE is not one
                   transaction, so a failure partway can leave some tables loaded. */
                _logger?.LogWarning(ex, "Could not import Parquet data — starting without all of the old data (none or only part of it was loaded). " +
                    "Parquet files preserved at {ExportDir} for manual recovery; the old database file is preserved at {BackupPath}.",
                    exportDir, backupPath);
                RebuildOutcome = new DatabaseRebuildOutcome(backupPath, exportDir);
            }
        }
    }

    private async Task<int> GetSchemaVersionAsync(DuckDBConnection connection)
    {
        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COALESCE(MAX(version), 0) FROM schema_version";
            var result = await command.ExecuteScalarAsync();
            return Convert.ToInt32(result);
        }
        catch
        {
            return 0;
        }
    }

    private async Task SetSchemaVersionAsync(DuckDBConnection connection, int version)
    {
        await ExecuteNonQueryAsync(connection, "DELETE FROM schema_version");
        using var command = connection.CreateCommand();
        command.CommandText = "INSERT INTO schema_version (version) VALUES ($1)";
        command.Parameters.Add(new DuckDBParameter { Value = version });
        await command.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// Runs schema migrations from the given version up to CurrentSchemaVersion.
    /// Each migration drops and recreates affected tables.
    ///
    /// IMPORTANT: When adding a new data collection table, you must also register it in:
    ///   1. Schema.cs — GetAllTableStatements() and GetAllIndexStatements()
    ///   2. DuckDbInitializer.cs — ArchivableTables (archive view creation)
    ///   3. ArchiveService.cs — ArchivableTables (parquet export + purge)
    /// Forgetting any of these causes unbounded growth and 512 MB reset loops.
    /// </summary>
    private async Task RunMigrationsAsync(DuckDBConnection connection, int fromVersion)
    {
        if (fromVersion < 2)
        {
            /* v2: Added delta columns to query_stats (delta_logical_writes, delta_physical_reads, delta_spills)
                   and procedure_stats (delta_logical_reads, delta_logical_writes, delta_physical_reads).
                   Added plan_id, avg_logical_writes, avg_physical_reads to query_store_stats.
                   Restructured blocked_process_reports. */
            _logger?.LogInformation("Running migration to v2: rebuilding query_stats, procedure_stats, query_store_stats, blocked_process_reports");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS procedure_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_store_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS blocking_snapshots"); /* Cleanup - table no longer used */
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS blocked_process_reports");
        }

        if (fromVersion < 3)
        {
            /* v3: Fix server_id values. Previously used string.GetHashCode() which is
                   randomized per process in .NET Core, producing different IDs on each restart.
                   Now uses a deterministic FNV-1a hash of server_name. This migration updates
                   all existing rows to use the correct deterministic server_id. */
            _logger?.LogInformation("Running migration to v3: fixing server_id values (non-deterministic hash -> deterministic)");
            await FixServerIdsAsync(connection);
        }

        if (fromVersion < 4)
        {
            /* v4: Added sql_duration_ms and duckdb_duration_ms columns to collection_log
                   for split collector timing (SQL query vs DuckDB insert).
                   Only ALTER if the table already exists — on fresh installs it will be
                   created with these columns by GetAllTableStatements(). */
            _logger?.LogInformation("Running migration to v4: adding timing columns to collection_log");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS sql_duration_ms INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS duckdb_duration_ms INTEGER");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with correct schema below */
            }
        }

        if (fromVersion < 5)
        {
            /* v5: Added database_scoped_config and trace_flags tables
                   for database-scoped configuration and active trace flag collection. */
            _logger?.LogInformation("Running migration to v5: adding database_scoped_config and trace_flags tables");
            /* Generated from the catalog (same source as GetAllTableStatements, which also recreates these
               with IF NOT EXISTS immediately after migrations); byte-equivalent to the former hand-written
               Schema constants this migration used before the schema was made catalog-driven. The index is
               null-checked (both collectors have one today) rather than asserted, mirroring the generator. */
            foreach (ICollectorSchemaInfo collector in new[]
                { (ICollectorSchemaInfo)DatabaseScopedConfigCollector.Instance, TraceFlagsCollector.Instance })
            {
                await ExecuteNonQueryAsync(connection, DuckDbSchemaGenerator.CreateTable(collector));
                var collectorIndex = DuckDbSchemaGenerator.CreateIndex(collector);
                if (collectorIndex is not null)
                {
                    await ExecuteNonQueryAsync(connection, collectorIndex);
                }
            }
        }

        if (fromVersion < 6)
        {
            /* v6: Added sql_handle and plan_handle to query_stats and procedure_stats,
                   and query_plan_hash to query_store_stats for cross-referencing.
                   Must drop/recreate because ALTER TABLE appends columns at the end,
                   but the DuckDB appender writes by position and expects specific column order. */
            _logger?.LogInformation("Running migration to v6: rebuilding query_stats, procedure_stats, query_store_stats for handle columns");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS procedure_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_store_stats");
        }

        if (fromVersion < 7)
        {
            /* v7: Changed collection_log.log_id from INTEGER to BIGINT.
                   GenerateCollectionId() returns a long seeded from DateTime.UtcNow.Ticks
                   which overflows 32-bit INTEGER, causing all collection_log INSERTs to fail silently. */
            _logger?.LogInformation("Running migration to v7: rebuilding collection_log (log_id INTEGER -> BIGINT)");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS collection_log");
        }

        if (fromVersion < 8)
        {
            /* v8: Added min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
                   and total_spills columns to procedure_stats for parity with Dashboard.
                   Must drop/recreate because DuckDB appender writes by position. */
            _logger?.LogInformation("Running migration to v8: rebuilding procedure_stats for min/max/spills columns");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS procedure_stats");
        }

        if (fromVersion < 9)
        {
            /* v9: Added dismissed column to config_alert_log for hide/dismiss functionality.
                   Safe to ALTER because this table uses INSERT (not appender). */
            _logger?.LogInformation("Running migration to v9: adding dismissed column to config_alert_log");
            try
            {
                /* DuckDB does not support ADD COLUMN with NOT NULL — use nullable with DEFAULT */
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_alert_log ADD COLUMN IF NOT EXISTS dismissed BOOLEAN DEFAULT false");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with correct schema below */
            }
        }

        if (fromVersion < 10)
        {
            /* v10: Added server_name column to collection_log so log entries
                    can be identified by server without needing a lookup table. */
            _logger?.LogInformation("Running migration to v10: adding server_name column to collection_log");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS server_name VARCHAR");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with correct schema below */
            }
        }

        if (fromVersion < 11)
        {
            /* v11: Expanded database_config from 9 to 28 columns (sys.databases).
                    Added state_desc, collation, RCSI, snapshot isolation, stats settings,
                    encryption, security, and version-gated columns (ADR, memory optimized, optimized locking). */
            _logger?.LogInformation("Running migration to v11: rebuilding database_config for expanded sys.databases columns");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS database_config");
        }

        if (fromVersion < 12)
        {
            /* v12: Added login_name, host_name, program_name, open_transaction_count,
                    percent_complete columns to query_snapshots for Issue #149. */
            _logger?.LogInformation("Running migration to v12: adding session columns to query_snapshots");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS login_name VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS host_name VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS program_name VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS open_transaction_count INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS percent_complete DECIMAL(5,2)");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with correct schema below */
            }
        }

        if (fromVersion < 13)
        {
            /* v13: Full column parity with Dashboard for all three query/procedure collectors.
                    query_stats: added creation_time, last_execution_time, total_clr_time,
                      min/max physical_reads, rows, spills, memory grant columns (6), thread columns (4).
                    procedure_stats: added cached_time, last_execution_time,
                      min/max logical_reads, physical_reads, logical_writes, spills.
                    query_store_stats: complete rebuild with all min/max columns, DOP, CLR,
                      memory, tempdb, plan forcing, compilation metrics, version-gated columns.
                    Must drop/recreate because DuckDB appender writes by position. */
            _logger?.LogInformation("Running migration to v13: rebuilding query_stats, procedure_stats, query_store_stats for full Dashboard column parity");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS procedure_stats");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_store_stats");
        }

        if (fromVersion < 14)
        {
            /* v14: Switched memory_grant_stats from per-session (dm_exec_query_memory_grants)
                    to semaphore-level (dm_exec_query_resource_semaphores) for parity with Dashboard.
                    Old schema had session_id, query_text, dop, etc. New schema has
                    resource_semaphore_id, pool_id, and delta columns.
                    Must drop/recreate because column layout is completely different. */
            _logger?.LogInformation("Running migration to v14: rebuilding memory_grant_stats for resource semaphore schema");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS memory_grant_stats");
        }

        if (fromVersion < 15)
        {
            /* v15: Added queued I/O columns (io_stall_queued_read_ms, io_stall_queued_write_ms)
                    and their delta counterparts to file_io_stats for latency overlay charts.
                    Must drop/recreate because DuckDB appender writes by position. */
            _logger?.LogInformation("Running migration to v15: rebuilding file_io_stats for queued I/O columns");
            await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS file_io_stats");
        }

        if (fromVersion < 16)
        {
            /* v16: Added database_size_stats and server_properties tables for FinOps monitoring.
                    New tables only — no existing table changes needed. Tables created by
                    GetAllTableStatements() during initialization. */
            _logger?.LogInformation("Running migration to v16: adding FinOps tables (database_size_stats, server_properties)");
        }

        if (fromVersion < 17)
        {
            /* v17: Added volume-level drive space columns to database_size_stats.
                    Columns appended at end — safe for DuckDB appender positional writes. */
            _logger?.LogInformation("Running migration to v17: adding volume stats columns to database_size_stats");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS volume_mount_point VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS volume_total_mb DECIMAL(19,2)");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS volume_free_mb DECIMAL(19,2)");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with correct schema below */
            }
        }

        if (fromVersion < 18)
        {
            /* v18: Added session_stats table for per-application connection tracking
                    from sys.dm_exec_sessions. New table only — created by GetAllTableStatements(). */
            _logger?.LogInformation("Running migration to v18: adding session_stats table for application connections");
        }

        if (fromVersion < 19)
        {
            _logger?.LogInformation("Running migration to v19: adding worker thread columns to memory_stats");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE memory_stats ADD COLUMN IF NOT EXISTS max_workers_count INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE memory_stats ADD COLUMN IF NOT EXISTS current_workers_count INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v19 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 20)
        {
            _logger?.LogInformation("Running migration to v20: adding mute rules table and muted column to alert log");
            try
            {
                /* DuckDB does not support ADD COLUMN with NOT NULL — use nullable with DEFAULT */
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_alert_log ADD COLUMN IF NOT EXISTS muted BOOLEAN DEFAULT false");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v20 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 21)
        {
            _logger?.LogInformation("Running migration to v21: adding detail_text column to alert log");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_alert_log ADD COLUMN IF NOT EXISTS detail_text VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v21 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 22)
        {
            _logger?.LogInformation("Running migration to v22: adding growth rate and VLF count columns to database_size_stats");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS is_percent_growth BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS growth_pct INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ADD COLUMN IF NOT EXISTS vlf_count INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Migration to v22 failed");
                throw;
            }
        }

        if (fromVersion < 23)
        {
            _logger?.LogInformation("Running migration to v23: adding dismissed_archive_alerts sidecar table");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateDismissedArchiveAlertsTable);
                await ExecuteNonQueryAsync(connection, Schema.CreateDismissedArchiveAlertsIndex);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Migration to v23 failed");
                throw;
            }
        }

        if (fromVersion < 24)
        {
            _logger?.LogInformation("Running migration to v24: adding vcore_count column to server_properties for Azure SQL DB vCore tracking");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS vcore_count INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Migration to v24 failed");
                throw;
            }
        }

        if (fromVersion < 25)
        {
            /* v25: Added memory_pressure_events table for RING_BUFFER_RESOURCE_MONITOR notifications.
                    New table only — created by GetAllTableStatements(). */
            _logger?.LogInformation("Running migration to v25: adding memory_pressure_events table");
        }

        if (fromVersion < 26)
        {
            _logger?.LogInformation("Running migration to v26: adding context_json column to alert log");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_alert_log ADD COLUMN IF NOT EXISTS context_json VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v26 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 27)
        {
            _logger?.LogInformation("Running migration to v27: adding server-health columns (LPIM/IFI/memory dumps) to server_properties");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS lock_pages_in_memory BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS instant_file_initialization_enabled BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS memory_dump_count INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Migration to v27 failed");
                throw;
            }
        }

        if (fromVersion < 28)
        {
            /* v28: Added is_cdc_capture flag to query_snapshots so the long-running query
                    alert can exclude CDC capture sessions. The collector computes the flag
                    server-side (program_name -> job_id via msdb.dbo.cdc_jobs, text fallback).
                    Appended at the end to match the DuckDB appender's positional order. */
            _logger?.LogInformation("Running migration to v28: adding is_cdc_capture column to query_snapshots");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS is_cdc_capture BOOLEAN DEFAULT false");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v28 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 30)
        {
            /* v30 (#1140): dedup-fingerprint support. blocked_process_reports gains the contentious
               object the blocked_process_report event already carries (object_id/database_id) plus the
               resolved name; query_snapshots gains query_hash for the long-running-query dedup key.
               Appended at the end to keep the positional appender aligned; the v_ views union BY NAME
               so old parquet reads back NULL for these. */
            _logger?.LogInformation("Running migration to v30: dedup fingerprint columns (#1140)");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS object_id INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS database_id INTEGER");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS contentious_object VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS query_hash VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v30 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 31)
        {
            /* v31: failed-Agent-job watermark persistence. The blocking/deadlock edge-trigger
               watermarks already survive restart (#1145); the failed-job watermark did not, so a
               reopen re-fired tray toasts for failures still inside the lookback window that the
               user had already seen and dismissed. Adds a nullable watermark_time column to the
               existing watermark table to hold the newest already-alerted failure's server-local
               run time. Only ALTER if the table exists — fresh installs get the column from
               GetAllTableStatements(). */
            _logger?.LogInformation("Running migration to v31: failed-job watermark column");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_edge_trigger_watermarks ADD COLUMN IF NOT EXISTS watermark_time TIMESTAMP");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v31 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 32)
        {
            /* v32: block-chain reconstruction now keys sessions by spid:ecid within monitor_loop (mirroring
               sp_HumanEventsBlockViewer). blocked_process_reports gains monitor_loop (the blocked-process-report
               episode). Appended at the end to keep the positional appender aligned; the v_ view (SELECT *,
               recreated on startup) surfaces it; old parquet reads back NULL (union BY NAME). The collector
               appender now writes monitor_loop, so an un-migrated DB would mis-align — this ALTER is required. */
            _logger?.LogInformation("Running migration to v32: blocked_process_reports.monitor_loop");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS monitor_loop INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v32 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 33)
        {
            /* v33: procedure_stats gains delta_spills, and query_stats gains plan_generation_num +
               sample_interval_seconds. All appended at the end to keep the positional appenders aligned; the
               v_ views (SELECT *) surface them; old parquet reads back NULL (union BY NAME). The collectors now
               write these columns, so an un-migrated DB would mis-align — these ALTERs are required.
               - procedure_stats.delta_spills: spill-delta parity with query_stats (proc Total/Avg Spills now
                 reflect per-window work, not summed cumulative DMV totals).
               - query_stats.plan_generation_num: plan-stability signal.
               - query_stats.sample_interval_seconds: lets the display derive worker_time_per_second (CPU-ms/sec). */
            _logger?.LogInformation("Running migration to v33: proc delta_spills + query_stats signal columns");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE procedure_stats ADD COLUMN IF NOT EXISTS delta_spills BIGINT");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_stats ADD COLUMN IF NOT EXISTS plan_generation_num BIGINT");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_stats ADD COLUMN IF NOT EXISTS sample_interval_seconds INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v33 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 34)
        {
            /* v34: query_snapshots gains the wait-drilldown triage columns Dashboard collects via
               sp_WhoIsActive — memory-grant requested/used/max-used (MB), tempdb current/allocations
               (MB), transaction log used (MB) + transaction start time, and request_id. All appended
               at the end to keep the positional appender aligned; the v_ view (SELECT *) surfaces
               them and old parquet reads back NULL (union BY NAME). The snapshot collector writes
               these columns, so an un-migrated DB would mis-align — these ALTERs are required. */
            _logger?.LogInformation("Running migration to v34: query_snapshots memory-grant/tempdb/transaction columns");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS requested_memory_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS used_memory_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS max_used_memory_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS tempdb_current_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS tempdb_allocations_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS tran_log_used_mb DOUBLE PRECISION");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS tran_start_time TIMESTAMP");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_snapshots ADD COLUMN IF NOT EXISTS request_id INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v34 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 35)
        {
            /* v35: deferred execution-plan capture (#1262) — procedure_stats.query_plan_xml,
               blocked_process_reports.blocked_query_plan_xml + blocking_query_plan_xml, and
               deadlocks.victim_query_plan_xml. All appended at the end to keep the positional appenders
               aligned; the v_ views (SELECT *) surface them and old parquet reads back NULL (union BY
               NAME). The collectors now write these columns unconditionally — always NULL on Lite, which
               never sets CapturePlanXml (Darling-only) — so an un-migrated DB would mis-align on the next
               append; these ALTERs are required. */
            _logger?.LogInformation("Running migration to v35: procedure/blocked-process/deadlock plan columns");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE procedure_stats ADD COLUMN IF NOT EXISTS query_plan_xml VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS blocked_query_plan_xml VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE blocked_process_reports ADD COLUMN IF NOT EXISTS blocking_query_plan_xml VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE deadlocks ADD COLUMN IF NOT EXISTS victim_query_plan_xml VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v35 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 36)
        {
            /* v36: server_properties gains sqlserver_start_time / host_os_version / ag_replica_role — the
               three fields the shared ServerPropertiesCollector now SELECTs (previously read only from a
               live query in the FinOps Server Inventory). All appended at the end to keep the positional
               appender aligned; the collector writes them unconditionally, so an un-migrated DB would
               mis-align on the next append — these ALTERs are required. */
            _logger?.LogInformation("Running migration to v36: server_properties start-time / host-OS / AG-role columns");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS sqlserver_start_time TIMESTAMP");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS host_os_version VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS ag_replica_role VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v36 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 37)
        {
            /* v37: added latch_stats (sys.dm_os_latch_stats) and spinlock_stats
                    (sys.dm_os_spinlock_stats) shared collectors for Dashboard->Darling collection
                    parity. New tables only — created by GetAllTableStatements() below; the v_ views
                    come from CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v37: adding latch_stats and spinlock_stats tables");
        }

        if (fromVersion < 38)
        {
            /* v38: added cpu_scheduler_stats (sys.dm_os_schedulers + workload groups + NUMA nodes +
                    OS memory) and plan_cache_stats (sys.dm_exec_cached_plans) shared collectors for
                    Dashboard->Darling collection parity. New tables only — created by
                    GetAllTableStatements() below; the v_ views come from CreateArchiveViewsAsync via
                    ArchivableTables. */
            _logger?.LogInformation("Running migration to v38: adding cpu_scheduler_stats and plan_cache_stats tables");
        }

        if (fromVersion < 39)
        {
            /* v39: added session_summary_stats (server-wide session SUMMARY from sys.dm_exec_sessions
                    + sys.dm_exec_requests: total/running/sleeping/background/dormant sessions, idle
                    sessions over 30 min, memory-wait count, top application/host) — the Dashboard->
                    Darling connection-leak / idle parity collector. Distinct from the per-application
                    session_stats table. New table only — created by GetAllTableStatements() below; the
                    v_ view comes from CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v39: adding session_summary_stats table");
        }

        if (fromVersion < 40)
        {
            /* v40: added system_health_events (Stage 1 raw system_health Extended Events capture —
                    one row per event, raw XML only, no shredding) for Dashboard->Darling health-parser
                    parity. New table only — created by GetAllTableStatements() below; the v_ view comes
                    from CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v40: adding system_health_events table");
        }

        if (fromVersion < 41)
        {
            /* v41: index_object_stats gains the per-index DEFINITION metadata monitor-side
                    UNUSED/DUPLICATE analysis needs (FinOps Index Analysis, Stage 1): the ordered
                    key_columns / included_columns lists (sp_IndexCleanup's delimited representation),
                    filter_definition, the uniqueness/constraint/FK discriminators + is_disabled, and
                    the reconstruct-a-CREATE options (data_compression_desc, optimize_for_sequential_key,
                    fill_factor, is_padded, allow_page_locks, allow_row_locks). All appended at the end
                    to keep the positional appender aligned; the collector now writes them, so an
                    un-migrated DB would mis-align on the next append — these ALTERs are required. The
                    v_ view (SELECT *) surfaces them and old parquet reads back NULL (union BY NAME). */
            _logger?.LogInformation("Running migration to v41: adding index_object_stats index-definition columns");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS key_columns VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS included_columns VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS filter_definition VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_unique_constraint BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_foreign_key BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_foreign_key_reference BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_disabled BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS data_compression_desc VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS optimize_for_sequential_key BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS fill_factor SMALLINT");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_padded BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS allow_page_locks BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS allow_row_locks BOOLEAN");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE index_object_stats ADD COLUMN IF NOT EXISTS is_indexed_view BOOLEAN");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v41 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 42)
        {
            /* v42: server_properties gains utc_offset_minutes — the monitored server's UTC offset the
                    shared collector now writes (DATEDIFF(MINUTE, GETUTCDATE(), GETDATE())). Appended at
                    the end to keep the positional appender aligned; the collector now writes it, so an
                    un-migrated DB would mis-align on the next append — this ALTER is required. Nullable
                    (DuckDB has no ADD COLUMN NOT NULL); the offset is a stored fact, not a delta. */
            _logger?.LogInformation("Running migration to v42: adding utc_offset_minutes column to server_properties");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE server_properties ADD COLUMN IF NOT EXISTS utc_offset_minutes INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v42 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 43)
        {
            /* v43: added default_trace_events (built-in Default Trace read via sys.fn_trace_gettable —
                    file auto-grow/shrink stalls, severe ErrorLog writes, schema DDL, security audits,
                    Server Memory Change) for Dashboard->shared parity. New table only — created by
                    GetAllTableStatements() below; the v_ view comes from CreateArchiveViewsAsync via
                    ArchivableTables. */
            _logger?.LogInformation("Running migration to v43: adding default_trace_events table");
        }

        if (fromVersion < 44)
        {
            /* v44: added job_history (retained SQL Agent job-run history from msdb.dbo.sysjobhistory —
                    every step row + the job-outcome row, deduped on the monotonic instance_id high-water
                    mark, 365-day retention) for the fleet-wide Job History tab (issue #1433). New table
                    only — created by GetAllTableStatements() below; the v_ view comes from
                    CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v44: adding job_history table");
        }

        if (fromVersion < 45)
        {
            /* v45: added agent_status (SQL Agent service Running/Stopped from sys.dm_server_services +
                    next scheduled run from msdb.dbo.sysjobschedules) — the current-state snapshot behind the
                    Job History tab header (and Darling's "Agent Not Running" alert; Lite has no such alert of
                    its own — issue #1433 Phase 2). New table
                    only — created by GetAllTableStatements() below; the v_ view comes from
                    CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v45: adding agent_status table");
        }

        if (fromVersion < 46)
        {
            /* v46: deadlocks.database_name — the victim process's currentdbname, keying the Azure SQL DB
                    per-database watermark (#1535: capture is now one database-scoped session per monitored
                    database). Appended at the end to keep the positional appender aligned; the collector
                    writes it unconditionally (null when the graph carries no currentdbname), so an
                    un-migrated DB would mis-align on the next append — this ALTER is required. The v_ view
                    (SELECT *) is rebuilt every startup and picks it up; old parquet reads back NULL (union
                    BY NAME). blocked_process_reports already had database_name. */
            _logger?.LogInformation("Running migration to v46: deadlocks database_name column");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE deadlocks ADD COLUMN IF NOT EXISTS database_name VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v46 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 47)
        {
            /* v47: query_store_stats.replica_role — the replica role SQL Server 2022+ attributed each
                    runtime-stats row to (sys.query_store_replicas.replica_name). With "Query Store for
                    secondary replicas" on, an AG has ONE shared Query Store living on the primary, so the
                    primary's rows silently blend in secondary workload unless split by replica. Appended at
                    the end to keep the positional appender aligned; the collector writes it unconditionally
                    (NULL pre-2022, and NULL on a 2022 standalone whose sys.query_store_replicas is empty),
                    so an un-migrated DB would mis-align on the next append — this ALTER is required. The v_
                    view (SELECT *) is rebuilt every startup and picks it up; old parquet reads back NULL
                    (union BY NAME). */
            _logger?.LogInformation("Running migration to v47: query_store_stats replica_role column");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS replica_role VARCHAR");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v47 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 48)
        {
            /* v48: drop NOT NULL from server_properties.cpu_count / hyperthread_ratio /
                    physical_memory_mb (#1591). Those three are the only columns in the collector
                    sourced from sys.dm_os_sys_info, which needs VIEW SERVER STATE (VIEW DATABASE
                    STATE on Azure SQL DB). The collector now reads them in a TRY/CATCH so a login
                    without that grant keeps every permission-free column instead of losing the whole
                    row — but that only helps if the column can actually hold NULL, so an existing
                    database has to have the constraint dropped. New databases get it from the
                    generator. Column types and ordinals are unchanged, so the positional appender
                    and old parquet are unaffected. */
            _logger?.LogInformation("Running migration to v48: server_properties hardware columns become nullable");

            /* #2748: on any database that has ever completed a prior startup, DuckDbSchemaGenerator.CreateIndex's
               default case already created idx_server_properties_time ON server_properties(server_id,
               collection_time) — a real catalog object persisted in the .duckdb file, surviving a restart.
               DuckDB's ALTER COLUMN dependency check refuses to touch a table with ANY index on it, even one
               that names none of the altered columns — confirmed empirically, not merely by reading the error
               text: "Dependency Error: Cannot alter entry ... because there are entries that depend on it."
               (An archive view on the table does NOT trigger this — only the index does.) Drop the index
               first; Schema.GetAllIndexStatements()'s loop (called unconditionally right after migrations,
               inside this same InitializeAsync) recreates it, so nothing is left dangling. */
            try
            {
                await ExecuteNonQueryAsync(connection, "DROP INDEX IF EXISTS idx_server_properties_time");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v48 could not drop idx_server_properties_time ahead of the ALTERs (non-fatal, the ALTERs below may still fail): {Error}", ex.Message);
            }

            foreach (var column in new[] { "cpu_count", "hyperthread_ratio", "physical_memory_mb" })
            {
                try
                {
                    await ExecuteNonQueryAsync(connection, $"ALTER TABLE server_properties ALTER COLUMN {column} DROP NOT NULL");
                }
                catch (Exception ex)
                {
                    /* Already nullable, or the table does not exist yet (fresh install creates it
                       correctly from the generator) — neither is fatal. */
                    _logger?.LogWarning("Migration to v48 on {Column} encountered an error (non-fatal): {Error}", column, ex.Message);
                }
            }
        }

        if (fromVersion < 49)
        {
            /* v49: query_store_stats gains the REAL Query Store interval identity (#1841 tier 2) —
                    runtime_stats_interval_id + interval_start_time_utc. The rows are cumulative
                    per-interval snapshots and the collector re-fetches the OPEN interval every cycle, so
                    every aggregate read has to collapse an interval to its latest snapshot before summing;
                    until now the only identity in the schema was the first_execution_time PROXY, and the
                    only time axis was collection_time (the cycle that last FETCHED an interval, reliably
                    one bucket after the one it ran in on Query Store's default 60-minute interval).

                    Both appended at the end to keep the positional appender aligned; the collector writes
                    them unconditionally, so an un-migrated database would mis-align on the next append —
                    this ALTER is required, not cosmetic. Nullable and NOT backfilled: rows already in the
                    store were collected without the identity and nothing can reconstruct it, so every
                    reader keys on the real id only WHEN PRESENT and falls back to the proxy otherwise. The
                    v_ view (SELECT *) is rebuilt every startup and picks them up; old parquet reads back
                    NULL (union BY NAME). */
            _logger?.LogInformation("Running migration to v49: query_store_stats interval identity columns");
            foreach (var column in new[] { "runtime_stats_interval_id BIGINT", "interval_start_time_utc TIMESTAMP" })
            {
                try
                {
                    await ExecuteNonQueryAsync(connection, $"ALTER TABLE query_store_stats ADD COLUMN IF NOT EXISTS {column}");
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning("Migration to v49 on {Column} encountered an error (non-fatal): {Error}", column, ex.Message);
                }
            }
        }

        if (fromVersion < 50)
        {
            /* v50: added plan_correction (automatic plan correction — per-database FORCE_LAST_GOOD_PLAN
                    enablement from sys.database_automatic_tuning_options, plus the engine's live
                    recommendation set from sys.dm_db_tuning_recommendations with the regressed query's
                    text resolved through Query Store at collection time; issue #1952). New table only —
                    created by GetAllTableStatements() below; the v_ view comes from
                    CreateArchiveViewsAsync via ArchivableTables. */
            _logger?.LogInformation("Running migration to v50: adding plan_correction table");
        }

        if (fromVersion < 51)
        {
            /* v51: added pvs_stats (Accelerated Database Recovery persistent version store size and
                    cleanup state per database from sys.dm_tran_persistent_version_store_stats, SQL
                    Server 2019+; issue #1951). New table only — created by GetAllTableStatements()
                    below; the v_pvs_stats view the FinOps grid reads comes from CreateArchiveViewsAsync
                    via ArchivableTables, which is derived from CollectorCatalog. */
            _logger?.LogInformation("Running migration to v51: adding pvs_stats table");
        }

        if (fromVersion < 52)
        {
            /* v52 (#2012 stage 2): the statement's HOST OBJECT on query_stats — dm_exec_sql_text.objectid
               resolved to schema.name at collection, NULL for ad-hoc/prepared text. Splits INSERT...EXEC
               callers that share a query_hash in the hash-grouped readers; history rows stay NULL and age
               out with retention. Appended last to match the collector's append-only payload; the
               v_query_stats archive union re-derives per start with union_by_name, so no view work. */
            _logger?.LogInformation("Running migration to v52: adding host_object_name to query_stats");
            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE query_stats ADD COLUMN IF NOT EXISTS host_object_name VARCHAR");
            }
            catch
            {
                /* Table doesn't exist yet — will be created with the full schema below */
            }
        }

        if (fromVersion < 53)
        {
            /* v53 (#2203): the database-state alert's edge-trigger memory, porting Darling's V60 pair.
               Without it Lite's alreadyAnnounced is always false, so a database parked OFFLINE for a month
               alerts every cooldown forever - the original #2166 complaint, still live in Lite after the
               Darling half shipped. Nullable on purpose: NULL means "never announced", which is what a
               first observation, a fresh store and a recovered database all look like. */
            _logger?.LogInformation("Running migration to v53: adding the alerted-state memory to config_database_state_expected");
            try
            {
                /* #2748: config_database_state_expected itself was never given its own numbered migration —
                   it only exists because Schema.GetAllTableStatements() unconditionally CREATE TABLE IF NOT
                   EXISTS-es it, which does not run until AFTER RunMigrationsAsync returns. A database old
                   enough to predate the table (upgrading through v53 for the first time) hits this ALTER
                   before that later step ever creates it. CreateDatabaseStateExpectedTable is itself
                   idempotent, so calling it here is a no-op for anyone who already has the table (from a
                   prior run) and a correct fresh create — new columns included — for anyone who does not. */
                await ExecuteNonQueryAsync(connection, Schema.CreateDatabaseStateExpectedTable);
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_database_state_expected ADD COLUMN IF NOT EXISTS last_alerted_state VARCHAR");
                await ExecuteNonQueryAsync(connection, "ALTER TABLE config_database_state_expected ADD COLUMN IF NOT EXISTS last_alerted_at TIMESTAMP");
            }
            catch (Exception ex)
            {
                /* The CREATE above means "table doesn't exist yet" can no longer be the cause — a catch here
                   now means something else went wrong. Log it rather than swallow it silently, matching every
                   sibling migration block; this whole PR exists because a silently-swallowed failure here is
                   exactly what left #2748's database unfixed for two releases. */
                _logger?.LogWarning("Migration to v53 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 54)
        {
            /* v54 (#2216): the per-fingerprint occurrence counters, porting Darling's V61. The count on an
               alert incident is a rolling-window gauge, so a consumer receiving only throttled deliveries
               cannot recover the true total from a sequence of readings. New table only — fresh installs
               get it from GetAllTableStatements(); this CREATE is for an existing database, and it is
               idempotent so a re-run is a no-op. Nothing to backfill: an absent row means "no incident in
               flight for this fingerprint", which is what every fingerprint looks like before the feature
               existed, so the first delivery after the upgrade opens an incident and counts from there. */
            _logger?.LogInformation("Running migration to v54: adding config_incident_occurrences");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateIncidentOccurrencesTable);
            }
            catch (Exception ex)
            {
                /* Non-fatal, matching v31's posture: without the table the store's load returns empty and
                   the accumulator degrades to reporting the total as the window count — the pre-#2216
                   information rather than a broken alert path. */
                _logger?.LogWarning("Migration to v54 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 55)
        {
            /* v55 (#2472): the per-database fan-out rollup on collection_log, twinning Darling's V80. One
               collector run that fans out over N databases writes ONE row whose duration_ms is the sum, so
               "eight databases at 10.1s" and "one at 62s beside seven at 2.7s" are the same number and want
               opposite fixes. These three carry the ratio that separates them.

               Fresh installs get the columns from GetAllTableStatements(); this is for an existing database
               and is idempotent. Nothing to backfill and nothing that COULD be: a row written before the
               upgrade genuinely does not know its fan-out, so NULL is the honest value rather than a zero
               that would read as "fanned out over nothing".

               Non-fatal, matching the blocks above: without the columns the writer's INSERT would fail and
               take collection logging with it, so a failed ADD COLUMN must not also break the run — the
               write path treats a log failure as non-fatal already. */
            _logger?.LogInformation("Running migration to v55: adding collection_log fan-out rollup columns");
            try
            {
                await ExecuteNonQueryAsync(connection,
                    "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS fanout_item_count INTEGER");
                await ExecuteNonQueryAsync(connection,
                    "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS slowest_item VARCHAR");
                await ExecuteNonQueryAsync(connection,
                    "ALTER TABLE collection_log ADD COLUMN IF NOT EXISTS slowest_item_ms INTEGER");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v55 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 56)
        {
            /* v56 (#2515): tempdb's growth CEILING on tempdb_stats, twinning Darling's V81. Every other
               column here comes from dm_db_file_space_usage, which reports the data files AS CURRENTLY
               ALLOCATED — so the tempdb Space alert's percentage measured distance to the next AUTOGROW
               rather than distance to the point where tempdb cannot grow at all. SUM(max_size) over the
               ROWS files is the denominator that means the same thing on every engine.

               Fresh installs get the column from GetAllTableStatements(); this is for an existing database
               and is idempotent. Nothing to backfill: a row collected before the upgrade genuinely does not
               know the ceiling, and NULL says so — the read maps it to 0, which is the "no ceiling measured"
               state where the denominator stays the allocation and the reported percentage does not move.

               The v_tempdb_stats view needs no work here: Lite rebuilds every v_ passthrough on start
               (CreateArchiveViewsAsync, called after this), which is the difference from Darling, where the
               view's SELECT * column list is frozen at CREATE and the rung has to refresh it. */
            _logger?.LogInformation("Running migration to v56: adding max_size_mb to tempdb_stats");
            try
            {
                await ExecuteNonQueryAsync(connection,
                    "ALTER TABLE tempdb_stats ADD COLUMN IF NOT EXISTS max_size_mb DECIMAL(18,2)");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v56 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 57)
        {
            /* v57: drop NOT NULL from database_size_stats.database_id / file_id / physical_name
                    (#3262). The Azure sibling arm (#2643) reads sys.resource_stats, which has
                    per-DATABASE sizes and no per-file breakdown, so a sibling row deliberately
                    carries NULL in all three — and the reader now passes those NULLs through
                    instead of dying on the cast. An existing database has to have the constraint
                    dropped or the appender fails the first sibling row and the whole batch with
                    it. New databases get it from the generator; Darling's Postgres store was
                    always nullable here. Column types and ordinals are unchanged, so the
                    positional appender and old parquet are unaffected. */
            _logger?.LogInformation("Running migration to v57: database_size_stats sibling-row columns become nullable");

            /* Same trap as v48 (#2748): DuckDB's ALTER COLUMN refuses on a table with ANY index,
               even one naming none of the altered columns. Drop it first;
               Schema.GetAllIndexStatements()'s loop (called unconditionally right after
               migrations, inside this same InitializeAsync) recreates it. */
            try
            {
                await ExecuteNonQueryAsync(connection, "DROP INDEX IF EXISTS idx_database_size_stats_time");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v57 could not drop idx_database_size_stats_time ahead of the ALTERs (non-fatal, the ALTERs below may still fail): {Error}", ex.Message);
            }

            foreach (var column in new[] { "database_id", "file_id", "physical_name" })
            {
                try
                {
                    await ExecuteNonQueryAsync(connection, $"ALTER TABLE database_size_stats ALTER COLUMN {column} DROP NOT NULL");
                }
                catch (Exception ex)
                {
                    /* Already nullable, or the table does not exist yet (fresh install creates it
                       correctly from the generator) — neither is fatal. */
                    _logger?.LogWarning("Migration to v57 on {Column} encountered an error (non-fatal): {Error}", column, ex.Message);
                }
            }
        }

        if (fromVersion < 58)
        {
            /* v58 (#3282): the built-in alert catalog's persistence-gate state, porting Darling's V118.
               Before this no built-in alert required its condition to PERSIST — one sample over the bar
               fired and the next sample under it resolved — so a momentary CPU spike was indistinguishable
               from sustained saturation. New table only; fresh installs get it from
               GetAllTableStatements() and this CREATE is for an existing database, idempotent so a re-run
               is a no-op.

               Nothing to backfill, and nothing that could be: an absent row means "no streak and no open
               incident", which is exactly what every server looked like before the gate existed. The first
               few sweeps after the upgrade build the streak, so the first post-upgrade High CPU arrives
               once the condition has actually held.

               Non-fatal, matching v54's posture: without the table the load returns null and the gate
               lives for one process lifetime — a restart re-arms it from zero rather than breaking the
               alert path. */
            _logger?.LogInformation("Running migration to v58: adding config_alert_persistence_state");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateAlertPersistenceStateTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v58 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 59)
        {
            /* v59 (#3392): query_stats and procedure_stats gain query_plan_xml_bytes — the measured
               DATALENGTH of the row's cached-plan XML, selected beside the plan itself on the hosts that
               capture plans. Appended at the end of both PayloadColumns lists, so the positional appender
               and old parquet are unaffected.

               Lite never sets CapturePlanXml, so this column is always NULL here and the query text Lite
               sends is unchanged. It is still REQUIRED on this side: the appender writes one value per
               declared payload column, so a database without the column fails EndRow() on the first
               query_stats or procedure_stats batch — the whole batch, not the column. Fresh installs get
               it from DuckDbSchemaGenerator; this ALTER is for an existing database and is idempotent.

               Non-fatal per column, matching v35's posture — the plan-column rung this mirrors. */
            _logger?.LogInformation("Running migration to v59: query_stats + procedure_stats gain query_plan_xml_bytes");

            foreach (var table in new[] { "query_stats", "procedure_stats" })
            {
                try
                {
                    await ExecuteNonQueryAsync(connection,
                        $"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS query_plan_xml_bytes BIGINT");
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning("Migration to v59 on {Table} encountered an error (non-fatal): {Error}", table, ex.Message);
                }
            }
        }

        if (fromVersion < 60)
        {
            /* v60 (#3540): wait_stats, file_io_stats, latch_stats and spinlock_stats gain sample_interval_seconds
               — the measured seconds each row's deltas accrued over, twinning Darling's V127. The shared delta
               calculator reports (delta 0, interval 0) when no delta is knowable (first sighting, counter
               reset, a gap past the 3600 s policy) and (0, n) when the interval was genuinely idle, and the
               interval is the ONLY thing that tells those apart. These four collectors discarded it at the
               write, so a restart's fabricated zero survived as a measured one and every per-second reader
               LAG-divided it into a confident 0.00 ms/sec. perfmon_stats and query_stats have carried the
               column from the start; this gives the other four the same column in the same type.

               Appended at the end of each PayloadColumns list, so the positional appender and old parquet
               are unaffected. Nothing to backfill and nothing that COULD be: a row collected before the
               upgrade never recorded its interval, so NULL is the honest value — the readers treat NULL as
               "pre-v60, derive the interval from the previous collection_time" (exactly what they always
               did) and 0 as "unknowable, render nothing". A backfilled 0 would stamp all of history as
               unknowable and blank every rate chart for 30 days.

               REQUIRED on this side even though Lite collects the same DMVs Darling does: the appender writes
               one value per declared payload column, so a database without the column fails EndRow() on the
               first batch of any of these four collectors — the whole batch, not the column. Fresh installs
               get it from DuckDbSchemaGenerator; this ALTER is for an existing database and is idempotent.
               The v_ passthrough views need no work here: Lite rebuilds every v_ view on start
               (CreateArchiveViewsAsync, called after this), which is the difference from Darling, where the
               view's SELECT * column list is frozen at CREATE and the rung has to refresh it.

               Non-fatal per table, matching v59's posture. */
            _logger?.LogInformation("Running migration to v60: the four naked delta families gain sample_interval_seconds");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(60));
        }

        if (fromVersion < 61)
        {
            /* v61 (#3540): the completion of v60, twinning Darling's V128. procedure_stats and
               memory_grant_stats gain sample_interval_seconds — the measured seconds each row's deltas
               accrued over — so EVERY delta family Lite stores now carries the interval, and the shared
               calculator's (delta 0, interval 0) "no delta knowable" marker survives every family's write.
               These two took the calculator's bare long and discarded the interval, so a restart's
               fabricated zero read as a measured idle one: the procedure duration trend LAG-divided it into
               a confident 0.00 ms/sec, and a memory-grant row's 0 timeouts over a restart read as a quiet
               semaphore. Darling's V128 also dresses pg_wait_stats and pg_statement_stats; Lite stores no
               pg_* tables (DuckDbSchemaGenerator.StoredCollectors), so this side has only the two.

               query_stats gains statement_start_offset and statement_end_offset — the two halves of its
               delta key (sql_handle:start:end:plan_handle) the store never persisted, so the restart seed
               could restore this family's pass window but not one baseline (#3614 named it as the residual).
               Their semantics, stated here because this is where the next reader will look: they are
               sys.dm_exec_query_stats' own columns, the statement's position inside its batch text in BYTES
               of the nvarchar text, not characters — a character slice divides by two, which is the
               collector's SUBSTRING(st.text, (statement_start_offset / 2) + 1, ...) — and
               statement_end_offset = -1 means "to the end of the batch" ((0, -1) is the whole batch). They
               are stored VERBATIM as the DMV reports them, -1 included and never normalized to a length,
               because the collector's key is built over the raw ints and the seed has to spell the same
               string byte for byte (DeltaCalculator.QueryStatsSeedSql).

               All three appended at the end of their PayloadColumns lists, so the positional appender and
               old parquet are unaffected. Nothing to backfill and nothing that COULD be: a row collected
               before the upgrade never recorded its interval or its offsets, so NULL is the honest value —
               the readers treat a NULL interval as "pre-v61, derive from the previous collection_time"
               (exactly what they always did) and 0 as "unknowable, render nothing"; the seed treats NULL
               offsets as "no key can be rebuilt from this row" and still takes its collection time for the
               pass window. A backfilled 0 interval would stamp all of history unknowable and blank every
               procedure rate chart for 30 days; a backfilled 0/-1 offset pair would seed baselines under a
               key nothing will ever present.

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without these columns fails EndRow() on the first batch of either
               collector — the whole batch, not the column. Fresh installs get them from
               DuckDbSchemaGenerator; these ALTERs are for an existing database and are idempotent. The v_
               passthrough views need no work here: Lite rebuilds every v_ view on start
               (CreateArchiveViewsAsync, called after this). Non-fatal per statement, matching v59/v60. */
            _logger?.LogInformation("Running migration to v61: every delta family stores its interval, and query_stats stores the statement offsets its delta key is made of");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(61));
        }

        if (fromVersion < 62)
        {
            /* v62 (#3653 A7): perfmon_stats gains cntr_type — the Windows performance-counter type id
               sys.dm_os_performance_counters reports for every row, twinning Darling's V132. Until now the
               store could not say which of its perfmon rows were COUNTS and which were LEVELS, so the
               collector differenced every counter it read: Total Server Memory (KB) exactly like Batch
               Requests/sec, and a target that released memory — a falling level — read to the shared delta
               calculator as a counter reset, storing the (0, 0) "no delta knowable" marker at exactly the
               moment the drop mattered. With the type stored the collector writes a gauge (65792,
               PERF_COUNTER_LARGE_RAWCOUNT) as its raw value with NULL delta and NULL interval — NULL, not
               (0, 0), because 0 is a claim about a delta and a gauge has none — and a rate (272696576,
               PERF_COUNTER_BULK_COUNT) exactly as before; the readers classify by the stored type through
               PerformanceMonitor.Common.PerfmonCounterTypes and fall back to #3702's name-suffix proxy only
               for a NULL type.

               Appended at the end of the PayloadColumns list, so the positional appender and old parquet are
               unaffected. Nothing to backfill and nothing that COULD be: a row collected before the upgrade
               never recorded its type, the store holds no way to recover one from a name, and NULL is the
               honest value — the readers treat it as "classify as you did before the rung", so history
               renders as the operator last saw it. Because a counter's type does not change, the viewers take
               any row's non-null type as the series' type, so a gauge's whole history plots as a level the
               morning after the upgrade (its pre-rung rows stored cntr_value all along).

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without the column fails EndRow() on the first perfmon batch — the
               whole batch, not the column. Fresh installs get it from DuckDbSchemaGenerator; this ALTER is
               for an existing database and is idempotent. The v_ passthrough view needs no work here: Lite
               rebuilds every v_ view on start (CreateArchiveViewsAsync, called after this). Non-fatal,
               matching v59/v60/v61. */
            _logger?.LogInformation("Running migration to v62: perfmon_stats stores each counter's type, so gauges are no longer differenced");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(62));
        }

        if (fromVersion < 63)
        {
            /* v63 (#3653 item 13, rulings Q7 + Q8 — the "time honesty" rung, twinning Darling's V134): two
               nullable columns that let the store say WHICH clock two of its values are in.

               cpu_utilization_stats gains sample_time_utc. sample_time is, and stays, the MONITORED SERVER'S
               LOCAL wall clock (SYSDATETIME() minus each ring-buffer entry's age) — the one column in this
               store that is not naive UTC, by a documented convention: the CPU chart plots it in the
               server's own frame, and it is the collector's watermark. Every read that windows it against a
               UTC instant therefore had to DERIVE the UTC value, and this side derived it by shifting the
               whole window by the single utc_offset_minutes the store holds NOW (GetTimeRangeServerLocal):
               exact while every sample and the collected offset sit on the same side of a DST transition,
               an hour wrong for every sample on the far side, silently and in the plausible direction. The
               collector now writes sample_time_utc beside it — the SAME instant, the same DATEADD arithmetic
               anchored on SYSUTCDATETIME() (on Azure SQL DB it is end_time, which is UTC and which
               sample_time already reads, because Azure's clock IS UTC) — and GetCpuUtilizationAsync windowed
               on COALESCE(sample_time_utc, sample_time - the offset) against UTC bounds, so a post-rung row
               was selected by a stored UTC instant and a pre-rung row exactly as before. Since #4766 a
               pre-rung row is compared on its local sample_time against the window's server-local bounds
               instead, so no single offset applies to a window that spans a DST change. The projected value
               stays sample_time: the chart wants the server's frame, and the local stamp IS that frame with
               no offset applied at all.

               server_properties gains time_zone_id beside utc_offset_minutes (v42). The offset is
               DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()) — the one IN FORCE at collection — and #3231
               documented that subtracting it from a stored instant that can outlive a DST transition
               (get_index_usage's last_user_access, the PVS cleaner stamps) is exact on one side and an hour
               wrong on the other, with nothing in the store able to say which. A ZONE can, because AT TIME
               ZONE applies the rule in force at the instant. CURRENT_TIMEZONE_ID() exists on SQL Server
               2022+ and Azure SQL only, and on an older engine it is a missing BUILT-IN rather than a missing
               object — the batch fails to compile — so the collector reads it in its own gated sp_executesql
               batch inside TRY/CATCH and writes NULL where the engine cannot say. NULL is a real and common
               value: "pre-2022 engine, only the offset is known", and get_server_properties says so. The
               offset stays alongside rather than being replaced, because every de-skew in the tree still
               runs on it and the zone is NULL on most of today's fleet.

               Both appended at the end of their PayloadColumns lists, so the positional appender and old
               parquet are unaffected (v_ views UNION ALL BY NAME the parquet with union_by_name, so an
               archived file without the column reads NULL through the view). Nothing to backfill and nothing
               that COULD be: a pre-rung sample_time could be converted only by the offset its server had AT
               THAT INSTANT, which is exactly what the store never recorded — the collected offset and the
               derivation are the DST-blind instruments this column replaces, so a backfilled value would be
               the old lie written into the new column where a reader could no longer tell it from a
               measurement; and no zone can be recovered from an offset, since several zones share every one.

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without the column fails EndRow() on the first CPU batch and the first
               server_properties batch — the whole batch, not the column. Fresh installs get both from
               DuckDbSchemaGenerator; these ALTERs are for an existing database and are idempotent. The v_
               passthrough views need no work here: Lite rebuilds every v_ view on start
               (CreateArchiveViewsAsync, called after this). Non-fatal per statement, matching v59–v62. */
            _logger?.LogInformation("Running migration to v63: cpu_utilization_stats stores each sample's UTC instant beside the server-local one, and server_properties stores the engine's time-zone id beside its offset");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(63));
        }

        if (fromVersion < 64)
        {
            /* v64 (#3796, twinning Darling's V137): query_store_health gains the two Query Store CAPTURE modes,
               query_capture_mode and wait_stats_capture_mode — the sys.database_query_store_options columns
               the shared collector read around. The health row stored every option that says whether Query
               Store WORKS (actual vs desired state, the cap, the cleanup thresholds) and none that says what it
               CAPTURES, and QUERY_CAPTURE_MODE = ALL on an ad-hoc workload is the one setting that turns Query
               Store into a plan-churn factory: measured on one production store class, ~755 k new distinct
               plans a day from 42 servers, with the other three knobs uniform across the fleet. The row could
               not say whether ALL was the cause because it never asked. Both are stored as the DMV's *_desc
               spelling verbatim (ALL / AUTO / CUSTOM / NONE; ON / OFF).

               ONE of the two is version-gated on the collector side, and this store must expect the NULL it
               produces: query_capture_mode_desc shipped with the view in 2016 and is always selected, but
               wait_stats_capture_mode_desc arrived in SQL Server 2017 (v14), and on a 2016 engine a body that
               names it fails to compile for the whole database. QueryStoreHealthCollector.HasWaitStatsCaptureMode
               (the DatabaseConfigCollector idiom) leaves the column out of the SELECT there and the row stores
               NULL, which a reader publishes as "engine predates the option" — never as OFF. NULL on every
               pre-v64 row means "never asked", for both columns.

               Appended at the end of the PayloadColumns list, so the positional appender and old parquet are
               unaffected (v_ views UNION ALL BY NAME the parquet with union_by_name, so an archived file
               without the columns reads NULL through the view). Nothing to backfill and nothing that COULD
               be: a row collected before the upgrade never asked the engine, and the store holds no way to
               recover a capture mode from the other nine options.

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without the columns fails EndRow() on the first query_store_health batch
               — the whole batch, not the column. Fresh installs get both from DuckDbSchemaGenerator; these
               ALTERs are for an existing database and are idempotent. The v_ passthrough view needs no work
               here: Lite rebuilds every v_ view on start (CreateArchiveViewsAsync, called after this).
               Non-fatal per statement, matching v59–v63. Nothing on this side reads either column yet; the
               Query Store clutter view (#3797) is the consumer. */
            _logger?.LogInformation("Running migration to v64: query_store_health stores each database's Query Store capture modes, so plan churn can be told apart from configuration");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(64));
        }

        if (fromVersion < 65)
        {
            /* v65 (#4475, twinning Darling's V151): ag_replica_states and ag_database_replica_states gain
               group_id — the GUID sys.availability_groups.group_id the engine stamps identically on every
               replica of one Availability Group, stored as text (the collector column vocabulary has no uuid
               type; AgDatabaseReplicaStatesCollector's last_hardened_lsn/last_commit_lsn already store a wide
               identifier the same way). AgTopology.CountDistinctGroups uses it to close the one gap the
               name-plus-replica-overlap rule (#4475) could not: two monitored SECONDARIES of one AG, with its
               primary unmonitored, share no replica name with each other and so counted as two groups. A row
               carrying group_id groups by it exactly; a row from before this rung carries none and falls back
               to the pre-#4475 name + overlap rule.

               Appended at the end of each PayloadColumns list, so the positional appender and old parquet are
               unaffected. Nothing to backfill and nothing that COULD be: a row collected before the upgrade
               never asked the engine for its AG's group_id, and NULL is the honest value — a reader treats it
               as "fall back to the pre-#4475 rule", exactly today's behavior.

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without the column fails EndRow() on the first AG-collector batch — the
               whole batch, not the column. Fresh installs get both from DuckDbSchemaGenerator (the AG tables
               are generated from the shared collector catalog, not hand-written here); these ALTERs are for
               an existing database and are idempotent. Neither AG table has ever had a v_ passthrough view
               (view-less since Darling's V34 twin), so this rung is two ALTERs and nothing else. Non-fatal
               per statement, matching v59–v64. */
            _logger?.LogInformation("Running migration to v65: ag_replica_states and ag_database_replica_states store each Availability Group's engine-assigned id, closing a replica-name-overlap gap in the distinct-group count");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(65));
        }

        if (fromVersion < 66)
        {
            /* v66 (#4765, twinning Darling's V155): query_store_stats gains interval_end_time_utc — when the
               Query Store interval a row belongs to ENDED, the counterpart of v49's interval_start_time_utc.
               A rate divides an interval's totals by the interval's length, and until now the only length
               available was the time since the previous STORED interval; Query Store stores no row for an
               interval with no executions, so an interval that follows a quiet one divided by the gap plus its
               own length and read too low. End minus start is the interval's own length. This step only stores
               the end; the reads that turn it into a rate change separately.

               Appended at the end of QueryStoreCollector.PayloadColumns, so the positional appender and old
               parquet are unaffected. Nothing to backfill and nothing that COULD be: a row collected before
               the upgrade never asked the engine for the end, and NULL is the honest value — a reader treats
               it as "fall back to the previous-interval gap", exactly what it did before.

               REQUIRED on this side for the v60 reason: the appender writes one value per declared payload
               column, so a database without the column fails EndRow() on the first Query Store batch — the
               whole batch, not the column. Fresh installs get it from DuckDbSchemaGenerator; this ALTER is
               for an existing database and is idempotent. The v_ passthrough view needs no work here: Lite
               rebuilds every v_ view on start (CreateArchiveViewsAsync, called after this). Non-fatal per
               statement, matching v59–v65. */
            _logger?.LogInformation("Running migration to v66: query_store_stats stores when each Query Store interval ended, so a rate can divide by the interval's own length");

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(66));
        }

        if (fromVersion < 67)
        {
            /* v67: drop NOT NULL from database_size_stats.total_size_mb. On Azure SQL Database Hyperscale the
                    LOG file lives in the log service: sys.database_files sizes it at about 1 TB, which is not
                    storage the database holds or pays for (Hyperscale bills allocated DATA storage). The
                    collector now stores NULL for that one row, every reader shows it as n/a (log service), and
                    it stays out of every allocated total. An existing database has to have the constraint
                    dropped or the appender fails that row and the whole batch with it. New databases get it
                    from the generator; Darling's Postgres store always held the column nullable. Column type
                    and ordinal are unchanged, so the positional appender and old parquet are unaffected.
                    Nothing to backfill: rows collected before the upgrade keep the size the engine reported,
                    and NULL is the honest value only for rows collected from here on. */
            _logger?.LogInformation("Running migration to v67: database_size_stats.total_size_mb becomes nullable (Hyperscale log file)");

            /* Same trap as v48 (#2748) and v57: DuckDB's ALTER COLUMN refuses on a table with ANY index, even
               one naming none of the altered columns. Drop it first; Schema.GetAllIndexStatements()'s loop
               (called unconditionally right after migrations, inside this same InitializeAsync) recreates it. */
            try
            {
                await ExecuteNonQueryAsync(connection, "DROP INDEX IF EXISTS idx_database_size_stats_time");
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v67 could not drop idx_database_size_stats_time ahead of the ALTER (non-fatal, the ALTER below may still fail): {Error}", ex.Message);
            }

            try
            {
                await ExecuteNonQueryAsync(connection, "ALTER TABLE database_size_stats ALTER COLUMN total_size_mb DROP NOT NULL");
            }
            catch (Exception ex)
            {
                /* Already nullable, or the table does not exist yet (a fresh install creates it correctly
                   from the generator) - neither is fatal. */
                _logger?.LogWarning("Migration to v67 on total_size_mb encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 68)
        {
            /* v68 (#5640): the Client Timeouts alert. Two additions, both additive. (1) The attention_events table is a collector
                    table, generated from the catalog by the table statements that run right after the migrations, so a database
                    older than v68 gets it there, and nothing in this step names it. (2) config_mute_rules.client_app_pattern,
                    the client-application match of a mute rule, is a nullable VARCHAR added through the shared added-columns
                    list, so a failed add is retried on the next start like every other entry. Nothing to backfill: a rule saved
                    before the upgrade has no client-application match. */
            _logger?.LogInformation("Running migration to v68: config_mute_rules.client_app_pattern (Client Timeouts alert)");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(68));
        }

        if (fromVersion < 69)
        {
            /* v69 (#5750): notification_routes, the scoped notification routes. A new table with no row to backfill: a
               database older than v69 has no routes, which is exactly the state before the feature. Non-fatal, matching v58:
               without the table the route store's load fails, the cache keeps serving no routes, and every alert goes to
               the app-wide destinations as it did before; the table statements that follow retry the CREATE on the next start. */
            _logger?.LogInformation("Running migration to v69: adding notification_routes (scoped notification routes)");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateNotificationRoutesTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v69 encountered an error (non-fatal): {Error}", ex.Message);
            }

            /* #5775: a table that an earlier build of this unreleased step already created has no generation columns; the
               shared list adds them (a fresh table has them from the CREATE). */
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(69));

            /* #5820, the same unreleased step: the six Level 1 investigation tables. New tables with no row to backfill,
               so non-fatal the same way: a table that fails here leaves investigations unavailable (the store's reads and
               writes fail and the alert path goes on without opening a request), and the table statements that follow
               retry each CREATE on the next start. Each table is its own try, so one failure does not skip the rest. */
            _logger?.LogInformation("Running migration to v69: adding the investigation tables (Level 1 investigations)");
            foreach (var statement in Schema.InvestigationTableStatements())
            {
                try
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning("Migration to v69 investigation tables encountered an error (non-fatal): {Error}", ex.Message);
                }
            }
        }

        if (fromVersion < 70)
        {
            /* v70 (#5989): the six query-tag tables. New tables with no row to backfill: a database older than v70 has no
               query tags, which is the state before the feature. Non-fatal, and each table is its own try: a table that
               fails here leaves query tags unavailable (the store's reads and writes fail, nothing else does), and the
               table statements that follow retry each CREATE on the next start. */
            _logger?.LogInformation("Running migration to v70: adding the query-tag tables");
            foreach (var statement in Schema.QueryTagTableStatements())
            {
                try
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }
                catch (Exception ex)
                {
                    _logger?.LogWarning("Migration to v70 query-tag tables encountered an error (non-fatal): {Error}", ex.Message);
                }
            }
        }

        if (fromVersion < 71)
        {
            /* v71 (#5990): query_tag_sightings gains database_name in its primary key (one hash seen in two databases is two
               rows). DuckDB cannot change a primary key in place, and the table is DERIVED data: the collectors refill it on
               their next rounds and the map pass rebuilds from it, so the old rows are dropped rather than migrated.
               Non-fatal, but the version is stamped v71 ONLY when both the DROP and the CREATE succeeded. A failed DROP leaves
               the old six-part table in place (CREATE TABLE IF NOT EXISTS would then do nothing and every flush would fail
               on the missing column), so the stamp stays at v70 and this step retries at the next start. */
            _logger?.LogInformation("Running migration to v71: recreating query_tag_sightings with the database in its key");
            try
            {
                BeforeV71SightingsDropForTests?.Invoke();
                await ExecuteNonQueryAsync(connection, "DROP TABLE IF EXISTS query_tag_sightings");
                BeforeV71SightingsCreateForTests?.Invoke();
                await ExecuteNonQueryAsync(connection, Schema.CreateQueryTagSightingsTable);
            }
            catch (Exception ex)
            {
                _versionHeldBackAt = 70;
                _logger?.LogWarning("Migration to v71 query_tag_sightings encountered an error (non-fatal; the version stays at v70 and the step retries at the next start): {Error}", ex.Message);
            }
        }

        if (fromVersion < 72)
        {
            /* v72 (#6010): investigation_evidence (a new table, nothing to backfill) and investigation_requests.evidence_state
               (the shared added-columns list). Non-fatal, like v69 and v70: without them the capture finds no evidence to settle
               and a brief carries no evidence sections; the table statements that follow retry the CREATE on the next start. */
            _logger?.LogInformation("Running migration to v72: adding investigation_evidence and investigation_requests.evidence_state");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateInvestigationEvidenceTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v72 encountered an error (non-fatal): {Error}", ex.Message);
            }

            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(72));
        }

        if (fromVersion < 73)
        {
            /* v73 (#6010): investigation_requests.max_severity, the quiet-join rule's high-water mark (the shared added-columns list). */
            _logger?.LogInformation("Running migration to v73: adding investigation_requests.max_severity");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(73));
        }

        if (fromVersion < 74)
        {
            /* v74 (#6011): investigation_reports.family_of and queries_run, Darling's V193-era report fields (#6004; the shared added-columns list). */
            _logger?.LogInformation("Running migration to v74: adding investigation_reports.family_of and queries_run");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(74));
        }

        if (fromVersion < 75)
        {
            /* v75 (#6012): investigation_requests.follow_up_of and follow_up_at, Darling's V193 follow-up columns (#6008), and the route signing-key flag (the shared added-columns list). */
            _logger?.LogInformation("Running migration to v75: adding investigation_requests.follow_up_of and follow_up_at, notification_routes.generic_signing_set and generic_signing_until");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(75));
        }

        if (fromVersion < 76)
        {
            /* v76 (#5632): the head blocker's sign-in time, last request end time, open transaction count and transaction log bytes on dmv_blocking_snapshots
               (Darling's V199 columns; the shared added-columns list). The view over the table is rebuilt on every start (CreateArchiveViewsAsync). */
            _logger?.LogInformation("Running migration to v76: adding the head blocker's evidence columns to dmv_blocking_snapshots");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(76));
        }

        if (fromVersion < 77)
        {
            /* v77 (#6159, twinning Darling's V202): ag_replica_states.primary_replica, the name of the replica that was the primary when the row was
               collected (sys.dm_hadr_availability_group_states.primary_replica, which a secondary can read; the shared added-columns list). NULL on a
               row stored before v77. Fresh installs get it from DuckDbSchemaGenerator (the AG tables are generated from the collector catalog). */
            _logger?.LogInformation("Running migration to v77: adding ag_replica_states.primary_replica");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(77));
        }

        if (fromVersion < 78)
        {
            /* v78 (#6254): collection_log.read_source, which server a run's Query Store rows were read from: the replica's name when the run
               read the Query Store replica, the primary's otherwise. VARCHAR, nullable, the LAST column (the shared added-columns list). NULL on a
               row stored before v78 and on every collector that does not choose a source. The archive views union parquet by name, so a parquet
               file written before v78 reads NULL for it. */
            _logger?.LogInformation("Running migration to v78: adding collection_log.read_source");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(78));
        }

        if (fromVersion < 79)
        {
            /* v79 (#7497, twinning Darling's V241): blocked_process_reports.blocking_open_transaction_count, the blocking process's own trancount from
               the report XML. INTEGER, nullable, the LAST column (the shared added-columns list). NULL on a row stored before v79 and on a report with no
               trancount; the archive views union parquet by name, so a parquet file written before v79 reads NULL for it. */
            _logger?.LogInformation("Running migration to v79: adding blocked_process_reports.blocking_open_transaction_count");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(79));
        }

        if (fromVersion < 80)
        {
            /* v80 (#7573, twinning Darling's V243): waiting_tasks.program_name, the waiting task's session program name. VARCHAR, nullable, the LAST
               column (the shared added-columns list). NULL on a row stored before v80 and never hidden by a reader; the archive views union parquet by
               name, so a parquet file written before v80 reads NULL for it. */
            _logger?.LogInformation("Running migration to v80: adding waiting_tasks.program_name");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(80));
        }

        if (fromVersion < 81)
        {
            /* v81 (#7691, twinning Darling's V250): memory_pressure_events.memory_node_id, the memory node a resource monitor record came from. INTEGER,
               nullable, the LAST column (the shared added-columns list). NULL on a row stored before v81 and on a record with no node; the archive
               views union parquet by name, so a parquet file written before v81 reads NULL for it. */
            _logger?.LogInformation("Running migration to v81: adding memory_pressure_events.memory_node_id");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(81));
        }

        if (fromVersion < 82)
        {
            /* v82 (#8784, twinning Darling's V268 column): index_object_stats.answering_server_name, the @@SERVERNAME of the instance that answered,
               so the object usage window read can tell a change of node behind a listener from a counter that merely moved. VARCHAR, nullable, the
               LAST column (the shared added-columns list). NULL on a row stored before v82; the archive views union parquet by name, so a parquet
               file written before v82 reads NULL for it. Darling's module execution summary in the same rung has no twin: Lite keeps every
               collector for its one retention horizon, so its object usage read sums the stored Query Store rows directly. */
            _logger?.LogInformation("Running migration to v82: adding index_object_stats.answering_server_name and is_memory_optimized");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(82));
        }

        if (fromVersion < 83)
        {
            /* v83 (#8881, twinning Darling's V269): the tempdb log's space and what holds it, on tempdb_stats. Eleven nullable columns, the LAST
               ones (the shared added-columns list), in the collector's payload order. NULL on a row stored before v83, on an engine that lacks the
               function, and on a holder below 50 percent used; the archive views union parquet by name, so a parquet file written before v83
               reads NULL for them. */
            _logger?.LogInformation("Running migration to v83: adding the tempdb log columns to tempdb_stats");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(83));
        }

        if (fromVersion < 84)
        {
            /* v84 (#8882, twinning Darling's V270): database_size_stats.is_autogrow_all_files, whether tempdb's data-file filegroup grows all its files
               together. BOOLEAN, nullable, the LAST column (the shared added-columns list). NULL on a row stored before v84, on tempdb's log file and on
               every other database; the archive views union parquet by name, so a parquet file written before v84 reads NULL for it. */
            _logger?.LogInformation("Running migration to v84: adding database_size_stats.is_autogrow_all_files");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(84));
        }

        if (fromVersion < 85)
        {
            /* v85 (#9241): query text kept once in query_text_dim, keyed by a content digest (LiteTextDimensions). The step adds the
               nullable query_text_digest BLOB to query_store_stats, query_stats and plan_correction and rewrites nothing: a row stored before it keeps its
               inline text, and the vh_ views read the inline text first. Lite only, so the columns come from LiteTextDimensions and not
               from the added-columns list that follows the payload order shared with Darling. The dimension table itself is created by
               the table statements that run after the migrations. An older build refuses a file stamped v85 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v85: adding query_text_digest to query_store_stats, query_stats and plan_correction");
            await AddMissingColumnsAsync(connection, LiteTextDimensions.DigestColumns(85));
        }

        if (fromVersion < 86)
        {
            /* v86 (#9423): mcp_slow_calls, the MCP calls that took two seconds or more. A new table with no row to backfill: a database older
               than v86 has no slow calls recorded, which is the state before the feature. Non-fatal, matching v69: without the table a row
               write fails and is logged at Debug, the read tool answers an error, and every other tool is untouched. The table statements
               that follow retry the CREATE on the next start. An older build refuses a file stamped v86 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v86: adding mcp_slow_calls (the slow MCP call rows)");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateMcpSlowCallsTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v86 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 87)
        {
            /* v87 (#9596, twinning Darling's V299): the persisted object usage chain, three new tables (object_usage_snapshots,
               object_usage_deltas, object_usage_runs) created empty. A database older than v87 has snapshots in index_object_stats and no
               chain: ObjectUsageChainBuilder backfills each database from its oldest stored snapshot in the background, and get_object_usage
               reads the full fold of every snapshot until a database's chain covers its window. Non-fatal, matching v86: the table
               statements that follow retry each CREATE on the next start, and without the tables the builder logs and get_object_usage
               folds. An older build refuses a file stamped v87 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v87: adding the object usage chain tables");
            try
            {
                foreach (var statement in Schema.ObjectUsageChainTableStatements())
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v87 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 88)
        {
            /* v88 (#9885): mcp_slow_calls.answered_from and phase_split, so a slow get_object_usage row says whether the chain or the full fold
               read the tables and where its time went. VARCHAR, nullable, the LAST columns (the shared added-columns list). NULL on a row stored
               before v88 and on a tool that records neither. An older build refuses a file stamped v88 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v88: adding mcp_slow_calls.answered_from and phase_split");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(88));
        }

        if (fromVersion < 89)
        {
            /* v89 (#9994 part 2): the hot newest-row-per-interval tables the compare_analysis cost read starts from. They are created here and
               built once from the stored rows, under the write lock InitializeAsync holds (one aggregate over the hot Regular rows). A failed
               step holds the stamp at v88, so the next start retries it, and until the build lands qs_interval_state names no ready row, so a
               reader uses the raw rows. An older build refuses a file stamped v89 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v89: building the Query Store newest-row-per-interval tables");
            try
            {
                /* A file with no query_store_stats has nothing to build from: the table statements after the migrations create all four tables
                   empty, and the start marks them ready then (the same as a fresh file). */
                if (!await TableExistsAsync(connection, "query_store_stats"))
                {
                    _newestTablesReadyAfterCreate = true;
                }
                else
                {
                    foreach (var statement in Schema.QueryStoreIntervalNewestTableStatements())
                    {
                        await ExecuteNonQueryAsync(connection, statement);
                    }

                    BeforeV89RebuildForTests?.Invoke();
                    var rebuildClock = System.Diagnostics.Stopwatch.StartNew();
                    var keys = QueryStoreIntervalNewest.Rebuild(connection);
                    _logger?.LogInformation("Migration to v89 built {Keys} newest rows in {Ms} ms", keys, rebuildClock.ElapsedMilliseconds);
                }
            }
            catch (Exception ex)
            {
                _versionHeldBackAt = Math.Min(_versionHeldBackAt ?? 88, 88);
                _logger?.LogWarning("Migration to v89 newest-row tables encountered an error (non-fatal; the version stays at v88 and the step retries at the next start): {Error}", ex.Message);
            }
        }

        if (fromVersion < 90)
        {
            /* v90 (#10262): the newest-row tables carry the statement's query_hash, the key the PLAN_REGRESSION cost read compares within, so the
               two statements a renumbered query_id holds are never compared as two plans of one. Catalog-only adds on the two row tables, then
               not ready: a reader uses the raw rows until the housekeeping refresh rebuilds them with the hash. A file without the tables gets
               them from the table statements after the migrations, typed from query_store_stats, which carries query_hash. The derived files'
               format moves to v3 (QueryStoreDerivedFiles.FormatVersion), so a v2 file matches no source and its source is read raw until its
               v3 file is built. An older build refuses a file stamped v90 (SchemaVersionTooNewException). */
            _logger?.LogInformation("Running migration to v90: adding query_hash to the Query Store newest-row tables");
            if (await TableExistsAsync(connection, QueryStoreIntervalNewestSql.NewestTable))
            {
                await ExecuteNonQueryAsync(connection, $"ALTER TABLE {QueryStoreIntervalNewestSql.NewestTable} ADD COLUMN IF NOT EXISTS query_hash VARCHAR");
            }
            if (await TableExistsAsync(connection, QueryStoreIntervalNewestSql.PendingTable))
            {
                await ExecuteNonQueryAsync(connection, $"ALTER TABLE {QueryStoreIntervalNewestSql.PendingTable} ADD COLUMN IF NOT EXISTS query_hash VARCHAR");
            }
            /* A store below v89 built its tables in the v89 step above, with the hash already: only a v89 store's rows lack it. */
            if (fromVersion >= 89 && await TableExistsAsync(connection, QueryStoreIntervalNewestSql.StateTable))
            {
                QueryStoreIntervalNewest.MarkNotReady(connection);
            }
        }

        if (fromVersion < 91)
        {
            /* v91 (#10245, twinning Darling's V332): investigation_report_corrections, the dated corrections the agent that submitted a report adds
               to it after its request closes. A new table, nothing to backfill, so non-fatal like v72: a failed CREATE leaves the correct tool
               and the corrections reads failing and is retried by the table statements that follow. An older build refuses a file stamped v91
               (SchemaVersionTooNewException), and the rows stay for the build that understands them. */
            _logger?.LogInformation("Running migration to v91: adding investigation_report_corrections");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateInvestigationReportCorrectionsTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v91 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 92)
        {
            /* v92 (#10354, twinning Darling's V333): database_states gains log_reuse_wait_desc (sys.databases.log_reuse_wait_desc),
               captured every minute alongside state_desc with zero extra DMV scans. Nullable VARCHAR; pre-v92 rows and archived
               Parquet files without the column read NULL via v_database_states (UNION ALL BY NAME). */
            _logger?.LogInformation("Running migration to v92: adding database_states.log_reuse_wait_desc");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(92));
        }

        if (fromVersion < 93)
        {
            /* v93 (#10165, twinning Darling's V350): query_snapshots gains command (sys.dm_exec_requests.command), so the Long-Running Query
               read drops BACKUP and RESTORE requests by what they are, whatever wait a sample caught. Nullable VARCHAR, appended last; rows
               stored before v93 and archived Parquet files without the column read NULL, and the read falls back to the wait and text match. */
            _logger?.LogInformation("Running migration to v93: adding query_snapshots.command");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(93));
        }

        if (fromVersion < 94)
        {
            /* v94 (#11244): system_health_events gains plain_notification, the notification value the collector reads from each event's XML as it
               stores it (SystemHealthSignificance.StoredPlainNotification), so the memory broker read counts the events by that column without
               reading their XML. Nullable VARCHAR, appended last. NULL means a row stored before v94 (and archived Parquet files without the
               column read NULL through UNION ALL BY NAME), which the read counts from the XML as before. A build older than v94 refuses the
               file (SchemaVersionTooNewException), and the column stays for the build that understands it. */
            _logger?.LogInformation("Running migration to v94: adding system_health_events.plain_notification");
            await AddMissingColumnsAsync(connection, LiteOnlyColumns.Where(c => c.Version == 94));
        }
    }

    /// <summary>
    /// #11244: the columns only Lite stores. A collector's <c>PayloadColumns</c> is shared with Darling's PostgreSQL schema, so a Lite-only column is
    /// not one of them: it is added to the table after the generated statement creates it (on every start, a fresh file too, and by its version's
    /// migration step), and the collector run writes it after the payload.
    /// </summary>
    internal static readonly (int Version, string Table, string Column, string Type)[] LiteOnlyColumns =
    {
        (94, "system_health_events", StoredPlainNotificationColumn, "VARCHAR"),
    };

    /// <summary>The system_health_events column that holds an event's plain notification value, or the sentinel for an event with none.</summary>
    internal const string StoredPlainNotificationColumn = "plain_notification";

    /// <summary>
    /// Whether <paramref name="table"/> (a table or a view) has <paramref name="column"/>, from one catalog read. A store whose column add failed
    /// (<see cref="AddMissingColumnsAsync"/> logs it and the start goes on, so the next start retries it) lacks <see cref="StoredPlainNotificationColumn"/>
    /// until that start, so the collector's write and the broker read each ask it of the relation they bind before they name the column.
    /// </summary>
    internal static bool TableHasColumn(DuckDBConnection connection, string table, string column)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'main' AND table_name = $1 AND column_name = $2";
        command.Parameters.Add(new DuckDBParameter { Value = table });
        command.Parameters.Add(new DuckDBParameter { Value = column });
        return Convert.ToInt64(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    /* #5990: set when a migration step failed in a way that must be retried at the next start; the stamp then stops at this
       version instead of CurrentSchemaVersion. */
    private int? _versionHeldBackAt;

    /// <summary>True while the v71 sightings migration is held back: the table still has the old six-part key.</summary>
    internal bool QueryTagSchemaHeldBack => _versionHeldBackAt is not null;

    /* #9994 part 2: set by the v89 step when the file holds no query_store_stats, so the start marks the new tables ready once it has created them. */
    private bool _newestTablesReadyAfterCreate;

    private static async Task<bool> TableHasRowsAsync(DuckDBConnection connection, string table)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT EXISTS (SELECT 1 FROM {table})";
        return Convert.ToBoolean(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<bool> TableExistsAsync(DuckDBConnection connection, string table)
    {
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_name = $1";
        command.Parameters.Add(new DuckDBParameter { Value = table });
        return Convert.ToInt64(await command.ExecuteScalarAsync(), System.Globalization.CultureInfo.InvariantCulture) > 0;
    }

    /* Test seam (#9994 part 2): runs inside the v89 step before its rebuild; a test throws from it to fail the step. */
    internal Action? BeforeV89RebuildForTests { get; set; }

    /* Test seams: run before the v71 DROP, and between it and the CREATE; a test throws from one to fail that statement. */
    internal Action? BeforeV71SightingsDropForTests { get; set; }

    /* (second seam) runs between the v71 DROP and its CREATE, so a test can fail the CREATE after a good DROP. */
    internal Action? BeforeV71SightingsCreateForTests { get; set; }

    /// <summary>
    /// #4727: the 16 columns that schema versions 60 to 66 add to existing tables, in ONE list. Each migration
    /// step adds its own version's entries (<see cref="AddedColumnsForVersion"/>), and every start of an existing
    /// file runs the whole list once more after the table and index statements, so a column whose add failed
    /// during the one start that ran its step, or a file stamped without it, gets it back on the next start.
    /// A fresh file gets all of them from the table statements. A later version that adds a column to an
    /// existing table adds its entries here.
    /// </summary>
    internal static readonly (int Version, string Table, string Column, string Type)[] AddedColumns =
    {
        (60, "wait_stats", "sample_interval_seconds", "INTEGER"),
        (60, "file_io_stats", "sample_interval_seconds", "INTEGER"),
        (60, "latch_stats", "sample_interval_seconds", "INTEGER"),
        (60, "spinlock_stats", "sample_interval_seconds", "INTEGER"),
        (61, "procedure_stats", "sample_interval_seconds", "INTEGER"),
        (61, "memory_grant_stats", "sample_interval_seconds", "INTEGER"),
        (61, "query_stats", "statement_start_offset", "INTEGER"),
        (61, "query_stats", "statement_end_offset", "INTEGER"),
        (62, "perfmon_stats", "cntr_type", "INTEGER"),
        (63, "cpu_utilization_stats", "sample_time_utc", "TIMESTAMP"),
        (63, "server_properties", "time_zone_id", "VARCHAR"),
        (64, "query_store_health", "query_capture_mode", "VARCHAR"),
        (64, "query_store_health", "wait_stats_capture_mode", "VARCHAR"),
        (65, "ag_replica_states", "group_id", "VARCHAR"),
        (65, "ag_database_replica_states", "group_id", "VARCHAR"),
        (66, "query_store_stats", "interval_end_time_utc", "TIMESTAMP"),
        (68, "config_mute_rules", "client_app_pattern", "VARCHAR"),
        /* #5775: the generation token of each route channel's Credential Manager key. Version 69 is unreleased, so these ride
           with its table rather than a new step; a file that already ran the first v69 gets them from this list on its next start. */
        (69, "notification_routes", "teams_secret_gen", "VARCHAR"),
        (69, "notification_routes", "slack_secret_gen", "VARCHAR"),
        (69, "notification_routes", "generic_secret_gen", "VARCHAR"),
        (69, "notification_routes", "pagerduty_secret_gen", "VARCHAR"),
        /* #5820: the five agent settings of a route, the Lite twins of Darling's V184 columns. NULL is no agent (the level)
           or the default (a limit); the route store reads a NULL limit as NotificationRoute's default. v69 is unreleased. */
        (69, "notification_routes", "agent_level", "INTEGER"),
        (69, "notification_routes", "agent_max_per_hour", "INTEGER"),
        (69, "notification_routes", "agent_max_per_day", "INTEGER"),
        (69, "notification_routes", "agent_lease_minutes", "INTEGER"),
        (69, "notification_routes", "agent_expiry_minutes", "INTEGER"),
        /* #6010: the request's evidence state (Darling's V193 evidence_state): NULL until the capture settles a section. */
        (72, "investigation_requests", "evidence_state", "VARCHAR"),
        /* #6010: the highest severity any alert joined to the request had (Darling's V193 max_severity); NULL on a request opened before v73. */
        (73, "investigation_requests", "max_severity", "VARCHAR"),
        /* #6011: a report's first-of-family request id and the statements it ran (Darling's family_of uuid and queries_run jsonb, #6004);
           NULL on a report stored before v74. family_of carries no foreign key here: the tool's existence check is the guard. */
        (74, "investigation_reports", "family_of", "UUID"),
        (74, "investigation_reports", "queries_run", "VARCHAR"),
        /* #6012: the request this follow-up was opened for, and the time a reported request asked to be followed up at (Darling's V193
           follow_up_of and follow_up_at, #6008). NULL on a request stored before v75. follow_up_of carries no foreign key: the purge clears it. */
        (75, "investigation_requests", "follow_up_of", "UUID"),
        (75, "investigation_requests", "follow_up_at", "TIMESTAMP"),
        /* #6012: a route's generic signing key flag and the end of its rotation overlap (non-secret; the keys are in Credential Manager). NULL reads as no key. */
        (75, "notification_routes", "generic_signing_set", "BOOLEAN"),
        (75, "notification_routes", "generic_signing_until", "TIMESTAMP"),
        /* #5632: the head blocker's evidence (Darling's V199 columns). login_time and last_request_end_time are the monitored server's local clock,
           stored raw; the log bytes are exact bytes, not MB. NULL on a snapshot stored before v76. */
        (76, "dmv_blocking_snapshots", "blocking_login_time", "TIMESTAMP"),
        (76, "dmv_blocking_snapshots", "blocking_last_request_end_time", "TIMESTAMP"),
        (76, "dmv_blocking_snapshots", "blocking_open_transaction_count", "INTEGER"),
        (76, "dmv_blocking_snapshots", "blocking_tran_log_bytes_used", "BIGINT"),
        /* #6159: the primary replica's name (Darling's V202 column). NULL on a row stored before v77, which a reader shows as "primary not known". */
        (77, "ag_replica_states", "primary_replica", "VARCHAR"),
        /* #6254: which server a collector run read its Query Store rows from (the Query Store replica or the primary). NULL on a row stored before v78. */
        (78, "collection_log", "read_source", "VARCHAR"),
        /* #7497: the blocking process's own trancount from the blocked process report (Darling's V241 column). NULL on a row stored before v79 and on a report that has none. */
        (79, "blocked_process_reports", "blocking_open_transaction_count", "INTEGER"),
        /* #7573: the program name of the waiting task's session (Darling's V243 column). NULL on a row stored before v80; a reader never hides a NULL. */
        (80, "waiting_tasks", "program_name", "VARCHAR"),
        /* #7691: the memory node a resource monitor ring buffer record came from (Darling's V250 column). NULL on a row stored before v81 and on a record that has none. */
        (81, "memory_pressure_events", "memory_node_id", "INTEGER"),
        /* #8784: the @@SERVERNAME of the instance that answered the index and object stats collection (Darling's V268 column). NULL on a row stored before v82. */
        (82, "index_object_stats", "answering_server_name", "VARCHAR"),
        /* #9885: which path answered a get_object_usage call and the call's phases in words, on the slow-call row. NULL on a row stored before v88 and on a tool that records neither. */
        (88, "mcp_slow_calls", "answered_from", "VARCHAR"),
        (88, "mcp_slow_calls", "phase_split", "VARCHAR"),
        /* #8784: a memory-optimized table, whose usage counters are always zero (the same V268 rung). NULL on a row stored before v82. */
        (82, "index_object_stats", "is_memory_optimized", "BOOLEAN"),
        /* #8881: the tempdb log's space and what holds it (Darling's V269 columns), in the collector's payload order. NULL on a row stored before v83. */
        (83, "tempdb_stats", "log_total_mb", "DECIMAL(18,2)"),
        (83, "tempdb_stats", "log_used_mb", "DECIMAL(18,2)"),
        (83, "tempdb_stats", "log_used_percent", "DECIMAL(5,2)"),
        (83, "tempdb_stats", "log_reuse_wait_desc", "VARCHAR"),
        (83, "tempdb_stats", "log_truncation_holdup_reason", "VARCHAR"),
        (83, "tempdb_stats", "holder_session_id", "INTEGER"),
        (83, "tempdb_stats", "holder_login_name", "VARCHAR"),
        (83, "tempdb_stats", "holder_program_name", "VARCHAR"),
        (83, "tempdb_stats", "holder_begin_time", "TIMESTAMP"),
        (83, "tempdb_stats", "holder_log_bytes_used", "BIGINT"),
        (83, "tempdb_stats", "holder_log_bytes_reserved", "BIGINT"),
        /* #8882: tempdb's autogrow-all-files flag on a data-file row (Darling's V270 column). NULL on a row stored before v84. */
        (84, "database_size_stats", "is_autogrow_all_files", "BOOLEAN"),
        (92, "database_states", "log_reuse_wait_desc", "VARCHAR"),
        (93, "query_snapshots", "command", "VARCHAR"),
    };

    internal static IEnumerable<(int Version, string Table, string Column, string Type)> AddedColumnsForVersion(int version) =>
        AddedColumns.Where(c => c.Version == version);

    /// <summary>
    /// #4727: adds each listed column its table lacks, one idempotent <c>ADD COLUMN IF NOT EXISTS</c> per
    /// missing column. The migration steps for versions 60 to 66 call it over their own entries, and
    /// <see cref="InitializeCoreAsync"/> calls it over <see cref="AddedColumns"/> on every start of an existing
    /// file. One read finds which tables and columns exist, so a start where nothing is missing runs no ALTER,
    /// and a table that does not exist yet (a file older than the table: the table statements that follow
    /// create it with the column) is skipped rather than reported as a failure. ADD COLUMN goes through on a
    /// table that has an index or a v_ view over it (checked against the bundled DuckDB); only DROP COLUMN and
    /// ALTER COLUMN hit the Dependency Error, so no index has to be dropped first. A column that still cannot be
    /// added logs one Error naming the table and column and the loop moves on, so the start continues and the
    /// next start retries it.
    /// </summary>
    internal async Task AddMissingColumnsAsync(DuckDBConnection connection, IEnumerable<(int Version, string Table, string Column, string Type)> columns)
    {
        var wanted = columns.ToList();
        if (wanted.Count == 0)
            return;

        var tablesPresent = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var columnsPresent = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        try
        {
            using var probe = connection.CreateCommand();
            probe.CommandText = "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'main' AND table_name IN ("
                + string.Join(", ", wanted.Select(c => $"'{c.Table}'").Distinct()) + ")";
            using var reader = await probe.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                tablesPresent.Add(reader.GetString(0));
                columnsPresent.Add(reader.GetString(0) + "." + reader.GetString(1));
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError("Could not read which columns exist, so the check for missing schema columns was skipped; the next start retries it: {Error}", ex.Message);
            return;
        }

        foreach (var (version, table, column, type) in wanted)
        {
            if (!tablesPresent.Contains(table) || columnsPresent.Contains(table + "." + column))
                continue;

            try
            {
                /* Not ExecuteNonQueryAsync: that helper logs its own Error with the whole statement before it
                   rethrows, and a failed add must log exactly ONE Error, the one below that names the column. */
                using var alter = connection.CreateCommand();
                alter.CommandText = $"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {type}";
                await alter.ExecuteNonQueryAsync();
                _logger?.LogInformation("Added missing column {Table}.{Column} {Type} (schema v{Version})", table, column, type, version);
            }
            catch (Exception ex)
            {
                _logger?.LogError("Adding column {Table}.{Column} {Type} (schema v{Version}) failed; the start continues and the next start retries it: {Error}",
                    table, column, type, version, ex.Message);
            }
        }
    }

    /// <summary>
    /// Fixes server_id values in all tables by recomputing from server_name using the
    /// deterministic hash function. Previous versions used string.GetHashCode() which
    /// is randomized per process in .NET Core.
    /// </summary>
    private async Task FixServerIdsAsync(DuckDBConnection connection)
    {
        var tablesWithServerId = new[]
        {
            "servers", "collection_log", "wait_stats", "query_stats", "cpu_utilization_stats",
            "file_io_stats", "memory_stats", "memory_clerks", "memory_pressure_events",
            "deadlocks", "procedure_stats", "query_store_stats", "query_snapshots",
            "tempdb_stats", "perfmon_stats", "server_config", "database_config",
            "blocked_process_reports", "memory_grant_stats", "waiting_tasks"
        };

        foreach (var table in tablesWithServerId)
        {
            try
            {
                /* Get distinct server_name values from this table */
                using var queryCmd = connection.CreateCommand();
                queryCmd.CommandText = $"SELECT DISTINCT server_name FROM {table}";
                var serverNames = new List<string>();
                using (var reader = await queryCmd.ExecuteReaderAsync())
                {
                    while (await reader.ReadAsync())
                    {
                        if (!reader.IsDBNull(0))
                            serverNames.Add(reader.GetString(0));
                    }
                }

                /* Update server_id for each server_name */
                foreach (var serverName in serverNames)
                {
                    var newId = Services.RemoteCollectorService.GetDeterministicHashCode(serverName);
                    using var updateCmd = connection.CreateCommand();
                    updateCmd.CommandText = $"UPDATE {table} SET server_id = $1 WHERE server_name = $2";
                    updateCmd.Parameters.Add(new DuckDBParameter { Value = newId });
                    updateCmd.Parameters.Add(new DuckDBParameter { Value = serverName });
                    await updateCmd.ExecuteNonQueryAsync();
                }

                if (serverNames.Count > 0)
                    _logger?.LogInformation("Fixed server_id in {Table} for {Count} server(s)", table, serverNames.Count);
            }
            catch (Exception ex)
            {
                /* Table might not exist yet — that's fine, it will be created with correct IDs */
                _logger?.LogDebug(ex, "Skipped server_id fix for {Table} (may not exist yet)", table);
            }
        }
    }

    /// <summary>
    /// Creates a new connection to the database.
    /// </summary>
    public DuckDBConnection CreateConnection()
    {
        return NewMainConnection();
    }

    /// <summary>The statement every main connection runs right after it opens (#9362, #9553).</summary>
    internal const string PrefetchParquetFilesSql = "SET prefetch_all_parquet_files = true";

    private int _prefetchWarned;

    /// <summary>
    /// The one place a connection to the main database is built (#9553): <see cref="CreateConnection"/> and every open this class
    /// does itself. The caller still opens it, with <c>Open</c> or <c>OpenAsync</c>, and the <c>StateChange</c> handler runs
    /// <see cref="PrefetchParquetFilesSql"/> as the open completes. The setting cannot ride in <see cref="ConnectionString"/>
    /// because the win-arm64 DuckDB library rejects it there and the open fails.
    /// </summary>
    private DuckDBConnection NewMainConnection()
    {
        var connection = new DuckDBConnection(ConnectionString);
        connection.StateChange += (sender, e) =>
        {
            if (e.CurrentState == ConnectionState.Open && sender is DuckDBConnection opened)
            {
                ApplyPrefetchSetting(opened);
            }
        };
        return connection;
    }

    /// <summary>
    /// Runs <paramref name="sql"/> (the prefetch SET) on a connection that has just opened. It only makes Parquet reads faster, so
    /// a DuckDB error is logged once as a Warning and the open carries on, and a performance setting can never stop Lite from
    /// starting (#9553). Other exceptions, cancellation included, still propagate.
    /// </summary>
    internal void ApplyPrefetchSetting(DuckDBConnection connection, string sql = PrefetchParquetFilesSql)
    {
        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
        catch (DuckDBException ex)
        {
            if (Interlocked.Exchange(ref _prefetchWarned, 1) == 0)
            {
                AppLogger.Warn("DuckDbInitializer", $"Could not set prefetch_all_parquet_files on the main connection, Parquet reads stay at DuckDB's default: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Creates or refreshes views that UNION hot DuckDB tables with archived parquet files.
    /// Call at startup and after each archive cycle so newly archived data is queryable.
    ///
    /// <para>Takes the READ lock (#4262 round 1 finding 3). <c>ArchiveService</c> and
    /// <c>DataImportService</c> call this with no lock of their own, and now that the sentinel pins one
    /// native handle open per connection string, a connection this method opened could outlive a
    /// concurrent <see cref="ResetDatabaseAsync"/> — keeping the pre-reset instance alive so the reopened
    /// sentinel attached to the OLD handle instead of the fresh file. The read lock makes
    /// <see cref="ResetDatabaseAsync"/>'s write lock wait for this connection to close first, same as
    /// every other reader. A caller that already holds the write lock (<see cref="InitializeCoreAsync"/>,
    /// and <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c>) must call
    /// <see cref="CreateArchiveViewsCoreAsync"/> directly instead — <see cref="s_dbLock"/> is
    /// <see cref="LockRecursionPolicy.NoRecursion"/>, so entering the read lock here would throw for
    /// them; <see cref="AcquireReadLock()"/>'s recursion catch backstops any caller that does not.</para>
    /// </summary>
    public async Task CreateArchiveViewsAsync()
    {
        using var readLock = AcquireReadLock();
        await CreateArchiveViewsCoreAsync();
    }

    /* Test seam (#4720): invoked at the start of every archive-view rebuild, before the connection opens.
       A test records IsWriteLockHeldForTests in it to see whether the rebuild holds the write lock, or throws
       from it to stand in for a rebuild that fails. */
    internal Action? OnArchiveViewRebuildForTests { get; set; }

    /// <summary>
    /// The lock-free body of <see cref="CreateArchiveViewsAsync"/> (#4262 round 1 finding 3), split out so
    /// a caller that already holds the write lock can call it directly rather than nesting a read lock —
    /// <see cref="InitializeCoreAsync"/> (already under the write lock via <see cref="InitializeAsync"/> or
    /// <see cref="ResetDatabaseAsync"/>) and <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c>
    /// (already under the write lock its caller takes for the file swap) both do.
    /// </summary>
    internal async Task CreateArchiveViewsCoreAsync()
    {
        await CreateArchiveViewsBodyAsync();

        /* Bumped only after every view is (re)built without an exception escaping, so a watermark cached
           from the previous view definitions is never reused against the new ones. */
        BumpArchiveViewGeneration();
    }

    /// <summary>Invalidates every cached archive watermark: callers that remove rows from a live table bump this inside the write lock.</summary>
    internal void BumpArchiveViewGeneration() => Interlocked.Increment(ref _archiveViewGeneration);

    private long _archiveViewGeneration;

    /// <summary>
    /// The oldest and newest time column value in a table's Parquet archive, one entry per table and column and
    /// archive view generation (#7256). The span only changes when the files do, and the files change exactly when
    /// <see cref="ArchiveViewGeneration"/> goes up, so a read whose window lies outside the span skips the archive
    /// without opening one of its files. See <c>LocalDataService.ArchiveSpan</c>.
    /// </summary>
    internal ArchiveWatermarkCache ArchiveSpans { get; } = new();

    /// <summary>True when the archive view of <paramref name="table"/> removes copies on a natural key. Such a view can
    /// hide a hot row, so a read of it never swaps the view for the hot table or reasons from the archive's span.</summary>
    internal static bool ArchiveViewDedups(string table) =>
        table == "config_alert_log" || ArchiveViewDedupKeys.ContainsKey(table);

    /// <summary>
    /// A counter that goes up by one each time <see cref="CreateArchiveViewsCoreAsync"/> finishes, which
    /// runs after the 512 MB archive-and-reset and after periodic archival. The watermark reads in
    /// <c>RemoteCollectorService</c> cache what the <c>v_{table}</c> archive views return, and a cached
    /// value is valid only for the generation it was read in: parquet files move and views are rebuilt
    /// exactly when this number changes.
    /// </summary>
    internal long ArchiveViewGeneration => Interlocked.Read(ref _archiveViewGeneration);

    private async Task CreateArchiveViewsBodyAsync()
    {
        /* Runs before anything else, on the caller's thread: a test reads the lock state here, or throws to
           stand in for a rebuild that fails (#4720). Production leaves it null. */
        OnArchiveViewRebuildForTests?.Invoke();

        using var connection = CreateConnection();
        await connection.OpenAsync();

        /* This fresh connection must see every table InitializeAsync just created. If it sees none,
           the reset left an empty database — surface it loudly rather than only failing per-table below. */
        using (var tableCountCmd = connection.CreateCommand())
        {
            tableCountCmd.CommandText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'main'";
            var tableCount = Convert.ToInt64(await tableCountCmd.ExecuteScalarAsync());
            if (tableCount == 0)
                _logger?.LogError("Archive-view refresh opened a database with no tables — the reset did not persist the schema; collectors will fail until restart");
            else
                _logger?.LogInformation("Archive-view refresh sees {Count} tables", tableCount);
        }

        /* #9241: the vh_ views first, because a v_ view over a diverted table reads the hot rows through its vh_ view. A vh_ view that
           cannot be built (the digest column is missing after a failed add, which the next start retries) leaves that table's v_ view to
           the table-only fallback below, which reads the inline text. */
        foreach (var dimTable in LiteTextDimensions.All.Select(d => d.Table).Distinct())
        {
            try
            {
                using var vhCmd = connection.CreateCommand();
                vhCmd.CommandText = LiteTextDimensions.CreateViewSql(dimTable);
                await vhCmd.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to create the text view {View}; v_{Table} reads the table's inline text only", LiteTextDimensions.ViewName(dimTable), dimTable);
            }
        }

        foreach (var table in ArchivableTables)
        {
            var hasParquetFiles = false;
            /* The hot rows of the table: its vh_ view when a text column is diverted (#9241), else the table itself. */
            var hot = LiteTextDimensions.HotSource(table);
            try
            {
                var parquetGlobs = ArchiveParquetGlobs(table);
                hasParquetFiles = parquetGlobs.Count > 0;

                string viewSql;
                if (hasParquetFiles)
                {
                    var parquetSource = ParquetSourceSql(parquetGlobs);
                    if (table == "config_alert_log")
                    {
                        viewSql = $@"CREATE OR REPLACE VIEW v_{table} AS
SELECT *, 'live' AS source FROM {hot}
UNION ALL BY NAME
SELECT *, 'archive' AS source FROM read_parquet({parquetSource}, union_by_name=true) p
WHERE NOT EXISTS (
    SELECT 1 FROM dismissed_archive_alerts d
    WHERE d.alert_time = p.alert_time
    AND   d.server_id  = p.server_id
    AND   d.metric_name = p.metric_name
)";
                    }
                    else if (ArchiveViewDedupKeys.TryGetValue(table, out var dedupKey))
                    {
                        /* Dedup the hot∪parquet union on the server-side natural key so a logical event that was
                           re-collected after the 512MB emergency reset (still present in parquet) appears exactly
                           once. QUALIFY keeps the newest-collected copy — the re-collected hot row outranks its
                           archived parquet twin (identical content either way). */
                        viewSql = $@"CREATE OR REPLACE VIEW v_{table} AS
SELECT *
FROM
(
    SELECT * FROM {hot}
    UNION ALL BY NAME
    SELECT * FROM read_parquet({parquetSource}, union_by_name=true)
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY {dedupKey} ORDER BY collection_time {(ArchiveViewDedupKeepsEarliest.Contains(table) ? "ASC" : "DESC")}) = 1";
                    }
                    else
                    {
                        viewSql = $"CREATE OR REPLACE VIEW v_{table} AS SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({parquetSource}, union_by_name=true)";
                    }
                }
                else
                {
                    if (table == "config_alert_log")
                        viewSql = $"CREATE OR REPLACE VIEW v_{table} AS SELECT *, 'live' AS source FROM {hot}";
                    else
                        viewSql = $"CREATE OR REPLACE VIEW v_{table} AS SELECT * FROM {hot}";
                }

                using var cmd = connection.CreateCommand();
                cmd.CommandText = viewSql;
                await cmd.ExecuteNonQueryAsync();
            }
            catch (Exception ex)
            {
                /* Schema mismatch between hot table and old parquet — fall back to table-only view */
                _logger?.LogWarning(ex, "Failed to create archive view for {Table}, using table-only view", table);
                try
                {
                    using var fallbackCmd = connection.CreateCommand();
                    if (table == "config_alert_log")
                        fallbackCmd.CommandText = $"CREATE OR REPLACE VIEW v_{table} AS SELECT *, 'live' AS source FROM {table}";
                    else
                        fallbackCmd.CommandText = $"CREATE OR REPLACE VIEW v_{table} AS SELECT * FROM {table}";
                    await fallbackCmd.ExecuteNonQueryAsync();

                    if (hasParquetFiles)
                    {
                        _logger?.LogWarning(
                            "Archive view v_{Table} was built table-only while parquet files exist for it: archived rows are invisible to queries and to the collectors' watermark fallback until the view is rebuilt",
                            table);
                    }
                }
                catch (Exception fallbackEx)
                {
                    _logger?.LogError(fallbackEx, "Failed to create fallback view for {Table}", table);
                }
            }
        }

        _logger?.LogDebug("Archive views created/refreshed for {Count} tables", ArchivableTables.Length);
    }

    /// <summary>
    /// Initializes the analysis engine schema (separate version track from main schema).
    /// Only called when App.AnalysisEnabled is true.
    /// Internal for test access.
    /// </summary>
    internal async Task InitializeAnalysisSchemaAsync()
    {
        using var connection = CreateConnection();
        await connection.OpenAsync();

        await ExecuteNonQueryAsync(connection,
            "CREATE TABLE IF NOT EXISTS analysis_schema_version (version INTEGER NOT NULL)");

        var existingVersion = 0;
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT COALESCE(MAX(version), 0) FROM analysis_schema_version";
            var result = await cmd.ExecuteScalarAsync();
            existingVersion = Convert.ToInt32(result);
        }
        catch { /* Table doesn't exist yet */ }

        foreach (var tableStatement in AnalysisSchema.GetAllTableStatements())
        {
            await ExecuteNonQueryAsync(connection, tableStatement);
        }

        /* On an existing file, an index that cannot be created logs an Error and the start continues: the index
           repair at the open can drop an index that then cannot be built again (see CreateDeclaredIndexAsync). */
        foreach (var indexStatement in AnalysisSchema.GetAllIndexStatements())
        {
            await CreateDeclaredIndexAsync(connection, indexStatement, existingFile: _openedExistingFile);
        }

        if (existingVersion < AnalysisSchema.CurrentVersion)
        {
            // Run migrations for version upgrades
            foreach (var migration in AnalysisSchema.GetMigrationStatements(existingVersion))
            {
                try { await ExecuteNonQueryAsync(connection, migration); }
                catch { /* Column/table may already exist */ }
            }

            await ExecuteNonQueryAsync(connection, "DELETE FROM analysis_schema_version");
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "INSERT INTO analysis_schema_version (version) VALUES ($1)";
            cmd.Parameters.Add(new DuckDBParameter { Value = AnalysisSchema.CurrentVersion });
            await cmd.ExecuteNonQueryAsync();
            _logger?.LogInformation("Analysis schema initialized at version {Version}", AnalysisSchema.CurrentVersion);
        }
    }

    /// <summary>
    /// Executes a non-query SQL statement.
    /// </summary>
    private async Task ExecuteNonQueryAsync(DuckDBConnection connection, string sql)
    {
        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Failed to execute SQL: {Sql}", sql.Substring(0, Math.Min(100, sql.Length)));
            throw;
        }
    }

    /// <summary>
    /// Checks if the database file exists.
    /// </summary>
    private bool DatabaseExists()
    {
        return File.Exists(_databasePath);
    }

    /// <summary>
    /// Gets the database file size in megabytes.
    /// </summary>
    public double GetDatabaseSizeMb()
    {
        if (!DatabaseExists())
        {
            return 0;
        }

        var fileInfo = new FileInfo(_databasePath);
        return fileInfo.Length / (1024.0 * 1024.0);
    }

    /// <summary>
    /// Gets the actual used data size inside the database by querying pragma_database_size().
    /// Returns null if the query fails (e.g., database busy).
    /// </summary>
    public double? GetUsedDataSizeMb() => ReadUsedDataSize().Mb;

    /// <summary>
    /// <see cref="GetUsedDataSizeMb"/> with the reason when it gave nothing (#9250): the read lock was busy, or the query failed.
    /// The per-tick size check logs a run of failures with it. The status bar and the other callers use the plain method.
    /// </summary>
    internal UsedDataRead ReadUsedDataSize() => ReadUsedDataSize(StatusBarReadLockTimeout, CancellationToken.None);

    /// <summary>
    /// How long the housekeeping size check waits for the read lock (#11410). The status bar's 100 ms budget is for a UI thread. The check
    /// runs on the maintenance loop, and a read that gave up left only the file's own ceiling (twice the reset point) to trigger a reset,
    /// so a store sat past its reset point while long reads held the lock at each tick. A few seconds rides out those holds, and a tick
    /// that still misses retries a minute later. The wait delays the later steps of the maintenance loop by at most this much, and only
    /// on a tick where the file is at the reset point and the lock is busy. The collection loop is a separate loop and is not held.
    /// </summary>
    internal static readonly TimeSpan HousekeepingReadLockWait = TimeSpan.FromSeconds(5);

    /// <summary>
    /// <see cref="ReadUsedDataSize()"/> that waits up to <paramref name="lockWait"/> for the read lock. A caller with a stop token
    /// waits in short slices and throws <see cref="OperationCanceledException"/> as soon as the token is cancelled.
    /// </summary>
    internal UsedDataRead ReadUsedDataSize(TimeSpan lockWait, CancellationToken cancellationToken)
    {
        /* Under the read lock (#2594). This was the one periodic connection site that opened without it,
           on the UI's 30-second timer, which put a live handle on the database file at moments the
           archival path may be deleting and recreating it. Bounded rather than blocking - see
           StatusBarReadLockTimeout for why this caller may give up where others may not. */
        using var readLock = TryAcquireReadLockCancellable(lockWait, cancellationToken);

        if (readLock is null)
        {
            return new UsedDataRead(null, UsedDataReadFailure.LockBusy);
        }

        try
        {
            using var connection = CreateConnection();
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT (used_blocks * block_size)::BIGINT FROM pragma_database_size()";
            var result = cmd.ExecuteScalar();
            if (result != null && result != DBNull.Value)
            {
                return new UsedDataRead(Convert.ToInt64(result) / (1024.0 * 1024.0), UsedDataReadFailure.None);
            }
        }
        catch
        {
            /* Database may be busy: fall back to null, with the reason for the caller that logs it */
        }
        return new UsedDataRead(null, UsedDataReadFailure.QueryFailed);
    }

    /// <summary>
    /// Deletes the database and WAL files, then reinitializes with fresh empty tables
    /// and archive views pointing at the parquet files.
    /// Acquires its own write lock — caller must NOT already hold the lock. A caller that has to promote
    /// archive files, clear the tables and restore the preserved config rows under one lock (#4824) holds the
    /// write lock itself and calls <see cref="ResetDatabaseCoreAsync"/>.
    /// </summary>
    public async Task ResetDatabaseAsync()
    {
        /* The bucket builds stop before the lock is taken (#9994): the wait is an await, and the lock is thread-affine. */
        await StopBucketBuildsAsync();
        try
        {
            using var writeLock = AcquireWriteLock();
            await ResetDatabaseCoreAsync();
        }
        finally
        {
            /* Also when the lock was not taken: a store that did not reset keeps its builds running. */
            ResumeBucketBuilds();
        }
    }

    /// <summary>
    /// The lock-free body of <see cref="ResetDatabaseAsync"/> (#4824), split out the way
    /// <see cref="CreateArchiveViewsCoreAsync"/> is: <see cref="ArchiveService"/> promotes the archive files of a
    /// reset, clears the tables and puts the preserved config rows back under one write lock. An archive view
    /// reads a promoted file through its glob at once, so a reader between the promote and the clearing would
    /// count every row in the table and in the file; and the tables are empty from the clearing until their
    /// rows are back, so a reader in that gap would read no config. Takes no lock of its own — every caller must
    /// already hold the write lock, and <see cref="s_dbLock"/> does not nest.
    /// </summary>
    internal async Task ResetDatabaseCoreAsync()
    {
        /* Close the sentinel BEFORE deleting the file (#4262). Left open, DuckDB.NET would hand the
           reinitialized database's own connections — and every other caller's CreateConnection() after
           this returns — the SAME cached native handle this held, so the delete below would be invisible
           to them: a "fresh" connection would keep reading the rows this was about to remove. */
        ReleaseSentinel();

        /* The WAL goes first. The caller ran a CHECKPOINT before this, so the WAL holds nothing the database
           file lacks; a crash between the two deletes leaves a complete database file with its identity
           unchanged, which startup recovery handles exactly. Database first would leave a WAL beside a
           missing file. */
        var walPath = _databasePath + ".wal";
        if (File.Exists(walPath))
            File.Delete(walPath);

        if (File.Exists(_databasePath))
            File.Delete(_databasePath);

        AfterDatabaseFilesDeletedForTests?.Invoke();
        _logger?.LogInformation("Database files deleted, reinitializing");

        /* InitializeCoreAsync, not InitializeAsync: this thread already holds the write lock (the caller's), and
           InitializeAsync would try to take it again and throw (NoRecursion). */
        await InitializeCoreAsync();

        /* Reopen only once the fresh tables exist and archive views/analysis schema are rebuilt, and
           still under the caller's write lock — the same ordering InitializeAsync uses. */
        ReopenSentinel();

        /* The caller stopped the bucket builds before it took the lock (#9994). The store is fresh now: the buckets of the old one go
           and builds may start again, to wait on the lock the caller still holds. A call that stopped none leaves them as they are. */
        ResumeBucketBuilds();
    }

    /// <summary>
    /// Escapes single quotes in a file path for safe interpolation into DuckDB SQL.
    /// DuckDB does not support parameterized paths in read_parquet() or COPY TO.
    /// </summary>
    internal static string EscapeSqlPath(string path) => path.Replace("'", "''");

    /// <summary>
    /// The globs an archive view reads a table's parquet files through, in DuckDB path form, limited to the
    /// ones that match a file right now. Two shapes exist on disk: <c>{prefix}_{table}.parquet</c> (per-cycle,
    /// monthly and imported files) and <c>{month}_{table}_ptNNN.parquet</c>, the part files compaction writes
    /// when a month is too large for one merge; the first glob does not match the second shape. A glob that
    /// matches nothing fails <c>read_parquet</c> at bind, which is why each is included only while it matches.
    /// Views keep globs rather than a file list so files that arrive (hourly archival, an import) or leave
    /// (retention) between refreshes are seen without one.
    /// </summary>
    internal List<string> ArchiveParquetGlobs(string table)
    {
        var globs = new List<string>();
        if (!Directory.Exists(_archivePath))
        {
            return globs;
        }

        /* MatchType.Simple: '?' is exactly one character, as it is in DuckDB's glob. The default Win32
           matching lets a run of '?' match fewer characters before the extension, which would include the
           part glob for a name DuckDB's glob then does not match. */
        var exact = new EnumerationOptions { MatchType = MatchType.Simple, MatchCasing = MatchCasing.CaseInsensitive, AttributesToSkip = 0 };
        foreach (var pattern in new[] { $"*_{table}.parquet", $"*_{table}_pt???.parquet" })
        {
            if (Directory.EnumerateFiles(_archivePath, pattern, exact).Any())
            {
                globs.Add(Path.Combine(_archivePath, pattern).Replace("\\", "/"));
            }
        }

        return globs;
    }

    /* The read_parquet source argument for one or more globs: a quoted string for one, a list for several. */
    internal static string ParquetSourceSql(List<string> globs) =>
        globs.Count == 1
            ? $"'{EscapeSqlPath(globs[0])}'"
            : "[" + string.Join(", ", globs.Select(g => $"'{EscapeSqlPath(g)}'")) + "]";
}

/* #10673 test seam: the clock and the wait a budgeted writer's poll runs on, so a test drives a writer's budget in virtual time. The
   product's is the stopwatch and a wait on the signal, with the poll's own interval as the longest wait. Outside the initializer so a
   test class that implements it is not read as a subclass of the initializer (DuckDbInitializerDisposalGuardTests). */
internal interface IWritePollClock
{
    long NowTicks();

    /// <summary>Returns when <paramref name="duration"/> has passed on this clock or <paramref name="wake"/> completes.</summary>
    void WaitForWakeOrTime(Task wake, TimeSpan duration);
}
