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
    /// One <see cref="DuckDBConnection"/> held open on <see cref="ConnectionString"/>, so DuckDB.NET keeps one native handle (#4262).
    /// <para>While it is open, a fresh connection cannot see a file deleted under it. Every path that deletes, moves or
    /// replaces the database file or its <c>.wal</c> MUST call <see cref="ReleaseSentinel"/> first and
    /// <see cref="ReopenSentinel"/> after, holding the write lock throughout.</para>
    /// </summary>
    private DuckDBConnection? _sentinel;

    /// <summary>
    /// Trims the sentinel's memory periodically (#4262). Self-rescheduling, so a slow cycle never overlaps the next and
    /// touches <see cref="_sentinel"/> from two threads.
    /// </summary>
    private readonly Timer _trimTimer;

    /// <summary>
    /// Sentinel memory usage in bytes above which the trim timer takes the write lock and cycles <c>memory_limit</c>
    /// down and back up (#4262). Not const so a test can lower it, and must restore it.
    /// </summary>
    internal static long TrimThresholdBytes = 256L * 1024 * 1024;

    /// <summary>
    /// What the trim cycle sets <c>memory_limit</c> to before restoring the value from <see cref="ConnectionString"/>
    /// (#4262). Low enough that DuckDB's buffer manager evicts pages instead of only capping future growth.
    /// </summary>
    internal const string TrimTargetMemoryLimit = "64MB";

    /// <summary>
    /// Count of trim cycles whose SET-based reset ran to completion (#4262). Instance state, so a test reads it
    /// without restoring anything.
    /// </summary>
    internal int CompletedTrimCycleCount;

    /// <summary>
    /// How long <see cref="RunMemoryTrimCycle"/>'s two lock tries wait. Zero in production, so a busy lock skips the cycle.
    /// A test that must see a cycle complete sets a hang guard, because the store lock is process-wide.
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
    /// How often the trim timer checks the sentinel's memory usage (#4262). Not const so a test can lower it
    /// before constructing a <see cref="DuckDbInitializer"/>.
    /// </summary>
    internal static TimeSpan TrimInterval = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Test-only hooks that hold a trim tick in flight past <see cref="Dispose"/>'s 1s wait (#4262). Null in production.
    /// </summary>
    internal static ManualResetEventSlim? TestTrimTickEntered;
    internal static ManualResetEventSlim? TestTrimTickHoldGate;

    /// <summary>
    /// Coordinates every DuckDB caller against MAINTENANCE (CHECKPOINT, archive export and DELETEs, compaction, parquet swap,
    /// schema migration). One lock per process: Lite builds several <see cref="DuckDbInitializer"/> instances over one file.
    /// <para>Take READ when the file only must not be reorganized under you, SELECT and INSERT alike (#2463). Take WRITE when
    /// you ARE the maintenance (DuckDB 1.5.6 on Windows can cut the file short when a read runs beside a CHECKPOINT's truncate,
    /// duckdb#29206, #12041), or when your UPDATE, upsert or delete-then-reinsert can collide with another writer of the same
    /// rows: DuckDB FAILS the second writer (<c>Conflict on update!</c>). Appends of new rows do not collide.</para>
    /// <para>A write wait with no timeout waits behind an archival. UI-thread paths pass <c>LocalDataService.WriteLockBudget</c>
    /// and treat the timeout as "skip this cycle" (#2208).</para>
    /// </summary>
    private static readonly ReaderWriterLockSlim s_dbLock = new(LockRecursionPolicy.NoRecursion);

    /* #12954: one CreateArchiveViewsAsync at a time. The read lock admits two, and DuckDB fails the second CREATE OR REPLACE of one view.
       Always taken before s_dbLock, and static for the same reason. */
    private static readonly SemaphoreSlim s_archiveViewGate = new(1, 1);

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

    internal IWritePollClock WritePollClockForTests { get; set; } = new StopwatchPollClock();

    private int _pollingWriterYields;

    private int _pollingWriters;
    private int _parkedWriters;
    /* This initializer's writers blocked in an unbudgeted wait, for WriterIsWaiting (#12565). */
    private int _blockedWriters;
    private int _waitingReaders;

    /* Fires in ResetDatabaseCoreAsync after the database and WAL files are deleted and before the schema is
       recreated: a test throws from it to stand in for a process kill with no database file on disk. */
    internal static Action? AfterDatabaseFilesDeletedForTests { get; set; }

    /// <summary>
    /// Acquires a shared read lock. Dispose the returned object to release it. Returns a no-op disposable when the current
    /// thread already owns a read lock (for example one leaked by an unhandled exception).
    /// </summary>
    public IDisposable AcquireReadLock(
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
        => AcquireReadLock(CancellationToken.None, holderMember, holderFile);

    /// <summary>
    /// The same read lock, abandonable (#2443): an analysis read queued behind a long archival or compaction must be
    /// cancellable. <see cref="ReaderWriterLockSlim"/> has no token overload, so the wait polls.
    /// <see cref="CancellationToken.None"/> takes the uninterruptible path.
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
    /// How long a cancellable read-lock wait blocks before re-checking its token. Only reached under contention.
    /// </summary>
    private static readonly TimeSpan ReadLockPollInterval = TimeSpan.FromMilliseconds(50);

    /// <summary>
    /// The read lock for a caller that would rather have NO answer than wait: null if not free within <paramref name="timeout"/>.
    /// For the status bar (#2594): waiting would freeze the dispatcher, and skipping the lock would open a connection
    /// against a file the reset path deletes.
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
    /// How long the status bar waits for the read lock before reporting no used-size figure. Short because it runs on
    /// the dispatcher thread, and the caller renders the file size alone when this returns null.
    /// </summary>
    private static readonly TimeSpan StatusBarReadLockTimeout = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// <see cref="TryAcquireReadLock"/> for a wait long enough that a stop must be able to end it (#11410): it waits in
    /// <see cref="ReadLockPollInterval"/> slices and checks the token between them.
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
    /// Acquires an exclusive write lock, blocking until readers finish. With a timeout, throws <see cref="TimeoutException"/>
    /// when it cannot be acquired in time. A budgeted wait polls first and parks only for its tail:
    /// <see cref="TryEnterWriteLockPollingFirst"/>.
    /// </summary>
    public IDisposable AcquireWriteLock(
        TimeSpan? timeout = null, [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        if (timeout.HasValue)
        {
            var clock = WritePollClockForTests;
            var waitStarted = clock.NowTicks();
            using var wait = StoreLockHolders.BeginWriteWait();
            var held = TryEnterWriteLockPollingFirst(timeout.Value, waitStarted, holderMember, holderFile, wait);
            if (held is null)
            {
                /* #5650, #13023: name every hold that overlapped the wait, the ended ones too, from the registry every acquisition writes to. */
                throw new StoreLockTimeoutException(
                    Stopwatch.GetElapsedTime(waitStarted, clock.NowTicks()),
                    wait.Holders(),
                    StoreLockHolders.Name(holderMember, holderFile));
            }

            return held;
        }

        /* #11654: a writer queued here keeps new readers out, so its wait is a span a read's wait can be attributed to. */
        var queuedAt = Stopwatch.GetTimestamp();
        Interlocked.Increment(ref _blockedWriters);
        try
        {
            s_dbLock.EnterWriteLock();
        }
        finally
        {
            Interlocked.Decrement(ref _blockedWriters);
        }

        StoreLockWaitHistory.RecordQueued(holderMember, holderFile, queuedAt, Stopwatch.GetTimestamp());
        return new LockReleaser(s_dbLock, write: true, StoreLockHolders.Register(holderMember, holderFile, write: true), WriteHoldWarnAfter);
    }

    /// <summary>
    /// A budgeted writer's wait (#7256): asks for the lock every <see cref="WriteLockPollInterval"/>, then parks in
    /// <c>TryEnterWriteLock</c> for the budget's tail (<see cref="EffectiveWriteLockParkTail(TimeSpan)"/>).
    /// <para><see cref="ReaderWriterLockSlim"/> admits no new reader while a writer waits, so a writer parked for its whole budget
    /// stalls every tab read. The parked tail bounds starvation by readers that never leave a gap.</para>
    /// <para>Returns the releaser, or null when the budget ran out.</para>
    /// </summary>
    private LockReleaser? TryEnterWriteLockPollingFirst(
        TimeSpan timeout, long waitStarted, string? holderMember, string? holderFile, StoreLockHolders.WriteWait? wait = null)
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
        wait?.Parked(parkedAt);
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
    /// How often a budgeted writer asks for the lock while it polls (#7256). Only reached under contention, and the
    /// same 50 ms as <see cref="ReadLockPollInterval"/>.
    /// </summary>
    private static readonly TimeSpan WriteLockPollInterval = TimeSpan.FromMilliseconds(50);

    /* #10673 test seam: how long YieldToPollingWriterAsync waits for a polling writer to hold the lock or park, 100 ms (two poll
       intervals) in the product. The wait ends the moment the writer leaves its poll, so a longer bound costs a test nothing when the
       writer arrives. A test that runs its writer on the virtual poll clock raises it, because that clock does not move real time and a
       thread-pool or GC stall past 100 ms of real time would otherwise end the wait before the writer took the lock. The test restores
       the default in a finally. */
    internal static TimeSpan PollingWriterYieldBoundForTests { get; set; } = 2 * WriteLockPollInterval;

    /// <summary>
    /// The last part of a budgeted writer's wait, parked so it holds new readers back (#7256).
    /// <see cref="EffectiveWriteLockParkTail(TimeSpan)"/> lengthens it when reads hold longer (#9196).
    /// </summary>
    internal TimeSpan WriteLockParkTail { get; set; } = InitialWriteLockParkTail;

    internal static readonly TimeSpan DefaultWriteLockParkTail = TimeSpan.FromSeconds(1);

    /// <summary>The margin on the longest read: a read in flight at the park may be a little longer than the longest one seen.</summary>
    private const double ReadHoldTailFactor = 1.25;

    /// <summary>The most of a writer's budget the longest-read tail may take, so the writer always polls for the first part of it.</summary>
    internal const double MaxAdaptiveTailShare = 0.8;

    /// <summary>How long a read hold is remembered. A test sets it on its own initializer.</summary>
    internal TimeSpan ReadHoldMemory { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>How many recent read holds long enough to lengthen the tail are kept. One past this many displaces the oldest.</summary>
    private const int ReadHoldRingSize = 64;

    private readonly object _readHoldLock = new();
    private readonly long[] _readHoldTicks = new long[ReadHoldRingSize];
    private readonly long[] _readHoldSeenAt = new long[ReadHoldRingSize];
    private int _readHoldNext;

    /// <summary>
    /// The tail every new initializer starts with. A test host whose budgets bound the wait sets it once, before any
    /// initializer is built (#8490).
    /// </summary>
    internal static TimeSpan InitialWriteLockParkTail { get; set; } = DefaultWriteLockParkTail;

    /// <summary>
    /// #5731 hold watchdog: a WRITE hold longer than this logs one warning naming the holder on release. The same five
    /// seconds as <c>LocalDataService.WriteLockBudget</c>. An instance value so a test can lower it.
    /// </summary>
    internal TimeSpan WriteHoldWarnAfter { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Current schema version. Increment this when schema changes require table rebuilds.
    /// </summary>
    internal const int CurrentSchemaVersion = 100;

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

    /// <summary>
    /// Lowers <c>memory_limit</c> to <see cref="TrimTargetMemoryLimit"/> and restores it to release cached pages, when the trimmable
    /// sentinel memory is over <see cref="TrimThresholdBytes"/> (#4262, #8535). Internal so tests skip <see cref="_trimTimer"/>.
    /// </summary>
    /// <param name="closedServerName">
    /// Null for the timer's tick. A server tab close passes the closed server's name (#8535), which only tags the log lines.
    /// </param>
    internal void RunMemoryTrimCycle(string? closedServerName = null)
    {
        /* Snapshot rather than repeated field reads: a concurrent ResetDatabaseAsync/Dispose can set
           _sentinel to null (or a new instance) between any two reads here, and ObjectDisposedException
           from a torn read is expected, not a bug — this cycle just skips and tries again in
           TrimInterval. */
        var sentinel = _sentinel;
        if (sentinel is null)
        {
            /* #12596: the file was still held when the failed reset tried to reopen it. */
            if (_sentinelLeftClosed)
            {
                using var held = TryEnterWriteLockPollingFirst(
                    TrimLockWaitForTests, WritePollClockForTests.NowTicks(), nameof(RunMemoryTrimCycle), "DuckDbInitializer.cs");
                if (held is not null && !_disposed) TryReopenSentinel();
            }

            return;
        }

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
    /// How long <see cref="Dispose"/> waits for the write lock before releasing the sentinel unprotected (#4262). Fixed
    /// because it runs on a UI thread during shutdown with no host to declare another number.
    /// </summary>
    private static readonly TimeSpan DisposeWriteLockTimeout = TimeSpan.FromSeconds(2);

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

    /* Tables whose dedup keeps the EARLIEST collected copy instead of the newest (the default). The Severe Error alert knows a new
       default trace error by its first collection time (#14009). The copies are alike in every other column but the local id. */
    private static readonly HashSet<string> ArchiveViewDedupKeepsEarliest = new(StringComparer.Ordinal) { "default_trace_events" };

    /// <summary>
    /// <c>checkpoint_threshold=1GB</c> disables automatic WAL checkpoints, which stall collector writes (a manual CHECKPOINT runs
    /// between cycles). <c>memory_limit</c> caps the buffer pool (#933, #5381) and <c>threads</c> the per-thread buffers (#5457).
    /// <para><c>parquet_metadata_cache</c> stays off: it is non-evictable and counts against <c>memory_limit</c>, so the trim's
    /// <c>SET memory_limit</c> fails (#5377). <c>prefetch_all_parquet_files</c> (#9362) is not here: win-arm64 rejects it at open
    /// (#9553), so <see cref="NewMainConnection"/> sets it with <c>SET</c> after every open.</para>
    /// </summary>
    public string ConnectionString =>
        $"Data Source={_databasePath};memory_limit={MainConnectionMemoryLimit};threads={MainConnectionThreads};checkpoint_threshold=1GB";

    /// <summary>
    /// The main connection's resting <c>memory_limit</c> (#5381). Every place that restores the limit after lowering or
    /// raising it (the trim cycle, <c>ArchiveService.WithRaisedCopyMemoryLimit</c>) restores to THIS property, never a literal.
    /// </summary>
    internal static string MainConnectionMemoryLimit => $"{ConfiguredMemoryLimitGb}GB";

    /// <summary>
    /// The user's DuckDB memory limit in whole GB (#5457), set once at startup from settings.json by
    /// <c>DuckDbMemoryLimitSetting.LoadAtStartup</c>. <c>memory_limit</c> belongs to a DuckDB instance, so a change in
    /// Settings takes effect at the next start.
    /// </summary>
    internal static int ConfiguredMemoryLimitGb { get; set; } = Services.DuckDbMemoryLimitSetting.DefaultGb;

    /// <summary>
    /// The main connection's <c>threads</c> (#5381, #5457), from <see cref="ThreadsFor"/>. Unset, DuckDB uses every core and
    /// each thread holds its own buffers, which ran wide reads out of memory. Fixed for the life of the process.
    /// </summary>
    internal static int MainConnectionThreads =>
        ThreadsFor(ConfiguredMemoryLimitGb, Environment.ProcessorCount);

    /// <summary>The most threads the main connection uses, whatever the memory setting or core count.</summary>
    internal const int MainConnectionThreadCap = 8;

    /// <summary>
    /// Memory each DuckDB thread gets at the limit (double DuckDB's documented per-thread minimum). Threads past the cap
    /// gave no speedup and raised peak memory (#5381).
    /// </summary>
    internal const int MainConnectionMemoryPerThreadMb = 256;

    internal static int ThreadsFor(int memoryGb, int cores) =>
        Math.Max(1, Math.Min(Math.Min(MainConnectionThreadCap, cores), memoryGb * 1024 / MainConnectionMemoryPerThreadMb));

    /// <summary>
    /// Ensures the database and tables exist, then opens the sentinel (#4262). A DuckDB version mismatch is handled by
    /// Parquet export, recreate and import.
    /// <para>Takes the write lock for its whole body. <see cref="ResetDatabaseAsync"/>'s destructive path calls the lock-free
    /// <see cref="InitializeCoreAsync"/> because <see cref="s_dbLock"/> is <see cref="LockRecursionPolicy.NoRecursion"/>.</para>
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
    /// Test seam (#5208): takes over a database file a test copied from one that <see cref="InitializeAsync"/> already built,
    /// instead of rebuilding the schema under the process-wide write lock. Only the sentinel is opened. Production never calls it.
    /// <para>The write lock covers only the sentinel hand-over: opening a connection on the copy inside the lock queued every
    /// other test's read (#5208). The copy's <c>store_identity</c> row is renewed by <c>PreinitializedDuckDb.CopyTo</c> first.</para>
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
    /// The body of <see cref="InitializeAsync"/>, split out so <see cref="ResetDatabaseAsync"/> can run it while holding
    /// the write lock. Takes no lock: every caller must already hold the write lock.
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
            else if (existingVersion == 0)
            {
                /* An existing file also reads as 0 when its version row is missing or unreadable, and CREATE IF NOT EXISTS keeps its old CHECK (#14048). */
                await AcceptSecurityFamilyAsync(connection);
                await AddObjectUsageTextHashesAsync(connection);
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
    /// Runs schema migrations up to CurrentSchemaVersion. Each drops and recreates the affected tables.
    /// A new collection table must also be registered in Schema.cs (table and index statements) and in both ArchivableTables
    /// (DuckDbInitializer.cs, ArchiveService.cs). Missing one causes unbounded growth and 512 MB reset loops.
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

        if (fromVersion < 95)
        {
            /* v95 (#12402): five empty tables for the per-day sums get_object_usage reads (ObjectUsageDaySums). The housekeeping
               tick fills them, so this step reads no rows. Non-fatal: a store without the tables reads every row. */
            _logger?.LogInformation("Running migration to v95: adding the object usage day sums tables");
            try
            {
                foreach (var statement in ObjectUsageDaySums.TableStatements())
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v95 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 96)
        {
            await AcceptSecurityFamilyAsync(connection);
        }

        if (fromVersion < 97)
        {
            /* v97 (#14085, twinning Darling's V419): the agent identity marks, permission changes and alert marks. New tables, so a failed
               CREATE is retried by the table statements that follow, which also create the generated agent_permission_snapshots. */
            _logger?.LogInformation("Running migration to v97: adding the agent identity tables");
            try
            {
                foreach (var statement in Schema.AgentIdentityTableStatements())
                {
                    await ExecuteNonQueryAsync(connection, statement);
                }
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v97 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 98)
        {
            /* v98 (#14137, Lite only): the names of route keys that may be left over in Credential Manager. A new empty table, so a failed
               CREATE is retried by the table statements that follow. Leftovers from before v98 have no name here and stay. */
            _logger?.LogInformation("Running migration to v98: adding notification_route_key_leftovers");
            try
            {
                await ExecuteNonQueryAsync(connection, Schema.CreateNotificationRouteKeyLeftoversTable);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Migration to v98 encountered an error (non-fatal): {Error}", ex.Message);
            }
        }

        if (fromVersion < 99)
        {
            await AddObjectUsageTextHashesAsync(connection);
        }

        if (fromVersion < 100)
        {
            /* v100 (#14263): config_mute_rules.server_id. NULL on a stored rule keeps its match by name. */
            _logger?.LogInformation("Running migration to v100: adding config_mute_rules.server_id");
            await AddMissingColumnsAsync(connection, AddedColumnsForVersion(100));
        }
    }

    /// <summary>
    /// v99 (#14155, Lite only): object_usage_day_statements gains text_hash, so a reused query id keeps each statement's own executions.
    /// The sums are derived from the snapshots, so a failure drops them, the table statements create them empty and the passes build them again.
    /// </summary>
    private async Task AddObjectUsageTextHashesAsync(DuckDBConnection connection)
    {
        try
        {
            if (!await TableExistsAsync(connection, ObjectUsageDaySums.StatementsTable))
            {
                return;
            }

            _logger?.LogInformation("Running migration to v99: adding object_usage_day_statements.text_hash");
            /* A file that holds only some of the sums tables gets the others empty. */
            foreach (var statement in ObjectUsageDaySums.TableStatements())
            {
                await ExecuteNonQueryAsync(connection, statement);
            }

            ObjectUsageDaySums.AddTextHashes(connection, UtcNow());
        }
        catch (Exception ex)
        {
            _logger?.LogWarning("Migration to v99 encountered an error (non-fatal; the object usage day sums are built again): {Error}", ex.Message);
            foreach (var table in ObjectUsageDaySums.AllTables)
            {
                await ExecuteNonQueryAsync(connection, $"DROP TABLE IF EXISTS {table}");
            }
        }
    }

    /// <summary>
    /// v96 (#14048, twinning Darling's V420): the family CHECK of investigation_requests accepts security. DuckDB cannot alter a CHECK,
    /// so an existing table is rebuilt. A failure holds the stamp at v95 at most, so the next start retries it.
    /// </summary>
    private async Task AcceptSecurityFamilyAsync(DuckDBConnection connection)
    {
        try
        {
            if (!await TableExistsAsync(connection, "investigation_requests"))
            {
                return;
            }

            _logger?.LogInformation("Running migration to v96: rebuilding investigation_requests to accept the security family");
            await RebuildInvestigationRequestsAsync(connection);
        }
        catch (Exception ex)
        {
            _versionHeldBackAt = Math.Min(_versionHeldBackAt ?? 95, 95);
            _logger?.LogWarning("Migration to v96 encountered an error (non-fatal; the version stays below v96 and the step retries at the next start): {Error}", ex.Message);
        }
    }

    /// <summary>Recreates investigation_requests from its current statement and copies every row by column name, all or nothing.</summary>
    private async Task RebuildInvestigationRequestsAsync(DuckDBConnection connection)
    {
        using var transaction = connection.BeginTransaction();
        await ExecuteNonQueryAsync(connection, "CREATE TEMP TABLE investigation_requests_copy AS SELECT * FROM investigation_requests");
        await ExecuteNonQueryAsync(connection, "DROP TABLE investigation_requests");
        await ExecuteNonQueryAsync(connection, Schema.CreateInvestigationRequestsTable);
        await ExecuteNonQueryAsync(connection, "INSERT INTO investigation_requests BY NAME SELECT * FROM investigation_requests_copy");
        await ExecuteNonQueryAsync(connection, "DROP TABLE investigation_requests_copy");
        transaction.Commit();
    }

    /// <summary>
    /// #11244: the columns only Lite stores. A collector's <c>PayloadColumns</c> is shared with Darling's PostgreSQL schema,
    /// so a Lite-only column is added after the generated statement creates the table, and the collector run writes it after
    /// the payload.
    /// </summary>
    internal static readonly (int Version, string Table, string Column, string Type)[] LiteOnlyColumns =
    {
        (94, "system_health_events", StoredPlainNotificationColumn, "VARCHAR"),
    };

    /// <summary>The system_health_events column that holds an event's plain notification value, or the sentinel for an event with none.</summary>
    internal const string StoredPlainNotificationColumn = "plain_notification";

    /// <summary>
    /// Whether <paramref name="table"/> (a table or a view) has <paramref name="column"/>, from one catalog read. A store
    /// whose column add failed (the next start retries) lacks <see cref="StoredPlainNotificationColumn"/>, so the collector's
    /// write and the broker read check before naming it.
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
    internal bool QueryTagSchemaHeldBack => _versionHeldBackAt < 71;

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
    /// #4727: the columns that schema versions 60 to 66 add to existing tables, in ONE list. Each migration step adds its own
    /// version's entries (<see cref="AddedColumnsForVersion"/>), and every start of an existing file runs the whole list
    /// again, so a column whose add failed gets it back. A later version that adds a column to an existing table adds its
    /// entries here.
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
        (100, "config_mute_rules", "server_id", "INTEGER"),
    };

    internal static IEnumerable<(int Version, string Table, string Column, string Type)> AddedColumnsForVersion(int version) =>
        AddedColumns.Where(c => c.Version == version);

    /// <summary>
    /// #4727: adds each listed column its table lacks, one idempotent <c>ADD COLUMN IF NOT EXISTS</c> per missing column.
    /// One read finds which tables and columns exist, so nothing missing runs no ALTER and a table that does not exist yet is
    /// skipped. ADD COLUMN works on a table with an index or a v_ view over it. Only DROP COLUMN and ALTER COLUMN hit the
    /// Dependency Error. A failed add logs one Error naming the column and the loop moves on, so the next start retries.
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
    /// Recomputes server_id in all tables from server_name with the deterministic hash function. Rows written with
    /// string.GetHashCode() carry a per-process random value in .NET Core.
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
    /// The one place a connection to the main database is built (#9553). The <c>StateChange</c> handler runs
    /// <see cref="PrefetchParquetFilesSql"/> as the open completes, because the win-arm64 DuckDB library rejects the setting
    /// in <see cref="ConnectionString"/>.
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
    /// Runs <paramref name="sql"/> (the prefetch SET) on a just-opened connection. It only speeds Parquet reads, so a DuckDB
    /// error logs one Warning and the open carries on (#9553). An invalidated database is reported instead (#14161), so the
    /// reopen starts whoever opens the connection. Other exceptions, cancellation included, propagate.
    /// <para>Only the initializer that holds the store open reports: a second one on the same file (a dialog's) cannot close the
    /// first one's sentinel, so its reopen would fail. The first start has no sentinel yet and reports its own failure.</para>
    /// </summary>
    internal void ApplyPrefetchSetting(DuckDBConnection connection, string sql = PrefetchParquetFilesSql)
    {
        try
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
        catch (DuckDBException ex) when (IsDatabaseInvalidated(ex))
        {
            if (Volatile.Read(ref _sentinel) is not null || _sentinelLeftClosed)
            {
                ReportFailure(ex);
            }
        }
        catch (DuckDBException ex)
        {
            if (Interlocked.Exchange(ref _prefetchWarned, 1) == 0)
            {
                AppLogger.Warn("DuckDbInitializer", $"Could not set prefetch_all_parquet_files on the main connection, Parquet reads stay at DuckDB's default: {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    private long _archiveViewGeneration;

    /// <summary>
    /// The oldest and newest time column value in a table's Parquet archive, per table, column and archive view generation
    /// (#7256). A read whose window lies outside the span skips the archive. See <c>LocalDataService.ArchiveSpan</c>.
    /// </summary>
    internal ArchiveWatermarkCache ArchiveSpans { get; } = new();

    /// <summary>
    /// Initializes the analysis engine schema, on a separate version track from the main schema. Only called when
    /// App.AnalysisEnabled is true.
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
    /// How long the housekeeping size check waits for the read lock (#11410). The status bar's 100 ms budget is for a UI
    /// thread: a check that gave up left a store past its reset point while long reads held the lock. A tick that still
    /// misses retries a minute later.
    /// </summary>
    internal static readonly TimeSpan HousekeepingReadLockWait = TimeSpan.FromSeconds(5);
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
