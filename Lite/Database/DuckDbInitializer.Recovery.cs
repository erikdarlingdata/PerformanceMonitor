/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using DuckDB.NET.Native;
using Microsoft.Extensions.Logging;

namespace PerformanceMonitorLite.Database;

/// <summary>Whether Lite can use its own DuckDB file, as far as a fatal error is concerned.</summary>
public enum LocalDatabaseState
{
    /// <summary>No fatal error, or the last one was followed by a reopen that worked.</summary>
    Healthy,

    /// <summary>A fatal error invalidated the database and Lite is reopening it. Nothing can be stored meanwhile.</summary>
    Reopening,

    /// <summary>Lite stopped reopening the database. Nothing can be stored until Lite is restarted.</summary>
    Failed,

    /// <summary>
    /// The database file is damaged: shorter than DuckDB says it is, or reads fail with "Reached the end of the file" (#12042).
    /// Nothing is stored and Lite does not reopen it, because a reopen replays the write-ahead log and fails on the damage.
    /// Lite has to be closed and the file restored or moved aside.
    /// </summary>
    Damaged,
}

/// <summary>
/// The local database's state and the times that go with it, plus the line the status bar and Collection Health
/// show for it.
/// </summary>
public readonly record struct LocalDatabaseHealth(
    LocalDatabaseState State, DateTime? FailedAtUtc, DateTime? ReopenedAtUtc, string? DamagedPath = null)
{
    /// <summary>True while collection and alerting cannot store or read anything.</summary>
    public bool CollectionStopped => State != LocalDatabaseState.Healthy;

    /// <summary>One line for the status bar and Collection Health, or null when there is nothing to report.</summary>
    public string? StatusLine => State switch
    {
        LocalDatabaseState.Reopening =>
            $"Lite's local database failed at {LocalTime(FailedAtUtc)}. Collection and alerts are stopped while Lite reopens it.",
        LocalDatabaseState.Failed =>
            $"Lite's local database failed at {LocalTime(FailedAtUtc)} and Lite stopped reopening it. Collection and alerts are stopped until Lite is restarted.",
        LocalDatabaseState.Damaged =>
            $"Lite's local database file is damaged: {DamagedPath}. Collection and alerts are stopped. Close Lite, then restore the file from a backup or move it aside so Lite can start a new one.",
        _ when ReopenedAtUtc is not null =>
            $"Lite reopened its local database at {LocalTime(ReopenedAtUtc)} after a fatal error.",
        _ => null,
    };

    internal static string LocalTime(DateTime? utc)
    {
        return utc is { } value
            ? DateTime.SpecifyKind(value, DateTimeKind.Utc).ToLocalTime().ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture)
            : "an unknown time";
    }
}

public partial class DuckDbInitializer
{
    /// <summary>
    /// How many times Lite tries to reopen its database after one fatal error. When every attempt fails, Lite stops
    /// trying and says so, rather than reopening a broken file over and over.
    /// </summary>
    internal const int MaxReopenAttempts = 3;

    /// <summary>
    /// How many fatal errors one run of Lite reopens its database after. A database that reopens and then hits a
    /// fatal error again, time after time, will not be fixed by another reopen: after this many, the next fatal error
    /// leaves it failed until Lite is restarted.
    /// </summary>
    internal const int MaxReopenCycles = 5;

    /// <summary>
    /// The wait before each reopen attempt. The first wait lets the callers that are failing leave the lock; the
    /// longer ones give a file that something else holds time to come free. Not const, so a test can shorten them.
    /// </summary>
    internal TimeSpan[] ReopenDelays { get; set; } = [TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(15), TimeSpan.FromSeconds(60)];

    /// <summary>How often a reopen attempt checks again while a collection is still running.</summary>
    internal TimeSpan ReopenGateRetryDelay { get; set; } = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// How long a reopen attempt waits for running collections before it logs a Warning, and again after each further
    /// wait this long. The collection gate's drain timeout: an archive reset gives up after that long, but a reopen
    /// keeps waiting. Not const, so a test can shorten it.
    /// </summary>
    internal TimeSpan ReopenGateWarningInterval { get; set; } = CollectionResetGate.DrainTimeout;

    /* Test seam: runs inside each reopen attempt, after it holds the collection gate and before it opens the file. */
    internal Action? BeforeReopenAttemptForTests { get; set; }

    private readonly object _healthGate = new();
    private LocalDatabaseHealth _health = new(LocalDatabaseState.Healthy, null, null);
    private Task? _reopen;
    private int _reopenAttempts;
    private int _reopenCycles;
    private volatile bool _disposed;

    /// <summary>The local database's state, read by the status bar and Collection Health.</summary>
    public LocalDatabaseHealth LocalDatabaseHealth
    {
        get
        {
            lock (_healthGate)
            {
                return _health;
            }
        }
    }

    /// <summary>The reopen that a fatal error started, or null when none has started yet. A test awaits it.</summary>
    internal Task? ReopenForTests
    {
        get
        {
            lock (_healthGate)
            {
                return _reopen;
            }
        }
    }

    /// <summary>The reopen attempts the last fatal error started.</summary>
    internal int ReopenAttemptsForTests => Volatile.Read(ref _reopenAttempts);

    /// <summary>Whether the sentinel connection is open.</summary>
    internal bool SentinelOpenForTests => Volatile.Read(ref _sentinel) is not null;

    /// <summary>
    /// Reads one DuckDB setting on the sentinel connection itself (#9553), so a test can tell the connection
    /// <see cref="InitializeAsync"/> holds from the fresh ones <see cref="CreateConnection"/> hands out.
    /// </summary>
    internal string? ReadSentinelSettingForTests(string setting)
    {
        using var command = _sentinel!.CreateCommand();
        command.CommandText = $"SELECT CAST(current_setting('{setting}') AS VARCHAR)";
        return command.ExecuteScalar()?.ToString();
    }

    /// <summary>Whether this initializer has been disposed. Set under the health gate, so a reopen sees it.</summary>
    private void MarkDisposed()
    {
        lock (_healthGate)
        {
            _disposed = true;
        }
    }

    /// <summary>
    /// True when the exception, or one it wraps, is DuckDB's FATAL error. A fatal error invalidates the whole
    /// database instance: every later statement on every connection to the file fails with "database has been
    /// invalidated" until all of them are closed and the file is opened again. DuckDB.NET reports it as
    /// <see cref="DuckDBErrorType.Fatal"/>, so the type is checked and the message is not.
    /// </summary>
    internal static bool IsDatabaseInvalidated(Exception? exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is DuckDBException { ErrorType: DuckDBErrorType.Fatal })
            {
                return true;
            }

            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (IsDatabaseInvalidated(inner))
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        return false;
    }

    /// <summary>The text DuckDB puts in a read error when the file is shorter than the block it was asked for.</summary>
    internal const string ReachedEndOfFileText = "Reached the end of the file";

    /// <summary>
    /// The size of the store file's header: three 4096-byte blocks ahead of the data blocks. A whole store is this plus
    /// <c>total_blocks * block_size</c> from <c>pragma_database_size()</c> (#12042).
    /// </summary>
    internal const long StoreHeaderBytes = 12288;

    /// <summary>
    /// #12042: true when the exception, or one it wraps, is a DuckDB error that names the store file and says "Reached the end of the file".
    /// That is how every read and write failed after a CHECKPOINT cut the file short (#12041). DuckDB quotes the file as it was opened, so the
    /// file name is matched and not the full path. The write-ahead log, whose name starts with the store's, matches too: a damaged log is a
    /// damaged store.
    /// </summary>
    internal static bool IsDamagedStore(Exception? exception, string databasePath)
    {
        var fileName = Path.GetFileName(databasePath);
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is DuckDBException
                && current.Message.Contains(ReachedEndOfFileText, StringComparison.Ordinal)
                && current.Message.Contains(fileName, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    if (IsDamagedStore(inner, databasePath))
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        return false;
    }

    /* Test seam (#12042): the file whose length the check compares with DuckDB's reported size. A store held open by DuckDB cannot be cut, so
       a test points this at a cut copy. Null in the shipped app. */
    internal string? StoreFileForLengthCheckForTests { get; set; }

    /// <summary>Raised once, from the thread that found the damage, when the store is first marked <see cref="LocalDatabaseState.Damaged"/>.</summary>
    internal event Action<LocalDatabaseHealth>? StoreDamaged;

    [ThreadStatic]
    private static bool t_inFirstChance;

    /// <summary>
    /// #12042: the process's first-chance exception hook. Every UI, MCP and collector read of the store goes through a DuckDB connection and
    /// none shares a catch, so a failed read is seen here, where it is thrown. The cost is one type test per exception, and only a DuckDB
    /// exception is looked at further.
    /// </summary>
    internal void OnFirstChanceException(object? sender, System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e)
    {
        if (e.Exception is not DuckDBException || t_inFirstChance)
        {
            return;
        }

        /* Logging the damage can throw and catch inside the logger, which raises this event again. */
        t_inFirstChance = true;
        try
        {
            ReportDamagedStore(e.Exception);
        }
        catch (Exception)
        {
            /* A hook that throws would replace the exception being thrown. */
        }
        finally
        {
            t_inFirstChance = false;
        }
    }

    /* Test seam (#12042): runs in the length check between the length read and the second size read, where a checkpoint of DuckDB's own can truncate the file. */
    internal Action? AfterStoreLengthReadForTests { get; set; }

    private int _lengthCheckQueued;

    /// <summary>Test seam (#12042): the length check the last damaged-store error queued, so a test can await it.</summary>
    internal Task? QueuedLengthCheckForTests { get; private set; }

    /// <summary>
    /// #12042: true when <paramref name="exception"/> is <see cref="IsDamagedStore"/>, and then queues one length check on a pool thread. The
    /// error text alone never marks the store damaged: another file named like the store (an import folder's, or the old-path store the
    /// legacy migration reads) fails the same way in this process, and the hook can run on a thread that holds the store lock, where
    /// taking the read lock would throw. Only a file shorter than DuckDB reports marks it. At most one check is in flight, so a run of
    /// errors queues one.
    /// </summary>
    internal bool ReportDamagedStore(Exception exception)
    {
        if (!IsDamagedStore(exception, _databasePath))
        {
            return false;
        }

        if (Interlocked.CompareExchange(ref _lengthCheckQueued, 1, 0) == 0)
        {
            QueuedLengthCheckForTests = Task.Run(() =>
            {
                try
                {
                    CheckStoreLengthAfterCheckpoint();
                }
                catch (Exception ex)
                {
                    _logger?.LogDebug(ex, "The store length check queued by a damaged-store error failed");
                }
                finally
                {
                    Interlocked.Exchange(ref _lengthCheckQueued, 0);
                }
            });
        }

        return true;
    }

    /// <summary>How long the length check waits for the store write lock before it skips (#12042). A test shortens it.</summary>
    internal TimeSpan LengthCheckLockWait { get; set; } = HousekeepingReadLockWait;

    /// <summary>
    /// #12042: compares the store file's length with <c>total_blocks * block_size</c> plus <see cref="StoreHeaderBytes"/> from
    /// <c>pragma_database_size()</c>. A shorter file is a damaged store. Runs after a successful CHECKPOINT and after a damaged-store error, under the
    /// store write lock, and skips when the lock is busy: the next round checks. Returns true when the file was found short.
    ///
    /// <para>The size is read, then the length, then the size again, and the file is short only when it is shorter than both sizes. Some writers
    /// run at the read level, so DuckDB's own WAL-threshold checkpoint can truncate the file between one size read and the length. The size
    /// from before the truncate is then larger than the file, and the size from after it is not (#12042).</para>
    ///
    /// <para>The write lock is what keeps a file that grows from looking short. <c>total_blocks</c> counts a block once DuckDB hands out its id, and
    /// the file grows only when the block is written. A writer at the read level (an optimistic write of a large insert, or DuckDB's own
    /// checkpoint) can sit between the two, and then both size reads exceed the file length. No writer is in flight while the write lock is held,
    /// so every block counted is written. The post-collection path already holds the write lock for its CHECKPOINT and passes
    /// <paramref name="writeLockHeld"/>, because the lock does not nest.</para>
    /// </summary>
    internal bool CheckStoreLengthAfterCheckpoint(bool writeLockHeld = false)
    {
        if (_disposed || LocalDatabaseHealth.State != LocalDatabaseState.Healthy)
        {
            return false;
        }

        IDisposable? writeLock = null;
        if (!writeLockHeld)
        {
            try
            {
                writeLock = AcquireWriteLock(LengthCheckLockWait);
            }
            catch (TimeoutException)
            {
                return false;
            }
        }

        using var heldWriteLock = writeLock;

        long expectedBefore;
        long length;
        long expectedAfter;
        using (var connection = CreateConnection())
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT (total_blocks * block_size)::BIGINT FROM pragma_database_size()";
            expectedBefore = StoreHeaderBytes + Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
            length = new FileInfo(StoreFileForLengthCheckForTests ?? _databasePath).Length;
            AfterStoreLengthReadForTests?.Invoke();
            expectedAfter = StoreHeaderBytes + Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
        }

        var expected = Math.Min(expectedBefore, expectedAfter);
        if (length >= expected)
        {
            return false;
        }

        MarkDamaged(expected);
        return true;
    }

    private void MarkDamaged(long expectedLength)
    {
        LocalDatabaseHealth health;

        lock (_healthGate)
        {
            if (_disposed || _health.State != LocalDatabaseState.Healthy)
            {
                return;
            }

            _health = _health with { State = LocalDatabaseState.Damaged, FailedAtUtc = DateTime.UtcNow, DamagedPath = _databasePath };
            health = _health;
        }

        long? length = null;
        try
        {
            length = new FileInfo(_databasePath).Length;
        }
        catch (IOException)
        {
            /* The length is part of the line, not the state. */
        }

        _logger?.LogError(
            "Lite's local database file {Path} is damaged. The file is {Length} bytes and DuckDB reports {Expected} bytes. Collection and alerting are stopped and Lite does "
            + "not reopen the file, because a reopen fails on the damage. Close Lite, then restore the file from a backup or move it aside",
            _databasePath, length, expectedLength);

        StoreDamaged?.Invoke(health);
    }

    /// <summary>
    /// Called where a database operation failed. An error that shows a damaged store (<see cref="IsDamagedStore"/>) queues a length check (<see cref="ReportDamagedStore"/>). Any other error than DuckDB's FATAL error is ignored. A fatal error
    /// marks the database as reopening and starts one reopen in the background, unless a reopen is already running
    /// or the database has already failed. After <see cref="MaxReopenCycles"/> reopens in this run of Lite, a fatal
    /// error marks it failed instead.
    ///
    /// <para>Takes no database lock, so a caller that holds the read lock may call it: the reopen runs on its own
    /// thread and waits for every caller to let go of the database (see <see cref="ReopenAfterFatalErrorAsync"/>).</para>
    /// </summary>
    public void ReportFailure(Exception exception)
    {
        /* #12042: a damaged store is its own state, never a reopen. */
        if (ReportDamagedStore(exception))
        {
            return;
        }

        if (!IsDatabaseInvalidated(exception))
        {
            return;
        }

        bool reopening;

        lock (_healthGate)
        {
            if (_disposed || _health.State != LocalDatabaseState.Healthy)
            {
                return;
            }

            reopening = _reopenCycles < MaxReopenCycles;

            if (reopening)
            {
                _reopenCycles++;
                _health = _health with { State = LocalDatabaseState.Reopening, FailedAtUtc = DateTime.UtcNow };
                _reopenAttempts = 0;
                _reopen = Task.Run(ReopenAfterFatalErrorAsync);
            }
            else
            {
                _health = _health with { State = LocalDatabaseState.Failed, FailedAtUtc = DateTime.UtcNow };
            }
        }

        if (reopening)
        {
            _logger?.LogError(exception,
                "Lite's local database hit a fatal error and cannot be used until it is reopened. Collection and alerting are stopped");
        }
        else
        {
            _logger?.LogError(exception,
                "Lite's local database hit a fatal error again after {Count} reopens in this run. Lite stops reopening it, "
                + "so collection and alerting stay stopped until Lite is restarted",
                MaxReopenCycles);
        }
    }

    /// <summary>
    /// Closes every connection to the database file and opens it again, with the same steps as a start. Never the
    /// reset path: the file and its rows stay as they are.
    ///
    /// <para><b>What makes an attempt work.</b> No connection to the invalidated database may be open when the
    /// attempt opens the file: DuckDB.NET would hand the attempt that same invalidated instance, and its first
    /// statement would fail. Three rules give that guarantee. The write lock alone does not, because collections take
    /// no lock.</para>
    ///
    /// <para>1. Collections hold their connections across their reads from the monitored server, so they take no
    /// database lock. Instead, each one registers with <see cref="CollectionResetGate"/>: the scheduled sweep, the
    /// sweep when a server tab opens, and the tab's refresh. An attempt takes that gate first. The gate waits until
    /// every registered collection has finished, which is the point right after a sweep's last collector, and it keeps
    /// a new one from starting until the attempt ends. The size-triggered reset takes the same gate before it deletes
    /// the file.</para>
    ///
    /// <para>2. Every other connection to the file is opened under <see cref="s_dbLock"/>, the Query Store backfill's
    /// included. The attempt runs <see cref="InitializeAsync"/>, whose write lock waits for those connections to
    /// close and keeps new ones out until the open, the index rebuild included, is done.</para>
    ///
    /// <para>3. While the database is not healthy, collections, the backfill and the collection loop's housekeeping
    /// skip (<c>RemoteCollectorService.LocalDatabaseIsDown</c>). So between attempts nothing new opens a connection to
    /// the invalidated database. A collection that was already running ends at its first failed write, and a
    /// per-database loop ends at once instead of reading every remaining database.</para>
    ///
    /// <para>With no collection running (no servers, every server offline, collection paused), the gate is free at
    /// once and the attempt runs right after its wait. A wait for the gate is not an attempt and does not count
    /// toward <see cref="MaxReopenAttempts"/>. An attempt that fails anyway counts. After
    /// <see cref="MaxReopenAttempts"/> failed attempts the state is <see cref="LocalDatabaseState.Failed"/>, and
    /// nothing starts another reopen.</para>
    /// </summary>
    private async Task ReopenAfterFatalErrorAsync()
    {
        for (var attempt = 1; attempt <= MaxReopenAttempts; attempt++)
        {
            /* The wait is outside the gate and the lock: neither is held while nothing is being done with it. */
            await Task.Delay(ReopenDelays[Math.Min(attempt, ReopenDelays.Length) - 1]);

            using var collectionsStopped = await WaitForCollectionsToFinishAsync();

            if (collectionsStopped is null)
            {
                return;
            }

            Interlocked.Increment(ref _reopenAttempts);

            try
            {
                BeforeReopenAttemptForTests?.Invoke();
                await InitializeAsync();
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Reopen attempt {Attempt} of {Max} for Lite's local database failed", attempt, MaxReopenAttempts);
                continue;
            }

            if (!MarkReopened())
            {
                /* Disposed while the attempt ran: Dispose found no sentinel to close, because the open had released
                   it, so the one the open just made is closed here, under the write lock Dispose would have taken. */
                using (AcquireWriteLock())
                {
                    ReleaseSentinelWithoutLock();
                }

                return;
            }

            _logger?.LogInformation(
                "Reopened Lite's local database after a fatal error (attempt {Attempt} of {Max}). Collection and alerting carry on",
                attempt, MaxReopenAttempts);
            return;
        }

        lock (_healthGate)
        {
            _health = _health with { State = LocalDatabaseState.Failed };
        }

        _logger?.LogError(
            "Lite could not reopen its local database after {Max} attempts. Collection and alerting stay stopped until Lite is restarted",
            MaxReopenAttempts);
    }

    /// <summary>
    /// Waits until no registered collection is running and returns the collection gate, held, so none starts until
    /// the caller disposes it. Returns null once this initializer is disposed. Checks the count before taking the
    /// gate, so it can notice the dispose while a collection runs, rather than wait out the gate's own drain
    /// timeout. Logs an Information line when it has to wait. The wait has no time limit, since an attempt while a
    /// collection holds its connection would fail. So a collection that does not end (a remote read with a long
    /// command timeout) keeps the database down, and a Warning with the count of running collections says so after
    /// each <see cref="ReopenGateWarningInterval"/>.
    /// </summary>
    private async Task<IDisposable?> WaitForCollectionsToFinishAsync()
    {
        var waitLogged = false;
        var waited = Stopwatch.StartNew();
        var nextWarning = ReopenGateWarningInterval;

        while (!_disposed)
        {
            if (CollectionResetGate.CollectionsInFlight == 0 && await CollectionResetGate.TryBeginResetAsync() is { } gate)
            {
                return gate;
            }

            if (!waitLogged)
            {
                waitLogged = true;
                _logger?.LogInformation(
                    "Reopening Lite's local database waits for {Count} running collections to finish",
                    CollectionResetGate.CollectionsInFlight);
            }

            if (waited.Elapsed >= nextWarning)
            {
                nextWarning = waited.Elapsed + ReopenGateWarningInterval;
                _logger?.LogWarning(
                    "Reopening Lite's local database is still waiting after {Minutes} minutes. Collections still running: {Count}. "
                    + "Collection and alerts stay stopped until they finish",
                    (int)waited.Elapsed.TotalMinutes, CollectionResetGate.CollectionsInFlight);
            }

            await Task.Delay(ReopenGateRetryDelay);
        }

        return null;
    }

    /// <summary>
    /// Marks the database healthy after a reopen, unless this initializer was disposed meanwhile. Checked under the
    /// same gate <see cref="Dispose"/> sets the flag under, so either the dispose comes first and this returns false,
    /// or it comes after and closes the new sentinel itself.
    /// </summary>
    private bool MarkReopened()
    {
        lock (_healthGate)
        {
            if (_disposed)
            {
                return false;
            }

            _health = _health with { State = LocalDatabaseState.Healthy, ReopenedAtUtc = DateTime.UtcNow };
            return true;
        }
    }
}
