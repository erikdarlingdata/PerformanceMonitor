/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Service for reading collected data from DuckDB.
/// Partial class - individual data type readers are in separate files.
/// </summary>
public partial class LocalDataService
{
    private readonly DuckDbInitializer _duckDb;

    private readonly TimeSpan _backgroundWriteLockBudget;
    private readonly TimeSpan _userWriteLockBudget;

    public LocalDataService(DuckDbInitializer duckDb)
        : this(duckDb, WriteLockBudget, UserWriteLockBudget)
    {
    }

    /// <summary>
    /// The same service with its archive reads on <paramref name="archiveReadLimiter"/> instead of the shared one (#11847):
    /// the alert adapter's service, so an alert read never takes a slot a tab's read needs.
    /// </summary>
    internal LocalDataService(DuckDbInitializer duckDb, ArchiveReadLimiter archiveReadLimiter)
        : this(duckDb)
    {
        _archiveReadLimiter = archiveReadLimiter;
    }

    /// <summary>The service the alert adapter reads through (#11847): its archive reads wait on <see cref="ArchiveReadLimiter.Alerts"/>.</summary>
    internal static LocalDataService ForAlerts(DuckDbInitializer duckDb) => new(duckDb, ArchiveReadLimiter.Alerts);

    /// <summary>
    /// The same service with its own write-lock waits (#5650), so a test runs both entry points in milliseconds instead of
    /// sleeping through the shipped 5 s and 30 s. Per instance, not per process.
    /// </summary>
    internal LocalDataService(DuckDbInitializer duckDb, TimeSpan backgroundWriteLockBudget, TimeSpan userWriteLockBudget)
    {
        _duckDb = duckDb;
        _backgroundWriteLockBudget = backgroundWriteLockBudget;
        _userWriteLockBudget = userWriteLockBudget;
    }

    /// <summary>The database this service reads, for the MCP notification-route tools (#5750): they build a
    /// <see cref="DuckDbNotificationRouteStore"/> over it without the host registering one (the host composition is unchanged).</summary>
    internal DuckDbInitializer Database => _duckDb;

    /// <summary>Lite's own database after a fatal error, for Collection Health. Read from memory, never the database.</summary>
    public LocalDatabaseHealth LocalDatabaseHealth => _duckDb.LocalDatabaseHealth;

    /// <summary>
    /// Test seam (#7000): runs on every read connection right after it opens, so a test can turn DuckDB's profiling on for the
    /// statements a public read runs without copying the read's SQL. Null in the shipped app.
    /// </summary>
    internal Action<DuckDBConnection>? ConnectionOpened { get; set; }

    /// <summary>
    /// Test seam (#9195): called once for every command a read connection of this service creates, so a test can count the statements
    /// a public read issues. Null in the shipped app.
    /// </summary>
    internal Action? CommandCreated { get; set; }

    /// <summary>
    /// Creates and opens a DuckDB connection wrapped in a read lock, so archive DELETEs, compaction and file moves cannot
    /// reorganize the database file mid-read. The post-collection CHECKPOINT takes the write lock, so it waits for this lock (#12041).
    /// </summary>
    internal Task<LockedConnection> OpenConnectionAsync(
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
        => OpenConnectionAsync(timer: null, CancellationToken.None, holderMember, holderFile);

    /// <summary>
    /// The same open, abandonable and timed (#5371). A token that can fire takes <c>AcquireReadLock(CancellationToken)</c>, which polls
    /// the lock and throws <see cref="OperationCanceledException"/>, so a superseded read stops waiting behind a parked writer.
    /// <see cref="CancellationToken.None"/> takes the uninterruptible path. <paramref name="timer"/> records the lock wait and the open
    /// apart, and null times nothing.
    /// </summary>
    internal async Task<LockedConnection> OpenConnectionAsync(
        ReadPhaseTimer? timer, CancellationToken cancellationToken,
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        /* #7256: a read that passes no timer still reports its lock wait and open to the TimeQuery line it runs under. */
        timer ??= Helpers.QueryExecutionContext.CurrentPhases;
        /* #11847: a read given no token of its own takes the refresh pass's, so a superseded pass stops waiting behind a parked writer
           and its running statement is interrupted (LockedConnection.CreateCommand). A cancelled wait leaves the lock as it was: the
           poll in AcquireReadLock throws before it holds anything. */
        cancellationToken = ReadScope.Effective(cancellationToken);
        IDisposable readLock;
        using (timer?.Measure(ReadPhaseTimer.LockWait))
        {
            readLock = _duckDb.AcquireReadLock(cancellationToken, holderMember, holderFile);
        }

        try
        {
            using (timer?.Measure(ReadPhaseTimer.Open))
            {
                var connection = _duckDb.CreateConnection();
                await connection.OpenAsync(cancellationToken);
                ConnectionOpened?.Invoke(connection);
                return new LockedConnection(connection, readLock, CommandCreated, cancellationToken);
            }
        }
        catch
        {
            readLock.Dispose();
            throw;
        }
    }

    /// <summary>
    /// The write-lock wait <see cref="OpenWriteConnectionAsync"/> gets in a host that declares none: what a WPF dispatcher can
    /// afford before <see cref="GetDatabaseStateDeviationsAsync"/> skips a maintenance cycle rather than stall the window.
    /// </summary>
    internal static readonly TimeSpan DefaultWriteLockBudget = TimeSpan.FromSeconds(5);

    /// <summary>
    /// The runtime configuration property a host sets, in seconds, to state its own <see cref="WriteLockBudget"/>, declared as a
    /// <c>RuntimeHostConfigurationOption</c> in the host's project file.
    /// </summary>
    internal const string WriteLockBudgetConfigKey = "PerformanceMonitorLite.WriteLockBudgetSeconds";

    /// <summary>
    /// The largest budget a host can state. <c>NumberStyles.Float</c> admits exponents and .NET parses <c>Infinity</c> whatever
    /// the style, so <c>1e300</c> and <c>Infinity</c> would reach <see cref="TimeSpan.FromSeconds"/> and overflow it. From a static
    /// initializer that throw is a <c>TypeInitializationException</c> on the first store call in the process. A wait this long is also
    /// indistinguishable from no timeout.
    /// </summary>
    internal static readonly TimeSpan MaxWriteLockBudget = TimeSpan.FromHours(1);

    /// <summary>
    /// How long <see cref="OpenWriteConnectionAsync"/> waits for the process-wide write lock in THIS host. A dispatcher cannot
    /// afford an unbounded queue, so this caller passes a timeout while other write-lock callers pass none.
    /// <para>A host sets it in its project file, fixed before <c>Main</c>, so one test cannot change its concurrent neighbours.
    /// <c>Lite.Tests</c> declares a longer one because its tests hold the exclusive lock while asserting on timing.</para>
    /// </summary>
    internal static readonly TimeSpan WriteLockBudget =
        ResolveWriteLockBudget(AppContext.GetData(WriteLockBudgetConfigKey));

    /// <summary>The user-write wait in a host that declares nothing larger: 30 seconds (#5650).</summary>
    internal static readonly TimeSpan DefaultUserWriteLockBudget = TimeSpan.FromSeconds(30);

    /// <summary>
    /// How long a USER-started write (Dismiss, tag edit, database-state override) waits for the write lock before
    /// <see cref="StoreLockTimeoutException"/> (#5650). Never below <see cref="WriteLockBudget"/>. Background writers skip and
    /// retry, so they keep the shorter budget. Only <see cref="OpenUserWriteConnectionAsync"/> reads this
    /// (<c>WriteLockBudgetTests</c> names every caller).
    /// </summary>
    internal static readonly TimeSpan UserWriteLockBudget =
        WriteLockBudget > DefaultUserWriteLockBudget ? WriteLockBudget : DefaultUserWriteLockBudget;

    /// <summary>
    /// The host's declared seconds as a budget. Absent, unparseable, non-positive, above <see cref="MaxWriteLockBudget"/> or
    /// rounding to zero all give <see cref="DefaultWriteLockBudget"/>. Never throws: it runs in a static initializer.
    /// <para>Raw value so it is testable: MSBuild types it as a JSON number and the host returns a string (invariant culture).
    /// The upper bound keeps a wedged lock from hanging the process silently.</para>
    /// </summary>
    internal static TimeSpan ResolveWriteLockBudget(object? configured)
    {
        if (configured is string declared &&
            double.TryParse(declared, NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds) &&
            seconds > 0 &&
            seconds <= MaxWriteLockBudget.TotalSeconds)
        {
            /* The BUDGET is what gets checked, not the number that produced it. A positive double under
               the ceiling can still round to TimeSpan.Zero - double.Epsilon does - and a zero timeout is
               TryEnterWriteLock giving up without waiting, which is a budget in name only. */
            var budget = TimeSpan.FromSeconds(seconds);
            if (budget > TimeSpan.Zero)
            {
                return budget;
            }
        }

        return DefaultWriteLockBudget;
    }

    /// <summary>
    /// Opens a DuckDB connection under the exclusive write lock, bounded by <see cref="WriteLockBudget"/> so a background caller
    /// retries rather than parking behind archival. A user write uses <see cref="OpenUserWriteConnectionAsync"/> (#5650).
    /// <para>The read lock already excludes archival. This also excludes OTHER WRITERS, which UPDATE and DELETE need: DuckDB
    /// fails the loser of a write-write collision, appends excepted (#2463). The rule is on <c>DuckDbInitializer.s_dbLock</c>.</para>
    /// </summary>
    internal async Task<LockedConnection> OpenWriteConnectionAsync(
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        var writeLock = _duckDb.AcquireWriteLock(timeout: _backgroundWriteLockBudget, holderMember, holderFile);
        return await OpenLockedAsync(writeLock);
    }

    /// <summary>
    /// <see cref="OpenWriteConnectionAsync"/> for a write the USER started from the UI, waiting up to
    /// <see cref="UserWriteLockBudget"/> instead of 5 s (#5650). A census in <c>WriteLockBudgetTests</c> lists every caller.
    /// <para>The wait blocks the calling thread, so a UI caller runs it inside <c>Task.Run</c> and shows that it is waiting.</para>
    /// </summary>
    internal async Task<LockedConnection> OpenUserWriteConnectionAsync(
        [CallerMemberName] string? holderMember = null, [CallerFilePath] string? holderFile = null)
    {
        var writeLock = _duckDb.AcquireWriteLock(timeout: _userWriteLockBudget, holderMember, holderFile);
        return await OpenLockedAsync(writeLock);
    }

    private async Task<LockedConnection> OpenLockedAsync(IDisposable writeLock)
    {
        try
        {
            var connection = _duckDb.CreateConnection();
            await connection.OpenAsync();
            return new LockedConnection(connection, writeLock);
        }
        catch
        {
            writeLock.Dispose();
            throw;
        }
    }

    /// <summary>
    /// Safely converts a DuckDB value to double, handling BigInteger from SUM aggregations.
    /// </summary>
    private static double ToDouble(object value)
    {
        if (value is BigInteger bi)
            return (double)bi;
        return Convert.ToDouble(value);
    }

    /// <summary>
    /// Safely converts a DuckDB value to long, handling BigInteger from SUM/COUNT aggregations.
    /// </summary>
    private static long ToInt64(object value)
    {
        if (value is BigInteger bi)
            return (long)bi;
        return Convert.ToInt64(value);
    }

    /// <summary>
    /// The query time range in UTC, the frame collection_time stores. A custom range is already naive UTC (#4766) and is returned
    /// as is: converting a wall-clock bound cannot pick between the two occurrences of a repeated fall-back hour.
    /// </summary>
    /// <param name="fromDate">The custom range's start, naive UTC, or <c>null</c> for an hours-back window.</param>
    /// <param name="toDate">The custom range's end, naive UTC, or <c>null</c>. The range applies only when both are supplied.</param>
    internal static (DateTime startTime, DateTime endTime) GetTimeRange(int hoursBack, DateTime? fromDate, DateTime? toDate, DateTime? asOfUtc)
    {
        if (fromDate.HasValue && toDate.HasValue)
        {
            /* Custom date range - already UTC, the frame collection_time is stored in (#4766). */
            return (fromDate.Value, toDate.Value);
        }

        /*
            #2495: asOfUtc moves the END of the hoursBack window off "now" so a caller can ask about a
            past incident. It is a separate parameter from fromDate/toDate so a caller states the window's
            length once (hoursBack) and its end once (asOfUtc); a custom range wins over it when both are given.
        */
        var anchor = asOfUtc ?? DateTime.UtcNow;

        /* Use UTC directly since collection_time is stored in UTC */
        return (anchor.AddHours(-hoursBack), anchor);
    }

    /// <summary>
    /// The exact UTC window the Queries tab's three grids read (<c>GetTopQueriesByCpuAsync</c>, <c>GetTopProceduresByCpuAsync</c>,
    /// <c>GetQueryStoreTopQueriesAsync</c>), the same <see cref="GetTimeRange"/> call they make. <c>internal</c> so
    /// <c>ServerTab.RefreshWindowTruncatedBannerAsync</c> probes this window and the banner and grid take the same two instants (#4279, #4766).
    /// </summary>
    internal static (DateTime startUtc, DateTime endUtc) GetQueriesTabWindowUtc(int hoursBack, DateTime? fromDate, DateTime? toDate)
        => GetTimeRange(hoursBack, fromDate, toDate, asOfUtc: null);

    /// <summary>
    /// The time range in server local time (for cpu_utilization_stats.sample_time). Each UTC end takes the offset in force at its
    /// own instant (#4766), so a window across a DST change spans an hour more or less of wall clock.
    /// </summary>
    /// <param name="serverClock">
    /// The clock of the server whose <c>server_id</c> the predicate beside it selects. REQUIRED so the two cannot differ.
    /// </param>
    internal static (DateTime startTime, DateTime endTime) GetTimeRangeServerLocal(int hoursBack, DateTime? fromDate, DateTime? toDate, DateTime? asOfUtc, ServerClock serverClock)
    {
        if (fromDate.HasValue && toDate.HasValue)
        {
            /* fromDate/toDate are naive UTC (#4766); each bound goes to the server's wall clock at its own instant. */
            return (serverClock.ToServerLocal(fromDate.Value), serverClock.ToServerLocal(toDate.Value));
        }

        /* The anchor arrives in UTC (see GetTimeRange) and is carried into server-local here, so both
           families answer the same instant even though they window on differently-based columns. The start is
           converted from its own UTC instant, not derived from the server-local end, so a change inside the
           window moves it by the right amount. */
        var anchor = asOfUtc ?? DateTime.UtcNow;
        return (serverClock.ToServerLocal(anchor.AddHours(-hoursBack)), serverClock.ToServerLocal(anchor));
    }

    /// <summary>
    /// Starts query timing for performance logging. Use with 'using' statement.
    /// Only logs queries that exceed the slow query threshold (default 500ms).
    /// </summary>
    private static Helpers.QueryExecutionContext TimeQuery(string context, string sql)
    {
        return Helpers.QueryLogger.StartQuery(context, sql, source: "DuckDB");
    }

}
