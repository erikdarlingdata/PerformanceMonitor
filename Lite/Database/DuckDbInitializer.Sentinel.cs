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
    /// Reads the sentinel's memory usage in bytes (#4262). Null when the read fails: a busy or torn connection is a "skip this cycle".
    /// <para>The sum is cast to BIGINT in SQL: DuckDB promotes <c>SUM</c> over <c>BIGINT</c> to <c>HUGEINT</c>, which maps to
    /// <see cref="System.Numerics.BigInteger"/>, which is not <see cref="IConvertible"/>, so <see cref="Convert.ToDouble(object)"/> throws.</para>
    /// <para>Internal so a test drives it against a real connection.</para>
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
    /// The <c>memory_limit</c> the trim cycle restores, parsed out of <see cref="ConnectionString"/> so the two cannot
    /// drift apart (#4262).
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
    /// Closes the sentinel (#4262) so the next open re-reads <c>_databasePath</c> from disk instead of reattaching to
    /// DuckDB.NET's cached handle. Only safe under the write lock.
    /// </summary>
    private void ReleaseSentinel()
    {
        _sentinel?.Dispose();
        _sentinel = null;
    }

    /// <summary>
    /// Opens the sentinel (#4262) once the on-disk file reflects what callers should see. Must run before the write lock
    /// guarding that rebuild is released.
    /// </summary>
    private void ReopenSentinel()
    {
        var connection = NewMainConnection();
        connection.Open();
        _sentinel = connection;
    }

    /// <summary>
    /// Closes the sentinel so the database file is free to move or delete at shutdown (#4262). Safe to call more than once.
    /// <para>Never throws and never waits unboundedly: it runs on the UI thread from <c>MainWindow_Closing</c>, so the
    /// write-lock wait is bounded to <see cref="DisposeWriteLockTimeout"/>, and on a timeout the sentinel is released
    /// anyway because a leaked handle blocks the file. It calls <see cref="s_dbLock"/> directly because
    /// <see cref="AcquireWriteLock"/> throws on timeout.</para>
    /// </summary>
    public void Dispose()
    {
        /* A reopen after a fatal error must not leave a sentinel open for an app that is closing: no new reopen
           starts once this is set, a waiting attempt gives up, and an attempt that was running when it was set closes
           the sentinel it opened (MarkReopened). */
        MarkDisposed();

        /* A plan regression read by day between two holds ends at its next hold against the closing store (the generation moves). Never
           throwing, like the rest of Dispose. */
        try
        {
            PerformanceMonitorLite.Analysis.DuckDbFactCollector.PlanRegressionStore.Stop(this);
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex, "Dispose failed while stopping the plan regression reads");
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
    /// Moves the store's plan regression generation before a reset or the archive restore replaces its files (#9994), so a
    /// read by day between two holds ends at its next hold. Called before the write lock is taken.
    /// </summary>
    internal void StopPlanRegressionReads() => PerformanceMonitorLite.Analysis.DuckDbFactCollector.PlanRegressionStore.Stop(this);

    /// <summary>The store's files are new after a reset: the generation moves again and the partial rows' string pool starts empty. A store that was not stopped is left as it is.</summary>
    internal void ResumePlanRegressionReads() => PerformanceMonitorLite.Analysis.DuckDbFactCollector.PlanRegressionStore.Resume(this);

    /// <summary>
    /// Releases the sentinel without the write lock (#4262), for when this thread holds the read lock or the write-lock wait
    /// timed out. <see cref="Interlocked"/> avoids a check-then-dispose race with <see cref="ReopenSentinel"/>.
    /// </summary>
    private void ReleaseSentinelWithoutLock()
    {
        var connection = Interlocked.Exchange(ref _sentinel, null);
        connection?.Dispose();
    }
}
