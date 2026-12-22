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
    /// <summary>
    /// Warns when the data folder's volume has less free space than the larger of <paramref name="compactionNeedBytes"/>
    /// (0 when unknown) and the database file's size (#5377). Called at startup and once per archive pass. Repeats at most
    /// every <see cref="DataVolumeWarningRepeat"/> while low and logs one line on recovery.
    /// <paramref name="atStartup"/> always warns when low. Never throws. Returns whether it warned.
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
    /// Deletes the database and WAL files, then reinitializes with fresh empty tables and archive views over the parquet
    /// files. Acquires its own write lock, so the caller must NOT already hold it. A caller that promotes archive files,
    /// clears the tables and restores preserved config rows under one lock (#4824) calls <see cref="ResetDatabaseCoreAsync"/>.
    /// </summary>
    public async Task ResetDatabaseAsync()
    {
        /* The plan regression generation moves before the lock is taken (#9994). */
        StopPlanRegressionReads();
        try
        {
            using var writeLock = AcquireWriteLock();
            await ResetDatabaseCoreAsync();
        }
        finally
        {
            /* Also when the lock was not taken: a store that was not stopped is left as it is. */
            ResumePlanRegressionReads();
        }
    }

    /* #12596: the attempts and the wait between them for a delete of a file another process holds, the same as the open's. */
    private const int FileDeleteAttempts = 5;

    /// <summary>The wait between two attempts to delete a held file. A test shortens it.</summary>
    internal TimeSpan FileDeleteRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /* Test seam (#12596): runs after the sentinel is released and before the database files are deleted, where a test
       takes a handle that makes the delete fail. */
    internal Action? BeforeDatabaseFileDeleteForTests { get; set; }

    /// <summary>
    /// #12596: deletes a file, retrying while another process holds it (antivirus, a backup agent). The last failure is thrown.
    /// Sleeps on the calling thread, which holds the thread-affine store lock (see <see cref="OpenDatabaseAsync"/>).
    /// </summary>
    private void DeleteFileWithRetry(string path)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                File.Delete(path);
                return;
            }
            catch (Exception ex) when ((ex is IOException or UnauthorizedAccessException) && attempt < FileDeleteAttempts)
            {
                _logger?.LogWarning(
                    "Could not delete {Path} (attempt {Attempt}/{Max}); retrying. {Error}",
                    path, attempt, FileDeleteAttempts, ex.Message);
                Thread.Sleep(FileDeleteRetryDelay);
            }
        }
    }

    /* #12596: true while a reset that kept the database has not reopened the sentinel yet. The trim cycle reopens it. */
    private volatile bool _sentinelLeftClosed;

    /* #12596: opens the sentinel when it is closed, retrying a held file as the open does. Never throws: it runs on failure
       paths, where its own error must not replace the one being handled. The caller holds the write lock. */
    private void TryReopenSentinel()
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                if (_sentinel is null) ReopenSentinel();
                break;
            }
            catch (Exception ex) when (IsTransientLockError(ex) && attempt < FileDeleteAttempts)
            {
                Thread.Sleep(FileDeleteRetryDelay);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning("Could not reopen the database yet; it is tried again. {Error}", ex.Message);
                break;
            }
        }

        _sentinelLeftClosed = _sentinel is null;
    }

    /// <summary>
    /// The lock-free body of <see cref="ResetDatabaseAsync"/> (#4824). <see cref="ArchiveService"/> promotes the archive
    /// files, clears the tables and restores the preserved config rows under one write lock, so no reader counts rows twice
    /// or reads no config in between. Every caller must already hold the write lock.
    /// <para>#12596: throws <see cref="StoreFileNotDeletedException"/> when the database file could not be deleted. The store
    /// is then as it was, with its sentinel open again.</para>
    /// </summary>
    internal async Task ResetDatabaseCoreAsync()
    {
        /* Close the sentinel BEFORE deleting the file (#4262). Left open, DuckDB.NET would hand the
           reinitialized database's own connections — and every other caller's CreateConnection() after
           this returns — the SAME cached native handle this held, so the delete below would be invisible
           to them: a "fresh" connection would keep reading the rows this was about to remove. */
        ReleaseSentinel();

        BeforeDatabaseFileDeleteForTests?.Invoke();

        /* The WAL goes first. The caller ran a CHECKPOINT before this, so the WAL holds nothing the database
           file lacks; a crash between the two deletes leaves a complete database file with its identity
           unchanged, which startup recovery handles exactly. Database first would leave a WAL beside a
           missing file. The same holds when the second delete fails (#12596). */
        try
        {
            var walPath = _databasePath + ".wal";
            if (File.Exists(walPath))
                DeleteFileWithRetry(walPath);

            if (File.Exists(_databasePath))
                DeleteFileWithRetry(_databasePath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            TryReopenSentinel();
            throw new StoreFileNotDeletedException(ex);
        }

        AfterDatabaseFilesDeletedForTests?.Invoke();
        _logger?.LogInformation("Database files deleted, reinitializing");

        /* InitializeCoreAsync, not InitializeAsync: this thread already holds the write lock (the caller's), and
           InitializeAsync would try to take it again and throw (NoRecursion). */
        await InitializeCoreAsync();

        /* Reopen only once the fresh tables exist and archive views/analysis schema are rebuilt, and
           still under the caller's write lock — the same ordering InitializeAsync uses. */
        ReopenSentinel();

        /* The caller moved the plan regression generation before it took the lock (#9994). The store is fresh now: the string pool of the
           old one goes. A call that stopped none leaves it as it is. */
        ResumePlanRegressionReads();
    }
}

/// <summary>#12596: a reset could not delete the database file, so the database was not replaced and still holds every row.</summary>
internal sealed class StoreFileNotDeletedException(Exception inner)
    : IOException($"The database file could not be deleted, so the database was not reset. {inner.Message}", inner);
