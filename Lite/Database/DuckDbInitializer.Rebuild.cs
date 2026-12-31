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
    /// The C2 branch of the interrupted-reset recovery: the marker's identity equals the database file's own, so the file
    /// holds every row. Deletes the promoted archive files, rebuilds the archive views (Core form, the caller holds the write
    /// lock), then the marker and the directory, in that order so a crash part-way repeats safely. Returns false, changing
    /// nothing, when the identities differ. Sets <c>_identityReadFailed</c> when the identity could not be read.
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

        await FinishKeptDatabaseResetAsync(promotedNames, restoreMarkerPath, dirPath, rebuildViews: true);
        return true;
    }

    /// <summary>
    /// Removes a reset's promoted files, then its restore marker and preserve directory. Only for a database already proven
    /// to hold every row. Throws, keeping the marker that names them, when a file stays held (#12596).
    /// </summary>
    private async Task FinishKeptDatabaseResetAsync(
        IReadOnlyList<string> promotedNames, string restoreMarkerPath, string dirPath, bool rebuildViews)
    {
        /* A file that stays held does not stop the others. */
        var removed = 0;
        Exception? held = null;
        foreach (var name in promotedNames)
        {
            if (name != Path.GetFileName(name) || !name.EndsWith(".parquet", StringComparison.OrdinalIgnoreCase)) continue;
            var file = Path.Combine(_archivePath, name);
            try
            {
                if (!File.Exists(file)) continue;
                DeleteFileWithRetry(file);
                removed++;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                held = ex;
            }
        }

        if (rebuildViews) await CreateArchiveViewsCoreAsync();
        if (held is not null)
        {
            throw new IOException(
                "Archive files of a reset that did not replace the database could not all be removed; their rows are counted twice until they are", held);
        }

        File.Delete(restoreMarkerPath);
        if (Directory.Exists(dirPath)) Directory.Delete(dirPath, recursive: true);
        _logger?.LogInformation(
            "Finished an interrupted reset: the database file was never replaced, so {Removed} of {Count} promoted archive files were removed and nothing was restored",
            removed, promotedNames.Count);
    }

    /// <summary>
    /// #12596: undoes a reset whose database file delete just failed. The caller has held the write lock since before the
    /// files were promoted, so the database is as the reset found it and holds their rows. That is the proof: the file may
    /// still be held, so it cannot be asked. Without the database there is no view rebuild, and none is needed, since no view
    /// was rebuilt after the promote. Never throws.
    /// </summary>
    internal async Task UndoResetAfterFailedDeleteCoreAsync()
    {
        var restoreMarkerPath = Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerFileName);
        try
        {
            if (PreservedTableRestore.TryReadMarker(_archivePath, out var dirName, out _, out _, out var promotedNames)
                && dirName == Path.GetFileName(dirName)
                && dirName.StartsWith(PreservedTableRestore.PreserveDirectoryPrefix, StringComparison.Ordinal))
            {
                await FinishKeptDatabaseResetAsync(
                    promotedNames, restoreMarkerPath, Path.Combine(_archivePath, dirName), rebuildViews: _sentinel is not null);
            }
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex,
                "Could not undo a reset that did not replace the database. The restore marker {Marker} stays, and the next archive pass or start tries again",
                restoreMarkerPath);
        }
    }

    /// <summary>
    /// #12596: finishes an undo that could not remove every file, by the same steps as the start's C2 branch: nothing is
    /// deleted unless the database file still has the identity the restore marker names, which proves it holds the rows. A
    /// pending restore after a real reset has another identity and is left to the next start. The caller holds the write
    /// lock. Never throws.
    /// </summary>
    internal async Task TryUndoUnfinishedResetCoreAsync()
    {
        TryReopenSentinel();

        var restoreMarkerPath = Path.Combine(_archivePath, PreservedTableRestore.RestoreMarkerFileName);
        try
        {
            if (!PreservedTableRestore.TryReadMarker(_archivePath, out var dirName, out _, out var markerIdentity, out var promotedNames)
                || markerIdentity is null
                || dirName != Path.GetFileName(dirName)
                || !dirName.StartsWith(PreservedTableRestore.PreserveDirectoryPrefix, StringComparison.Ordinal))
            {
                return;
            }

            await TryFinishUnchangedDatabaseResetAsync(
                markerIdentity, promotedNames, restoreMarkerPath, Path.Combine(_archivePath, dirName));
        }
        catch (Exception ex)
        {
            _logger?.LogError(ex,
                "Could not undo a reset that did not replace the database. The restore marker {Marker} stays, and the next archive pass or start tries again",
                restoreMarkerPath);
        }
    }

    /// <summary>
    /// Finishes a reset restore a crash interrupted, and removes the leftovers of one that did not need it. Runs inside
    /// <see cref="InitializeAsync"/> under the caller's write lock, after the schema exists and before the sentinel opens.
    /// <see cref="InitializeCoreAsync"/> does not call it: the reset path restores itself.
    /// <para>Idempotent (conflict-ignoring inserts, marker deleted before its directory) and never throws: a failure is logged
    /// with both paths and retried next start. It only READS the reset export marker, which the archive service removes about an
    /// hour after start, so its presence means the reset never started.</para>
    /// <para>Crash points: C0 and C6 leave no restore marker (orphan sweep). C1 leaves both markers (drop the copy, restore
    /// nothing). C2 is a marker whose identity equals the database file's own (remove the promoted files, restore nothing). C3-C5
    /// and a legacy marker with no identity line restore and keep the promoted files. An unreadable marker logs an error and
    /// changes nothing. While a marker file remains after the pass, the orphan sweep is skipped.</para>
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
                        /* The day-sums catalog vouches for the other sums tables (#12496): it is restored last, and only when each of them is back. */
                        var sumsBack = true;
                        foreach (var table in PreservedTableRestore.CatalogLast(tables))
                        {
                            if (!sumsBack && table == ObjectUsageDaySums.CatalogTable)
                            {
                                _logger?.LogError("Preserved table {Table} is not restored while a day-sums table it vouches for is missing; the next start retries", table);
                                continue;
                            }

                            var parquet = Path.Combine(dirPath, table + ".parquet");
                            if (!File.Exists(parquet))
                            {
                                failed = true;
                                sumsBack &= !PreservedTableRestore.IsCatalogSource(table);
                                _logger?.LogError("Preserved table {Table} is listed in the restore marker but its copy {File} is missing", table, parquet);
                                continue;
                            }
                            try
                            {
                                if (!IsPlainIdentifier(table)) throw new InvalidDataException($"Not a table name: {table}");
                                await PreservedTableRestore.RestoreTableAsync(connection, table, parquet);
                                if (table == ObjectUsageDaySums.CatalogTable)
                                {
                                    /* A copy taken before v99 has no text_hash (#14155). */
                                    ObjectUsageDaySums.FillRestoredTextHashes(connection, UtcNow());
                                }

                                restored++;
                            }
                            catch (Exception ex)
                            {
                                failed = true;
                                sumsBack &= !PreservedTableRestore.IsCatalogSource(table);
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
    /// Opens the DuckDB database. A genuine storage-version mismatch migrates via Parquet export/import and transient lock
    /// contention (a just-killed instance, antivirus) is retried. Any other failure is rethrown: it must NOT trigger the
    /// destructive Parquet rebuild, which moves the live database aside (#977).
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
    /// Whether an exception is a genuine DuckDB storage-version mismatch. Deliberately narrow: lock contention or a WAL
    /// recovering from an unclean shutdown must NOT match, or the destructive Parquet rebuild fires on a merely locked database.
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
    /// Whether an exception is transient lock contention on the database file (a just-killed prior instance, antivirus).
    /// Safe to retry, and must never trigger the Parquet rebuild.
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
                   the normal initialization creates the tables. DuckDB rolls a failed IMPORT DATABASE back whole,
                   so no table is left loaded without the others (#14178). */
                _logger?.LogWarning(ex, "Could not import Parquet data — starting without all of the old data (none or only part of it was loaded). " +
                    "Parquet files preserved at {ExportDir} for manual recovery; the old database file is preserved at {BackupPath}.",
                    exportDir, backupPath);
                RebuildOutcome = new DatabaseRebuildOutcome(backupPath, exportDir);
            }
        }
    }
}
