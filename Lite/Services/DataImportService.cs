/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Imports a previous Lite install's data: flushes the old hot tables to parquet, copies the files to the current
/// archive folder, and refreshes the archive views.
/// </summary>
public class DataImportService
{
    private readonly DuckDbInitializer _duckDb;
    private readonly string _currentArchivePath;

    public DataImportService(DuckDbInitializer duckDb, string currentArchivePath)
    {
        _duckDb = duckDb;
        _currentArchivePath = currentArchivePath;
    }

    /// <summary>
    /// Result of a data import operation.
    /// </summary>
    public sealed class ImportResult
    {
        public bool Success { get; init; }
        public int FilesImported { get; init; }
        public int TablesFlushed { get; init; }
        public string? ErrorMessage { get; init; }

        /// <summary>
        /// True when the archive views were rebuilt over the imported files: after a full import and after a partial one
        /// whose old hot database could not be read. False when cancelled at the retry prompt or failed before the copy.
        /// </summary>
        public bool ViewsRefreshed { get; init; }

        /// <summary>The old database's tables that could not be exported (#12973).</summary>
        public IReadOnlyList<string> FailedTables { get; init; } = [];

        /// <summary>The parquet files that could not be copied (#12973).</summary>
        public IReadOnlyList<string> FailedFiles { get; init; } = [];

        /// <summary>True when the import ran to its end but left a table or a file behind.</summary>
        public bool HasFailures => FailedTables.Count > 0 || FailedFiles.Count > 0;
    }

    /// <summary>The closing message of an import that ran to its end (#12973).</summary>
    internal static string ClosingMessage(ImportResult result) =>
        (result.HasFailures ? "Import finished with problems.\n\n" : "Import completed successfully.\n\n")
        + $"Tables flushed from old database: {result.TablesFlushed}\n"
        + $"Parquet files imported: {result.FilesImported}\n\n"
        + (result.HasFailures
            ? FailureLines(result.FailedTables, result.FailedFiles) + "\n\nThe rest of the historical data is now available in all views."
            : "Historical data is now available in all views.");

    /// <summary>One line for the failed tables and one for the failed files, each naming at most five.</summary>
    private static string FailureLines(IReadOnlyList<string> tables, IReadOnlyList<string> files)
    {
        var lines = new List<string>();
        if (tables.Count > 0)
        {
            lines.Add($"Tables not imported (see the log): {Names(tables)}");
        }
        if (files.Count > 0)
        {
            lines.Add($"Files not imported (see the log): {Names(files)}");
        }
        return string.Join("\n", lines);
    }

    private static string Names(IReadOnlyList<string> names) =>
        string.Join(", ", names.Take(5)) + (names.Count > 5 ? $" and {names.Count - 5} more" : "");

    /// <summary>
    /// Validates that the selected folder contains a monitor.duckdb file.
    /// </summary>
    public static bool ValidateSourceFolder(string folderPath)
    {
        return File.Exists(Path.Combine(folderPath, "monitor.duckdb"));
    }

    /// <summary>
    /// What a flush reads from <paramref name="table"/> of the old store (#9241). A store at schema 85 or later keeps a
    /// diverted table's query text once in a text table and leaves the row's own text NULL, so the flush reads the
    /// <c>vh_</c> view, which resolves the text and leaves the digest columns out. An older store, or one with the digest
    /// column but no view (a failed view build retried at next start), is read as the table.
    /// </summary>
    internal static string SelectForFlush(DuckDBConnection connection, string table)
    {
        var digests = LiteTextDimensions.For(table).Select(d => d.DigestColumn).Distinct().ToList();
        if (digests.Count == 0)
        {
            return $"SELECT * FROM {table}";
        }

        using var probe = connection.CreateCommand();
        probe.CommandText = $@"
SELECT
    (SELECT count(*) FROM information_schema.tables WHERE table_schema = 'main' AND table_type = 'VIEW' AND table_name = '{LiteTextDimensions.ViewName(table)}'),
    (SELECT count(*) FROM information_schema.columns WHERE table_schema = 'main' AND table_name = '{table}' AND column_name IN ({string.Join(", ", digests.Select(c => $"'{c}'"))}))";
        using var reader = probe.ExecuteReader();
        reader.Read();
        var hasView = Convert.ToInt64(reader.GetValue(0)) > 0;
        var digestColumns = Convert.ToInt64(reader.GetValue(1));

        if (hasView)
        {
            return $"SELECT * FROM {LiteTextDimensions.ViewName(table)}";
        }

        return digestColumns == 0 ? $"SELECT * FROM {table}" : $"SELECT * EXCLUDE ({string.Join(", ", digests)}) FROM {table}";
    }

    /// <summary>
    /// Opens the old DuckDB read-write to flush hot tables to parquet. <c>Failure</c> says why the open failed
    /// (<see cref="DataImportOpenFailure.None"/> when it opened), and <c>OpenError</c> is the exception behind it. A table
    /// that could not be exported is logged and named in <paramref name="failedTables"/>.
    /// </summary>
    public static (DataImportOpenFailure Failure, int TablesFlushed, Exception? OpenError) FlushOldDatabase(string folderPath, List<string>? failedTables = null)
    {
        var dbPath = Path.Combine(folderPath, "monitor.duckdb");
        var archivePath = Path.Combine(folderPath, "archive");
        var tablesFlushed = 0;

        DuckDBConnection? connection = null;
        try
        {
            connection = new DuckDBConnection($"Data Source={dbPath}");
            connection.Open();
        }
        catch (Exception ex)
        {
            connection?.Dispose();
            var failure = DataImportOpenFailureClassifier.Classify(ex);
            AppLogger.Warn("DataImport", $"Could not open old database for flushing ({failure}): {ex.Message}");
            return (failure, 0, ex);
        }

        try
        {
            if (!Directory.Exists(archivePath))
            {
                Directory.CreateDirectory(archivePath);
            }

            var timestamp = DateTime.UtcNow.ToString("yyyyMMdd_HHmm");

            foreach (var (table, _) in ArchiveService.ArchivableTables)
            {
                try
                {
                    /* Check if the table exists in the old database */
                    using var checkCmd = connection.CreateCommand();
                    checkCmd.CommandText = $"SELECT COUNT(*) FROM information_schema.tables WHERE table_name = '{table}'";
                    var exists = Convert.ToInt64(checkCmd.ExecuteScalar()) > 0;
                    if (!exists)
                    {
                        continue;
                    }

                    /* Check if the table has rows */
                    using var countCmd = connection.CreateCommand();
                    countCmd.CommandText = $"SELECT COUNT(*) FROM {table}";
                    var rowCount = Convert.ToInt64(countCmd.ExecuteScalar());
                    if (rowCount == 0)
                    {
                        continue;
                    }

                    /* Export all rows to parquet */
                    var parquetPath = Path.Combine(archivePath, $"{timestamp}_{table}.parquet")
                        .Replace("\\", "/");

                    /* The path is user-chosen (the import dialog's folder picker), and a single quote is legal
                       in a Windows path — so escape it for the SQL literal the way every sibling COPY does
                       (ArchiveService, ParquetCompaction), instead of interpolating it raw. */
                    using var exportCmd = connection.CreateCommand();
                    exportCmd.CommandText = $"COPY ({SelectForFlush(connection, table)}) TO '{DuckDbInitializer.EscapeSqlPath(parquetPath)}' ({ParquetCompaction.ArchiveCopyOptions})";
                    exportCmd.ExecuteNonQuery();

                    tablesFlushed++;
                    AppLogger.Info("DataImport", $"Flushed {rowCount} rows from old {table} to {Path.GetFileName(parquetPath)}");
                }
                catch (Exception ex)
                {
                    AppLogger.Warn("DataImport", $"Skipped flushing table {table}: {ex.Message}");
                    failedTables?.Add(table);
                }
            }
        }
        finally
        {
            connection.Dispose();
        }

        return (DataImportOpenFailure.None, tablesFlushed, null);
    }

    /// <summary>
    /// Copies parquet files from the old install's archive folder, prefixed "imported_" to avoid name collisions.
    /// Returns the count copied. A file that could not be copied is logged and named in <paramref name="failedFiles"/>.
    /// </summary>
    public int CopyParquetFiles(string sourceFolder, List<string>? failedFiles = null)
    {
        var sourceArchive = Path.Combine(sourceFolder, "archive");
        if (!Directory.Exists(sourceArchive))
        {
            AppLogger.Info("DataImport", "No archive folder found in source — nothing to copy");
            return 0;
        }

        if (!Directory.Exists(_currentArchivePath))
        {
            Directory.CreateDirectory(_currentArchivePath);
        }

        var sourceFiles = Directory.GetFiles(sourceArchive, "*.parquet");
        if (sourceFiles.Length == 0)
        {
            AppLogger.Info("DataImport", "No parquet files found in source archive");
            return 0;
        }

        var copied = 0;
        foreach (var sourceFile in sourceFiles)
        {
            try
            {
                var fileName = Path.GetFileName(sourceFile);

                /* Prefix with imported_ (strip existing imported_ prefix if re-importing) */
                if (fileName.StartsWith("imported_", StringComparison.OrdinalIgnoreCase))
                {
                    /* Already prefixed — keep the same name to overwrite on re-import */
                }
                else
                {
                    fileName = $"imported_{fileName}";
                }

                /* A copied Query Store file is read through the archive views' globs at once. The generation moves before the copy and
                   again when the file is placed, so a get_object_usage read that spans the placement runs again (#12731, #12743). */
                var queryStore = fileName.Contains("_query_store_stats", StringComparison.OrdinalIgnoreCase);
                var destPath = Path.Combine(_currentArchivePath, fileName);
                if (queryStore)
                {
                    _duckDb.BumpArchiveViewGeneration();
                }

                CopyStepForTests?.Invoke(ImportCopyStep.Begun);
                CopyIntoPlace(sourceFile, destPath, queryStore);

                copied++;
            }
            catch (Exception ex)
            {
                AppLogger.Warn("DataImport", $"Failed to copy {Path.GetFileName(sourceFile)}: {ex.Message}");
                failedFiles?.Add(Path.GetFileName(sourceFile));
            }
        }

        AppLogger.Info("DataImport", $"Copied {copied} parquet files to current archive");
        return copied;
    }

    /* A file is copied under its final name plus a segment unique to the copy and this ending, then moved into place when whole. No archive view
       glob matches that name, so a read never meets a half-written file, and a copy never shares a name with a leftover of a killed import (#12743). */
    internal const string StagedCopySuffix = ".importing";

    private static readonly ConcurrentDictionary<string, byte> s_staging = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>True while an import copies or places the file staged at <paramref name="path"/> (#12743), so the archive sweep leaves it.</summary>
    internal static bool IsStaging(string path) => s_staging.ContainsKey(Path.GetFullPath(path));

    /// <summary>The points of one file's copy at which a test can hold it (#12743): after the first generation move, with the file whole under its staged name, and with the file in place after the second move.</summary>
    internal enum ImportCopyStep
    {
        Begun,
        Staged,
        Placed,
    }

    internal Action<ImportCopyStep>? CopyStepForTests { get; set; }

    private void CopyIntoPlace(string sourceFile, string destPath, bool queryStore)
    {
        var staged = $"{destPath}.{Guid.NewGuid().ToString("N")[..8]}{StagedCopySuffix}";
        var placed = false;
        s_staging[Path.GetFullPath(staged)] = 0;
        try
        {
            File.Copy(sourceFile, staged);
            CopyStepForTests?.Invoke(ImportCopyStep.Staged);

            /* A Query Store file is placed under the write lock together with the second generation move: a read that holds the read lock
               over several statements sees the store before the file or after it, never both (#12743). The byte copy is outside it. */
            using (queryStore ? _duckDb.AcquireWriteLock() : null)
            {
                try
                {
                    lock (ArchiveService.PlacementGate)
                    {
                        File.Move(staged, destPath, overwrite: true);
                    }

                    placed = true;
                }
                finally
                {
                    if (queryStore)
                    {
                        _duckDb.BumpArchiveViewGeneration();
                    }
                }
            }
        }
        finally
        {
            if (!placed)
            {
                try
                {
                    File.Delete(staged);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                {
                    AppLogger.Warn("DataImport", $"Could not remove {Path.GetFileName(staged)}: {ex.Message}");
                }
            }

            s_staging.TryRemove(Path.GetFullPath(staged), out _);
        }

        CopyStepForTests?.Invoke(ImportCopyStep.Placed);
    }

    /// <summary>
    /// Refreshes archive views so the imported parquet files are picked up by glob patterns.
    /// </summary>
    public async Task RefreshViewsAsync()
    {
        await _duckDb.CreateArchiveViewsAsync();
        AppLogger.Info("DataImport", "Archive views refreshed after import");
    }

    /* Test seam: stands in for FlushOldDatabase inside RunImportAsync, so a test can drive the retry loop with a Locked
       or an Unknown open failure. A real lock needs a second process, and an unknown failure has no file shape to stage. */
    internal Func<string, (DataImportOpenFailure Failure, int TablesFlushed, Exception? OpenError)>? FlushOldDatabaseForTests { get; set; }

    /// <summary>
    /// Runs the full import: flush the old DB, copy parquet files, refresh views. Called from a background thread, and
    /// the tryLockOldDb callback shows the retry/cancel dialog on the UI thread.
    /// </summary>
    public async Task<ImportResult> RunImportAsync(string sourceFolder, Func<string, Task<bool>> tryLockOldDb)
    {
        try
        {
            AppLogger.Info("DataImport", $"Starting import from {sourceFolder}");

            /* Step 1: Flush old database. A lock earns the retry prompt: the previous Lite is still running, and closing
               it frees the file. A failure no known shape matches gets the same prompt, since that is the one remedy a
               user can try. A storage-version mismatch or a corrupt file is final: the hot data cannot be read, so the
               import goes on to the archive folder and reports the failure next to what it copied. */
            var failedTables = new List<string>();
            var failedFiles = new List<string>();
            var flush = FlushOldDatabaseForTests ?? (folder => FlushOldDatabase(folder, failedTables));
            var (failure, tablesFlushed, openError) = flush(sourceFolder);
            while (failure is DataImportOpenFailure.Locked or DataImportOpenFailure.Unknown)
            {
                var retry = await tryLockOldDb(sourceFolder);
                if (!retry)
                {
                    AppLogger.Info("DataImport", "Import cancelled by user (database lock)");
                    return new ImportResult { Success = false, ErrorMessage = "Import cancelled." };
                }
                (failure, tablesFlushed, openError) = flush(sourceFolder);
            }

            if (failure == DataImportOpenFailure.None)
            {
                AppLogger.Info("DataImport", $"Flushed {tablesFlushed} tables from old database");
            }
            else
            {
                AppLogger.Warn("DataImport", $"The old database could not be opened ({failure}); importing the archive folder only");
            }

            /* Step 2: Copy parquet files */
            var filesCopied = CopyParquetFiles(sourceFolder, failedFiles);

            /* Step 3: Refresh archive views */
            await RefreshViewsAsync();

            /* Step 4 (#9994): derived newest-row files for the imported query_store_stats files. Best effort: a source
               without its file is read whole, so a failure here costs the compare read time and nothing else. */
            try
            {
                var derived = await QueryStoreDerivedFiles.ReconcileAsync(_currentArchivePath, logger: null, CancellationToken.None, buildDayFiles: false);
                if (derived.Built > 0 || derived.Swept > 0 || derived.Failed > 0)
                {
                    AppLogger.Info("DataImport", $"Query Store derived files: built {derived.Built}, removed {derived.Swept}, failed {derived.Failed}");
                }
            }
            catch (Exception ex)
            {
                AppLogger.Warn("DataImport", $"Query Store derived files could not be built after the import: {ex.Message}");
            }

            if (failure != DataImportOpenFailure.None)
            {
                AppLogger.Warn("DataImport", $"Import finished without the old hot data: {filesCopied} files imported");
                return new ImportResult
                {
                    Success = false,
                    FilesImported = filesCopied,
                    ViewsRefreshed = true,
                    FailedFiles = failedFiles,
                    ErrorMessage = DataImportOpenFailureClassifier.UserMessage(failure, openError!, filesCopied, failedFiles.Count)
                        + (failedFiles.Count > 0 ? "\n\n" + FailureLines([], failedFiles) : "")
                };
            }

            AppLogger.Info("DataImport", $"Import complete: {tablesFlushed} tables flushed, {filesCopied} files imported");

            return new ImportResult
            {
                Success = true,
                FilesImported = filesCopied,
                TablesFlushed = tablesFlushed,
                ViewsRefreshed = true,
                FailedTables = failedTables,
                FailedFiles = failedFiles
            };
        }
        catch (Exception ex)
        {
            AppLogger.Error("DataImport", "Import failed", ex);
            return new ImportResult
            {
                Success = false,
                ErrorMessage = $"Import failed: {ex.Message}"
            };
        }
    }
}
