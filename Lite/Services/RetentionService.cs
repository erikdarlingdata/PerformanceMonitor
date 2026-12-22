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
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Cleans up old Parquet archive files beyond the retention period.
/// </summary>
public class RetentionService
{
    /// <summary>
    /// How long an archived Parquet file is kept, in months: Lite's one retention horizon for every table (#3541). The reader
    /// (the daily summary's horizon) and the cleanup share this constant.
    /// </summary>
    public const int ArchiveRetentionMonths = 3;

    /// <summary>
    /// The oldest instant whose rows Lite is certain to still hold at <paramref name="utcNow"/>: the Overview card's
    /// <c>searchedFromUtc</c>, so aged-out history reads Offline, not never collected (#3967).
    /// <para>A month start, not the cutoff: <see cref="CleanupOldArchives"/> deletes a file whole once the date in its name is before
    /// the cutoff, and a row lands in a file of its own month or later.</para>
    /// </summary>
    public static DateTime OldestRetainedInstant(DateTime utcNow)
    {
        var cutoff = DateTime.SpecifyKind(utcNow.AddMonths(-ArchiveRetentionMonths), DateTimeKind.Unspecified);
        var monthStart = new DateTime(cutoff.Year, cutoff.Month, 1, 0, 0, 0, DateTimeKind.Unspecified);
        return monthStart == cutoff ? monthStart : monthStart.AddMonths(1);
    }

    private readonly string _archivePath;
    private readonly ILogger<RetentionService>? _logger;

    /// <summary>#8788: where each retention cleanup is recorded for the Store Health window. Null records nothing.</summary>
    internal StoreHousekeepingHistory? History { get; set; }

    /// <summary>#8788: the first file the last <see cref="CleanupOldArchives"/> could not evaluate or delete, with its error, or null
    /// when every file was handled.</summary>
    internal string? LastCleanupError { get; private set; }

    public RetentionService(string archivePath, ILogger<RetentionService>? logger = null)
    {
        _archivePath = archivePath;
        _logger = logger;
    }

    /// <summary>
    /// Deletes Parquet files older than the retention period. Names lead with yyyyMM, yyyyMMdd or the legacy yyyy-MM, optionally
    /// after <c>imported_</c>.
    /// </summary>
    public int CleanupOldArchives(int retentionMonths = ArchiveRetentionMonths)
    {
        if (!Directory.Exists(_archivePath))
        {
            return 0;
        }

        var cutoffDate = ArchiveCutoff(DateTime.UtcNow, retentionMonths);
        var deleted = 0;
        string? firstError = null;

        foreach (var file in Directory.GetFiles(_archivePath, "*.parquet"))
        {
            try
            {
                var fileDate = TryParseArchiveFileDate(file);

                if (fileDate.HasValue && fileDate.Value < cutoffDate)
                {
                    File.Delete(file);
                    deleted++;
                    _logger?.LogInformation("Deleted expired archive: {File}", file);
                }
            }
            catch (IOException ex) when (IsFileInUse(ex))
            {
                /* A sort or a read has the file open (Windows refuses the delete). The file is expired either way and the next run
                   deletes it once it is free, so this is logged as information, not as an error (#9407). Store Health still
                   records that this run could not delete it (#8788). */
                _logger?.LogInformation("Expired archive {File} is in use, so its delete waits for the next retention run", file);
                firstError ??= $"{Path.GetFileName(file)}: {ex.Message}";
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to evaluate/delete archive file: {File}", file);
                firstError ??= $"{Path.GetFileName(file)}: {ex.Message}";
            }
        }

        LastCleanupError = firstError;
        return deleted;
    }

    /// <summary>
    /// The instant before which <see cref="CleanupOldArchives"/> deletes a file: one whose name's date is earlier than this.
    /// </summary>
    internal static DateTime ArchiveCutoff(DateTime utcNow, int retentionMonths = ArchiveRetentionMonths) =>
        utcNow.AddMonths(-retentionMonths);

    /// <summary>
    /// Whether <see cref="CleanupOldArchives"/> deletes the file, or will within <paramref name="window"/>: the archive
    /// re-cut leaves such a file alone (#9407). A name with no date never expires.
    /// </summary>
    internal static bool ExpiresWithin(string path, TimeSpan window, DateTime utcNow, int retentionMonths = ArchiveRetentionMonths) =>
        TryParseArchiveFileDate(path) is { } fileDate && fileDate < ArchiveCutoff(utcNow, retentionMonths) + window;

    /* The Windows sharing violation and lock violation: another handle has the file open without allowing a delete. */
    private static bool IsFileInUse(IOException ex) => (ex.HResult & 0xFFFF) is 32 or 33;

    /// <summary>
    /// The date an archive file's name carries (#8788: shared by the cleanup and the Store Health read), or null when the
    /// name has none of the forms listed on <see cref="CleanupOldArchives"/>. A month form gives the first of the month.
    /// </summary>
    internal static DateTime? TryParseArchiveFileDate(string path)
    {
        var fileName = Path.GetFileNameWithoutExtension(path);

        /* A file copied in from a previous install carries an imported_ prefix in front of one of the
           date forms below. Unstripped, none of the parses matched and such files never expired;
           imported query_snapshots, the largest table, stayed on disk for good. */
        if (fileName.StartsWith("imported_", StringComparison.OrdinalIgnoreCase))
        {
            fileName = fileName["imported_".Length..];
        }

        DateTime? fileDate = null;

        /* Monthly compacted format: "202602_wait_stats" -> "202602" */
        if (fileName.Length >= 6 &&
            DateTime.TryParseExact(
                fileName[..6],
                "yyyyMM",
                CultureInfo.InvariantCulture,
                DateTimeStyles.None,
                out var monthDate) &&
            fileName.Length > 6 && fileName[6] == '_')
        {
            fileDate = monthDate;
        }
        /* Timestamped or daily format: "20260221..." -> "20260221" */
        else if (fileName.Length >= 8 &&
            DateTime.TryParseExact(
                fileName[..8],
                "yyyyMMdd",
                CultureInfo.InvariantCulture,
                DateTimeStyles.None,
                out var dayDate))
        {
            fileDate = dayDate;
        }
        /* Legacy monthly format: "2026-02_wait_stats" -> "2026-02" */
        else if (fileName.Length >= 7 &&
            DateTime.TryParseExact(
                fileName[..7],
                "yyyy-MM",
                CultureInfo.InvariantCulture,
                DateTimeStyles.None,
                out var legacyMonth))
        {
            fileDate = legacyMonth;
        }

        return fileDate;
    }

    /// <summary>
    /// <see cref="CleanupOldArchives"/>, then a rebuild of the archive views if it deleted anything, both under the write lock: a view's
    /// file globs are fixed at build and DuckDB fails the whole read when one matches nothing.
    /// Returns the files deleted, or null when the write lock was not free within <see cref="WriteLockBudget"/> (#5731): nothing ran,
    /// so the caller must not count the cleanup as done.
    /// </summary>
    public async Task<int?> CleanupOldArchivesAndRefreshViewsAsync(DuckDbInitializer duckDb, int retentionMonths = ArchiveRetentionMonths)
    {
        /* Read before the write lock: the read takes the store's read lock, and the lock does not nest. */
        var usedMb = History is null ? null : duckDb.GetUsedDataSizeMb();
        IDisposable writeLock;
        try
        {
            writeLock = duckDb.AcquireWriteLock(timeout: WriteLockBudget);
        }
        catch (StoreLockTimeoutException ex)
        {
            AppLogger.Info("Retention", $"Archive retention cleanup skipped: {ex.Message} The next housekeeping tick retries.");
            return null;
        }

        using (writeLock)
        {
            var deleted = CleanupOldArchives(retentionMonths);
            var error = LastCleanupError;
            if (deleted > 0)
            {
                /* Core, not CreateArchiveViewsAsync: this thread holds the write lock, and the lock does not nest. */
                await duckDb.CreateArchiveViewsCoreAsync();
            }

            History?.Record(new StoreHousekeepingEvent(
                DateTime.UtcNow, StoreHousekeepingHistory.KindRetention,
                error is null ? StoreHousekeepingHistory.OutcomeOk : StoreHousekeepingHistory.OutcomeFailed,
                Files: deleted, UsedMb: usedMb, Message: error));
            return deleted;
        }
    }

    /// <summary>
    /// How long <see cref="CleanupOldArchivesAndRefreshViewsAsync"/> waits for the write lock: the same budget every
    /// other bounded store write uses (#5371), not a second number. A property so a test can shorten the wait.
    /// </summary>
    internal TimeSpan WriteLockBudget { get; set; } = LocalDataService.WriteLockBudget;
}
