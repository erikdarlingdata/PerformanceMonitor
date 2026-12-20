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
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>The smallest and largest <c>collection_id</c> one Parquet row group holds, from the file's footer statistics (#11672).</summary>
internal readonly record struct IdRange(long Min, long Max);

/// <summary>
/// The <c>collection_id</c> range of every row group of an archive file, read from the Parquet footer alone (#11672), and the pick of the
/// files that can hold a given set of ids. A row with id x lies in a row group whose range holds x, so a file with no row group whose range
/// holds any id of a set has no row of the set. A row group without statistics, a file whose footer could not be read, and a file that
/// reports no row group can hold any id, so they keep their file: the pick never drops a file it cannot rule out.
/// <para>
/// The ranges are read once per file stamp (path, length and last write) and kept for the process, so a file rewritten under the same path
/// is read again. They are read on a connection and under a read lock of their own, before any long hold of a read opens, as the archive
/// file listing is taken before the holds. <see cref="WarmAsync"/> reads them ahead of the first compare (#12229), on a private connection
/// and under the store's read lock for one file at a time.
/// </para>
/// </summary>
internal static class ArchiveIdBounds
{
    /// <summary>The column the ranges are of.</summary>
    private const string Column = "collection_id";

    /// <summary>The most files whose ranges are kept: the cache is cleared when it reaches this, as the derived files' bounds are.</summary>
    private const int MaxKept = 4096;

    private static readonly ConcurrentDictionary<string, (long Length, long LastWriteTicks, IReadOnlyList<IdRange?> Groups)> s_kept =
        new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Whether the ranges of <paramref name="file"/> are kept for its current length and last write.</summary>
    internal static bool IsKept(ArchiveFileStamp file) =>
        s_kept.TryGetValue(file.Path, out var kept) && kept.Length == file.Length && kept.LastWriteTicks == file.LastWriteTicks;

    /// <summary>The kept row group ranges of <paramref name="file"/>, or null when none are kept for its current length and last write.</summary>
    internal static IReadOnlyList<IdRange?>? KeptGroups(ArchiveFileStamp file) =>
        s_kept.TryGetValue(file.Path, out var kept) && kept.Length == file.Length && kept.LastWriteTicks == file.LastWriteTicks ? kept.Groups : null;

    /// <summary>Keeps the row group ranges of <paramref name="file"/> (a null range is a row group with no statistics).</summary>
    internal static void Keep(ArchiveFileStamp file, IReadOnlyList<IdRange?> groups)
    {
        if (s_kept.Count >= MaxKept) s_kept.Clear();
        s_kept[file.Path] = (file.Length, file.LastWriteTicks, groups);
    }

    /// <summary>
    /// Reads the footer ranges of every file in <paramref name="files"/> that has none kept for its stamp, on one connection under one
    /// read lock, and keeps them. A footer that cannot be read is logged and leaves its file with no ranges, which the pick keeps. Call it
    /// holding no store lock. Only a cancellation ends the call with an exception. Returns how many footers it read (#12229), so a caller's
    /// slow line names the cost: 0 when every file already had its ranges.
    /// </summary>
    internal static async Task<int> ReadMissingAsync(DuckDbInitializer duckDb, IReadOnlyList<ArchiveFileStamp> files, CancellationToken cancellationToken)
    {
        var missing = files.Where(f => !IsKept(f)).ToList();
        if (missing.Count == 0) return 0;
        var read = 0;
        try
        {
            using var readLock = duckDb.AcquireReadLock(cancellationToken);
            using var connection = duckDb.CreateConnection();
            await connection.OpenAsync(cancellationToken);
            foreach (var file in missing)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    Keep(file, await ReadFooterAsync(connection, file.Path, cancellationToken));
                    read++;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    AppLogger.Warn("ArchiveIdBounds", $"Could not read the footer of {file.Name} ({ex.GetType().Name}: {ex.Message}); the file is read whole");
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("ArchiveIdBounds", $"Could not read the archive footers ({ex.GetType().Name}: {ex.Message}); the files are read whole");
        }

        return read;
    }

    /// <summary>
    /// #12229: reads the footer ranges of the files <paramref name="table"/>'s archive keeps for a read that starts at
    /// <paramref name="floorUtc"/> (the pick a cost read cuts its text files with, <see cref="DuckDbInitializer.ArchiveFilesPickedAt"/>) and
    /// keeps them, so the first compare after a start finds none missing. One file at a time on a private in-memory connection, each under
    /// one slot of <paramref name="limiter"/> (the shared archive limiter by default) and then the store's read lock for that file alone, so
    /// a writer that replaces or deletes archive files waits for the one footer in flight and gets in before the next (the read lock is
    /// released before the yield between files). A footer that cannot be read is logged and skipped, as <see cref="ReadMissingAsync"/>
    /// does. A cancellation, including one that arrives while the read lock is awaited, ends the call quietly with the slot returned.
    /// Call it holding no store lock. Returns how many footers it read.
    /// </summary>
    internal static async Task<int> WarmAsync(
        DuckDbInitializer duckDb, string table, DateTime floorUtc, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null)
    {
        var missing = (duckDb.ArchiveFilesPickedAt(table, floorUtc) ?? []).Where(f => !IsKept(f)).ToList();
        if (missing.Count == 0) return 0;
        var read = 0;
        try
        {
            using var connection = new DuckDB.NET.Data.DuckDBConnection("DataSource=:memory:");
            await connection.OpenAsync(cancellationToken);
            foreach (var file in missing)
            {
                cancellationToken.ThrowIfCancellationRequested();
                try
                {
                    using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken);
                    /* The slot first, then the store's read lock, as every archive read takes them. The lock is thread-affine, so the delegate
                       is synchronous: it blocks its pool thread until the footer is read and releases the lock on that same thread. The hold
                       ends before the yield below so a waiting writer gets in. */
                    var readIt = await Task.Run(
                        () =>
                        {
                            using var readLock = duckDb.AcquireReadLock(cancellationToken);
                            if (IsKept(file)) return false;
                            Keep(file, ReadFooterAsync(connection, file.Path, cancellationToken).GetAwaiter().GetResult());
                            return true;
                        },
                        cancellationToken);
                    if (readIt) read++;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    AppLogger.Warn("ArchiveIdBounds", $"Could not read the footer of {file.Name} ({ex.GetType().Name}: {ex.Message}); the file is read whole");
                }

                await Task.Yield();
            }
        }
        catch (OperationCanceledException)
        {
            /* A stop or a fired token: the compare reads the footers it needs itself. */
        }
        catch (Exception ex)
        {
            AppLogger.Warn("ArchiveIdBounds", $"Could not read the archive footers ({ex.GetType().Name}: {ex.Message}); the files are read whole");
        }

        return read;
    }

    /// <summary>The ranges of <paramref name="path"/>'s row groups, in row group order: <c>parquet_metadata</c> reads the footer, no data page.</summary>
    private static async Task<IReadOnlyList<IdRange?>> ReadFooterAsync(DuckDB.NET.Data.DuckDBConnection connection, string path, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT stats_min_value, stats_max_value FROM parquet_metadata('{DuckDbInitializer.EscapeSqlPath(path)}') " +
                          $"WHERE path_in_schema = '{Column}' ORDER BY row_group_id";
        var groups = new List<IdRange?>();
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            groups.Add(Parse(reader.IsDBNull(0) ? null : reader.GetValue(0)?.ToString(), reader.IsDBNull(1) ? null : reader.GetValue(1)?.ToString()));
        }

        return groups;
    }

    /// <summary>A range from the footer's two statistics, or null when either is missing or is not a whole number.</summary>
    internal static IdRange? Parse(string? min, string? max) =>
        long.TryParse(min, NumberStyles.Integer, CultureInfo.InvariantCulture, out var lo)
        && long.TryParse(max, NumberStyles.Integer, CultureInfo.InvariantCulture, out var hi)
            ? new IdRange(lo, hi)
            : null;

    /// <summary>
    /// The files of <paramref name="files"/> that can hold a row whose id is in <paramref name="sortedIds"/> (ascending, distinct), in
    /// their order: those with a row group whose range holds an id, those with a row group of no statistics, and those with no ranges kept.
    /// No ids keep no file.
    /// </summary>
    internal static List<ArchiveFileStamp> FilesHoldingAny(IReadOnlyList<ArchiveFileStamp> files, IReadOnlyList<long> sortedIds) =>
        FilesHoldingAny(files, sortedIds, KeptGroups);

    /// <summary><see cref="FilesHoldingAny(IReadOnlyList{ArchiveFileStamp}, IReadOnlyList{long})"/> over the ranges <paramref name="groupsOf"/> gives (null for a file with none).</summary>
    internal static List<ArchiveFileStamp> FilesHoldingAny(
        IReadOnlyList<ArchiveFileStamp> files, IReadOnlyList<long> sortedIds, Func<ArchiveFileStamp, IReadOnlyList<IdRange?>?> groupsOf) =>
        files.Where(f => CanHoldAny(groupsOf(f), sortedIds)).ToList();

    /// <summary>Whether a file whose row groups have <paramref name="groups"/> can hold a row with an id of <paramref name="sortedIds"/>.</summary>
    internal static bool CanHoldAny(IReadOnlyList<IdRange?>? groups, IReadOnlyList<long> sortedIds)
    {
        if (sortedIds.Count == 0) return false;
        if (groups is null || groups.Count == 0) return true;
        foreach (var group in groups)
        {
            if (group is not { } range) return true;
            if (HoldsAny(sortedIds, range)) return true;
        }

        return false;
    }

    /// <summary>Whether an id of the ascending <paramref name="sortedIds"/> lies in <paramref name="range"/>: the first id at or past its minimum is at or before its maximum.</summary>
    private static bool HoldsAny(IReadOnlyList<long> sortedIds, IdRange range)
    {
        int low = 0, high = sortedIds.Count;
        while (low < high)
        {
            var mid = low + (high - low) / 2;
            if (sortedIds[mid] < range.Min) low = mid + 1;
            else high = mid;
        }

        return low < sortedIds.Count && sortedIds[low] <= range.Max;
    }
}
