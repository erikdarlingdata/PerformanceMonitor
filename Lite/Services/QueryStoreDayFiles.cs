/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The day-sum files (#11484): for each closed UTC day of <c>first_execution_time</c>, one Parquet file with the plan sums of that day's
/// intervals, so a compare reads a day as one small file where it read the day's intervals. The key of an interval holds its
/// <c>first_execution_time</c>, so an interval is in exactly one day and a day's sums are the sums of its own intervals, whichever derived
/// files hold them. The rows are the ones <c>DayPartialSelectSql</c> gives for a day whose every row passes a window, so a reader merges
/// them with the sums of the days it read as intervals (<c>BucketPartial</c>, <c>MergeInto</c>).
///
/// <para><b>Where they live.</b> <c>archive/qs_plan_days/{yyyyMMdd}.{hash}.v1.parquet</c>, one file for each day, every server in it. Like
/// <see cref="QueryStoreDerivedFiles"/>' folder, the subfolder is in no view, no compaction batch, no retention pass, no import and no archive
/// listing: every one of them reads the archive's top level only.</para>
///
/// <para><b>The name is the validity check.</b> <c>hash</c> covers the names of every derived file that holds rows of the day, and those
/// names carry each source's length and write time. A source that changes, or a source that adds rows of the day, changes a derived file's
/// name, so the day's name no longer matches and <see cref="CurrentDays"/> does not list the file: nothing stale is read, and no path is
/// ever overwritten in place.</para>
///
/// <para><b>A source with no derived file.</b> It is unknown which days its rows are of, and a day's name made without it would look
/// current. While any source has no derived file, <see cref="CurrentDays"/> lists nothing and a pass writes nothing: a source's time range is
/// not known without reading it, and a source's file name is the time it was exported, not the time of its intervals.</para>
///
/// <para><b>One interval in two files.</b> A derived file holds the newest row of an interval in its own source, and one interval can be in
/// two sources. A day's build takes each interval's newest row over every derived file that holds the day, before it sums.</para>
///
/// <para><b>No store lock.</b> A build reads derived files on a private in-memory connection and takes one slot of the shared
/// <see cref="ArchiveReadLimiter"/> for each day, so collection and reads get in between days.</para>
/// </summary>
internal static class QueryStoreDayFiles
{
    /// <summary>The archive subfolder the day files live in.</summary>
    internal const string DirectoryName = "qs_plan_days";

    /// <summary>The format generation in every day file's name. A different format changes it, which orphans the old files.</summary>
    internal const string FormatVersion = "v1";

    /// <summary>The newest closed days a pass keeps files for: 14 days back for a compare, and a week-on-week compare's baseline.</summary>
    internal const int MaxDays = 22;

    /// <summary>
    /// The closed days a file built from the hot rows (#9994) is kept for: before <paramref name="today"/> and no more than <see cref="MaxDays"/> back.
    /// The sweep, the builder and the read's check for a day to build all use this one bound, so a day the sweep would delete is never built, and a
    /// hot row of a day past it (the backfill writes intervals back to the retention horizon) never triggers a build.
    /// </summary>
    internal static bool IsHotFileDay(DateOnly day, DateOnly today) => day < today && day >= today.AddDays(-MaxDays);

    internal const string TempSuffix = ".tmp";

    /// <summary>The rows in a row group of a day file: the derived files' size, so a day (about one group) is one footer.</summary>
    internal const int RowGroupSize = ParquetCompaction.SortedArchiveRowGroupSize;

    /// <summary>The memory limit of a day's private connection. A day's group count is one row per interval of that day.</summary>
    private const string BuildMemoryLimit = "1GB";

    /* One thread: a build runs beside the collectors and the UI on the user's machine. */
    private const int BuildThreads = 1;

    private const int HashChars = 16;

    /// <summary>What one <see cref="ReconcileAsync"/> pass did. <see cref="NotWritten"/> is the reason a pass wrote nothing because it could not tell which days the derived files hold.</summary>
    internal readonly record struct PassResult(int Built, int Swept, int Failed, long Rows, long SlowestMs, long Bytes, string? NotWritten);

    private sealed record DayPlan(DateOnly Day, string FileName, IReadOnlyList<string> DerivedPaths, string DerivedHash);

    /// <summary>One day file's rows for one server: how many, the earliest <c>last_execution_time</c> (NULL when any is), the latest, and the newest <c>collection_time</c>.</summary>
    internal readonly record struct DayBounds(long Rows, DateTime? MinLet, DateTime? MaxLet, DateTime? MaxCt)
    {
        /// <summary>True when every row of the day passes the window (the bucket path's closed test): no NULL <c>last_execution_time</c>, none before <paramref name="start"/>, none collected after <paramref name="end"/>.</summary>
        internal bool ClosedFor(DateTime start, DateTime end) =>
            Rows == 0 || (MinLet is { } min && min >= start && MaxCt is { } max && max <= end);

        /// <summary>True when no row of the day passes a window that starts at <paramref name="start"/>: none has a <c>last_execution_time</c> that late.</summary>
        internal bool OutsideOf(DateTime start) => Rows == 0 || (MaxLet is { } latest && latest < start);
    }

    /// <summary>
    /// The bounds of <paramref name="serverId"/>'s rows in the day file at <paramref name="path"/>, read on <paramref name="connection"/> with no store
    /// lock. Null when the file is gone (a pass swept it after the listing, quiet) or cannot be read (logged): its day is read as intervals.
    /// </summary>
    internal static async Task<DayBounds?> ReadBoundsAsync(DuckDBConnection connection, string path, int serverId, CancellationToken cancellationToken)
    {
        /* A pass swept the file after the listing: planned and quiet. */
        if (!File.Exists(path)) return null;
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"SELECT count(*)::BIGINT, CASE WHEN count(min_let) < count(*) THEN NULL ELSE min(min_let) END, max(max_let), max(max_ct)
FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path.Replace("\\", "/"))}')
WHERE server_id = $1";
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                return null;
            }

            return ReadBoundsRow(reader, 0);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException)
        {
            /* The file is there and cannot be read: the caller reads the day as intervals, and the log says why that day is slow. */
            AppLogger.Warn(nameof(QueryStoreDayFiles), $"Could not read the bounds of the day file {Path.GetFileName(path)}; a compare reads that day's intervals: {ex.Message}");
            return null;
        }
    }

    /// <summary>
    /// The bounds of <paramref name="serverId"/>'s rows in every day file of <paramref name="paths"/> (#11246), in the order of the paths: one read of
    /// all the files that exist, grouped by file name, where <see cref="ReadBoundsAsync(DuckDBConnection, string, int, CancellationToken)"/> reads each
    /// file by itself. A file with no row of the server has Rows = 0, as the single read gives it. A path with no file is null (quiet). When the one read
    /// throws (a pass swept a file after the existence check, or one file is corrupt) or names a file that was not asked for, each file is read by
    /// itself, so one bad file costs its own day only. <paramref name="oneRead"/> false is that per-file read, for a test.
    /// </summary>
    internal static async Task<DayBounds?[]> ReadBoundsAsync(
        DuckDBConnection connection, IReadOnlyList<string> paths, int serverId, CancellationToken cancellationToken, bool oneRead = true)
    {
        var bounds = new DayBounds?[paths.Count];
        var present = Enumerable.Range(0, paths.Count).Where(i => File.Exists(paths[i])).ToList();
        if (present.Count == 0)
        {
            return bounds;
        }

        if (oneRead)
        {
            try
            {
                /* DuckDB returns each file name as it was given, so the names are matched as the strings passed. */
                var byName = new Dictionary<string, int>(StringComparer.Ordinal);
                foreach (var i in present)
                {
                    byName[paths[i].Replace("\\", "/")] = i;
                }

                using var cmd = connection.CreateCommand();
                cmd.CommandText = $@"SELECT filename, count(*)::BIGINT, CASE WHEN count(min_let) < count(*) THEN NULL ELSE min(min_let) END, max(max_let), max(max_ct)
FROM read_parquet([{string.Join(", ", byName.Keys.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'"))}], filename = true)
WHERE server_id = $1
GROUP BY filename";
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                var read = new DayBounds?[paths.Count];
                using (var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        var index = byName.TryGetValue(reader.GetString(0), out var known)
                            ? known
                            : throw new InvalidOperationException("The day file read named a file that was not asked for.");
                        read[index] = ReadBoundsRow(reader, 1);
                    }
                }

                /* A file with no row of the server is not in the groups: its bounds are the empty file's, as the single read gives them. */
                foreach (var i in present)
                {
                    bounds[i] = read[i] ?? new DayBounds(0, null, null, null);
                }

                return bounds;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException or InvalidOperationException)
            {
                AppLogger.Info(nameof(QueryStoreDayFiles), $"One read of the day files' bounds failed, so each file is read by itself: {ex.Message}");
            }
        }

        foreach (var i in present)
        {
            bounds[i] = await ReadBoundsAsync(connection, paths[i], serverId, cancellationToken).ConfigureAwait(false);
        }

        return bounds;
    }

    private static DayBounds ReadBoundsRow(System.Data.Common.DbDataReader r, int first)
    {
        static DateTime? T(System.Data.Common.DbDataReader r, int i) => r.IsDBNull(i) ? null : Convert.ToDateTime(r.GetValue(i), CultureInfo.InvariantCulture);
        return new DayBounds(Convert.ToInt64(r.GetValue(first), CultureInfo.InvariantCulture), T(r, first + 1), T(r, first + 2), T(r, first + 3));
    }

    /// <summary>The folder the day files of <paramref name="archivePath"/> live in.</summary>
    internal static string FolderFor(string archivePath) => Path.Combine(archivePath, DirectoryName);

    /// <summary>
    /// The days that have a day file whose name matches the archive's derived files now, newest first, with the file's path. Empty while a
    /// source has no derived file or a derived file has no kept day map (<see cref="QueryStoreDayMap"/>): it is then unknown which days the
    /// missing piece holds, and a day's name made without it would look current. A day file with any other name is not listed.
    /// <paramref name="hotFingerprints"/> (#9994) are the days the hot table holds Regular rows of, each with the fingerprint of those rows
    /// (<see cref="QueryStoreHotDayFiles"/>): such a day is listed under the name that carries its fingerprint only, so a file built before its
    /// hot rows changed, or a file built from the derived files alone, is never listed for it. A day with no hot row keeps the name it always had.
    /// </summary>
    internal static IReadOnlyList<(DateOnly Day, string Path)> CurrentDays(string archivePath, IReadOnlyDictionary<DateOnly, string>? hotFingerprints = null)
    {
        var (derived, missing) = ListDerived(archivePath);
        var (days, unknown) = PlanDays(derived, missing, hotFingerprints);
        if (unknown is not null)
        {
            return [];
        }

        var folder = FolderFor(archivePath);
        var current = new List<(DateOnly Day, string Path)>();
        foreach (var day in days)
        {
            var path = Path.Combine(folder, day.FileName);
            if (File.Exists(path))
            {
                current.Add((day.Day, path));
            }
        }

        return current;
    }

    /// <summary>The derived file of every source that has one, and how many sources have none.</summary>
    private static (List<string> Derived, int Missing) ListDerived(string archivePath)
    {
        var folder = QueryStoreDerivedFiles.FolderFor(archivePath);
        var derived = new List<string>();
        var missing = 0;
        foreach (var source in QueryStoreDerivedFiles.SourceFiles(archivePath))
        {
            var name = QueryStoreDerivedFiles.DerivedNameFor(source);
            var path = name is null ? null : Path.Combine(folder, name);
            if (path is not null && File.Exists(path))
            {
                derived.Add(path);
            }
            else
            {
                missing++;
            }
        }

        return (derived, missing);
    }

    /// <summary>
    /// Each day any derived file holds Regular rows of, newest first, with the derived files that hold it and the name its file has while those
    /// are the files they are now. <c>Unknown</c> is the reason the days cannot be told, and the list is then empty.
    /// </summary>
    private static (List<DayPlan> Days, string? Unknown) PlanDays(List<string> derived, int missing, IReadOnlyDictionary<DateOnly, string>? hotFingerprints = null)
    {
        if (missing > 0)
        {
            return ([], string.Create(CultureInfo.InvariantCulture, $"{missing} source(s) have no derived file"));
        }

        var holders = new Dictionary<DateOnly, List<string>>();
        foreach (var path in derived)
        {
            if (QueryStoreDayMap.TryGet(path) is not { } map)
            {
                return ([], "a derived file has no day map");
            }

            foreach (var day in map.Entries.Where(e => e.Hour is not null && e.Rows > 0).Select(e => DateOnly.FromDateTime(e.Hour!.Value)).Distinct())
            {
                if (!holders.TryGetValue(day, out var list))
                {
                    holders[day] = list = [];
                }

                list.Add(path);
            }
        }

        /* A day only the hot table holds has no derived file: its name is made of the hash of no files and its fingerprint (#9994). */
        var days = holders.Keys
            .Union(hotFingerprints?.Keys ?? Enumerable.Empty<DateOnly>())
            .OrderByDescending(d => d)
            .Select(day =>
            {
                var paths = holders.TryGetValue(day, out var held) ? held.OrderBy(p => Path.GetFileName(p), StringComparer.Ordinal).ToList() : [];
                string? fingerprint = null;
                hotFingerprints?.TryGetValue(day, out fingerprint);
                return new DayPlan(day, NameFor(day, paths, fingerprint), paths, HashOf(paths));
            })
            .ToList();
        return (days, null);
    }

    /// <summary>The newest closed days a start checks for a file: an upgrade leaves all of them without one.</summary>
    internal const int StartupCheckedDays = 3;

    /// <summary>
    /// True when one of the newest <see cref="StartupCheckedDays"/> closed days (before <paramref name="today"/>, UTC) holds rows and has no file under its
    /// current name (#11484). False while it cannot tell which days the derived files hold. Reads no file: it needs the day maps kept.
    /// </summary>
    internal static bool NewestClosedDayHasNoFile(string archivePath, DateOnly? today = null)
    {
        var (derived, missing) = ListDerived(archivePath);
        var (days, unknown) = PlanDays(derived, missing);
        if (unknown is not null)
        {
            return false;
        }

        var folder = FolderFor(archivePath);
        var limit = today ?? DateOnly.FromDateTime(DateTime.UtcNow);
        return days.Where(d => d.Day < limit).Take(StartupCheckedDays).Any(d => !File.Exists(Path.Combine(folder, d.FileName)));
    }

    private static string HashOf(IEnumerable<string> derivedPaths) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\n', derivedPaths.Select(p => Path.GetFileName(p))))))[..HashChars];

    /// <summary>The name of a day's file: <c>{day}.{derived hash}.v1.parquet</c>, and with a hot fingerprint <c>{day}.{derived hash}.{fingerprint}.v1.parquet</c> (#9994).</summary>
    internal static string NameFor(DateOnly day, IEnumerable<string> derivedPaths, string? hotFingerprint = null) =>
        hotFingerprint is null
            ? string.Create(CultureInfo.InvariantCulture, $"{day:yyyyMMdd}.{HashOf(derivedPaths)}.{FormatVersion}.parquet")
            : string.Create(CultureInfo.InvariantCulture, $"{day:yyyyMMdd}.{HashOf(derivedPaths)}.{hotFingerprint}.{FormatVersion}.parquet");

    /// <summary>The day, derived hash and hot fingerprint (null for a plain name) a day file's name carries, null for a name of no format.</summary>
    private static (DateOnly Day, string DerivedHash, string? HotFingerprint)? ParseName(string fileName)
    {
        var parts = fileName.Split('.');
        if (parts.Length is not (4 or 5) || parts[^1] != "parquet" || parts[^2] != FormatVersion || DayOfFile(fileName) is not { } day) return null;
        return (day, parts[1], parts.Length == 5 ? parts[2] : null);
    }

    private static DateOnly? DayOfFile(string fileName) =>
        fileName.Length >= 8 && DateOnly.TryParseExact(fileName[..8], "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var day) ? day : null;

    /// <summary>
    /// Makes the day files match the derived files: builds the file of each of the newest <see cref="MaxDays"/> closed days (before
    /// <paramref name="today"/>, UTC) that has none under its current name, newest day first, and sweeps the files no current name matches. Call it
    /// under the derived files' folder gate, after they are current (<see cref="QueryStoreDerivedFiles.ReconcileAsync"/> does): a second pass
    /// would sweep the first one's in-flight temp. A day whose file name is current is skipped. A day's old file is deleted once its new file
    /// is in place, and a failed day is logged once and leaves no temp, so the next pass tries it again. It never throws but for a cancellation,
    /// which it takes between days. <paramref name="beforeMoveForTests"/> (tests only) is called with the temp path after a day's build wrote
    /// it and before it moves to its final name.
    /// </summary>
    internal static async Task<PassResult> ReconcileAsync(
        string archivePath, ILogger? logger, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null,
        DateOnly? today = null, Action<string>? beforeMoveForTests = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);
        try
        {
            return await RunPassAsync(archivePath, logger, limiter ?? ArchiveReadLimiter.Shared,
                today ?? DateOnly.FromDateTime(DateTime.UtcNow), beforeMoveForTests, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not ArchiveService.SimulatedKillException)
        {
            logger?.LogWarning(ex, "Query Store day files could not be reconciled; the next pass retries");
            return new PassResult(0, 0, 0, 0, 0, 0, ex.GetType().Name);
        }
    }

    private static async Task<PassResult> RunPassAsync(
        string archivePath, ILogger? logger, ArchiveReadLimiter limiter, DateOnly today, Action<string>? beforeMoveForTests, CancellationToken cancellationToken)
    {
        var watch = Stopwatch.StartNew();
        var (derived, missing) = ListDerived(archivePath);
        if (missing == 0)
        {
            await QueryStoreDayMap.EnsureAsync(derived, cancellationToken, limiter).ConfigureAwait(false);
        }

        var (days, unknown) = PlanDays(derived, missing);
        if (unknown is not null)
        {
            logger?.LogInformation("Query Store day files: none written, {Reason}", unknown);
            return new PassResult(0, 0, 0, 0, 0, 0, unknown);
        }

        var folder = FolderFor(archivePath);
        var candidates = days.Where(d => d.Day < today).Take(MaxDays).ToList();
        var built = 0;
        var failed = 0;
        long rows = 0;
        long slowest = 0;
        foreach (var day in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var finalPath = Path.Combine(folder, day.FileName);
            if (File.Exists(finalPath))
            {
                continue;
            }

            try
            {
                using var slot = await limiter.EnterAsync(cancellationToken).ConfigureAwait(false);
                var dayWatch = Stopwatch.StartNew();
                var dayRows = await Task.Run(() => BuildDay(archivePath, day, finalPath, beforeMoveForTests), cancellationToken).ConfigureAwait(false);
                slowest = Math.Max(slowest, dayWatch.ElapsedMilliseconds);
                rows += dayRows;
                built++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not ArchiveService.SimulatedKillException)
            {
                failed++;
                logger?.LogWarning(ex, "Could not build the day file {File}; a compare reads that day's intervals until the next pass builds it", day.FileName);
                continue;
            }

            /* The day's old file goes once its replacement is in place, so a day never has no file for want of a delete order. */
            DeleteFiles(folder, logger, name => ParseName(name) is { HotFingerprint: null } parsed && parsed.Day == day.Day && !string.Equals(name, day.FileName, StringComparison.OrdinalIgnoreCase));
        }

        var swept = Sweep(folder, candidates, days, today, logger);
        var bytes = candidates
            .Select(d => new FileInfo(Path.Combine(folder, d.FileName)))
            .Where(f => f.Exists)
            .Sum(f => f.Length);
        if (built > 0 || swept > 0)
        {
            logger?.LogInformation(
                "Query Store day files: built {Built} day(s), {Rows} rows, slowest day {Slowest} ms, {Bytes} bytes on disk, removed {Swept}, failed {Failed} in {Elapsed} ms",
                built, rows, slowest, bytes, swept, failed, watch.ElapsedMilliseconds);
        }

        return new PassResult(built, swept, failed, rows, slowest, bytes, null);
    }

    /// <summary>
    /// Deletes every file of the folder no candidate day names: a temp a crash left, a day outside the newest <see cref="MaxDays"/>, a day
    /// with no rows now, a file of another format. A candidate day's old file stays while its current file is not in place (its build failed),
    /// so the sweep never leaves a day with less than it had.
    /// </summary>
    private static int Sweep(string folder, List<DayPlan> candidates, List<DayPlan> allDays, DateOnly today, ILogger? logger)
    {
        var byDay = candidates.ToDictionary(c => c.Day);
        var hashOfDay = allDays.ToDictionary(d => d.Day, d => d.DerivedHash);
        var emptyHash = HashOf([]);
        return DeleteFiles(folder, logger, name =>
        {
            if (name.EndsWith(TempSuffix, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            /* #9994: a file built from hot rows stays while the derived files that hold its day are the ones it was built with (a day only the hot
               table holds has none) and its day is a closed day in range. The pass does not know the hot table's rows, so a file whose fingerprint
               no longer matches stays until the builder replaces it or the derived files change, and a read never lists it. */
            if (ParseName(name) is { HotFingerprint: not null } hot)
            {
                return !IsHotFileDay(hot.Day, today) || hot.DerivedHash != hashOfDay.GetValueOrDefault(hot.Day, emptyHash);
            }

            if (DayOfFile(name) is not { } day || !byDay.TryGetValue(day, out var plan))
            {
                return true;
            }

            return !string.Equals(name, plan.FileName, StringComparison.OrdinalIgnoreCase) && File.Exists(Path.Combine(folder, plan.FileName));
        });
    }

    /// <summary>
    /// The name of the file of a day the hot table holds rows of (#9994), and the derived files that hold the day (none for a day only the hot
    /// table holds). Null while the derived files cannot be told: a source has no derived file, or a derived file has no kept day map.
    /// </summary>
    internal static (string FileName, IReadOnlyList<string> DerivedPaths)? PlanHotDay(string archivePath, DateOnly day, string fingerprint)
    {
        var (derived, missing) = ListDerived(archivePath);
        var (days, unknown) = PlanDays(derived, missing, new Dictionary<DateOnly, string> { [day] = fingerprint });
        if (unknown is not null) return null;
        var plan = days.First(d => d.Day == day);
        return (plan.FileName, plan.DerivedPaths);
    }

    /// <summary>
    /// Why a file named <paramref name="newName"/> is built for a hot day (#9994): none exists for the day, or the file it has carries another name,
    /// and the name says which part moved (the derived files that hold the day, or the fingerprint of its hot rows). Read before the old file is deleted.
    /// </summary>
    internal static string HotBuildReason(string archivePath, DateOnly day, string newName)
    {
        var folder = FolderFor(archivePath);
        if (!Directory.Exists(folder) || ParseName(newName) is not { } wanted) return "no file for the day";
        var old = Directory.EnumerateFiles(folder)
            .Select(f => ParseName(Path.GetFileName(f)))
            .FirstOrDefault(p => p is { HotFingerprint: not null } parsed && parsed.Day == day);
        if (old is not { } had) return "no file for the day";
        var changed = new List<string>();
        if (had.DerivedHash != wanted.DerivedHash) changed.Add("the derived files that hold the day changed");
        if (had.HotFingerprint != wanted.HotFingerprint) changed.Add("the day's hot rows changed");
        return "stale, " + string.Join(" and ", changed);
    }

    /// <summary>Deletes the files of <paramref name="day"/> built from hot rows under a name other than <paramref name="keepName"/>: a fingerprint that no longer matches, or derived files that changed.</summary>
    internal static void DeleteOtherHotFiles(string archivePath, DateOnly day, string keepName, ILogger? logger) =>
        DeleteFiles(FolderFor(archivePath), logger, name =>
            ParseName(name) is { HotFingerprint: not null } parsed && parsed.Day == day && !string.Equals(name, keepName, StringComparison.OrdinalIgnoreCase));

    private static int DeleteFiles(string folder, ILogger? logger, Func<string, bool> delete)
    {
        if (!Directory.Exists(folder))
        {
            return 0;
        }

        var deleted = 0;
        foreach (var file in Directory.EnumerateFiles(folder))
        {
            if (!delete(Path.GetFileName(file)))
            {
                continue;
            }

            try
            {
                File.Delete(file);
                deleted++;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                logger?.LogWarning(ex, "Could not delete the day file {File}; the next pass retries", file);
            }
        }

        return deleted;
    }

    /* Writes the day's rows to "<final>.tmp", then moves the temp to the final name. A reader lists the final names only, so it never sees a
       half-written file. Returns the rows written. */
    private static long BuildDay(string archivePath, DayPlan day, string finalPath, Action<string>? beforeMoveForTests)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(finalPath)!);
        var tempPath = finalPath + TempSuffix;
        long rows;
        try
        {
            using var con = new DuckDBConnection("DataSource=:memory:");
            con.Open();

            var spillDir = Path.Combine(archivePath, "duckdb_tmp");
            Directory.CreateDirectory(spillDir);
            using (var pragma = con.CreateCommand())
            {
                pragma.CommandText = ParquetCompaction.BuildPragma(BuildMemoryLimit, BuildThreads, spillDir.Replace("\\", "/"));
                pragma.ExecuteNonQuery();
            }

            using (var cmd = con.CreateCommand())
            {
                cmd.CommandText = BuildCopySql(day.Day, day.DerivedPaths, tempPath);
                cmd.ExecuteNonQuery();
            }

            /* The rows written, from the file's own footer: the COPY's own result row is not what ExecuteScalar returns. */
            using var count = con.CreateCommand();
            count.CommandText = $"SELECT count(*)::BIGINT FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(tempPath.Replace("\\", "/"))}')";
            rows = Convert.ToInt64(count.ExecuteScalar(), CultureInfo.InvariantCulture);
        }
        catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
        {
            TryDelete(tempPath);
            throw;
        }

        try
        {
            beforeMoveForTests?.Invoke(tempPath);
            File.Move(tempPath, finalPath, overwrite: false);
        }
        catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
        {
            TryDelete(tempPath);
            throw;
        }

        return rows;
    }

    private static void TryDelete(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* The next pass sweeps it: a temp is no candidate's name. */
        }
    }

    /// <summary>
    /// The COPY that writes one day's rows to <paramref name="outputPath"/>. The inner step takes each interval's newest Regular row over
    /// every file in <paramref name="derivedPaths"/> (the struct max of <see cref="QueryStoreIntervalNewestSql.NewestIntervalRowSql"/>, the
    /// order of the keyed read, over the derived files' own newest rows) and its bounds (the earliest <c>last_execution_time</c> of its rows,
    /// NULL when any is NULL, and the newest). The filters are the ones of the read by day (Regular, a database and a query id). The outer step
    /// sums each plan key, the grain of <c>DayPartialSelectSql</c> with <c>server_id</c> in front: <c>execs</c> to <c>rc_num</c> are its columns
    /// under the names of its merge table, <c>min_let</c> is NULL when any interval's is, <c>max_let</c> is the newest <c>last_execution_time</c>
    /// of any row and <c>max_ct</c> the newest <c>collection_time</c>. The rows are sorted by server, database and query id.
    /// </summary>
    internal static string BuildCopySql(DateOnly day, IReadOnlyList<string> derivedPaths, string outputPath) =>
        BuildCopySql(day, $"read_parquet([{DerivedFileList(derivedPaths)}])", outputPath);

    internal static string DerivedFileList(IReadOnlyList<string> derivedPaths) =>
        string.Join(", ", derivedPaths.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p.Replace("\\", "/"))}'"));

    /// <summary>
    /// <see cref="BuildCopySql(DateOnly, IReadOnlyList{string}, string)"/> over any source of newest-row rows: <paramref name="sourceSql"/> is a table
    /// expression with the key and payload columns, <c>execution_type_desc</c> and the interval bounds <c>min_let</c> and <c>max_let</c> (#9994).
    /// </summary>
    internal static string BuildCopySql(DateOnly day, string sourceSql, string outputPath)
    {
        var from = day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + " 00:00:00";
        var to = day.AddDays(1).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + " 00:00:00";
        return $@"COPY (
SELECT server_id, database_name, query_id, w.query_hash AS query_hash, plan_id, replica_role, w.query_plan_hash AS query_plan_hash,
       SUM(w.execution_count)::BIGINT AS execs,
       SUM(w.avg_cpu_time_us * w.execution_count)::DOUBLE AS cpu_num,
       SUM(w.avg_duration_us * w.execution_count)::DOUBLE AS dur_num,
       MAX(w.last_execution_time) AS last_exec,
       bool_or(w.is_forced_plan) AS forced,
       MAX(w.force_failure_count)::BIGINT AS fail,
       MAX(w.collection_id)::BIGINT AS text_id,
       COUNT(w.avg_rowcount)::BIGINT AS rc_count,
       COUNT(*)::BIGINT AS n,
       SUM(w.avg_rowcount * w.execution_count)::DOUBLE AS rc_num,
       CASE WHEN count(iv_min_let) < count(*) THEN NULL ELSE min(iv_min_let) END AS min_let,
       max(iv_max_let) AS max_let,
       max(w.collection_time) AS max_ct
FROM
(
    SELECT server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
           max({QueryStoreIntervalNewestSql.NewestIntervalRowSql}) AS w,
           CASE WHEN count(min_let) < count(*) THEN NULL ELSE min(min_let) END AS iv_min_let,
           max(max_let) AS iv_max_let
    FROM {sourceSql}
    WHERE execution_type_desc = 'Regular'
    AND   database_name IS NOT NULL
    AND   query_id IS NOT NULL
    AND   first_execution_time >= TIMESTAMP '{from}'
    AND   first_execution_time <  TIMESTAMP '{to}'
    GROUP BY server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time
)
GROUP BY server_id, database_name, query_id, plan_id, replica_role, w.query_hash, w.query_plan_hash
ORDER BY server_id, database_name, query_id
) TO '{DuckDbInitializer.EscapeSqlPath(outputPath.Replace("\\", "/"))}' ({ParquetCompaction.BuildArchiveCopyOptions(RowGroupSize)})";
    }
}
