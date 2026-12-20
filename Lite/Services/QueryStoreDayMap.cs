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
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Which servers and which UTC hours of <c>first_execution_time</c> each derived newest-row file holds (#11484), with the count of its
/// Regular rows for each. A derived file never changes once written, so its map is read once for each path, length and write time, by one
/// narrow read of the file, and kept beside the file's bounds (<c>QueryStoreReducedSource.KeepBoundsOf</c>): a build keeps it as it
/// keeps the bounds, and the startup warm reads the rest. The compare's read by day names the files a hold must open from it and prices a
/// hold from its counts. The map holds no read logic: it answers what a file holds, and a day is the sum of its 24 hours.
///
/// <para>The key of an interval holds its <c>first_execution_time</c>, so an interval is in exactly one hour and one day. A row with no
/// <c>first_execution_time</c> has an entry of its own (<see cref="Entry.Hour"/> null).</para>
/// </summary>
internal static class QueryStoreDayMap
{
    /// <summary>
    /// One server's Regular rows of one hour in one file. <see cref="Hour"/> is null for the rows with no <c>first_execution_time</c>. <see cref="MaxLet"/>
    /// is the newest <c>last_execution_time</c> of those rows, null when none has one (#11246): a day whose rows all end before a window's start passes
    /// no row of it.
    /// </summary>
    internal readonly record struct Entry(int ServerId, DateTime? Hour, long Rows, DateTime? MaxLet = null);

    /// <summary>What one derived file holds.</summary>
    internal sealed class FileDays
    {
        internal FileDays(IReadOnlyList<Entry> entries) => Entries = entries;

        internal IReadOnlyList<Entry> Entries { get; }

        /// <summary>
        /// The Regular rows the file holds for <paramref name="serverId"/> whose hour is in [<paramref name="from"/>, <paramref name="to"/>) (a null bound is
        /// open) when <paramref name="timed"/> is true, plus those with no hour when <paramref name="withNoHour"/> is true.
        /// </summary>
        internal long RowsIn(int serverId, bool timed, DateTime? from, DateTime? to, bool withNoHour) =>
            Entries.Where(e => e.ServerId == serverId && Matches(e, timed, from, to, withNoHour)).Sum(e => e.Rows);

        /// <summary>
        /// True when the file holds a Regular row of <paramref name="serverId"/> in the range (<see cref="RowsIn"/>). An hour <paramref name="skipHour"/>
        /// names (a day the read takes from its day file) does not count.
        /// </summary>
        internal bool HoldsAny(int serverId, bool timed, DateTime? from, DateTime? to, bool withNoHour, Func<DateTime, bool>? skipHour = null) =>
            Entries.Any(e => e.ServerId == serverId && e.Rows > 0 && Matches(e, timed, from, to, withNoHour) && !(e.Hour is { } h && skipHour?.Invoke(h) == true));

        private static bool Matches(Entry e, bool timed, DateTime? from, DateTime? to, bool withNoHour) =>
            e.Hour is { } hour ? timed && (from is null || hour >= from) && (to is null || hour < to) : withNoHour;
    }

    private const int MaxKeptFiles = 4096;

    private static readonly ConcurrentDictionary<string, (long Length, DateTime Written, FileDays Days)> s_kept = new(StringComparer.OrdinalIgnoreCase);

    private static string Slashed(string path) => path.Replace('\\', '/');

    /// <summary>The map kept for <paramref name="path"/> at its current length and write time, or null when none is kept.</summary>
    internal static FileDays? TryGet(string path)
    {
        var info = new FileInfo(path);
        return s_kept.TryGetValue(Slashed(path), out var kept) && kept.Length == info.Length && kept.Written == info.LastWriteTimeUtc ? kept.Days : null;
    }

    /// <summary>Whether the map of <paramref name="path"/> is kept for its current length and write time.</summary>
    internal static bool IsKept(string path) => TryGet(path) is not null;

    /// <summary>
    /// Reads the map of the derived file at <paramref name="path"/> and keeps it under the file's current length and write time. <paramref name="readPath"/>
    /// is the file to read when it is not yet at <paramref name="path"/> (a build reads its temp file before it moves it into place, and a move keeps the
    /// length and write time).
    /// </summary>
    internal static void KeepDaysOf(DuckDBConnection connection, string path, string? readPath = null)
    {
        var info = new FileInfo(readPath ?? path);
        var length = info.Length;
        var written = info.LastWriteTimeUtc;
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"SELECT server_id, date_trunc('hour', first_execution_time) AS hour, count(*)::BIGINT, max(last_execution_time)
FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(Slashed(readPath ?? path))}')
WHERE execution_type_desc = 'Regular'
GROUP BY server_id, hour";
        var entries = new List<Entry>();
        using (var reader = cmd.ExecuteReader())
        {
            while (reader.Read())
            {
                entries.Add(new Entry(
                    Convert.ToInt32(reader.GetValue(0)),
                    reader.IsDBNull(1) ? null : Convert.ToDateTime(reader.GetValue(1)),
                    Convert.ToInt64(reader.GetValue(2)),
                    reader.IsDBNull(3) ? null : Convert.ToDateTime(reader.GetValue(3))));
            }
        }

        if (s_kept.Count >= MaxKeptFiles) s_kept.Clear();
        s_kept[Slashed(path)] = (length, written, new FileDays(entries));
    }

    /// <summary>
    /// Reads the map of every file in <paramref name="paths"/> that has none kept, one file at a time on one private connection with no store lock,
    /// and a slot of <paramref name="limiter"/> for each (the start-up footer warm takes a slot too, and also the read lock for each footer). A file that vanishes or is replaced under the read is skipped:
    /// the caller sees it unkept. Returns the files read.
    /// </summary>
    internal static async System.Threading.Tasks.Task<int> EnsureAsync(
        IEnumerable<string> paths, System.Threading.CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null)
    {
        var files = paths.Where(p => !IsKept(p)).ToList();
        if (files.Count == 0) return 0;
        var read = 0;
        using var con = new DuckDBConnection("DataSource=:memory:");
        con.Open();
        using (var pragma = con.CreateCommand())
        {
            pragma.CommandText = "SET threads = 1";
            pragma.ExecuteNonQuery();
        }

        foreach (var file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken).ConfigureAwait(false);
                await System.Threading.Tasks.Task.Run(() => KeepDaysOf(con, file), cancellationToken).ConfigureAwait(false);
                read++;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException)
            {
                /* The file is gone or replaced: the caller finds its map unkept. */
            }
        }

        return read;
    }
}
