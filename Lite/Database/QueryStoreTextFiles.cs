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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The relation one per-day Query Store text statement reads (#11245). <c>v_query_store_stats</c> is the hot table unioned with a
/// glob over every archive file, so each statement opens every file's footer, ~0.2 s a statement on a store with a few weeks of
/// files, to return a few rows. The by-key text reads run one statement per UTC day, so a call paid that fixed cost four times
/// or more, on every call. This builds the same union over only the archive files whose <c>collection_time</c> range can hold the
/// day: the view's own definition (<c>SELECT * FROM hot UNION ALL BY NAME SELECT * FROM read_parquet(files, union_by_name=true)</c>,
/// no dedupe and no filter for this table), so a row it names is a row the view has. The per-day split stays, because it is what
/// bounds the memory of the wide text column (#5396).
///
/// <para>A file's name is no bound (a file can hold rows from a day before the one its name carries), so the bounds are the
/// file's own, read from its row-group statistics and kept for the process by path, length and write time: a rewritten file reads
/// fresh bounds, and a deleted file is not in the directory listing, so it is not read.</para>
/// </summary>
internal static class QueryStoreTextFiles
{
    internal const string Table = "query_store_stats";

    /// <summary>One archive file and the range of its collection_time. A file with no row holds no range and no day.</summary>
    internal readonly record struct FileRange(string Path, DateTime? Min, DateTime? Max);

    private static readonly ConcurrentDictionary<string, (long Length, long Written, DateTime? Min, DateTime? Max)> s_bounds = new(StringComparer.OrdinalIgnoreCase);

    private const int MaxKeptBounds = 4096;

    /// <summary>Most files one bounds statement reads.</summary>
    private const int BoundsChunk = 64;

    /// <summary>Timing seam: false makes the text reads use the view as they did before #11245, so a harness times both in one process. True in the shipped app.</summary>
    internal static volatile bool Enabled = true;

    /// <summary>Timing seam: forgets the kept ranges, as a fresh process has none.</summary>
    internal static void ClearRanges() => s_bounds.Clear();

    /// <summary>Test seam: when set, every text statement of the by-key and window reads adds its SQL here. Null in the shipped app.</summary>
    internal static readonly AsyncLocal<List<string>?> Recorder = new();

    /// <summary>The raw archive files the view reads right now with their collection_time ranges. Throws when a bounds read fails: the caller reads the view.</summary>
    internal static async Task<List<FileRange>> RangesAsync(LockedConnection connection, DuckDbInitializer store)
    {
        var result = new List<FileRange>();
        var missing = new List<ArchiveFileStamp>();
        foreach (var file in store.ArchiveParquetFiles(Table))
        {
            if (s_bounds.TryGetValue(file.Path, out var kept) && kept.Length == file.Length && kept.Written == file.LastWriteTicks)
                result.Add(new FileRange(file.Path, kept.Min, kept.Max));
            else
                missing.Add(file);
        }

        for (var i = 0; i < missing.Count; i += BoundsChunk)
        {
            var slice = missing.Skip(i).Take(BoundsChunk).ToList();
            using var command = connection.CreateCommand();
            /* Footer statistics answer a bare MIN and MAX of one column, so no row is decoded. */
            command.CommandText = string.Join("\nUNION ALL\n", slice.Select((f, n) =>
                $"SELECT {n} AS n, CAST(min(collection_time) AS TIMESTAMP), CAST(max(collection_time) AS TIMESTAMP) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(f.Path)}')"));
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var file = slice[reader.GetInt32(0)];
                var min = reader.IsDBNull(1) ? (DateTime?)null : reader.GetDateTime(1);
                var max = reader.IsDBNull(2) ? (DateTime?)null : reader.GetDateTime(2);
                if (s_bounds.Count >= MaxKeptBounds) s_bounds.Clear();
                s_bounds[file.Path] = (file.Length, file.LastWriteTicks, min, max);
                result.Add(new FileRange(file.Path, min, max));
            }
        }

        return result;
    }

    /// <summary>
    /// What a statement reads in place of <c>v_query_store_stats</c> for rows collected in [<paramref name="from"/>, <paramref name="to"/>]
    /// (both inclusive, so a caller whose own bound is exclusive still gets every file that can hold a row): the hot source alone when no
    /// file can hold one, else the hot source unioned with the files that can, the view's own shape.
    /// </summary>
    internal static string SourceFor(string hot, IReadOnlyList<FileRange> files, DateTime from, DateTime to)
    {
        var overlapping = files.Where(f => f.Min is { } min && f.Max is { } max && min <= to && max >= from).Select(f => f.Path).ToList();
        if (overlapping.Count == 0) return hot;
        var list = "[" + string.Join(", ", overlapping.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'")) + "]";
        return $"(SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({list}, union_by_name=true))";
    }
}
