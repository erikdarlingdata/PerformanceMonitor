/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// The relation one per-day Query Store text statement reads (#11245). <c>v_query_store_stats</c> binds every archive file per statement, so the by-key
/// text reads first locate the files that hold the keys with ONE statement over narrow columns, then each day's statement unions the hot table
/// with only those files. The per-day split bounds the memory of the wide text column (#5396).
/// A file's name is no bound on its rows' days and its time range is costly to read, so files are located by the keys. Nothing is cached between calls.
/// </summary>
internal static class QueryStoreTextFiles
{
    internal const string Table = "query_store_stats";

    /// <summary>Timing seam: false makes the text reads use the view as they did before #11245, so a harness times both in one process. True in the shipped app.</summary>
    internal static volatile bool Enabled = true;

    /// <summary>Test seam: when set, every text statement of the by-key read, and every locate statement, adds its SQL here. Null in the shipped app.</summary>
    internal static readonly AsyncLocal<List<string>?> Recorder = new();

    /// <summary>
    /// Fewest slices (one per UTC day and key chunk) that take the located-files path: the locate is one more statement over the archive,
    /// which pays off only when several per-day statements would each open every file (#11245).
    /// </summary>
    internal const int MinSlicesForLocate = 3;

    /// <summary>Most keys one locate statement carries.</summary>
    private const int LocateKeys = 2000;

    /// <summary>
    /// For each slice of keys (a time range and collection ids), the archive files that hold at least one of its rows, found with the text read's own filters.
    /// A slice no file holds is an empty list.
    /// </summary>
    internal static async Task<List<List<string>>> LocateAsync(
        LockedConnection connection, DuckDbInitializer store, int serverId, IReadOnlyList<(DateTime Min, DateTime Max, IReadOnlyList<long> Ids)> slices)
    {
        var located = slices.Select(_ => new HashSet<string>(StringComparer.OrdinalIgnoreCase)).ToList();
        var files = store.ArchiveParquetFiles(Table).Select(f => f.Path).ToList();
        if (files.Count == 0)
            return located.Select(_ => new List<string>()).ToList();

        for (var i = 0; i < slices.Count;)
        {
            var batch = new List<int>();
            var keys = 0;
            while (i < slices.Count && (batch.Count == 0 || keys + slices[i].Ids.Count <= LocateKeys))
            {
                batch.Add(i);
                keys += slices[i].Ids.Count;
                i++;
            }

            /* #13809: one time range and one id list for the batch. DuckDB cannot skip Parquet row groups on an OR of
               per-slice ranges, so it reads every file. The check below puts each row in its slice. */
            var wanted = batch.ToDictionary(n => n, n => slices[n].Ids.ToHashSet());
            using var command = connection.CreateCommand();
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            command.Parameters.Add(new DuckDBParameter { Value = batch.Min(n => slices[n].Min) });
            command.Parameters.Add(new DuckDBParameter { Value = batch.Max(n => slices[n].Max) });
            var ids = string.Join(",", batch.SelectMany(n => wanted[n]).Distinct().Select(id => id.ToString(CultureInfo.InvariantCulture)));

            command.CommandText = $@"
SELECT DISTINCT filename, collection_id, collection_time
FROM read_parquet([{string.Join(", ", files.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'"))}], union_by_name=true, filename=true)
WHERE server_id = $1
AND   collection_time >= $2
AND   collection_time <= $3
AND   collection_id IN ({ids})";
            Recorder.Value?.Add(command.CommandText);
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var file = reader.GetString(0).Replace('\\', '/');
                var id = reader.GetInt64(1);
                var time = reader.GetDateTime(2);
                foreach (var n in batch)
                {
                    if (time >= slices[n].Min && time <= slices[n].Max && wanted[n].Contains(id))
                        located[n].Add(file);
                }
            }
        }

        return located.Select(l => l.ToList()).ToList();
    }

    /// <summary>
    /// What a statement reads in place of <c>v_query_store_stats</c> for rows only <paramref name="files"/> hold: the hot source alone
    /// when there are none, else the hot source unioned with them, the view's own shape.
    /// </summary>
    internal static string SourceFor(string hot, IReadOnlyList<string> files)
    {
        if (files.Count == 0) return hot;
        var list = "[" + string.Join(", ", files.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'")) + "]";
        return $"(SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({list}, union_by_name=true))";
    }
}
