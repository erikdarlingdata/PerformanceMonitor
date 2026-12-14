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
/// The relation one per-day Query Store text statement reads (#11245). <c>v_query_store_stats</c> is the hot table unioned with a
/// glob over every archive file, so each statement binds every archive file, ~0.2 s a statement on a store with a few weeks of
/// files, to return a few rows. The by-key text reads run one statement per UTC day, so a call paid that fixed cost four times
/// or more, on every call. This finds which archive files hold the rows asked for with ONE statement over narrow columns
/// (<c>collection_id</c>, <c>collection_time</c> and the file name: the row groups the keys cannot be in are skipped by their
/// statistics, and no text is decoded), then each day's statement reads the hot table unioned with only the files that hold its
/// rows, the view's own shape (<c>SELECT * FROM hot UNION ALL BY NAME SELECT * FROM read_parquet(files, union_by_name=true)</c>,
/// no dedupe and no filter for this table). The per-day split stays, because it is what bounds the memory of the wide text column (#5396).
///
/// <para>A file's name is no bound (a file can hold rows from a day before the one its name carries), and a file's time range
/// is not cheap to read (DuckDB scans the column for a MIN and MAX, which costs more than the statements it would save on a store
/// with large files), so the files are located by the keys themselves, with the text statement's own filters. A file the keys are
/// not in could not have added a row to the day's statement, so the rows are the view's rows. Nothing is kept between calls, so a
/// rewritten or deleted file is seen by the next call.</para>
/// </summary>
internal static class QueryStoreTextFiles
{
    internal const string Table = "query_store_stats";

    /// <summary>Timing seam: false makes the text reads use the view as they did before #11245, so a harness times both in one process. True in the shipped app.</summary>
    internal static volatile bool Enabled = true;

    /// <summary>Test seam: when set, every text statement of the by-key read, and every locate statement, adds its SQL here. Null in the shipped app.</summary>
    internal static readonly AsyncLocal<List<string>?> Recorder = new();

    /// <summary>
    /// Fewest slices (one per UTC day and key chunk) that take the located-files path. The locate is one pass over every archive file
    /// whatever the slice count, and costs about as much as two per-day view statements, so it pays only from 3 slices. Below that the
    /// per-day statements read the view as they did before the locate (#11245).
    /// </summary>
    internal const int MinSlicesForLocate = 3;

    /// <summary>Most keys one locate statement carries.</summary>
    private const int LocateKeys = 2000;

    /// <summary>
    /// For each slice of keys (a time range and the collection ids asked for in it), the archive files that hold at least one of its
    /// rows, by the statement the text read itself runs: <c>server_id</c>, the ids and the time range. Files are returned as the
    /// directory listing names them. A slice no file holds is an empty list.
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

            using var command = connection.CreateCommand();
            command.Parameters.Add(new DuckDBParameter { Value = serverId });
            var branches = new List<string>();
            foreach (var n in batch)
            {
                command.Parameters.Add(new DuckDBParameter { Value = slices[n].Min });
                var min = "$" + command.Parameters.Count;
                command.Parameters.Add(new DuckDBParameter { Value = slices[n].Max });
                var max = "$" + command.Parameters.Count;
                branches.Add($"(collection_time >= {min} AND collection_time <= {max} AND collection_id IN ({string.Join(",", slices[n].Ids.Select(id => id.ToString(CultureInfo.InvariantCulture)))}))");
            }

            command.CommandText = $@"
SELECT DISTINCT filename, collection_id, collection_time
FROM read_parquet([{string.Join(", ", files.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'"))}], union_by_name=true, filename=true)
WHERE server_id = $1
AND   ({string.Join(" OR ", branches)})";
            Recorder.Value?.Add(command.CommandText);
            using var reader = await command.ExecuteReaderAsync();
            while (await reader.ReadAsync())
            {
                var file = reader.GetString(0).Replace('\\', '/');
                var id = reader.GetInt64(1);
                var time = reader.GetDateTime(2);
                foreach (var n in batch)
                {
                    if (time >= slices[n].Min && time <= slices[n].Max && slices[n].Ids.Contains(id))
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
