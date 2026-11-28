/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>
/// What the PLAN_REGRESSION cost statement reads in place of <c>v_query_store_stats</c> (#9994 part 2): the newest row of every Query
/// Store interval, plus the raw rows of the intervals the window cuts through, so the statement does not read and group every raw row of
/// its window. It is built per batch, in one read transaction on the batch's connection (<see cref="RunAsync{T}"/>: BEGIN, the
/// pre-queries here, the statement, COMMIT), so the pre-queries and the statement see one snapshot.
///
/// <para><b>One rule for the hot store and for every archive file</b> (<see cref="QueryStoreIntervalNewestSql"/>). Each newest row carries
/// bounds over its interval's rows. For a window (S, E) an interval is exact when every row passes the statement's filter
/// (<c>min_let &gt;= S AND newest collection_time &lt;= E</c>) or none does (<c>max_let &lt; S OR first_ct &gt; E</c>); any other interval
/// straddles the window. The source is every newest row (the hot table's, the pending rows not yet merged into it, and the derived
/// files' of the archive), plus the raw rows of the straddling intervals. All of them are real rows, so the statement's own filter and its
/// newest-row aggregate give the answer the full read gives, and a row held twice is harmless (the aggregate is a max).</para>
///
/// <para>A store that is not ready, or whose <c>query_store_stats</c> write path bypasses the pending table (no digest columns, see
/// <see cref="TextDimensionWriter.WritePlan.Plain"/>), reads its hot part raw. An archive file with no derived file that matches its
/// current length and write time is read raw. Both cost time, never rows.</para>
/// </summary>
internal sealed class QueryStoreReducedSource
{
    /// <summary>One window the statement filters on: <c>last_execution_time &gt;= Start AND collection_time &lt;= End</c>.</summary>
    internal readonly record struct Window(DateTime Start, DateTime End);

    private const string Regular = "execution_type_desc = 'Regular'";

    /* The columns the cost statement reads, the same in every branch of the source. */
    private static readonly string Columns = string.Join(", ",
        QueryStoreIntervalNewestSql.KeyColumns
            .Concat(["execution_type_desc"])
            .Concat(QueryStoreIntervalNewestSql.PayloadColumns));

    private static readonly string Keys = string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns);

    private readonly IReadOnlyList<Window> _windows;
    private readonly bool _ready;
    private readonly bool _hotOnly;
    private readonly IReadOnlyList<DateTime?> _lowestFirst;
    private readonly IReadOnlyList<string> _derived;
    private readonly IReadOnlyList<string> _rawUnmatched;
    private readonly IReadOnlyList<string> _rawStraddling;

    private QueryStoreReducedSource(
        IReadOnlyList<Window> windows, bool ready, bool hotOnly, IReadOnlyList<DateTime?> lowestFirst,
        IReadOnlyList<string> derived, IReadOnlyList<string> rawUnmatched, IReadOnlyList<string> rawStraddling)
    {
        _windows = windows;
        _ready = ready;
        _hotOnly = hotOnly;
        _lowestFirst = lowestFirst;
        _derived = derived;
        _rawUnmatched = rawUnmatched;
        _rawStraddling = rawStraddling;
    }

    /// <summary>True when the hot part is the raw table (the newest table is not ready or not kept for this store).</summary>
    internal bool HotIsRaw => !_ready;

    /// <summary>The archive files read raw: the sources with no matching derived file, and those holding a straddling interval.</summary>
    internal int RawArchiveFiles => _rawUnmatched.Count + _rawStraddling.Count;

    /// <summary>The marker the cost statement carries in front of each read of <c>v_query_store_stats</c> the source can replace.</summary>
    internal const string Marker = "/*QSS*/v_query_store_stats";

    /// <summary>
    /// Runs <paramref name="run"/> with a source built for <paramref name="windows"/>, inside one read transaction on
    /// <paramref name="connection"/>. The caller holds the store's read lock.
    /// </summary>
    internal static async Task<T> RunAsync<T>(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows,
        Func<QueryStoreReducedSource, Task<T>> run, CancellationToken cancellationToken)
    {
        await ExecuteAsync(connection, "BEGIN TRANSACTION", cancellationToken);
        try
        {
            var source = await BuildAsync(connection, duckDb, plan, serverId, windows, cancellationToken);
            var result = await run(source);
            await ExecuteAsync(connection, "COMMIT", cancellationToken);
            return result;
        }
        catch
        {
            try { using var rollback = connection.CreateCommand(); rollback.CommandText = "ROLLBACK"; rollback.ExecuteNonQuery(); }
            catch (DuckDBException) { /* no transaction left to roll back */ }
            throw;
        }
    }

    private static async Task ExecuteAsync(DuckDBConnection connection, string sql, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// The test of the window <paramref name="start"/> and <paramref name="end"/> parameters for an interval that is not exact. Written
    /// so a NULL bound counts as "not known exact": <c>min_let</c> is NULL when any row's <c>last_execution_time</c> is, and that
    /// interval's raw rows are read.
    /// </summary>
    private static string Straddles(string start, string end) =>
        $"NOT (COALESCE(min_let >= {start} AND collection_time <= {end}, false) OR COALESCE(max_let < {start}, false) OR first_ct > {end})";

    private static async Task<QueryStoreReducedSource> BuildAsync(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId,
        IReadOnlyList<Window> windows, CancellationToken cancellationToken)
    {
        var ready = await IsReadyAsync(connection, cancellationToken);
        var lowest = new DateTime?[windows.Count];
        if (ready)
        {
            using var cmd = connection.CreateCommand();
            cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
            var selects = new List<string>();
            for (var w = 0; w < windows.Count; w++)
            {
                cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].Start });
                cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                var test = Straddles("$" + (2 + 2 * w), "$" + (3 + 2 * w));
                selects.Add($"min(first_ct) FILTER (WHERE {test})");
            }

            cmd.CommandText = $"SELECT {string.Join(", ", selects)} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1";
            using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            for (var w = 0; w < windows.Count; w++)
            {
                lowest[w] = reader.IsDBNull(w) ? null : Convert.ToDateTime(reader.GetValue(w));
            }
        }

        var hotOnly = plan.IsHot("query_store_stats");
        var derived = new List<string>();
        var unmatched = new List<string>();
        var straddling = new List<string>();
        if (!hotOnly)
        {
            var folder = QueryStoreDerivedFiles.FolderFor(duckDb.ArchivePath);
            var bySource = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var source in QueryStoreDerivedFiles.SourceFiles(duckDb.ArchivePath))
            {
                var name = QueryStoreDerivedFiles.DerivedNameFor(source);
                var derivedPath = name is null ? null : Path.Combine(folder, name);
                if (derivedPath is not null && File.Exists(derivedPath))
                {
                    derived.Add(Slashed(derivedPath));
                    bySource[Slashed(Path.GetFullPath(derivedPath))] = Slashed(source);
                }
                else
                {
                    unmatched.Add(Slashed(source));
                }
            }

            if (derived.Count > 0)
            {
                using var cmd = connection.CreateCommand();
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                var tests = new List<string>();
                for (var w = 0; w < windows.Count; w++)
                {
                    cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].Start });
                    cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                    tests.Add(Straddles("$" + (2 + 2 * w), "$" + (3 + 2 * w)));
                }

                cmd.CommandText = $"SELECT DISTINCT filename FROM read_parquet({List(derived)}, filename=true, union_by_name=true) WHERE server_id = $1 AND ({string.Join(" OR ", tests)})";
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    if (bySource.TryGetValue(Slashed(Path.GetFullPath(reader.GetString(0))), out var source))
                    {
                        straddling.Add(source);
                    }
                }
            }
        }

        return new QueryStoreReducedSource(windows, ready, hotOnly, lowest, derived, unmatched, straddling);
    }

    /// <summary>
    /// True when the newest table plus the pending rows hold the newest row of every hot interval: the state row says ready, and the
    /// collector's write path for the table goes through the pending append (<see cref="TextDimensionWriter.WritePlan.Plain"/> bypasses
    /// it, so a store whose digest columns failed to add leaves the table behind and reads the raw rows).
    /// </summary>
    private static async Task<bool> IsReadyAsync(DuckDBConnection connection, CancellationToken cancellationToken)
    {
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = $"SELECT coalesce(bool_or(ready), false) FROM {QueryStoreIntervalNewestSql.StateTable}";
            var state = await cmd.ExecuteScalarAsync(cancellationToken);
            if (state is not bool ready || !ready) return false;
        }

        return TextDimensionWriter.PlanFor(connection, "query_store_stats") != TextDimensionWriter.WritePlan.Plain;
    }

    private static string Slashed(string path) => path.Replace('\\', '/');

    private static string List(IEnumerable<string> paths) =>
        "[" + string.Join(", ", paths.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'")) + "]";

    /// <summary>The raw archive files with the table's own columns added as NULLs where a file lacks them, as the archive views read them.</summary>
    private static string RawFiles(IEnumerable<string> files) =>
        $"(SELECT {Columns} FROM query_store_stats WHERE false UNION ALL BY NAME SELECT * FROM read_parquet({List(files)}, union_by_name=true))";

    private static string KeyJoin(string left, string right) =>
        string.Join(" AND ", QueryStoreIntervalNewestSql.KeyColumns.Select(c => $"{left}.{c} IS NOT DISTINCT FROM {right}.{c}"));

    /// <summary>
    /// <paramref name="sql"/> with every <see cref="Marker"/> replaced by this source, its parameters added to <paramref name="cmd"/>
    /// after the ones already there. The statement keeps its own filters, so they apply to every row of the source.
    /// </summary>
    internal string Apply(DuckDBCommand cmd, string sql)
    {
        var branches = new List<string>();
        /* A parameter is added only where a branch uses it: the prepared statement refuses a value it never refers to. */
        var needsHotStraddle = _ready;
        var needsFileStraddle = !_hotOnly && _rawStraddling.Count > 0;
        var windows = new List<(string Start, string End, string? Lowest)>();
        for (var w = 0; w < _windows.Count; w++)
        {
            var hotRaw = needsHotStraddle && _lowestFirst[w] is not null;
            if (!hotRaw && !needsFileStraddle)
            {
                windows.Add(("", "", null));
                continue;
            }

            cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].Start });
            var start = "$" + cmd.Parameters.Count;
            cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].End });
            var end = "$" + cmd.Parameters.Count;
            string? lowest = null;
            if (hotRaw)
            {
                cmd.Parameters.Add(new DuckDBParameter { Value = _lowestFirst[w]!.Value });
                lowest = "$" + cmd.Parameters.Count;
            }

            windows.Add((start, end, lowest));
        }

        if (!_ready)
        {
            branches.Add($"SELECT {Columns} FROM query_store_stats WHERE server_id = $1 AND {Regular}");
        }
        else
        {
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1");
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE server_id = $1");
            foreach (var (start, end, lowest) in windows)
            {
                if (lowest is null) continue;
                branches.Add($@"SELECT {Columns} FROM query_store_stats AS q
    SEMI JOIN (SELECT {Keys} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1 AND {Straddles(start, end)}) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = $1 AND q.{Regular} AND q.collection_time BETWEEN {lowest} AND {end}");
            }
        }

        if (!_hotOnly)
        {
            if (_derived.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1 AND {Regular}");
            }

            if (_rawStraddling.Count > 0)
            {
                foreach (var (start, end, _) in windows)
                {
                    branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {Keys} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1 AND {Straddles(start, end)}) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = $1 AND q.{Regular} AND q.collection_time <= {end}");
                }
            }
        }

        var source = "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
        return sql.Replace(Marker, source, StringComparison.Ordinal);
    }
}
