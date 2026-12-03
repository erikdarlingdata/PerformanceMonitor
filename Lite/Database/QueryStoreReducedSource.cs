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
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>
/// What the PLAN_REGRESSION cost statement reads in place of <c>v_query_store_stats</c> (#9994 part 2): the newest row of every Query
/// Store interval, plus the raw rows of the intervals the window cuts through, so the statement does not read and group every raw row of
/// its window. It is built per hold of the read lock, in one read transaction on the hold's connection (<see cref="RunAsync{T}"/>:
/// BEGIN, the pre-queries here, the hold's statements, COMMIT), so the pre-queries and the statements see one snapshot.
///
/// <para><b>One rule for the hot store and for every archive file</b> (<see cref="QueryStoreIntervalNewestSql"/>). Each newest row carries
/// bounds over its interval's rows. For a window (S, E) an interval is exact when every row passes the statement's filter
/// (<c>min_let &gt;= S AND newest collection_time &lt;= E</c>) or none does (<c>max_let &lt; S OR first_ct &gt; E</c>); any other interval
/// straddles the window. The source is every newest row (the hot table's, the pending rows not yet merged into it, and the derived
/// files' of the archive), plus the raw rows of the straddling intervals. All of them are real rows, so the statement's own filter and its
/// newest-row aggregate give the answer the full read gives, and a row held twice is harmless (the aggregate is a max).</para>
///
/// <para>It lives in Database, not Analysis, because it reads storage the way the <c>v_</c> views do: the hot table and every archive
/// source itself, so history survives the 512 MB reset.</para>
///
/// <para>A store that is not ready reads its hot part raw. An archive file with no derived file that matches its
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
    private readonly IReadOnlyList<string> _derivedStraddling;
    private readonly IReadOnlyList<DateTime?> _fileLowestFirst;
    private readonly int _outsideFiles;
    private readonly string? _file;

    /* A source taken once into a file of its own (<see cref="Snapshot"/>): the statement reads that file in place of the source. */
    private QueryStoreReducedSource(string file)
    {
        _file = file;
        _windows = [];
        _ready = true;
        _hotOnly = true;
        _lowestFirst = [];
        _derived = [];
        _rawUnmatched = [];
        _rawStraddling = [];
        _derivedStraddling = [];
        _fileLowestFirst = [];
    }

    private QueryStoreReducedSource(
        IReadOnlyList<Window> windows, bool ready, bool hotOnly, IReadOnlyList<DateTime?> lowestFirst,
        IReadOnlyList<string> derived, IReadOnlyList<string> rawUnmatched, IReadOnlyList<string> rawStraddling,
        IReadOnlyList<string> derivedStraddling, IReadOnlyList<DateTime?> fileLowestFirst, int outsideFiles)
    {
        _outsideFiles = outsideFiles;
        _windows = windows;
        _ready = ready;
        _hotOnly = hotOnly;
        _lowestFirst = lowestFirst;
        _derived = derived;
        _rawUnmatched = rawUnmatched;
        _rawStraddling = rawStraddling;
        _derivedStraddling = derivedStraddling;
        _fileLowestFirst = fileLowestFirst;
    }

    /// <summary>True when the hot part is the raw table (the newest table is not ready or not kept for this store).</summary>
    internal bool HotIsRaw => !_ready;

    /// <summary>The archive files read raw: the sources with no matching derived file, and those holding a straddling interval.</summary>
    internal int RawArchiveFiles => _rawUnmatched.Count + _rawStraddling.Count;

    /// <summary>The marker the cost statement carries in front of each read of <c>v_query_store_stats</c> the source can replace.</summary>
    internal const string Marker = "/*QSS*/v_query_store_stats";

    /// <summary>
    /// A test seam, per async flow: what the sources built on the flow cost. <see cref="Builds"/> is the sources built,
    /// <see cref="KeyReads"/> the builds that read the keys of the derived files a window may cut through, and
    /// <see cref="DerivedFileReads"/> the reads of every derived file: one for each place a statement reads a source that holds
    /// derived files, and <see cref="OutsideFilesSkipped"/> the archive files a statement would have read, each counted for each
    /// statement that reads the source, that lie wholly outside every window and so are not read. <see cref="Snapshots"/> is the
    /// sources taken into a file of their own (<see cref="Snapshot"/>), whose statements read that file in place of the source,
    /// <see cref="SnapshotRows"/> the rows written to those files and <see cref="SnapshotPaths"/> their paths.
    /// <see cref="ArchiveViewReads"/> is the reads of <c>v_query_store_stats</c> a cost statement makes outside the source (its
    /// <c>texts</c> step) while the plan reads the archive: each lists the archive and reads its files, for the candidates' rows only.
    /// </summary>
    internal sealed class ReadTally
    {
        internal int Builds;
        internal int KeyReads;
        internal int DerivedFileReads;
        internal int OutsideFilesSkipped;
        internal int Snapshots;
        internal long SnapshotRows;
        internal int ArchiveViewReads;
        internal readonly ConcurrentQueue<string> SnapshotPaths = new();
    }

    private static readonly AsyncLocal<ReadTally?> s_tally = new();

    /// <summary>Starts a tally for the sources built on this async flow from here on.</summary>
    internal static ReadTally TallyForTests()
    {
        var tally = new ReadTally();
        s_tally.Value = tally;
        return tally;
    }

    /// <summary>
    /// Counts, in the tally, each read of <c>v_query_store_stats</c> <paramref name="sql"/> makes, before a source is applied to it, when
    /// <paramref name="plan"/> reads the archive (<see cref="ReadTally.ArchiveViewReads"/>). With <paramref name="sourced"/> the reads
    /// the source replaces (<see cref="Marker"/>) are not counted.
    /// </summary>
    internal static void NoteArchiveViewReads(ArchiveReadPlan plan, string sql, bool sourced)
    {
        if (s_tally.Value is not { } tally || plan.IsHot("query_store_stats")) return;
        static int Count(string text, string what)
        {
            var count = 0;
            for (var at = text.IndexOf(what, StringComparison.Ordinal); at >= 0; at = text.IndexOf(what, at + what.Length, StringComparison.Ordinal))
            {
                count++;
            }

            return count;
        }

        Interlocked.Add(ref tally.ArchiveViewReads, Count(sql, "v_query_store_stats") - (sourced ? Count(sql, Marker) : 0));
    }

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

        var tally = s_tally.Value;
        if (tally is not null) Interlocked.Increment(ref tally.Builds);

        var hotOnly = plan.IsHot("query_store_stats");
        var derived = new List<string>();
        var unmatched = new List<string>();
        var straddling = new List<string>();
        var derivedStraddling = new List<string>();
        var fileLowest = new DateTime?[windows.Count];
        var outsideFiles = 0;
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

            var boundsByPath = new Dictionary<string, DerivedBounds>(StringComparer.OrdinalIgnoreCase);
            foreach (var path in derived)
            {
                boundsByPath[path] = await BoundsAsync(connection, path, cancellationToken);
            }

            /* A derived file wholly outside every window holds no row that any window's filter passes, and neither does its source: the
               bounds cover every raw row of every key. Neither is read. */
            outsideFiles = derived.RemoveAll(path => windows.All(w => boundsByPath[path].AllOut(w)));

            /* Only a derived file whose bounds can hold a straddling key for some window is read key by key: the bounds of every
               other file show that each of its keys is exact for every window. */
            var candidates = derived.Where(path => windows.Any(w => boundsByPath[path].MayStraddle(w))).ToList();

            if (candidates.Count > 0)
            {
                if (tally is not null) Interlocked.Increment(ref tally.KeyReads);
                using var cmd = connection.CreateCommand();
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                var tests = new List<string>();
                var lowests = new List<string>();
                for (var w = 0; w < windows.Count; w++)
                {
                    cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].Start });
                    cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                    var test = Straddles("$" + (2 + 2 * w), "$" + (3 + 2 * w));
                    tests.Add(test);
                    lowests.Add($"min(first_ct) FILTER (WHERE {test})");
                }

                /* Per straddling file, the earliest collection_time of a key that straddles each window: every raw row such a key needs
                   is collected at or after it. */
                cmd.CommandText = $"SELECT filename, {string.Join(", ", lowests)} FROM read_parquet({List(candidates)}, filename=true, union_by_name=true) WHERE server_id = $1 AND ({string.Join(" OR ", tests)}) GROUP BY filename";
                using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    var derivedPath = Slashed(Path.GetFullPath(reader.GetString(0)));
                    if (bySource.TryGetValue(derivedPath, out var source))
                    {
                        straddling.Add(source);
                        derivedStraddling.Add(candidates.First(c => string.Equals(Slashed(Path.GetFullPath(c)), derivedPath, StringComparison.OrdinalIgnoreCase)));
                        for (var w = 0; w < windows.Count; w++)
                        {
                            if (reader.IsDBNull(1 + w)) continue;
                            var at = Convert.ToDateTime(reader.GetValue(1 + w), CultureInfo.InvariantCulture);
                            if (fileLowest[w] is not { } kept || at < kept) fileLowest[w] = at;
                        }
                    }
                }
            }
        }

        return new QueryStoreReducedSource(windows, ready, hotOnly, lowest, derived, unmatched, straddling, derivedStraddling, fileLowest, outsideFiles);
    }

    /// <summary>
    /// The bounds of one derived file over every key it holds, every server's: the lowest <c>first_ct</c>, the highest newest
    /// <c>collection_time</c>, the lowest and highest <c>min_let</c> and <c>max_let</c>, and whether any key has a NULL <c>min_let</c>
    /// or <c>max_let</c>. A file whose bounds fail <see cref="MayStraddle"/> holds no straddling key for that window.
    /// </summary>
    internal readonly record struct DerivedBounds(
        DateTime? MinFirstCt, DateTime? MaxCollectionTime, DateTime? MinMinLet, bool AnyNullMinLet, DateTime? MaxMaxLet, bool AnyNullMaxLet)
    {
        /// <summary>
        /// False only when no key inside these bounds can straddle <paramref name="window"/>. A key straddles when it is neither exact in
        /// (<c>min_let &gt;= S AND collection_time &lt;= E</c>) nor exact out (<c>max_let &lt; S OR first_ct &gt; E</c>), so it needs
        /// <c>first_ct &lt;= E</c>, a <c>max_let</c> that is NULL or at least S, and a <c>min_let</c> that is NULL or below S or a
        /// <c>collection_time</c> after E. Each of those holds for some key only if it holds for the file's bounds. The start is compared as
        /// the statement's parameter is, cut to the microsecond (<see cref="Micro"/>): a <c>max_let</c> equal to the cut start passes the
        /// statement's <c>max_let &lt; S</c> test, so a start with sub-microsecond ticks must not rule that file out.
        /// </summary>
        internal bool MayStraddle(Window window) =>
            MinFirstCt is { } firstCt && firstCt <= window.End
            && (AnyNullMaxLet || MaxMaxLet >= Micro(window.Start))
            && (AnyNullMinLet || MinMinLet < window.Start || MaxCollectionTime > window.End);

        /// <summary>True when no row of the file passes <paramref name="window"/>'s filter: every key's newest <c>last_execution_time</c> is before its start, or every row was collected after its end. The end is cut to the microsecond as the start is: for a file's own times (microseconds) the cut changes nothing, and it is kept as a defensive match with how the statement compares both bounds.</summary>
        internal bool AllOut(Window window) =>
            (!AnyNullMaxLet && MaxMaxLet is { } maxLet && maxLet < Micro(window.Start)) || (MinFirstCt is { } firstCt && firstCt > Micro(window.End));
    }

    /// <summary>
    /// <paramref name="at"/> cut to the microsecond, the precision of the file's times and of the window bounds the statement compares them
    /// with (DuckDB cuts a DateTime parameter to it), so a window bound with 100 ns ticks classifies a file as the statement's own test does.
    /// </summary>
    private static DateTime Micro(DateTime at) => new(at.Ticks - at.Ticks % 10, at.Kind);

    /* A derived file never changes once written (a new build is a new file, or the same path with a new write time), so its bounds are
       read once per path, length and write time. */
    private static readonly ConcurrentDictionary<string, (long Length, DateTime Written, DerivedBounds Bounds)> s_bounds = new(StringComparer.OrdinalIgnoreCase);

    private const int MaxKeptBounds = 4096;

    private static async Task<DerivedBounds> BoundsAsync(DuckDBConnection connection, string path, CancellationToken cancellationToken)
    {
        var info = new FileInfo(path);
        var length = info.Length;
        var written = info.LastWriteTimeUtc;
        if (s_bounds.TryGetValue(path, out var kept) && kept.Length == length && kept.Written == written) return kept.Bounds;

        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"SELECT min(first_ct), max(collection_time), min(min_let), coalesce(bool_or(min_let IS NULL), false),
    max(max_let), coalesce(bool_or(max_let IS NULL), false)
FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path)}')";
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        DateTime? At(int i) => reader.IsDBNull(i) ? null : Convert.ToDateTime(reader.GetValue(i));
        var bounds = new DerivedBounds(At(0), At(1), At(2), reader.GetBoolean(3), At(4), reader.GetBoolean(5));
        if (s_bounds.Count >= MaxKeptBounds) s_bounds.Clear();
        s_bounds[path] = (length, written, bounds);
        return bounds;
    }

    /// <summary>True when the state row says the newest table plus the pending rows hold the newest row of every hot interval.</summary>
    private static async Task<bool> IsReadyAsync(DuckDBConnection connection, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT coalesce(bool_or(ready), false) FROM {QueryStoreIntervalNewestSql.StateTable}";
        return await cmd.ExecuteScalarAsync(cancellationToken) is true;
    }

    private static string Slashed(string path) => path.Replace('\\', '/');

    private static string List(IEnumerable<string> paths) =>
        "[" + string.Join(", ", paths.Select(p => $"'{DuckDbInitializer.EscapeSqlPath(p)}'")) + "]";

    /// <summary>The raw archive files with the table's own columns added as NULLs where a file lacks them, as the archive views read them.</summary>
    private static string RawFiles(IEnumerable<string> files) =>
        $"(SELECT {Columns} FROM query_store_stats WHERE false UNION ALL BY NAME SELECT * FROM read_parquet({List(files)}, union_by_name=true))";

    /// <summary>
    /// <paramref name="at"/> as a TIMESTAMP literal to the microsecond, the precision DuckDB keeps (a DateTime parameter is cut to it
    /// the same way). In the cost statement DuckDB pushes a literal bound into the scan of a table or a Parquet file, where zone maps and
    /// row group statistics skip the rows outside it.
    /// </summary>
    private static string Literal(DateTime at) =>
        "TIMESTAMP '" + at.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture) + "'";

    private static string KeyJoin(string left, string right) =>
        string.Join(" AND ", QueryStoreIntervalNewestSql.KeyColumns.Select(c => $"{left}.{c} IS NOT DISTINCT FROM {right}.{c}"));

    /// <summary>
    /// <paramref name="sql"/> with every <see cref="Marker"/> replaced by this source, its parameters added to <paramref name="cmd"/>
    /// after the ones already there. The statement keeps its own filters, so they apply to every row of the source. The straddling
    /// keys' subqueries carry the statement's <c>/*DB*/</c> marker, which the caller replaces after this, so a batch of databases reads
    /// only its own databases' keys. The raw rows of the straddling keys are bounded by literal collection times, from the earliest
    /// straddling key's <c>first_ct</c> to the window's end, so their scans skip the rest of the table and of each file.
    /// </summary>
    internal string Apply(DuckDBCommand cmd, string sql) => Apply(cmd, sql, null);

    /// <summary>
    /// <see cref="Apply(DuckDBCommand, string)"/>, or with <paramref name="constantServer"/> the source with the server and every window
    /// bound written as constants and no parameter added (<paramref name="cmd"/> unused), for a statement that takes no parameters. The
    /// constants are written as the source is built, never by rewriting its text, so a file path that holds a <c>$</c> stays as it is.
    /// </summary>
    private string Apply(DuckDBCommand? cmd, string sql, int? constantServer)
    {
        if (_file is not null)
        {
            return sql.Replace(Marker, $"(SELECT * FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(_file)}'))", StringComparison.Ordinal);
        }

        var server = constantServer is { } id ? id.ToString(CultureInfo.InvariantCulture) : "$1";
        /* A window bound as the statement compares it: a parameter, or with a constant server a literal cut to the microsecond, as
           DuckDB cuts the parameter. */
        string Bound(DateTime at)
        {
            if (constantServer is not null) return Literal(at);
            cmd!.Parameters.Add(new DuckDBParameter { Value = at });
            return "$" + cmd.Parameters.Count;
        }

        var branches = new List<string>();
        /* A parameter is added only where a branch uses it: the prepared statement refuses a value it never refers to. */
        var needsHotStraddle = _ready;
        var needsFileStraddle = !_hotOnly && _rawStraddling.Count > 0;
        var windows = new List<(string Start, string End, bool HotRaw, bool FileRaw)>();
        for (var w = 0; w < _windows.Count; w++)
        {
            var hotRaw = needsHotStraddle && _lowestFirst[w] is not null;
            var fileRaw = needsFileStraddle && _fileLowestFirst[w] is not null;
            if (!hotRaw && !fileRaw)
            {
                windows.Add(("", "", false, false));
                continue;
            }

            var start = Bound(_windows[w].Start);
            var end = Bound(_windows[w].End);
            windows.Add((start, end, hotRaw, fileRaw));
        }

        if (!_ready)
        {
            branches.Add($"SELECT {Columns} FROM query_store_stats WHERE server_id = {server} AND {Regular}");
        }
        else
        {
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = {server}");
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE server_id = {server}");
            for (var w = 0; w < windows.Count; w++)
            {
                var (start, end, hotRaw, _) = windows[w];
                if (!hotRaw) continue;
                branches.Add($@"SELECT {Columns} FROM query_store_stats AS q
    SEMI JOIN (SELECT {Keys} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = {server} AND {Straddles(start, end)} /*DB*/) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = {server} AND q.{Regular} AND q.collection_time BETWEEN {Literal(_lowestFirst[w]!.Value)} AND {Literal(_windows[w].End)}");
            }
        }

        if (!_hotOnly)
        {
            if (_derived.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = {server}");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = {server} AND {Regular}");
            }

            if (_rawStraddling.Count > 0)
            {
                /* The straddling keys come from the derived files of the straddling sources only: a key that straddles in another file
                   has that file's raw rows read for it, and a key is exact in every file whose derived rows do not straddle. */
                for (var w = 0; w < windows.Count; w++)
                {
                    var (start, end, _, fileRaw) = windows[w];
                    if (!fileRaw) continue;
                    branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {Keys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = {server} AND {Straddles(start, end)} /*DB*/) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = {server} AND q.{Regular} AND q.collection_time BETWEEN {Literal(_fileLowestFirst[w]!.Value)} AND {Literal(_windows[w].End)}");
                }
            }
        }

        if (s_tally.Value is { } skipped && _outsideFiles > 0)
        {
            Interlocked.Add(ref skipped.OutsideFilesSkipped, _outsideFiles * StatementsOf(sql));
        }

        if (s_tally.Value is { } tally && !_hotOnly && _derived.Count > 0)
        {
            Interlocked.Add(ref tally.DerivedFileReads, StatementsOf(sql));
        }

        var source = "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
        return sql.Replace(Marker, source, StringComparison.Ordinal);
    }

    /// <summary>How many times <paramref name="sql"/> reads the source: once for each <see cref="Marker"/>.</summary>
    private static int StatementsOf(string sql)
    {
        var count = 0;
        for (var at = sql.IndexOf(Marker, StringComparison.Ordinal); at >= 0; at = sql.IndexOf(Marker, at + Marker.Length, StringComparison.Ordinal))
        {
            count++;
        }

        return count;
    }

    /// <summary>
    /// The rows of a source for one server that pass every window's filter, taken once into a Parquet file of their own, ordered by
    /// database (#10330). A read in batches of databases takes it under its first hold, in that hold's read transaction, and every
    /// batch's statement reads the file in place of the source: no later hold builds a source, lists the archive for it or decodes its
    /// files again, and every batch reads the snapshot the first hold saw. The file keeps the rows the statement's own source reads
    /// would keep (<c>Regular</c>, <c>last_execution_time</c> at or after the earliest window start and <c>collection_time</c> at or before
    /// the latest window end), every database's, so the batches return the rows one statement over every database returns. A later hold's
    /// statement still reads <c>v_query_store_stats</c> once, in its <c>texts</c> step, for its own candidates' text
    /// (<see cref="ReadTally.ArchiveViewReads"/>). The file is written to the store's own folder (<see cref="FolderFor"/>), on the drive
    /// the store is on, and <see cref="Dispose"/> deletes it. A file left there by a process that ended before its read did is deleted
    /// by the first snapshot made for that folder in a later process (<see cref="Sweep"/>).
    /// </summary>
    internal sealed class Snapshot : IDisposable
    {
        /// <summary>The name every snapshot file starts with.</summary>
        internal const string FilePrefix = "pm-lite-plan-cost-";

        /* The snapshot files of this process that are still in use, which a sweep leaves alone, and the folders already swept. */
        private static readonly ConcurrentDictionary<string, byte> s_live = new(StringComparer.OrdinalIgnoreCase);
        private static readonly ConcurrentDictionary<string, byte> s_swept = new(StringComparer.OrdinalIgnoreCase);
        private static readonly AsyncLocal<string?> s_folderForTests = new();

        private readonly string _folder;
        private string? _path;

        /// <summary>A snapshot whose file goes in <paramref name="folder"/>. The first snapshot of a folder in a process sweeps it.</summary>
        internal Snapshot(string folder)
        {
            _folder = folder;
            if (s_swept.TryAdd(folder, 0)) Sweep(folder);
        }

        /// <summary>The source that reads the file, or null until <see cref="TryTakeAsync"/> has written it.</summary>
        internal QueryStoreReducedSource? Source { get; private set; }

        /// <summary>
        /// The folder a snapshot of <paramref name="duckDb"/> goes in: <c>plan-cost</c> beside the store's database file, on the drive the
        /// user chose for the store.
        /// </summary>
        internal static string FolderFor(DuckDbInitializer duckDb) =>
            s_folderForTests.Value ?? Path.Combine(Path.GetDirectoryName(Path.GetFullPath(duckDb.DatabasePath)) ?? ".", "plan-cost");

        /// <summary>A test seam, per async flow: the folder every snapshot is written to, in place of the store's. Null for the store's.</summary>
        internal static void SetFolderForTests(string? folder) => s_folderForTests.Value = folder;

        private static readonly AsyncLocal<Action<DuckDBConnection>?> s_beforeCopyForTests = new();

        /// <summary>
        /// A test seam, per async flow: runs on the hold's connection once the folder has taken its probe file and before the copy, so a
        /// test can make the copy fail as a refused statement does. Null for none, as in production.
        /// </summary>
        internal static void SetBeforeCopyForTests(Action<DuckDBConnection>? beforeCopy) => s_beforeCopyForTests.Value = beforeCopy;

        /// <summary>
        /// Deletes every snapshot file in <paramref name="folder"/> but the ones this process still uses, and returns how many it deleted.
        /// A file another process holds open stays for the next sweep.
        /// </summary>
        internal static int Sweep(string folder)
        {
            var deleted = 0;
            try
            {
                if (!Directory.Exists(folder)) return 0;
                foreach (var path in Directory.EnumerateFiles(folder, FilePrefix + "*.parquet"))
                {
                    if (s_live.ContainsKey(Path.GetFullPath(path))) continue;
                    try
                    {
                        File.Delete(path);
                        deleted++;
                    }
                    catch (IOException) { }
                    catch (UnauthorizedAccessException) { }
                }
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }

            return deleted;
        }

        /// <summary>
        /// Writes the rows <paramref name="from"/> holds for <paramref name="serverId"/> that pass every window's filter, every database's,
        /// to a file in the folder, and returns true. The caller holds the store's read lock, inside the transaction <paramref name="from"/>
        /// was built in. False, with one warning in the log and nothing written, when the folder cannot take a file: the caller then
        /// reads <paramref name="from"/> as it would with no snapshot. The statement is written with constants (COPY takes no parameters),
        /// each the type and cut of the statement's own parameter.
        /// </summary>
        internal async Task<bool> TryTakeAsync(
            DuckDBConnection connection, QueryStoreReducedSource from, ArchiveReadPlan plan, int serverId, string serverName,
            CancellationToken cancellationToken)
        {
            var path = Path.GetFullPath(Path.Combine(_folder, $"{FilePrefix}{Guid.NewGuid():N}.parquet"));
            s_live[path] = 0;
            _path = path;
            if (!Writable(path, out var refusal))
            {
                _path = null;
                s_live.TryRemove(path, out _);
                AppLogger.Warn("QueryStoreReducedSource", string.Create(CultureInfo.InvariantCulture,
                    $"Plan regression cost read for {serverName} (server {serverId}) could not write its snapshot in {_folder} ({refusal}). Each of its holds reads its own source."));
                return false;
            }

            s_beforeCopyForTests.Value?.Invoke(connection);
            var start = from._windows.Min(w => w.Start);
            var end = from._windows.Max(w => w.End);
            /* Every database: the straddling keys' database marker is removed, not filled. */
            var select = plan.Apply(from.Apply(null,
                    $"SELECT * FROM {Marker} WHERE server_id = {serverId.ToString(CultureInfo.InvariantCulture)} AND {Regular} AND last_execution_time >= {Literal(start)} AND collection_time <= {Literal(end)}",
                    serverId))
                .Replace("/*DB*/", "", StringComparison.Ordinal);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"COPY ({select} ORDER BY database_name) TO '{DuckDbInitializer.EscapeSqlPath(path)}' ({ParquetCompaction.ArchiveCopyOptions})";
            await cmd.ExecuteNonQueryAsync(cancellationToken);
            Source = new QueryStoreReducedSource(path);
            if (s_tally.Value is { } tally)
            {
                Interlocked.Increment(ref tally.Snapshots);
                tally.SnapshotPaths.Enqueue(path);
                using var count = connection.CreateCommand();
                count.CommandText = $"SELECT count(*) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path)}')";
                Interlocked.Add(ref tally.SnapshotRows, Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture));
            }

            return true;
        }

        /* Whether a file can be made at the path: the folder is made if it is missing, and the file made and deleted again. */
        private bool Writable(string path, out string refusal)
        {
            try
            {
                Directory.CreateDirectory(_folder);
                using (File.Create(path)) { }
                File.Delete(path);
                refusal = "";
                return true;
            }
            catch (Exception e) when (e is IOException or UnauthorizedAccessException or NotSupportedException)
            {
                refusal = $"{e.GetType().Name}: {e.Message}";
                return false;
            }
        }

        /// <summary>Deletes the file. A file the system still holds open is left for the next process's sweep.</summary>
        public void Dispose()
        {
            var path = _path;
            _path = null;
            Source = null;
            if (path is null) return;
            try { File.Delete(path); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
            finally { s_live.TryRemove(path, out _); }
        }
    }
}
