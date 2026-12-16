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
///
/// <para><b>The regressions read (<see cref="Kind.Regressions"/>, #11245)</b> takes the same source for its own statement, which ranks the
/// snapshots of every execution type by <c>collection_time</c> inside the window <c>[Start, End]</c> and keeps the newest of each
/// interval and type. A derived file's row is the newest of its file, so it stands in for its file's rows of that key and type when it
/// is in the window (it is then the newest of them in the window too) or when no row of the key is (it is before the window, or the
/// key's earliest row is after it). The key is cut by the window's end only when its newest row is after the end and an earlier row is
/// at or before it: the raw rows of that key and type are read, and the statement's own filter and rank give the full read's answer.
/// The hot part is the raw table, whatever the type, because the newest table holds Regular rows only.</para>
///
/// <para><b>The failures read (<see cref="Kind.Failures"/>, #11734)</b> takes the cost read's filter and its test of a straddling key
/// (<see cref="Straddles"/>), over the keys that are not Regular, because its statement reads the rows that are not Regular. The bounds are
/// the ones over every row of a file, the regressions read's (a file with no row that passes a window holds no non-Regular row that
/// passes it, and the straddle test over the bounds of every row only reads more files than the keys alone would). Its hot part is the
/// raw table. Its windows are one or two, and a statement over it may be one slice of the read's collection times: the rows it holds
/// are the same whatever slice reads them, because a slice only filters them.</para>
/// </summary>
internal sealed class QueryStoreReducedSource
{
    /// <summary>One window the statement filters on: <c>last_execution_time &gt;= Start AND collection_time &lt;= End</c>.</summary>
    internal readonly record struct Window(DateTime Start, DateTime End);

    private const string Regular = "execution_type_desc = 'Regular'";

    private const string NotRegular = "execution_type_desc <> 'Regular'";

    /// <summary>Which statement the source feeds, and so which rows it must hold.</summary>
    internal enum Kind
    {
        /// <summary>The PLAN_REGRESSION cost statement: Regular rows, filtered on <c>last_execution_time &gt;= Start AND collection_time &lt;= End</c>.</summary>
        PlanRegressionCost,

        /// <summary>The regressions statement (#11245): rows of every execution type, filtered on <c>collection_time</c> in <c>[Start, End]</c>.</summary>
        Regressions,

        /// <summary>The recent-plan pick (#11245): rows of every execution type, filtered on <c>collection_time</c> in <c>[Start, End]</c> and <c>last_execution_time &gt;= Start</c>, ranked by <c>last_execution_time</c>.</summary>
        RecentPlans,

        /// <summary>
        /// The PLAN_REGRESSION failures read (#11734): rows of every execution type that is not Regular, filtered on
        /// <c>last_execution_time &gt;= Start AND collection_time &lt;= End</c> for one window or two, the cost read's filter.
        /// </summary>
        Failures,
    }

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
    private readonly Kind _kind;

    /// <summary>
    /// Whether a statement over this source reads archive files whole, with no derived file in their place (#10330): every hold that
    /// builds the source decodes those files again, so a hold over it carries the raw archive's fixed cost
    /// (<see cref="PerformanceMonitorLite.Analysis.DuckDbFactCollector.PlanRegressionRawArchiveHoldFixedCost"/>).
    /// </summary>
    internal bool ReadsRawArchiveFiles => _rawUnmatched.Count > 0;

    /// <summary>
    /// Whether every archive file a statement over this source reads is read whole, with no derived file among them (#10330): a hold
    /// over it carries the raw archive's fixed cost and no less
    /// (<see cref="PerformanceMonitorLite.Analysis.DuckDbFactCollector.LowestHoldFixedCost"/>).
    /// </summary>
    internal bool ReadsOnlyRawArchiveFiles => _rawUnmatched.Count > 0 && _derived.Count == 0;

    private QueryStoreReducedSource(
        IReadOnlyList<Window> windows, bool ready, bool hotOnly, IReadOnlyList<DateTime?> lowestFirst,
        IReadOnlyList<string> derived, IReadOnlyList<string> rawUnmatched, IReadOnlyList<string> rawStraddling,
        IReadOnlyList<string> derivedStraddling, IReadOnlyList<DateTime?> fileLowestFirst, int outsideFiles, Kind kind)
    {
        _kind = kind;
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
    /// statement that reads the source, that lie wholly outside every window and so are not read.
    /// </summary>
    internal sealed class ReadTally
    {
        internal int Builds;
        internal int KeyReads;
        internal int DerivedFileReads;
        internal int OutsideFilesSkipped;

        /// <summary>The archive files a failures statement reads raw (#11734), each counted for each statement that reads the source: the sources with no derived file and the sources that hold a straddling key. Zero when every source has its derived file and no key straddles.</summary>
        internal int RawFilesRead;

        /// <summary>The bounds aggregates run over a derived file (#11245): one for each file and kind whose bounds were not kept.</summary>
        internal int BoundsReads;

        /// <summary>The derived files a source's statements open (#11484): the files the source lists, each counted for each statement that reads it. A hold of the compare's read by day lists only the files that hold its days.</summary>
        internal int DerivedFilesRead;
    }

    private static readonly AsyncLocal<ReadTally?> s_tally = new();

    /// <summary>Starts a tally for the sources built on this async flow from here on.</summary>
    internal static ReadTally TallyForTests()
    {
        var tally = new ReadTally();
        s_tally.Value = tally;
        return tally;
    }

    private static readonly AsyncLocal<TimeSpan?> s_buildDelay = new();

    /// <summary>
    /// A test seam, per async flow: each source build on the flow takes at least <paramref name="delay"/> longer, by the stopwatch
    /// the reads time their holds with, so a test can give a hold a slow setup. The wait blocks its thread and does not yield, because
    /// the build runs under the store's thread-affine read lock (#11148). Null for none, as in production.
    /// </summary>
    internal static void SetBuildDelayForTests(TimeSpan? delay) => s_buildDelay.Value = delay;

    /// <summary>
    /// Runs <paramref name="run"/> with a source built for <paramref name="windows"/>, inside one read transaction on
    /// <paramref name="connection"/>. The caller holds the store's read lock.
    /// </summary>
    internal static async Task<T> RunAsync<T>(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows,
        Func<QueryStoreReducedSource, Task<T>> run, CancellationToken cancellationToken, Kind kind = Kind.PlanRegressionCost,
        Func<string, bool>? derivedFileFilter = null)
    {
        await ExecuteAsync(connection, "BEGIN TRANSACTION", cancellationToken);
        try
        {
            if (s_buildDelay.Value is TimeSpan delay)
            {
                /* The caller holds the store's thread-affine read lock (DuckDbInitializer's LockReleaser), so the wait must not yield:
                   a continuation on another thread would release the lock from a thread that never entered it (#11148). */
                var delayFrom = System.Diagnostics.Stopwatch.GetTimestamp();
                while (System.Diagnostics.Stopwatch.GetElapsedTime(delayFrom) < delay)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    Thread.Sleep(1);
                }
            }
            var source = await BuildAsync(connection, duckDb, plan, serverId, windows, kind, cancellationToken, derivedFileFilter);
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

    /// <summary>
    /// The regressions read's test of a key and type that its window's end cuts (#11245): the newest row is after the end and an earlier
    /// row is at or before it. A key whose newest row is in the window, or before its start, or whose earliest row is after the end, is exact.
    /// </summary>
    private static string RegressionsStraddles(string end) => $"(collection_time > {end} AND first_ct <= {end})";

    /// <summary>
    /// The recent-plan pick's test of a key and type that its window cuts on either side (#11245). A derived row stands for its key's rows
    /// with its <c>max_let</c> as their latest <c>last_execution_time</c>, which is exact only when every row of the key and type is
    /// collected inside the window or none is: a key whose earliest row is before the start and whose newest is at or after it, or whose
    /// newest is after the end and whose earliest is at or before it, has its raw rows read instead.
    /// </summary>
    private static string RecentStraddles(string start, string end) =>
        $"((first_ct < {start} AND collection_time >= {start}) OR (collection_time > {end} AND first_ct <= {end}))";

    private static async Task<QueryStoreReducedSource> BuildAsync(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId,
        IReadOnlyList<Window> windows, Kind kind, CancellationToken cancellationToken, Func<string, bool>? derivedFileFilter = null)
    {
        /* #11245: the newest table holds Regular rows only, so the regressions read takes its hot part raw. */
        var ready = kind == Kind.PlanRegressionCost && await IsReadyAsync(connection, cancellationToken);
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
                    /* #11484: the by-day read names the derived files that hold its days. A file it leaves out is not unmatched: it holds none of
                       the hold's rows, so no source is read in its place. The filter is asked here, in the hold, of the files this hold lists. */
                    if (derivedFileFilter is not null && !derivedFileFilter(derivedPath)) continue;
                    derived.Add(Slashed(derivedPath));
                    bySource[Slashed(Path.GetFullPath(derivedPath))] = Slashed(source);
                }
                else
                {
                    unmatched.Add(Slashed(source));
                }
            }

            /* #11797: a source with no derived file is read whole, so it is read only when the plan's cut keeps it: the files that can hold a row at or
               after the earliest window start, the same prune the plan applies to the view (#11617). A plan with no cut for the table (it did not opt
               in, or its listing failed, or the windows start before the start it listed for) keeps every source, as before. */
            if (unmatched.Count > 0 && windows.Count > 0 && plan.CutFilesFor("query_store_stats", windows.Min(w => w.Start)) is { } keptFiles)
            {
                var keptPaths = new HashSet<string>(keptFiles.Select(f => Slashed(Path.GetFullPath(f.Path))), StringComparer.OrdinalIgnoreCase);
                unmatched.RemoveAll(file => !keptPaths.Contains(Slashed(Path.GetFullPath(file))));
            }

            var boundsByPath = new Dictionary<string, DerivedBounds>(StringComparer.OrdinalIgnoreCase);
            foreach (var path in derived)
            {
                boundsByPath[path] = await BoundsAsync(connection, path, kind, cancellationToken);
            }

            /* A derived file wholly outside every window holds no row that any window's filter passes, and neither does its source: the
               bounds cover every raw row of every key. Neither is read. */
            /* #11734: the failures read filters as the cost read does (last_execution_time and the collection time's end), so it takes the same test over
               the bounds of every row of the file (a file with no row that passes holds no non-Regular row that passes). */
            outsideFiles = derived.RemoveAll(path => windows.All(w => kind is Kind.PlanRegressionCost or Kind.Failures ? boundsByPath[path].AllOut(w) : boundsByPath[path].AllOutOfCollectionRange(w)));

            /* Only a derived file whose bounds can hold a straddling key for some window is read key by key: the bounds of every
               other file show that each of its keys is exact for every window. */
            var candidates = derived.Where(path => windows.Any(w => kind switch
            {
                Kind.Regressions => boundsByPath[path].MayStraddleCollectionRange(w),
                Kind.RecentPlans => boundsByPath[path].MayStraddleRecent(w),
                _ => boundsByPath[path].MayStraddle(w),
            })).ToList();

            if (candidates.Count > 0)
            {
                if (tally is not null) Interlocked.Increment(ref tally.KeyReads);
                using var cmd = connection.CreateCommand();
                cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
                var tests = new List<string>();
                var lowests = new List<string>();
                for (var w = 0; w < windows.Count; w++)
                {
                    string test;
                    if (kind == Kind.Regressions)
                    {
                        /* The regressions test reads the window's end only, and a prepared statement refuses a value it never refers to. */
                        cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                        test = RegressionsStraddles("$" + (2 + w));
                    }
                    else if (kind == Kind.RecentPlans)
                    {
                        cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].Start });
                        cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                        test = RecentStraddles("$" + (2 + 2 * w), "$" + (3 + 2 * w));
                    }
                    else
                    {
                        cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].Start });
                        cmd.Parameters.Add(new DuckDBParameter { Value = windows[w].End });
                        test = Straddles("$" + (2 + 2 * w), "$" + (3 + 2 * w));
                    }
                    tests.Add(test);
                    lowests.Add($"min(first_ct) FILTER (WHERE {test})");
                }

                /* Per straddling file, the earliest collection_time of a key that straddles each window: every raw row such a key needs
                   is collected at or after it. The cost read counts Regular keys only: its source's rows are Regular. The failures read
                   (#11734) counts the keys that are not Regular: its statement drops the Regular rows, so a Regular key's raw rows are
                   never worth the read. */
                var typeOnly = kind switch
                {
                    Kind.PlanRegressionCost => $" AND {Regular}",
                    Kind.Failures => $" AND {NotRegular}",
                    _ => "",
                };
                cmd.CommandText = $"SELECT filename, {string.Join(", ", lowests)} FROM read_parquet({List(candidates)}, filename=true, union_by_name=true) WHERE server_id = $1{typeOnly} AND ({string.Join(" OR ", tests)}) GROUP BY filename";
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

        return new QueryStoreReducedSource(windows, ready, hotOnly, lowest, derived, unmatched, straddling, derivedStraddling, fileLowest, outsideFiles, kind);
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

        /// <summary>The regressions read's <see cref="AllOut"/> (#11245): no row of the file has a <c>collection_time</c> in <c>[Start, End]</c>, because the newest is before the start or the earliest is after the end.</summary>
        internal bool AllOutOfCollectionRange(Window window) =>
            (MaxCollectionTime is { } newest && newest < Micro(window.Start)) || (MinFirstCt is { } firstCt && firstCt > Micro(window.End));

        /// <summary>
        /// The regressions read's <see cref="MayStraddle"/> (#11245): false only when no key and type of the file has its newest row after
        /// the window's end and an earlier row at or before it, which needs the file's newest row after the end and its earliest at or before it.
        /// </summary>
        internal bool MayStraddleCollectionRange(Window window) =>
            MinFirstCt is { } firstCt && firstCt <= Micro(window.End) && MaxCollectionTime is { } newest && newest > Micro(window.End);

        /// <summary>The recent-plan pick's <see cref="MayStraddle"/> (#11245): false only when no key and type of the file is cut by the window's start or its end (<see cref="RecentStraddles"/>).</summary>
        internal bool MayStraddleRecent(Window window) =>
            MinFirstCt is { } firstCt && MaxCollectionTime is { } newest
            && ((firstCt < Micro(window.Start) && newest >= Micro(window.Start)) || (firstCt <= Micro(window.End) && newest > Micro(window.End)));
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

    /* The cost read's bounds are over the file's Regular rows, the rows its source holds (#11245: a file holds every type). The regressions
       read's are over every row, so the two are kept apart by path. */
    private static string BoundsKey(string path, Kind kind) => kind != Kind.PlanRegressionCost ? path + "|all" : path;

    internal static async Task<DerivedBounds> BoundsAsync(DuckDBConnection connection, string path, Kind kind, CancellationToken cancellationToken)
    {
        var info = new FileInfo(path);
        var length = info.Length;
        var written = info.LastWriteTimeUtc;
        var cacheKey = BoundsKey(path, kind);
        if (s_bounds.TryGetValue(cacheKey, out var kept) && kept.Length == length && kept.Written == written) return kept.Bounds;

        var tally = s_tally.Value;
        if (tally is not null) Interlocked.Increment(ref tally.BoundsReads);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"SELECT min(first_ct), max(collection_time), min(min_let), coalesce(bool_or(min_let IS NULL), false),
    max(max_let), coalesce(bool_or(max_let IS NULL), false)
FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(path)}'){(kind != Kind.PlanRegressionCost ? "" : " WHERE " + Regular)}";
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        var bounds = ReadBoundsRow(reader, 0);
        KeepBounds(cacheKey, length, written, bounds);
        return bounds;
    }

    private static DerivedBounds ReadBoundsRow(System.Data.Common.DbDataReader reader, int first)
    {
        DateTime? At(int i) => reader.IsDBNull(first + i) ? null : Convert.ToDateTime(reader.GetValue(first + i));
        return new DerivedBounds(At(0), At(1), At(2), reader.GetBoolean(first + 3), At(4), reader.GetBoolean(first + 5));
    }

    private static void KeepBounds(string cacheKey, long length, DateTime written, DerivedBounds bounds)
    {
        if (s_bounds.Count >= MaxKeptBounds) s_bounds.Clear();
        s_bounds[cacheKey] = (length, written, bounds);
    }

    /// <summary>
    /// #11245: reads the bounds of the derived file at <paramref name="path"/> for both kinds, the Regular rows (the cost read) and every
    /// row (the regressions and recent-plan reads), in one aggregate, and keeps them under the file's current length and write time, so
    /// the first read after a build or after a start finds them and runs no aggregate.
    /// The values are the ones <see cref="BoundsAsync"/> reads. <paramref name="readPath"/> is the file to read when it is not yet at
    /// <paramref name="path"/> (a build reads its temp file before it moves it into place, and a move keeps the length and write time).
    /// </summary>
    internal static void KeepBoundsOf(DuckDBConnection connection, string path, string? readPath = null)
    {
        var info = new FileInfo(readPath ?? path);
        var length = info.Length;
        var written = info.LastWriteTimeUtc;
        using var cmd = connection.CreateCommand();
        static string Cols(string filter) => $@"min(first_ct){filter}, max(collection_time){filter}, min(min_let){filter}, coalesce(bool_or(min_let IS NULL){filter}, false),
    max(max_let){filter}, coalesce(bool_or(max_let IS NULL){filter}, false)";
        cmd.CommandText = $"SELECT {Cols("")}, {Cols($" FILTER (WHERE {Regular})")} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(Slashed(readPath ?? path))}')";
        using var reader = cmd.ExecuteReader();
        reader.Read();
        var all = ReadBoundsRow(reader, 0);
        var regular = ReadBoundsRow(reader, 6);
        KeepBounds(BoundsKey(Slashed(path), Kind.Regressions), length, written, all);
        KeepBounds(BoundsKey(Slashed(path), Kind.PlanRegressionCost), length, written, regular);
    }

    /// <summary>The bounds kept for <paramref name="path"/> and <paramref name="kind"/> at the file's current length and write time, or null when none are kept (#11484).</summary>
    internal static DerivedBounds? KeptBoundsOf(string path, Kind kind)
    {
        var info = new FileInfo(path);
        return s_bounds.TryGetValue(BoundsKey(Slashed(path), kind), out var kept) && kept.Length == info.Length && kept.Written == info.LastWriteTimeUtc
            ? kept.Bounds
            : null;
    }

    /// <summary>The bounds kept for <paramref name="path"/> and <paramref name="kind"/>, whatever the file's length and write time (a test seam).</summary>
    internal static DerivedBounds? KeptBoundsForTests(string path, Kind kind) =>
        s_bounds.TryGetValue(BoundsKey(Slashed(path), kind), out var kept) ? kept.Bounds : null;

    /// <summary>Whether the bounds of <paramref name="path"/> for both kinds are kept for its current length and write time.</summary>
    internal static bool BoundsAreKept(string path)
    {
        var info = new FileInfo(path);
        return Kept(BoundsKey(Slashed(path), Kind.Regressions)) && Kept(BoundsKey(Slashed(path), Kind.PlanRegressionCost));

        bool Kept(string key) => s_bounds.TryGetValue(key, out var kept) && kept.Length == info.Length && kept.Written == info.LastWriteTimeUtc;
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
    internal string Apply(DuckDBCommand cmd, string sql)
    {
        if (_kind == Kind.Regressions) return ApplyRegressions(cmd, sql);
        if (_kind == Kind.RecentPlans) return ApplyRecentPlans(cmd, sql);
        if (_kind == Kind.Failures) return ApplyFailures(cmd, sql);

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

            cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].Start });
            var start = "$" + cmd.Parameters.Count;
            cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].End });
            var end = "$" + cmd.Parameters.Count;
            windows.Add((start, end, hotRaw, fileRaw));
        }

        if (!_ready)
        {
            branches.Add($"SELECT {Columns} FROM query_store_stats WHERE server_id = $1 AND {Regular}");
        }
        else
        {
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1");
            branches.Add($"SELECT {Columns} FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE server_id = $1");
            for (var w = 0; w < windows.Count; w++)
            {
                var (start, end, hotRaw, _) = windows[w];
                if (!hotRaw) continue;
                branches.Add($@"SELECT {Columns} FROM query_store_stats AS q
    SEMI JOIN (SELECT {Keys} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1 AND {Straddles(start, end)} /*DB*/) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = $1 AND q.{Regular} AND q.collection_time BETWEEN {Literal(_lowestFirst[w]!.Value)} AND {Literal(_windows[w].End)}");
            }
        }

        if (!_hotOnly)
        {
            if (_derived.Count > 0)
            {
                /* #11245: a derived file holds every execution type, the cost source holds Regular rows. */
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1 AND {Regular}");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1 AND {Regular}");
            }

            if (_rawStraddling.Count > 0)
            {
                /* The straddling keys come from the derived files of the straddling sources only: a key that straddles in another file
                   has that file's raw rows read for it, and a key is exact in every file whose derived rows do not straddle. A derived
                   file also holds Aborted and Exception rows (#11245), and only a Regular key's raw rows are worth the read, the same
                   filter the straddle list and the bounds apply. */
                for (var w = 0; w < windows.Count; w++)
                {
                    var (start, end, _, fileRaw) = windows[w];
                    if (!fileRaw) continue;
                    branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {Keys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = $1 AND {Regular} AND {Straddles(start, end)} /*DB*/) AS k
        ON {KeyJoin("q", "k")}
    WHERE q.server_id = $1 AND q.{Regular} AND q.collection_time BETWEEN {Literal(_fileLowestFirst[w]!.Value)} AND {Literal(_windows[w].End)}");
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
            Interlocked.Add(ref tally.DerivedFilesRead, _derived.Count * StatementsOf(sql));
        }

        var source = "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
        return sql.Replace(Marker, source, StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="Apply"/> for the regressions read (#11245): every row of the hot table, the derived rows of the archive files that have one,
    /// every row of the files that have none, and the raw rows of the keys and types the window's end cuts. The statement's own filter
    /// (<c>collection_time</c> in the window) and its rank apply to all of them. The raw rows of a cut key are bounded by literal collection
    /// times, from the later of the window's start and the earliest cut key's first row to the window's end, so their scans skip the rest of each file.
    /// </summary>
    private string ApplyRegressions(DuckDBCommand cmd, string sql)
    {
        var window = _windows[0];
        var branches = new List<string> { $"SELECT {Columns} FROM query_store_stats WHERE server_id = $1" };
        if (!_hotOnly)
        {
            if (_derived.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1");
            }

            if (_rawStraddling.Count > 0 && _fileLowestFirst[0] is { } lowest)
            {
                cmd.Parameters.Add(new DuckDBParameter { Value = window.End });
                var end = "$" + cmd.Parameters.Count;
                var from = lowest > window.Start ? lowest : window.Start;
                var typedKeys = Keys + ", execution_type_desc";
                var typedJoin = KeyJoin("q", "k") + " AND q.execution_type_desc IS NOT DISTINCT FROM k.execution_type_desc";
                branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {typedKeys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = $1 AND {RegressionsStraddles(end)}) AS k
        ON {typedJoin}
    WHERE q.server_id = $1 AND q.collection_time BETWEEN {Literal(from)} AND {Literal(window.End)}");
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

    /// <summary>
    /// <see cref="Apply"/> for the failures read (#11734): the hot table's rows that are not Regular (the newest table holds Regular rows
    /// only), the derived rows of the archive files that have one, every row of the files that have none, and, for each window, the raw
    /// rows of the keys and types the cost read's test (<see cref="Straddles"/>) calls cut by it. The statement's own filter
    /// (<c>last_execution_time &gt;= Start AND collection_time &lt;= End</c>, then each window's) and its rank apply to all of them. A
    /// derived row stands for its file's rows of its key and type when every one of them passes a window's filter (it is then the
    /// newest and it passes) or none does (it does not pass either). Only the keys that are not Regular count: the statement drops the
    /// Regular rows. The raw rows of a cut key are bounded by literal collection times, from the earliest cut key's first row to the
    /// window's end, so their scans skip the rest of each file.
    /// </summary>
    private string ApplyFailures(DuckDBCommand cmd, string sql)
    {
        var branches = new List<string> { $"SELECT {Columns} FROM query_store_stats WHERE server_id = $1 AND {NotRegular}" };
        var rawFiles = 0;
        if (!_hotOnly)
        {
            if (_derived.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1 AND {NotRegular}");
            }

            if (_rawUnmatched.Count > 0)
            {
                rawFiles += _rawUnmatched.Count;
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1 AND {NotRegular}");
            }

            var straddled = _rawStraddling.Count > 0;
            if (straddled)
            {
                var typedKeys = Keys + ", execution_type_desc";
                var typedJoin = KeyJoin("q", "k") + " AND q.execution_type_desc IS NOT DISTINCT FROM k.execution_type_desc";
                var straddlingCounted = false;
                for (var w = 0; w < _windows.Count; w++)
                {
                    if (_fileLowestFirst[w] is not { } lowest) continue;
                    cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].Start });
                    var start = "$" + cmd.Parameters.Count;
                    cmd.Parameters.Add(new DuckDBParameter { Value = _windows[w].End });
                    var end = "$" + cmd.Parameters.Count;
                    if (!straddlingCounted)
                    {
                        straddlingCounted = true;
                        rawFiles += _rawStraddling.Count;
                    }

                    branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {typedKeys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = $1 AND {NotRegular} AND {Straddles(start, end)}) AS k
        ON {typedJoin}
    WHERE q.server_id = $1 AND q.{NotRegular} AND q.collection_time BETWEEN {Literal(lowest)} AND {Literal(_windows[w].End)}");
                }
            }
        }

        if (s_tally.Value is { } skipped && _outsideFiles > 0)
        {
            Interlocked.Add(ref skipped.OutsideFilesSkipped, _outsideFiles * StatementsOf(sql));
        }

        if (s_tally.Value is { } tally && !_hotOnly)
        {
            if (_derived.Count > 0) Interlocked.Add(ref tally.DerivedFileReads, StatementsOf(sql));
            if (rawFiles > 0) Interlocked.Add(ref tally.RawFilesRead, rawFiles * StatementsOf(sql));
        }

        var source = "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
        return sql.Replace(Marker, source, StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="Apply"/> for the recent-plan pick (#11245): the hot table's rows, the derived rows of the archive files that have one (each
    /// standing for its key and type with its <c>max_let</c> as <c>last_execution_time</c>), every row of the files that have none, and the
    /// raw rows of the keys and types the window cuts (<see cref="RecentStraddles"/>), whose derived rows are left out because their
    /// <c>max_let</c> may come from a row outside the window. The statement's own filters apply to all of them.
    /// </summary>
    private string ApplyRecentPlans(DuckDBCommand cmd, string sql)
    {
        var window = _windows[0];
        var branches = new List<string> { $"SELECT {Columns} FROM query_store_stats WHERE server_id = $1" };
        if (!_hotOnly)
        {
            var cutKeys = _rawStraddling.Count > 0 && _fileLowestFirst[0] is not null;
            string start = "", end = "";
            if (cutKeys)
            {
                cmd.Parameters.Add(new DuckDBParameter { Value = window.Start });
                start = "$" + cmd.Parameters.Count;
                cmd.Parameters.Add(new DuckDBParameter { Value = window.End });
                end = "$" + cmd.Parameters.Count;
            }

            if (_derived.Count > 0)
            {
                var derivedColumns = string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns
                    .Concat(["execution_type_desc"])
                    .Concat(QueryStoreIntervalNewestSql.PayloadColumns.Select(c => c == "last_execution_time" ? "max_let AS last_execution_time" : c)));
                branches.Add($"SELECT {derivedColumns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1{(cutKeys ? $" AND NOT {RecentStraddles(start, end)}" : "")}");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1");
            }

            if (cutKeys)
            {
                var from = _fileLowestFirst[0]!.Value > window.Start ? _fileLowestFirst[0]!.Value : window.Start;
                var typedKeys = Keys + ", execution_type_desc";
                var typedJoin = KeyJoin("q", "k") + " AND q.execution_type_desc IS NOT DISTINCT FROM k.execution_type_desc";
                branches.Add($@"SELECT {Columns} FROM {RawFiles(_rawStraddling)} AS q
    SEMI JOIN (SELECT {typedKeys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = $1 AND {RecentStraddles(start, end)}) AS k
        ON {typedJoin}
    WHERE q.server_id = $1 AND q.collection_time BETWEEN {Literal(from)} AND {Literal(window.End)}");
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
}
