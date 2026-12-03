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
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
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
    private readonly PartialPlan? _partials;
    private readonly int _outsideFiles;

    /// <summary>
    /// A derived file the cost statement reads from its partial (#9994): the derived file, its partial, and the windows it lies wholly
    /// inside (bit w of <paramref name="Inside"/> for window w). It lies wholly outside every other window. <paramref name="Dropped"/> are
    /// the databases of the file with a claimed slot another source also holds (#10263): the statement reads their rows whole from the
    /// derived file and none of their plan aggregate rows from the partial, and the file's other databases stand on the partial. The partial
    /// also holds the derived rows of its unclaimed slots, so the statement opens the derived file only for the dropped databases.
    /// </summary>
    internal sealed record PartialFile(string Derived, string Partial, int Inside, IReadOnlyList<string> Dropped);

    /// <summary>
    /// How the cost statement reads the derived files when some partials survive the exclusivity check: <see cref="Survivors"/> from their
    /// partial (their unclaimed rows from the derived file), <see cref="RawDerived"/> whole, and the files wholly outside every window not at all.
    /// </summary>
    internal sealed record PartialPlan(IReadOnlyList<PartialFile> Survivors, IReadOnlyList<string> RawDerived, int OutsideFiles);

    private QueryStoreReducedSource(
        IReadOnlyList<Window> windows, bool ready, bool hotOnly, IReadOnlyList<DateTime?> lowestFirst,
        IReadOnlyList<string> derived, IReadOnlyList<string> rawUnmatched, IReadOnlyList<string> rawStraddling,
        IReadOnlyList<string> derivedStraddling, IReadOnlyList<DateTime?> fileLowestFirst, PartialPlan? partials, int outsideFiles)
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
        _partials = partials;
    }

    /// <summary>True when the cost statement reads some derived file from its partial: <see cref="ApplyCost"/> and the partials statement go together.</summary>
    internal bool UsesPartials => _partials is { Survivors.Count: > 0 };

    /// <summary>The partial plan, for a test to read what the build decided.</summary>
    internal PartialPlan? PartialPlanForTests => _partials;

    /// <summary>The marker the partials statement carries where the plan aggregate rows of the surviving partials are read.</summary>
    internal const string PartialsMarker = "/*QSP*/partials";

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
    /// derived files.
    /// </summary>
    internal sealed class ReadTally
    {
        internal int Builds;
        internal int KeyReads;
        internal int DerivedFileReads;

        /// <summary>
        /// The exclusivity checks that read the hot, pending and raw sources (#9994): run only when some (file, database) of a partial still
        /// stands against the slots of the other partials (<see cref="PartialsOnlyChecks"/>).
        /// </summary>
        internal int ExclusivityChecks;

        /// <summary>The checks of the candidate partials' own slots (#10263): one per call over partials no call has read before, and the only check when no (file, database) can stand.</summary>
        internal int PartialsOnlyChecks;

        /// <summary>
        /// The partials-only checks that ran inside a hold, under the read lock (#10263). A call over partials it has not seen makes its check
        /// before its first hold (<see cref="PrepareVerdictsAsync"/>), so a hold that ends up reading as it does without partials carries none.
        /// </summary>
        internal int HeldPartialsOnlyChecks;

        /// <summary>The holds that took the proof an earlier hold of their call made, because its stamp still held, and ran neither check (#10263).</summary>
        internal int StampReuses;

        /// <summary>The builds that read the derived files as they are read without partials because fewer than <see cref="PartialShareFloor"/> of the candidates' (file, database) pairs stand (#10263).</summary>
        internal int BelowShareFloor;

        /// <summary>The builds that took the partials-only verdicts a call before them kept for the same partials, and ran no partials-only check (#10263).</summary>
        internal int KeptVerdictReuses;

        /// <summary>The holds whose next batch was priced after the next hold's own fixed cost (the hold read partials), and those priced by the rate of the whole hold (it read none, as without partials) (#10263).</summary>
        internal int FixedCostPricedHolds;

        internal int WholeHoldPricedHolds;

        /// <summary>The partials no database of which stands (every claimed database has a claimed slot another source holds): the derived file is read whole.</summary>
        internal int PartialConflicts;

        /// <summary>The (file, database) pairs sent to the raw read while the file's other databases stand on the partial (#10263).</summary>
        internal int DatabasesDropped;

        /// <summary>The partial files the cost statements read the plan aggregate of.</summary>
        internal int PartialFileReads;

        /// <summary>The derived files the cost statements read whole.</summary>
        internal int RawDerivedFileReads;

        /// <summary>
        /// The derived files of surviving partials the cost statements open (#10263): a surviving partial's derived file is opened only for
        /// the databases the partial drops.
        /// </summary>
        internal int UnclaimedDerivedFileReads;

        /// <summary>The surviving partials the cost statements read the unclaimed rows of, from the partial itself (#10263).</summary>
        internal int PartialUnclaimedReads;

        /// <summary>The derived files wholly outside every window the cost statements did not read.</summary>
        internal int OutsideFilesSkipped;

        /// <summary>
        /// The statements that open the derived file of a surviving partial for its dropped databases (#10263), as they were handed to the read:
        /// each names the databases it reads, the dropped databases of its file and no other.
        /// </summary>
        internal readonly ConcurrentBag<string> DroppedDatabaseStatements = new();

        /// <summary>The candidate partials a check found unreadable and set aside (#10263): each is deleted for the next pass to build again, and its derived file is read whole.</summary>
        internal int UnreadablePartials;

        /// <summary>The candidate partials left out of a call because an earlier call found that very file unreadable (#10263): the call does not open it.</summary>
        internal int UnreadablePartialSkips;

        /// <summary>The private connections the check before a call's first hold opened (#10263): none when no derived file of the call has a partial, and none when the kept bounds and the kept verdicts answer.</summary>
        internal int CheckConnections;

        /// <summary>The check's private connections that took the memory and thread limits of the derived file builds (#10263): every one of them.</summary>
        internal int CheckConnectionsLimited;

        /// <summary>The holds that ran again without the partial that failed them (#10263): the statement threw while it read partials, a partial was found damaged and set aside, and the hold read that file's derived file whole.</summary>
        internal int HoldRetries;
    }

    private static readonly AsyncLocal<ReadTally?> s_tally = new();

    /// <summary>Counts one hold's next-batch pricing on the tally of this async flow (#10263): <paramref name="afterFixedCost"/> when the hold read partials.</summary>
    internal static void CountPricing(bool afterFixedCost)
    {
        if (s_tally.Value is not { } tally) return;
        if (afterFixedCost) Interlocked.Increment(ref tally.FixedCostPricedHolds);
        else Interlocked.Increment(ref tally.WholeHoldPricedHolds);
    }

    /// <summary>Starts a tally for the sources built on this async flow from here on.</summary>
    internal static ReadTally TallyForTests()
    {
        var tally = new ReadTally();
        s_tally.Value = tally;
        return tally;
    }

    /// <summary>
    /// Runs <paramref name="run"/> with a source built for <paramref name="windows"/>, inside one read transaction on
    /// <paramref name="connection"/>. The caller holds the store's read lock.
    /// </summary>
    internal static Task<T> RunAsync<T>(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows,
        Func<QueryStoreReducedSource, Task<T>> run, CancellationToken cancellationToken) =>
        RunAsync(connection, duckDb, plan, serverId, windows, partials: false, run, cancellationToken);

    /// <summary>
    /// <see cref="RunAsync{T}(DuckDBConnection, DuckDbInitializer, ArchiveReadPlan, int, IReadOnlyList{Window}, Func{QueryStoreReducedSource, Task{T}}, CancellationToken)"/>
    /// for the two-window cost statement (#9994): with <paramref name="partials"/> the source plans which derived files the statement reads
    /// from their partials and proves them exclusive in the same transaction (<see cref="UsesPartials"/>, <see cref="ApplyCost"/>). The
    /// proof is this hold's own: a stamp of its own that no other hold sees.
    /// </summary>
    internal static Task<T> RunAsync<T>(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows,
        bool partials, Func<QueryStoreReducedSource, Task<T>> run, CancellationToken cancellationToken) =>
        RunAsync(connection, duckDb, plan, serverId, windows, partials ? new ClaimStamp() : null, run, cancellationToken);

    /// <summary>
    /// The same read with the exclusivity proof carried from hold to hold (#10263): <paramref name="stamp"/> is the one a call passes to
    /// every hold it makes, and a hold whose stamp still holds does not run the check again (<see cref="ClaimStamp"/>). Null reads no
    /// partials.
    /// </summary>
    internal static async Task<T> RunAsync<T>(
        DuckDBConnection connection, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows,
        ClaimStamp? stamp, Func<QueryStoreReducedSource, Task<T>> run, CancellationToken cancellationToken)
    {
        while (true)
        {
            var tally = s_tally.Value;
            var readsBefore = tally is null ? default : (Partial: tally.PartialFileReads, Unclaimed: tally.PartialUnclaimedReads, Derived: tally.UnclaimedDerivedFileReads);
            await ExecuteAsync(connection, "BEGIN TRANSACTION", cancellationToken);
            IReadOnlyList<PartialFile> readPartials = Array.Empty<PartialFile>();
            try
            {
                var source = await BuildAsync(connection, duckDb, plan, serverId, windows, stamp, cancellationToken);
                readPartials = source._partials?.Survivors ?? Array.Empty<PartialFile>();
                var result = await run(source);
                await ExecuteAsync(connection, "COMMIT", cancellationToken);
                return result;
            }
            catch (DuckDBException) when (readPartials.Count > 0 && !cancellationToken.IsCancellationRequested)
            {
                Rollback(connection);

                /* The hold threw while its statement read partials (#10263). A partial can fail in a way the check never saw: a damaged page of a
                   column the check does not read. Each partial the hold read is decoded in full on a connection of its own; one that fails is set
                   aside (remembered, deleted, logged) and the hold runs again with its derived file read whole, so the rows are the plain read's.
                   A failure no partial caused is thrown as it was. */
                if (!await SetAsideFailingPartialsAsync(duckDb, readPartials, cancellationToken)) throw;

                /* The failed attempt read none of them. */
                if (tally is not null)
                {
                    tally.PartialFileReads = readsBefore.Partial;
                    tally.PartialUnclaimedReads = readsBefore.Unclaimed;
                    tally.UnclaimedDerivedFileReads = readsBefore.Derived;
                    Interlocked.Increment(ref tally.HoldRetries);
                }
            }
            catch
            {
                Rollback(connection);
                throw;
            }
        }
    }

    private static void Rollback(DuckDBConnection connection)
    {
        try { using var rollback = connection.CreateCommand(); rollback.CommandText = "ROLLBACK"; rollback.ExecuteNonQuery(); }
        catch (DuckDBException) { /* no transaction left to roll back */ }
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
        IReadOnlyList<Window> windows, ClaimStamp? stamp, CancellationToken cancellationToken)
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
        var boundsByPath = new Dictionary<string, DerivedBounds>(StringComparer.OrdinalIgnoreCase);
        PartialPlan? partialPlan = null;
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

            foreach (var path in derived)
            {
                boundsByPath[path] = await BoundsAsync(connection, path, cancellationToken);
            }

            /* A derived file wholly outside every window holds no row that any window's filter passes, and neither does its source: the bounds
               cover every raw row of every key. Neither is read. */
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

            if (stamp is not null && windows.Count == PartialWindows && derived.Count > 0)
            {
                partialPlan = await PlanPartialsAsync(
                    connection, duckDb, serverId, windows, ready, derived, unmatched, derivedStraddling, boundsByPath, stamp, cancellationToken);
            }
        }

        return new QueryStoreReducedSource(windows, ready, hotOnly, lowest, derived, unmatched, straddling, derivedStraddling, fileLowest, partialPlan, outsideFiles);
    }

    /* The partials statement reads two windows: the plan aggregate rows carry one flag for each. */
    private const int PartialWindows = 2;

    /// <summary>
    /// The partial of the derived file at <paramref name="derivedPath"/> when one exists under the name the file's current length and write
    /// time give, slashed.
    /// </summary>
    private static string? PartialOf(string archivePath, string derivedPath)
    {
        var path = QueryStoreDerivedFiles.PartialPathFor(archivePath, derivedPath);
        return path is not null && File.Exists(path) ? Slashed(path) : null;
    }

    /// <summary>
    /// Sorts the derived files into the candidates the cost statement may read from their partials, the files it reads whole (<c>Raw</c>) and
    /// the count wholly outside every window. Per derived file and window the file is wholly inside (every row passes the window's filter),
    /// wholly outside (none does) or cut. A file with a straddling key (<paramref name="straddles"/>) or cut by any window is read whole. A file
    /// inside at least one window and outside the rest, with a partial of its current name, is a candidate. The order of the candidates is the
    /// order of <paramref name="derived"/>.
    /// </summary>
    private static (List<PartialFile> Candidates, List<string> Raw, int Outside) ClassifyDerived(
        DuckDbInitializer duckDb, IReadOnlyList<Window> windows, IReadOnlyList<string> derived,
        Dictionary<string, DerivedBounds> boundsByPath, HashSet<string> straddles)
    {
        var candidates = new List<PartialFile>();
        var raw = new List<string>();
        var outside = 0;
        var tally = s_tally.Value;
        foreach (var path in derived)
        {
            var bounds = boundsByPath[path];
            var inside = 0;
            var cuts = straddles.Contains(path);
            for (var w = 0; w < windows.Count && !cuts; w++)
            {
                if (bounds.AllIn(windows[w])) inside |= 1 << w;
                else if (!bounds.AllOut(windows[w])) cuts = true;
            }

            if (cuts) raw.Add(path);
            else if (inside == 0) outside++;
            else if (PartialOf(duckDb.ArchivePath, path) is { } partial)
            {
                /* A partial an earlier call found unreadable, still the file it set aside (same length and write time), is not opened again:
                   its derived file is read whole until a pass builds the partial anew. */
                if (IsUnreadable(duckDb, partial))
                {
                    if (tally is not null) Interlocked.Increment(ref tally.UnreadablePartialSkips);
                    TryDeleteUnreadable(partial);
                    raw.Add(path);
                }
                else
                {
                    candidates.Add(new PartialFile(path, partial, inside, []));
                }
            }
            else raw.Add(path);
        }

        return (candidates, raw, outside);
    }

    /* The partials a call found unreadable, per store object (#10263), each by its normalized path with the identity (path, length and write
       time) the unreadable file had: a file that is written anew, as a pass writes the partial it rebuilds, has another identity and is
       read again. A store's entries go with the store. */
    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<string, string>> s_unreadablePartials = new();

    /// <summary>Forgets the partials found unreadable for <paramref name="store"/>, so a test finds one again.</summary>
    internal static void ForgetUnreadablePartialsForTests(DuckDbInitializer store) => s_unreadablePartials.Remove(store);

    private static bool IsUnreadable(DuckDbInitializer store, string partialPath) =>
        s_unreadablePartials.TryGetValue(store, out var set)
        && set.TryGetValue(Normalized(partialPath), out var identity)
        && string.Equals(identity, FileIdentity("p", Normalized(partialPath)), StringComparison.Ordinal);

    /// <summary>A file a call left out as unreadable that is still there is deleted again: the pass that builds the partial anew starts when it is gone.</summary>
    private static void TryDeleteUnreadable(string partialPath) => QueryStoreDerivedFiles.TryDeletePartial(partialPath);

    /// <summary>The most partials a store remembers as unreadable: a store at the limit forgets them all, and a damaged file is found again by its next probe.</summary>
    internal const int MaxUnreadablePartials = 64;

    /// <summary>How many partials <paramref name="store"/> remembers as unreadable, for a test.</summary>
    internal static int UnreadablePartialCountForTests(DuckDbInitializer store) =>
        s_unreadablePartials.TryGetValue(store, out var set) ? set.Count : 0;

    /// <summary>
    /// Forgets, in every store, the unreadable partials whose file is gone or is no longer the file that was set aside (a pass built the
    /// partial anew), so the negative cache holds only files that are still damaged. Returns how many it forgot.
    /// </summary>
    internal static int PruneUnreadablePartials()
    {
        var pruned = 0;
        foreach (var (_, set) in s_unreadablePartials)
        {
            foreach (var (key, identity) in set)
            {
                if (string.Equals(identity, FileIdentity("p", key), StringComparison.Ordinal)) continue;
                if (set.TryRemove(key, out _)) pruned++;
            }
        }

        return pruned;
    }

    /* The partials a test marked to fail their next probes: a probe of such a partial reads a file that is not there, a real DuckDB
       failure that does not repeat once the count is spent. */
    private static readonly ConcurrentDictionary<string, int> s_probeFaultsForTests = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Makes the next <paramref name="times"/> probes of <paramref name="partialPath"/> fail, whatever the file holds.</summary>
    internal static void FailNextProbesForTests(string partialPath, int times) => s_probeFaultsForTests[Normalized(partialPath)] = times;

    private static string ProbeTarget(string partialPath)
    {
        var key = Normalized(partialPath);
        return s_probeFaultsForTests.TryGetValue(key, out var left) && left > 0 && s_probeFaultsForTests.TryUpdate(key, left - 1, left)
            ? partialPath + ".missing"
            : partialPath;
    }

    /// <summary>
    /// Decodes every column of every row of the partial: a hash over the whole row. The statement reads a partial's aggregate and unclaimed
    /// rows in full, so a damaged page of any column fails here, not only a page of the slot columns the check reads.
    /// </summary>
    private static async Task ProbePartialAsync(DuckDBConnection connection, string partialPath, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT max(hash(t)) FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(ProbeTarget(partialPath))}') AS t";
        await cmd.ExecuteScalarAsync(cancellationToken);
    }

    /// <summary>
    /// Null when the partial reads. When the probe fails on <paramref name="connection"/> it is made once more on a connection of its own:
    /// a failure that does not repeat (a transient I/O error, a connection that failed) is no damaged file, and the file stays. The message of
    /// the failure that repeated otherwise.
    /// </summary>
    private static async Task<string?> ProbeFailureAsync(DuckDBConnection connection, string partialPath, CancellationToken cancellationToken)
    {
        try
        {
            await ProbePartialAsync(connection, partialPath, cancellationToken);
            return null;
        }
        catch (DuckDBException) when (!cancellationToken.IsCancellationRequested)
        {
            /* Probed again below, on a connection nothing else has used. */
        }

        try
        {
            using var fresh = new DuckDBConnection("DataSource=:memory:");
            await fresh.OpenAsync(cancellationToken);
            await ProbePartialAsync(fresh, partialPath, cancellationToken);
            return null;
        }
        catch (DuckDBException ex) when (!cancellationToken.IsCancellationRequested)
        {
            return ex.Message;
        }
    }

    /// <summary>
    /// The candidates among <paramref name="candidates"/> whose partial cannot be read (#10263): each one is decoded in full
    /// (<see cref="ProbePartialAsync"/>), and one that fails on two connections is remembered as unreadable (<see cref="IsUnreadable"/>),
    /// logged once, and deleted so the next pass builds it again. The derived file of each is read whole, as a file with no partial is.
    /// Empty when every partial reads: the failure that sent the caller here was not a partial's.
    /// </summary>
    internal static async Task<List<PartialFile>> SetAsideUnreadablePartialsAsync(
        DuckDBConnection connection, DuckDbInitializer duckDb, IReadOnlyList<PartialFile> candidates, CancellationToken cancellationToken)
    {
        var unreadable = new List<PartialFile>();
        var tally = s_tally.Value;
        foreach (var candidate in candidates)
        {
            if (await ProbeFailureAsync(connection, candidate.Partial, cancellationToken) is not { } failure) continue;

            unreadable.Add(candidate);
            var set = s_unreadablePartials.GetOrCreateValue(duckDb);
            var key = Normalized(candidate.Partial);
            var identity = FileIdentity("p", key);
            if (set.TryGetValue(key, out var known) && string.Equals(known, identity, StringComparison.Ordinal)) continue;

            if (set.Count >= MaxUnreadablePartials) set.Clear();
            set[key] = identity;
            if (tally is not null) Interlocked.Increment(ref tally.UnreadablePartials);
            var deleted = QueryStoreDerivedFiles.TryDeletePartial(candidate.Partial);
            AppLogger.Warn("QueryStoreReducedSource", UnreadableMessage(candidate.Partial, failure, deleted));
        }

        return unreadable;
    }

    /// <summary>The log line of a partial set aside as unreadable: what the failure was and what became of the file.</summary>
    internal static string UnreadableMessage(string partialPath, string failure, bool deleted) =>
        $"The partial {partialPath} cannot be read ({failure}); its derived file is read whole and the partial is " +
        (deleted
            ? "deleted for the next pass to build again"
            : "not deleted (a reader holds it open): every call tries to delete it again until that succeeds");

    /// <summary>
    /// Sets aside the partials among <paramref name="read"/> that cannot be decoded, on a private connection (a failed statement can leave the
    /// hold's own unusable). True when at least one was found.
    /// </summary>
    private static async Task<bool> SetAsideFailingPartialsAsync(DuckDbInitializer duckDb, IReadOnlyList<PartialFile> read, CancellationToken cancellationToken)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        await connection.OpenAsync(cancellationToken);
        QueryStoreDerivedFiles.ApplyBuildLimits(connection, duckDb.ArchivePath);
        return (await SetAsideUnreadablePartialsAsync(connection, duckDb, read, cancellationToken)).Count > 0;
    }

    /// <summary>
    /// The private in-memory connection of the check before a call's first hold. It opens on the first read the kept bounds and the kept
    /// verdicts do not answer, and takes the memory and thread limits of the derived file builds, so a call over partials whose bounds and
    /// verdicts are kept pays for no DuckDB instance and a check that does read runs as the builds do (#10263).
    /// </summary>
    private sealed class CheckConnection : IDisposable
    {
        private readonly DuckDbInitializer _duckDb;
        private DuckDBConnection? _connection;

        internal CheckConnection(DuckDbInitializer duckDb)
        {
            _duckDb = duckDb;
        }

        internal async Task<DuckDBConnection> OpenAsync(CancellationToken cancellationToken)
        {
            if (_connection is not null) return _connection;
            var connection = new DuckDBConnection("DataSource=:memory:");
            try
            {
                await connection.OpenAsync(cancellationToken);
                if (s_tally.Value is { } opened) Interlocked.Increment(ref opened.CheckConnections);
                _duckDb.ApplyPrefetchSetting(connection);
                if (QueryStoreDerivedFiles.ApplyBuildLimits(connection, _duckDb.ArchivePath) && s_tally.Value is { } limited) Interlocked.Increment(ref limited.CheckConnectionsLimited);
            }
            catch
            {
                connection.Dispose();
                throw;
            }

            _connection = connection;
            return connection;
        }

        public void Dispose() => _connection?.Dispose();
    }

    /// <summary>
    /// Makes the partials-only verdicts of the call's candidate partials before the call's first hold takes the read lock (#10263), and hands
    /// them to <paramref name="stamp"/> for that hold to take. The verdicts read nothing but the partials' own slot rows, so the check needs no
    /// store table and no lock: a call over partials no call has read before pays for it here, once, and a hold that then reads as it does
    /// without partials (below the share floor) holds the read lock for exactly what the read without partials holds it for. A call over
    /// partials an earlier call kept the verdicts of takes them from there.
    /// <para>The candidates are the derived files the windows leave wholly inside some window and outside the rest, as the hold finds them
    /// when no file has a straddling key. When the hold finds another set (a file has a straddling key) the verdicts made here do not match its
    /// key and the hold makes its own check, so the answer is never different, only the check's place. Any failure to read a file here leaves
    /// the check to the hold.</para>
    /// </summary>
    internal static async Task<bool> PrepareVerdictsAsync(
        ClaimStamp stamp, DuckDbInitializer duckDb, ArchiveReadPlan plan, int serverId, IReadOnlyList<Window> windows, CancellationToken cancellationToken)
    {
        if (windows.Count != PartialWindows || plan.IsHot("query_store_stats")) return false;
        using var check = new CheckConnection(duckDb);
        var madeAStep = false;
        try
        {
            var folder = QueryStoreDerivedFiles.FolderFor(duckDb.ArchivePath);
            var derived = new List<string>();
            foreach (var source in QueryStoreDerivedFiles.SourceFiles(duckDb.ArchivePath))
            {
                var name = QueryStoreDerivedFiles.DerivedNameFor(source);
                var derivedPath = name is null ? null : Path.Combine(folder, name);
                if (derivedPath is not null && File.Exists(derivedPath)) derived.Add(Slashed(derivedPath));
            }

            /* A call over derived files none of which has a partial has no check to make: it opens no connection and reads no bounds. */
            if (!derived.Any(path => PartialOf(duckDb.ArchivePath, path) is { } partial && !IsUnreadable(duckDb, partial))) return false;
            madeAStep = true;

            /* The check reads Parquet only (the derived files' bounds and the partials' slot rows), so it runs on a private in-memory
               connection, as the builds of the derived files and of the partials do: it opens no store connection and takes no read lock, so
               the archive reset, which waits for the write lock, is never waited on by it and never runs under it (#7217). The connection
               opens on the first bounds or verdict read the kept ones do not answer (CheckConnection). */
            var boundsByPath = new Dictionary<string, DerivedBounds>(StringComparer.OrdinalIgnoreCase);
            foreach (var path in derived)
            {
                boundsByPath[path] = KeptBounds(path) ?? await BoundsAsync(await check.OpenAsync(cancellationToken), path, cancellationToken);
            }

            derived.RemoveAll(path => windows.All(w => boundsByPath[path].AllOut(w)));
            var (candidates, _, _) = ClassifyDerived(duckDb, windows, derived, boundsByPath, new HashSet<string>(StringComparer.OrdinalIgnoreCase));
            while (candidates.Count > 0)
            {
                var partialPaths = candidates.Select(c => c.Partial).ToList();
                try
                {
                    var verdicts = await PartialsOnlyVerdictsAsync(check.OpenAsync, duckDb, serverId, ready: false, partialPaths, [], heldBy: null, cancellationToken);
                    stamp.Prepare(VerdictKey(serverId, partialPaths), verdicts);
                    return true;
                }
                catch (DuckDBException) when (!cancellationToken.IsCancellationRequested)
                {
                    /* A partial that cannot be read is set aside (its derived file is read whole) and the check is made over the rest. A
                       failure that is no partial's is left to the call's first hold, which makes the check itself. */
                    var unreadable = await SetAsideUnreadablePartialsAsync(await check.OpenAsync(cancellationToken), duckDb, candidates, cancellationToken);
                    if (unreadable.Count == 0) return true;
                    candidates.RemoveAll(c => unreadable.Any(u => string.Equals(u.Partial, c.Partial, StringComparison.Ordinal)));
                }
            }

            return true;
        }
        catch (Exception ex) when (ex is DuckDBException or IOException or UnauthorizedAccessException)
        {
            /* A file went while it was read, or could not be read: the call's first hold makes the check itself. */
            return madeAStep;
        }
    }

    /// <summary>
    /// Decides which derived files the cost statement reads from their partials (#9994). Per derived file and window the file is wholly
    /// inside (every row passes the window's filter), wholly outside (none does) or cut. A file with a straddling key or cut by any window is
    /// read whole. A file outside every window is not read: none of its rows passes any window, so no step of the statement can see them.
    /// A file inside at least one window and outside the rest, with a partial of its current name, is a candidate. A candidate is read from
    /// its partial database by database (#10263): a database stands when none of the slots its partial claims is held by anything else the
    /// statement reads (<see cref="ClaimVerdictsAsync"/>), and a database that does not is read whole from the derived file while the file's
    /// other databases stand. A candidate no database of which stands is read whole.
    /// Null when no partial survives: the statement is then the one with no partials, over the whole source.
    /// </summary>
    private static async Task<PartialPlan?> PlanPartialsAsync(
        DuckDBConnection connection, DuckDbInitializer duckDb, int serverId, IReadOnlyList<Window> windows, bool ready,
        IReadOnlyList<string> derived, IReadOnlyList<string> unmatched, IReadOnlyList<string> derivedStraddling,
        Dictionary<string, DerivedBounds> boundsByPath, ClaimStamp stamp, CancellationToken cancellationToken)
    {
        var (candidates, raw, outside) = ClassifyDerived(
            duckDb, windows, derived, boundsByPath, new HashSet<string>(derivedStraddling, StringComparer.OrdinalIgnoreCase));

        if (candidates.Count == 0) return null;

        var tally = s_tally.Value;
        var partialPaths = candidates.Select(c => c.Partial).ToList();

        /* The proof an earlier hold of the call made stands while every file it read and every hot slot it saw reads the same (ClaimStamp):
           this hold takes it and runs neither check. */
        var files = FilesIdentity(ready, partialPaths, raw, unmatched);
        string? hot = null;
        Dictionary<string, ClaimVerdict> verdicts;
        if (stamp.For(files) is { } kept && (kept.Hot is null || kept.Hot == (hot = await HotIdentityAsync(connection, serverId, ready, cancellationToken))))
        {
            verdicts = kept.Verdicts;
            if (tally is not null) Interlocked.Increment(ref tally.StampReuses);
        }
        else
        {
            /* A (file, database) whose claimed slot another candidate partial lists cannot stand, whatever else the statement reads, and the
               partials' own slot rows are a small read. When no (file, database) is left standing the hot table, the pending rows and the raw
               files are not read at all: the check could only confirm what is known. */
            var checkFrom = Stopwatch.GetTimestamp();
            verdicts = await PartialsOnlyVerdictsAsync(_ => Task.FromResult(connection), duckDb, serverId, ready, partialPaths, unmatched, heldBy: stamp, cancellationToken);
            string? stamped = null;
            if (verdicts.Values.Any(v => v.Stands) && !BelowShareFloor(candidates, verdicts))
            {
                /* The hot slots are fingerprinted in this transaction, before the check reads them, so the stamp names the slots the proof saw. */
                stamped = hot ?? await HotIdentityAsync(connection, serverId, ready, cancellationToken);
                if (tally is not null) Interlocked.Increment(ref tally.ExclusivityChecks);
                verdicts = await ClaimVerdictsAsync(connection, serverId, ready, partialPaths, raw, unmatched, partialsOnly: false, cancellationToken);
            }

            stamp.Keep(files, stamped, verdicts);
            stamp.AddCheck(Stopwatch.GetElapsedTime(checkFrom));
        }

        /* The share of (file, database) pairs that can stand is known before any statement reads a partial: when it is below what pays for the
           partials' check and statements, the call reads the derived files as it does without partials (no full check, no partial statement). */
        if (BelowShareFloor(candidates, verdicts))
        {
            if (tally is not null) Interlocked.Increment(ref tally.BelowShareFloor);
            return null;
        }

        var survivors = new List<PartialFile>();
        foreach (var candidate in candidates)
        {
            if (verdicts.TryGetValue(Normalized(candidate.Partial), out var verdict) && verdict.Stands)
            {
                survivors.Add(candidate with { Dropped = verdict.Conflicting.Order(StringComparer.Ordinal).ToList() });
                if (tally is not null) Interlocked.Add(ref tally.DatabasesDropped, verdict.Conflicting.Count);
            }
            else
            {
                raw.Add(candidate.Derived);
                if (tally is not null && verdict is { Claimed.Count: > 0 }) Interlocked.Increment(ref tally.PartialConflicts);
            }
        }

        return survivors.Count == 0 ? null : new PartialPlan(survivors, raw, outside);
    }

    private static string Normalized(string path) => Slashed(Path.GetFullPath(path));

    /* The partials-only verdicts of a set of partials, kept for the next call that reads the same set (#10263). The verdicts read nothing but
       the partials' own slot rows, so they are a function of the partials, each written once under a name that carries its derived file's length
       and write time: the same paths, lengths and write times are the same verdicts, whatever the windows and the hot part hold. A call that
       finds its set here runs no partials-only check, and reads as it does without partials when the verdicts leave nothing to read from them.
       The sets are kept per store object, so two stores never share one and a store's sets go with it. */
    private static readonly ConditionalWeakTable<DuckDbInitializer, ConcurrentDictionary<string, KeptVerdicts>> s_partialsOnlyVerdicts = new();

    /// <summary>The most sets a store keeps: a store at the limit drops the set kept first for the next one, so the sets of the other servers stay.</summary>
    internal const int MaxKeptVerdictSets = 16;

    /// <summary>One kept set of verdicts and the place it was last used in, so a store at its limit drops the one used longest ago.</summary>
    private sealed class KeptVerdicts
    {
        internal KeptVerdicts(long order, Dictionary<string, ClaimVerdict> verdicts)
        {
            Order = order;
            Verdicts = verdicts;
        }

        internal long Order;

        internal Dictionary<string, ClaimVerdict> Verdicts { get; }
    }

    private static long s_keptOrder;

    /// <summary>Forgets the partials-only verdicts kept for <paramref name="store"/>, so a test reads them again.</summary>
    internal static void ForgetKeptVerdictsForTests(DuckDbInitializer store) => s_partialsOnlyVerdicts.Remove(store);

    private static string VerdictKey(int serverId, IEnumerable<string> partialPaths) =>
        string.Create(CultureInfo.InvariantCulture, $"{serverId}\n{string.Join("\n", partialPaths.Select(p => FileIdentity("p", p)))}");

    /// <summary>
    /// The partials-only verdicts of <paramref name="partialPaths"/>: the ones this call prepared before its first hold when
    /// <paramref name="heldBy"/> (the call's stamp, from inside one of its holds) has them, else the ones an earlier call kept, else the
    /// check, which is then kept. <paramref name="heldBy"/> is null for the check a call makes before its first hold.
    /// </summary>
    private static async Task<Dictionary<string, ClaimVerdict>> PartialsOnlyVerdictsAsync(
        Func<CancellationToken, Task<DuckDBConnection>> connection, DuckDbInitializer duckDb, int serverId, bool ready, IReadOnlyList<string> partialPaths,
        IReadOnlyList<string> unmatched, ClaimStamp? heldBy, CancellationToken cancellationToken)
    {
        var tally = s_tally.Value;
        var key = VerdictKey(serverId, partialPaths);
        if (heldBy?.TakePrepared(key) is { } prepared) return prepared;

        var sets = s_partialsOnlyVerdicts.GetOrCreateValue(duckDb);
        if (sets.TryGetValue(key, out var kept))
        {
            if (tally is not null) Interlocked.Increment(ref tally.KeptVerdictReuses);

            /* The set is the most recently used, so a store at its limit drops the one used longest ago. */
            Interlocked.Exchange(ref kept.Order, Interlocked.Increment(ref s_keptOrder));
            return kept.Verdicts;
        }

        if (tally is not null)
        {
            Interlocked.Increment(ref tally.PartialsOnlyChecks);
            if (heldBy is not null) Interlocked.Increment(ref tally.HeldPartialsOnlyChecks);
        }

        var verdicts = await ClaimVerdictsAsync(await connection(cancellationToken), serverId, ready, partialPaths, [], unmatched, partialsOnly: true, cancellationToken);
        if (sets.Count >= MaxKeptVerdictSets && sets.OrderBy(e => e.Value.Order).Select(e => e.Key).FirstOrDefault() is { } oldest) sets.TryRemove(oldest, out _);
        sets[key] = new KeptVerdicts(Interlocked.Increment(ref s_keptOrder), verdicts);
        return verdicts;
    }

    /// <summary>
    /// The least share of the candidate partials' (file, database) pairs that must stand for the partials to be read (#10263): a pair stands
    /// when its database claims a slot and none of its claimed slots is held by another source. Below it the partials' check, the anti join
    /// of each surviving file and the partial statement cost more than the standing pairs save, and the call reads exactly as it does
    /// without partials. Set from the lab (NOTES-10263, round 3).
    /// </summary>
    internal const double PartialShareFloor = 0.5;

    /// <summary>
    /// True when some (file, database) pair stands, and fewer than <see cref="PartialShareFloor"/> of the candidates' pairs do. With no
    /// pair standing the plan is already the one without partials. The pairs are every database a candidate partial lists a slot of.
    /// </summary>
    private static bool BelowShareFloor(IReadOnlyList<PartialFile> candidates, Dictionary<string, ClaimVerdict> verdicts)
    {
        var standing = 0;
        var listed = 0;
        foreach (var candidate in candidates)
        {
            if (!verdicts.TryGetValue(Normalized(candidate.Partial), out var verdict)) continue;
            listed += verdict.Listed.Count;
            if (verdict.Stands) standing += verdict.Claimed.Count - verdict.Conflicting.Count;
        }

        return standing > 0 && standing < PartialShareFloor * listed;
    }

    /// <summary>The databases a partial claims a slot of, and those of them with a claimed slot some other source holds.</summary>
    internal sealed class ClaimVerdict
    {
        /// <summary>Every database the partial lists a slot of, claimed or not: the (file, database) pairs the file has.</summary>
        internal readonly HashSet<string> Listed = new(StringComparer.Ordinal);

        internal readonly HashSet<string> Claimed = new(StringComparer.Ordinal);

        internal readonly HashSet<string> Conflicting = new(StringComparer.Ordinal);

        /// <summary>True when some claimed database has no conflicting slot: the partial's rows of it are read in place of the derived file's.</summary>
        internal bool Stands => Claimed.Count > Conflicting.Count;
    }

    /// <summary>
    /// What one call proved about its partials, carried from one of its holds to the next (#10263). The check proves each (file, database)
    /// exclusive in the read transaction of the hold that runs it, and costs a read of every partial's slots and of the hot part on every
    /// hold if each hold runs it. A later hold of the same call takes that proof as its own while everything the proof read still reads the
    /// same, which the hold finds out without running the check:
    /// <list type="bullet">
    /// <item>The files the check read, each by path, length and last write time: the candidate partials, the derived files read whole and
    /// the raw files with no derived file. A partial, a derived file and an archive source are each written once under a name that carries
    /// the length and the write time of the file it stands for, so the same path, length and time is the same rows.</item>
    /// <item>The slots the hot part held when the proof read them, as a count of the distinct (database, interval) slots of the server and
    /// the sum of their hashes (<see cref="HotIdentityAsync"/>), when the proof read them: a proof the partials alone settled does not
    /// depend on the hot part. A slot stored since by the collector or the backfill, or one that left the hot part, changes both. The
    /// fingerprint is read in the later hold's own transaction, so the proof is never older than a slot the hold can see.</item>
    /// </list>
    /// A hold whose files or hot slots differ runs the check again and replaces the stamp with its own proof.
    /// </summary>
    internal sealed class ClaimStamp
    {
        private string? _files;
        private string? _hot;
        private Dictionary<string, ClaimVerdict>? _verdicts;
        private TimeSpan _checkSpent;
        private string? _preparedKey;
        private Dictionary<string, ClaimVerdict>? _prepared;

        /// <summary>Keeps the partials-only verdicts the call made before its first hold (<see cref="PrepareVerdictsAsync"/>), under the key of the partials they were made for.</summary>
        internal void Prepare(string key, Dictionary<string, ClaimVerdict> verdicts)
        {
            _preparedKey = key;
            _prepared = verdicts;
        }

        /// <summary>The verdicts prepared for exactly the partials of <paramref name="key"/>, once: the first hold takes them, a later one reads the kept set.</summary>
        internal Dictionary<string, ClaimVerdict>? TakePrepared(string key)
        {
            if (_prepared is null || !string.Equals(_preparedKey, key, StringComparison.Ordinal)) return null;
            var verdicts = _prepared;
            _prepared = null;
            _preparedKey = null;
            return verdicts;
        }

        /// <summary>Adds the time a check took to the time the hold's source build spent on checks.</summary>
        internal void AddCheck(TimeSpan spent) => _checkSpent += spent;

        /// <summary>
        /// The time the checks of the hold that just built its source took, once: the next hold spends none of it while the stamp holds,
        /// so the read prices that hold's fixed cost without it (<c>NextBatchRows</c>).
        /// </summary>
        internal TimeSpan TakeCheckSpent()
        {
            var spent = _checkSpent;
            _checkSpent = TimeSpan.Zero;
            return spent;
        }

        /// <summary>The proof, with the hot fingerprint it took (null when it took none), when it read exactly <paramref name="files"/>.</summary>
        internal (Dictionary<string, ClaimVerdict> Verdicts, string? Hot)? For(string files) =>
            _verdicts is not null && string.Equals(_files, files, StringComparison.Ordinal) ? (_verdicts, _hot) : null;

        internal void Keep(string files, string? hot, Dictionary<string, ClaimVerdict> verdicts)
        {
            _files = files;
            _hot = hot;
            _verdicts = verdicts;
        }
    }

    /// <summary>The identity of the files a check reads (<see cref="ClaimStamp"/>): each one's path, length and last write time, and whether the hot part is the newest table.</summary>
    private static string FilesIdentity(bool ready, IEnumerable<string> partials, IEnumerable<string> derived, IEnumerable<string> unmatched) =>
        string.Join("\n", new[] { ready ? "ready" : "raw hot" }
            .Concat(partials.Select(p => FileIdentity("p", p)))
            .Concat(derived.Select(d => FileIdentity("d", d)))
            .Concat(unmatched.Select(u => FileIdentity("u", u))));

    private static string FileIdentity(string tag, string path)
    {
        var info = new FileInfo(path);
        return info.Exists
            ? string.Create(CultureInfo.InvariantCulture, $"{tag}|{path}|{info.Length}|{info.LastWriteTimeUtc.Ticks}")
            : $"{tag}|{path}|gone";
    }

    /// <summary>
    /// The fingerprint of the slots the hot part holds for the server (<see cref="ClaimStamp"/>): how many distinct (database, interval)
    /// slots, and the sum of a 64-bit hash of each. Two different sets of slots share both only by a collision of those hashes.
    /// </summary>
    private static async Task<string> HotIdentityAsync(DuckDBConnection connection, int serverId, bool ready, CancellationToken cancellationToken)
    {
        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.CommandText = $@"SELECT count(*)::VARCHAR, coalesce(sum(hash(database_name || chr(31) || iid::VARCHAR)::HUGEINT), 0)::VARCHAR
FROM (SELECT database_name, iid FROM ({string.Join("\nUNION ALL\n", HotSlotSelects(ready))}) WHERE database_name IS NOT NULL GROUP BY ALL)";
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return reader.GetString(0) + "/" + reader.GetString(1);
    }

    private const string SlotColumns = "database_name, runtime_stats_interval_id AS iid";

    private const string SlotNotNull = "runtime_stats_interval_id IS NOT NULL";

    /// <summary>The selects of the slots the hot part holds for the server: the newest table and the pending rows, or the raw hot table when the newest table is not ready.</summary>
    private static List<string> HotSlotSelects(bool ready) => ready
        ?
        [
            $"SELECT '' AS f, {SlotColumns} FROM {QueryStoreIntervalNewestSql.NewestTable} WHERE server_id = $1 AND {SlotNotNull} GROUP BY ALL",
            $"SELECT '' AS f, {SlotColumns} FROM {QueryStoreIntervalNewestSql.PendingTable} WHERE server_id = $1 AND {SlotNotNull} GROUP BY ALL",
        ]
        : [$"SELECT '' AS f, {SlotColumns} FROM query_store_stats WHERE server_id = $1 AND {Regular} AND {SlotNotNull} GROUP BY ALL"];

    /// <summary>
    /// For each of <paramref name="partials"/> with a claimed slot, per database, whether some other source holds a claimed slot of it: the
    /// exclusivity check (#9994, per (file, database) since #10263). A slot is (database, runtime stats interval) of the server, and a
    /// partial claims a slot only for the interval keys no other row of its own derived file shares a slot with, so a claimed slot's keys
    /// are all in the partial's derived file. The statement reads the same rows from somewhere else when another source holds a row of
    /// any of them: the hot newest table and the pending rows (or the hot table itself when the newest table is not ready), every derived
    /// file read whole, every raw file with no derived file, and every slot, claimed or not, of every other partial. The raw rows of a
    /// straddling source are keys of its derived file, so its derived file's slots hold them. A slot with a NULL interval id is never
    /// claimed and never compared, and a NULL database is never claimed by the plan aggregate rows. The check is not limited to a window:
    /// more conflicts only send more databases to the read that is always exact. With <paramref name="partialsOnly"/> the held slots are
    /// the other partials' only, which is the part of the check that costs a read of the partials alone.
    /// </summary>
    private static async Task<Dictionary<string, ClaimVerdict>> ClaimVerdictsAsync(
        DuckDBConnection connection, int serverId, bool ready, IReadOnlyList<string> partials,
        List<string> rawDerived, IReadOnlyList<string> unmatched, bool partialsOnly, CancellationToken cancellationToken)
    {
        var held = new List<string>
        {
            $"SELECT filename AS f, {SlotColumns} FROM read_parquet({List(partials)}, filename=true, union_by_name=true) WHERE kind = {QueryStoreDerivedFiles.SlotKind} AND server_id = $1 AND {SlotNotNull}",
        };
        if (!partialsOnly)
        {
            held.AddRange(HotSlotSelects(ready));

            if (rawDerived.Count > 0)
            {
                held.Add($"SELECT '' AS f, {SlotColumns} FROM read_parquet({List(rawDerived)}, union_by_name=true) WHERE server_id = $1 AND {SlotNotNull} GROUP BY ALL");
            }

            if (unmatched.Count > 0)
            {
                held.Add($"SELECT '' AS f, {SlotColumns} FROM {RawFiles(unmatched)} WHERE server_id = $1 AND {Regular} AND {SlotNotNull} GROUP BY ALL");
            }
        }

        using var cmd = connection.CreateCommand();
        cmd.Parameters.Add(new DuckDBParameter { Value = serverId });
        cmd.CommandText = $@"SELECT c.f, c.database_name, bool_or(c.claimed) AS claimed, bool_or(c.claimed AND h.iid IS NOT NULL) AS conflict
FROM (SELECT filename AS f, {SlotColumns}, claimed FROM read_parquet({List(partials)}, filename=true, union_by_name=true)
      WHERE kind = {QueryStoreDerivedFiles.SlotKind} AND server_id = $1) AS c
LEFT JOIN ({string.Join("\nUNION ALL\n", held)}) AS h
  ON  c.claimed
  AND h.database_name = c.database_name
  AND h.iid = c.iid
  AND h.f <> c.f
GROUP BY c.f, c.database_name";
        var verdicts = new Dictionary<string, ClaimVerdict>(StringComparer.OrdinalIgnoreCase);
        using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(1)) continue;
            var file = Normalized(reader.GetString(0));
            if (!verdicts.TryGetValue(file, out var verdict)) verdicts[file] = verdict = new ClaimVerdict();
            var database = reader.GetString(1);
            verdict.Listed.Add(database);
            if (!reader.GetBoolean(2)) continue;
            verdict.Claimed.Add(database);
            if (reader.GetBoolean(3)) verdict.Conflicting.Add(database);
        }

        return verdicts;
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
        /// <c>collection_time</c> after E. Each of those holds for some key only if it holds for the file's bounds.
        /// </summary>
        internal bool MayStraddle(Window window) =>
            MinFirstCt is { } firstCt && firstCt <= window.End
            && (AnyNullMaxLet || MaxMaxLet >= window.Start)
            && (AnyNullMinLet || MinMinLet < window.Start || MaxCollectionTime > window.End);

        /// <summary>True when every key of the file is exact in <paramref name="window"/>: its newest row passes the window's filter, and so does every older row.</summary>
        internal bool AllIn(Window window) =>
            !AnyNullMinLet && MinMinLet is { } minLet && minLet >= Micro(window.Start) && MaxCollectionTime is { } collected && collected <= Micro(window.End);

        /// <summary>True when no row of the file passes <paramref name="window"/>'s filter: every key's newest <c>last_execution_time</c> is before its start, or every row was collected after its end.</summary>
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

    /// <summary>The bounds an earlier read kept for the file as it is now (same length and write time), or null when none are kept.</summary>
    private static DerivedBounds? KeptBounds(string path)
    {
        var info = new FileInfo(path);
        return s_bounds.TryGetValue(path, out var kept) && kept.Length == info.Length && kept.Written == info.LastWriteTimeUtc ? kept.Bounds : null;
    }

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
    internal string Apply(DuckDBCommand cmd, string sql) => ApplyCore(cmd, sql, cost: false);

    /// <summary>
    /// <see cref="Apply"/> for the partials statement (#9994, <c>PlanRegressionCostPairPartialsSql</c>). The source marker is replaced by the
    /// rows the statement reads raw: every derived file the plan reads whole, and the unclaimed rows of each surviving partial's derived
    /// file (an anti join against the partial's claimed slots), with no file wholly outside every window, and every other branch as
    /// <see cref="Apply"/> builds it. The partials marker is replaced by the plan aggregate rows of the surviving partials, each flagged
    /// with the windows its file lies inside; the statement applies the secondary-replica and database filters to them. The caller uses it
    /// only when <see cref="UsesPartials"/>.
    /// </summary>
    internal string ApplyCost(DuckDBCommand cmd, string sql)
    {
        if (_partials is not { Survivors.Count: > 0 } plan) throw new InvalidOperationException("The source holds no surviving partial.");
        var text = ApplyCore(cmd, sql, cost: true);
        var selects = plan.Survivors
            .GroupBy(f => (f.Inside, Dropped: DroppedFilter(f)))
            .OrderBy(g => g.Key.Inside)
            .ThenBy(g => g.Key.Dropped, StringComparer.Ordinal)
            .Select(g => $@"SELECT database_name, query_id, plan_id, replica_role,
        {((g.Key.Inside & 1) != 0 ? "true" : "false")} AS in_w0, {((g.Key.Inside & 2) != 0 ? "true" : "false")} AS in_w1,
        s_exec::HUGEINT AS s_exec, s_cpu::HUGEINT AS s_cpu, s_dur::HUGEINT AS s_dur, s_rows::HUGEINT AS s_rows, n, n_rc, max_let,
        is_forced, max_fail, max_cid, pt, ph, min_h, max_h
    FROM read_parquet({List(g.Select(f => f.Partial))}, union_by_name=true)
    WHERE kind = {QueryStoreDerivedFiles.AggregateKind} AND server_id = $1{g.Key.Dropped}");
        var tally = s_tally.Value;
        if (tally is not null)
        {
            for (var at = text.IndexOf(PartialsMarker, StringComparison.Ordinal); at >= 0; at = text.IndexOf(PartialsMarker, at + PartialsMarker.Length, StringComparison.Ordinal))
            {
                Interlocked.Add(ref tally.PartialFileReads, plan.Survivors.Count);
            }
        }

        return text.Replace(PartialsMarker, "(\n" + string.Join("\nUNION ALL\n", selects) + "\n)", StringComparison.Ordinal);
    }

    /// <summary>
    /// The predicate that leaves the dropped databases of <paramref name="file"/> out of rows read from its partial (#10263), so the
    /// statement reads those databases whole from the derived file: empty when the file drops none.
    /// </summary>
    private static string DroppedFilter(PartialFile file) =>
        file.Dropped.Count == 0
            ? ""
            : $" AND database_name NOT IN ({DroppedList(file)})";

    /// <summary>The branch that reads the dropped databases of a surviving partial's file whole from its derived file (#10263): those databases and no other.</summary>
    private static string DroppedDatabasesRead(PartialFile file) =>
        $@"SELECT {Columns} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(file.Derived)}', union_by_name=true)
    WHERE server_id = $1 AND database_name IN ({DroppedList(file)})";

    /// <summary>The databases <paramref name="file"/> drops, as the literals of an IN list: empty when it drops none.</summary>
    private static string DroppedList(PartialFile file) =>
        string.Join(", ", file.Dropped.Select(d => $"'{DuckDbInitializer.EscapeSqlPath(d)}'"));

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

    private string ApplyCore(DuckDBCommand cmd, string sql, bool cost)
    {
        var plan = cost ? _partials : null;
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
            if (plan is not null)
            {
                /* #9994: the derived files the plan reads whole, and the rows of each surviving partial's derived file that no claimed slot holds
                   (the claimed slots' rows are in the partial). A file wholly outside every window is not read. */
                var statements = StatementsOf(sql);
                if (plan.RawDerived.Count > 0)
                {
                    branches.Add($"SELECT {Columns} FROM read_parquet({List(plan.RawDerived)}, union_by_name=true) WHERE server_id = $1");
                    if (s_tally.Value is { } t1) Interlocked.Add(ref t1.RawDerivedFileReads, plan.RawDerived.Count * statements);
                }

                var derivedOpened = 0;
                foreach (var file in plan.Survivors)
                {
                    if (file.Dropped.Count > 0)
                    {
                        /* The derived file is opened for the databases the partial does not stand for, and for no other. */
                        var droppedRead = DroppedDatabasesRead(file);
                        branches.Add(droppedRead);
                        s_tally.Value?.DroppedDatabaseStatements.Add(droppedRead);
                        derivedOpened++;
                    }
                }

                /* The unclaimed rows of the partials, one read for the partials that drop the same databases. */
                var carrying = plan.Survivors.GroupBy(f => DroppedList(f), StringComparer.Ordinal).ToList();
                foreach (var group in carrying)
                {
                    branches.Add($@"SELECT {Columns} FROM read_parquet({List(group.Select(f => f.Partial))}, union_by_name=true)
    WHERE kind = {QueryStoreDerivedFiles.UnclaimedKind} AND server_id = $1{(group.Key.Length == 0 ? "" : $" AND (database_name IS NULL OR database_name NOT IN ({group.Key}))")}");
                }

                if (s_tally.Value is { } t2)
                {
                    Interlocked.Add(ref t2.UnclaimedDerivedFileReads, derivedOpened * statements);
                    Interlocked.Add(ref t2.PartialUnclaimedReads, plan.Survivors.Count * statements);
                    Interlocked.Add(ref t2.OutsideFilesSkipped, plan.OutsideFiles * statements);
                }
            }
            else if (_derived.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM read_parquet({List(_derived)}, union_by_name=true) WHERE server_id = $1");
            }

            if (_rawUnmatched.Count > 0)
            {
                branches.Add($"SELECT {Columns} FROM {RawFiles(_rawUnmatched)} WHERE server_id = $1 AND {Regular}");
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
    SEMI JOIN (SELECT {Keys} FROM read_parquet({List(_derivedStraddling)}, union_by_name=true) WHERE server_id = $1 AND {Straddles(start, end)} /*DB*/) AS k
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
        }

        var source = "(\n" + string.Join("\nUNION ALL BY NAME\n", branches) + "\n)";
        return sql.Replace(Marker, source, StringComparison.Ordinal);
    }
}
