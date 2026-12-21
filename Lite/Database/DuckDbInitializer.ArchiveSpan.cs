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
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Database;

/// <summary>The oldest and newest value of a time column across a table's archive files (#7256). Both are null when the
/// archive holds no files, or no rows.</summary>
internal readonly record struct ArchiveSpan(DateTime? Oldest, DateTime? Newest);

/// <summary>One archive file of a table (#9994): its name, its full path in DuckDB form, its length and its last write in UTC ticks.
/// A file is unchanged when its stamp is equal.</summary>
internal readonly record struct ArchiveFileStamp(string Name, string Path, long Length, long LastWriteTicks);

/// <summary>One table a statement reads, the column its window filters on, and the earliest instant the statement reads from.
/// Pass the earliest instant of every lookback, not the window start alone. <paramref name="PruneFiles"/> opts the read in to
/// reading only the archive files that can hold a row at or after the start (#11617): every row the plan's statements can read
/// has <paramref name="TimeColumn"/> at or after <paramref name="StartUtc"/>.</summary>
internal readonly record struct ArchiveWindow(string Table, string TimeColumn, DateTime StartUtc, bool PruneFiles = false);

/// <summary>
/// #12240: the (table, time column) pairs the analysis fact passes plan an archive read for. A fact pass names its pair here
/// (<c>PlanArchiveReadAsync(FactArchiveSpans.WaitStats, ...)</c>) and the archive read warm reads <see cref="All"/>, so a pair named here and
/// listed in <see cref="All"/> is a pair the warm reads. A span is cached per table and column, so a column that differs from a pass's would
/// warm nothing.
/// </summary>
internal static class FactArchiveSpans
{
    internal static readonly (string Table, string Column) WaitStats = ("wait_stats", "collection_time");
    internal static readonly (string Table, string Column) BlockingSnapshots = ("dmv_blocking_snapshots", "collection_time");
    internal static readonly (string Table, string Column) RunningJobs = ("running_jobs", "collection_time");
    internal static readonly (string Table, string Column) SessionStats = ("session_stats", "collection_time");
    internal static readonly (string Table, string Column) FileIoStats = ("file_io_stats", "collection_time");
    internal static readonly (string Table, string Column) TempdbStats = ("tempdb_stats", "collection_time");
    internal static readonly (string Table, string Column) DatabaseSizeStats = ("database_size_stats", "collection_time");
    internal static readonly (string Table, string Column) QueryStats = ("query_stats", "collection_time");
    internal static readonly (string Table, string Column) QueryStoreStats = ("query_store_stats", "last_execution_time");
    internal static readonly (string Table, string Column) ProcedureStats = ("procedure_stats", "collection_time");
    internal static readonly (string Table, string Column) TraceFlags = ("trace_flags", "capture_time");
    internal static readonly (string Table, string Column) MemoryStats = ("memory_stats", "collection_time");
    internal static readonly (string Table, string Column) CpuSchedulerStats = ("cpu_scheduler_stats", "collection_time");
    internal static readonly (string Table, string Column) MemoryGrantStats = ("memory_grant_stats", "collection_time");
    internal static readonly (string Table, string Column) MemoryClerks = ("memory_clerks", "collection_time");
    internal static readonly (string Table, string Column) CpuUtilizationStats = ("cpu_utilization_stats", "collection_time");
    internal static readonly (string Table, string Column) PerfmonStats = ("perfmon_stats", "collection_time");
    internal static readonly (string Table, string Column) PlanCacheStats = ("plan_cache_stats", "collection_time");
    internal static readonly (string Table, string Column) MemoryPressureEvents = ("memory_pressure_events", "collection_time");

    /// <summary>Every pair above, in the order the passes ask. A pair left out of this list is planned by its pass and not warmed.</summary>
    internal static readonly IReadOnlyList<(string Table, string Column)> All =
    [
        WaitStats, BlockingSnapshots, RunningJobs, SessionStats, FileIoStats, TempdbStats, DatabaseSizeStats, QueryStats, QueryStoreStats,
        ProcedureStats, TraceFlags, MemoryStats, CpuSchedulerStats, MemoryGrantStats, MemoryClerks, CpuUtilizationStats, PerfmonStats,
        PlanCacheStats, MemoryPressureEvents,
    ];
}

/// <summary>
/// The archive span check (#7256), on the store so <c>LocalDataService</c> and every reader that holds only a
/// <see cref="DuckDbInitializer"/> (the analysis drill-downs and fact collectors, the investigation evidence capture) run the
/// same code. A <c>v_</c> view is the hot table <c>UNION ALL</c> every Parquet file, and a statement over it reads each file's
/// footer however narrow its window is. A read whose window starts after the newest archived row has no archive rows to find,
/// so it reads the hot table alone and never opens a file. See <c>LocalDataService.ArchiveSpan.cs</c> for the form that runs a
/// read twice when an archive move lands first.
/// </summary>
public partial class DuckDbInitializer
{
    /// <summary>
    /// The span of <paramref name="table"/>'s archive for <paramref name="timeColumn"/>, read once per archive view generation
    /// (<see cref="ArchiveSpans"/>) however many reads and servers ask. Null means unknown: the read failed, or the table's view
    /// removes copies on a natural key, which can hide a hot row. A caller treats null as "the archive may hold anything" and
    /// reads the view, so an answer is never wrong for lack of a span.
    ///
    /// <para><b>Lock order.</b> The caller holds NO database lock when it calls this. A cache hit takes none. A miss takes a slot
    /// of the shared <see cref="ArchiveReadLimiter"/> first, then the read lock, the way every other archive read does (#5377),
    /// and an archive with no files takes neither. The generation is sampled before the read, so a rebuild that lands mid-read
    /// leaves an entry the next call reads again.</para>
    ///
    /// <para><paramref name="limiter"/> and <paramref name="open"/> let <c>LocalDataService</c> keep its test seams, phase timing
    /// and connection hook. Without them the span reads on the shared limiter and a plain read-locked connection.</para>
    /// </summary>
    internal async Task<ArchiveSpan?> GetArchiveSpanAsync(
        string table, string timeColumn, CancellationToken cancellationToken,
        ArchiveReadLimiter? limiter = null, Func<ReadPhaseTimer?, CancellationToken, Task<LockedConnection>>? open = null)
    {
        /* #9195: the call's timing line says how much of it went to the span. */
        var tally = ReadLockWaitTally.Current;
        var started = tally is null ? 0 : System.Diagnostics.Stopwatch.GetTimestamp();
        try
        {
            return await ReadArchiveSpanAsync(table, timeColumn, limiter, open, cancellationToken);
        }
        finally
        {
            tally?.RecordArchiveSpan(System.Diagnostics.Stopwatch.GetTimestamp() - started);
        }
    }

    /// <summary>The cache key of the span of <paramref name="table"/>'s <paramref name="timeColumn"/> (#12229: the warm asks the cache for it by the same key).</summary>
    internal static string SpanKey(string table, string timeColumn) => $"span:{table}.{timeColumn}";

    private async Task<ArchiveSpan?> ReadArchiveSpanAsync(
        string table, string timeColumn,
        ArchiveReadLimiter? limiter, Func<ReadPhaseTimer?, CancellationToken, Task<LockedConnection>>? open, CancellationToken cancellationToken)
    {
        if (ArchiveViewDedups(table))
        {
            return null;
        }

        try
        {
            var generation = ArchiveViewGeneration;
            var span = await ArchiveSpans.GetOrReadAsync(SpanKey(table, timeColumn), generation, async () =>
            {
                var globs = ArchiveParquetGlobs(table);
                if (globs.Count == 0)
                {
                    return new ArchiveSpan(null, null);
                }

                /* #9423: the files this read opens, for the slow-call row. A cache hit opens none, so only a miss counts them. */
                ReadLockWaitTally.Current?.RecordArchiveFiles(ArchiveParquetFileCount(table));
                var timer = Helpers.QueryExecutionContext.CurrentPhases;
                var started = System.Diagnostics.Stopwatch.GetTimestamp();
                using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken);
                timer?.Add(ReadPhaseTimer.ArchiveSlotWait, System.Diagnostics.Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                using var connection = open is not null
                    ? await open(timer, cancellationToken)
                    : await OpenSpanConnectionAsync(cancellationToken);
                using var command = connection.CreateCommand();
                command.CommandText = $"SELECT MIN({timeColumn}), MAX({timeColumn}) FROM read_parquet({ParquetSourceSql(globs)}, union_by_name=true)";
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
                if (!await reader.ReadAsync(cancellationToken))
                {
                    return new ArchiveSpan(null, null);
                }

                return new ArchiveSpan(
                    reader.IsDBNull(0) ? null : reader.GetDateTime(0),
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1));
            }, variant: 0, cancellationToken);
            return (ArchiveSpan?)span;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            /* The safe direction: the caller reads the view exactly as it did before the span existed. */
            AppLogger.Warn("ArchiveSpan", $"Could not read the span of the {table} archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            return null;
        }
    }

    /// <summary>
    /// #12229: the (table, time column) pairs the warm reads: the ones the analysis fact passes plan an archive read for, from the one list the
    /// passes and the warm share (<see cref="FactArchiveSpans.All"/>, #12240).
    /// </summary>
    internal static readonly IReadOnlyList<(string Table, string Column)> FactPassArchiveSpans = FactArchiveSpans.All;

    /// <summary>
    /// #12229: reads the archive span of each pair of <paramref name="pairs"/> in turn, so the first analysis read after a start (or after an
    /// archive pass, which makes every span cold) finds them cached. Each is one <see cref="GetArchiveSpanAsync"/>: one slot of the shared
    /// archive limiter and one read lock for that table alone, none for a table with no archive file. Yields between pairs. A read that
    /// fails is logged by <see cref="GetArchiveSpanAsync"/> and the next pair is read. A cancellation ends the call quietly. Call it with no
    /// store lock held. Returns how many spans it read: a pair whose span the cache held for the current generation is not counted.
    /// </summary>
    internal async Task<int> WarmArchiveSpansAsync(IEnumerable<(string Table, string Column)> pairs, CancellationToken cancellationToken)
    {
        var read = 0;
        try
        {
            foreach (var (table, column) in pairs)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var cold = !ArchiveViewDedups(table) && !ArchiveSpans.IsCurrent(SpanKey(table, column), ArchiveViewGeneration);
                await GetArchiveSpanAsync(table, column, cancellationToken);
                if (cold)
                {
                    read++;
                }

                await Task.Yield();
            }
        }
        catch (OperationCanceledException)
        {
            /* A stop or a fired token: the read that needs a span reads it. */
        }

        return read;
    }

    /// <summary>
    /// The oldest value of <paramref name="timeColumn"/> across <paramref name="table"/>'s archive files, or null when the archive
    /// holds no files or no rows (#9862). One <c>MIN</c> over the files, which DuckDB answers from the row-group statistics, not a scan.
    /// Unlike <see cref="GetArchiveSpanAsync"/> it is not cached, it reads a table whose view removes copies too (a copy is a row
    /// the file still holds), and a failed read THROWS, because its one caller keeps data on a failure and cannot tell "unknown"
    /// from "empty" without it. The caller holds no database lock.
    /// </summary>
    internal async Task<DateTime?> GetOldestArchivedTimeAsync(string table, string timeColumn, CancellationToken cancellationToken)
    {
        var globs = ArchiveParquetGlobs(table);
        if (globs.Count == 0)
        {
            return null;
        }

        using var slot = await ArchiveReadLimiter.Shared.EnterAsync(cancellationToken);
        using var connection = await OpenSpanConnectionAsync(cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT MIN({timeColumn}) FROM read_parquet({ParquetSourceSql(globs)}, union_by_name=true)";
        var oldest = await command.ExecuteScalarAsync(cancellationToken);
        return oldest is null or DBNull ? null : Convert.ToDateTime(oldest, System.Globalization.CultureInfo.InvariantCulture);
    }

    /// <summary>How many archive files <paramref name="table"/> has right now, over the two name shapes <see cref="ArchiveParquetGlobs"/> reads.</summary>
    internal int ArchiveParquetFileCount(string table)
    {
        if (!Directory.Exists(_archivePath))
        {
            return 0;
        }

        var exact = new EnumerationOptions { MatchType = MatchType.Simple, MatchCasing = MatchCasing.CaseInsensitive, AttributesToSkip = 0 };
        return new[] { $"*_{table}.parquet", $"*_{table}_pt???.parquet" }
            .Sum(pattern => Directory.EnumerateFiles(_archivePath, pattern, exact).Count());
    }

    /// <summary>
    /// The files <paramref name="table"/>'s archive view reads right now, over the two name shapes <see cref="ArchiveParquetGlobs"/> reads and
    /// nothing else: the archive folder's own files, not the derived or preserve subfolders and not another table's files. Each file is its
    /// name, full path, length and last write, read from the directory listing itself, so a file that leaves after the listing is still
    /// described and none throws here. An unreadable entry is skipped, and a folder that does not exist has no files.
    /// </summary>
    internal List<ArchiveFileStamp> ArchiveParquetFiles(string table)
    {
        var files = new List<ArchiveFileStamp>();
        if (!Directory.Exists(_archivePath))
        {
            return files;
        }

        var exact = new EnumerationOptions { MatchType = MatchType.Simple, MatchCasing = MatchCasing.CaseInsensitive, AttributesToSkip = 0, IgnoreInaccessible = true };
        var folder = new DirectoryInfo(_archivePath);
        foreach (var pattern in new[] { $"*_{table}.parquet", $"*_{table}_pt???.parquet" })
        {
            foreach (var file in folder.EnumerateFiles(pattern, exact))
            {
                files.Add(new ArchiveFileStamp(file.Name, file.FullName.Replace("\\", "/"), file.Length, file.LastWriteTimeUtc.Ticks));
            }
        }

        return files;
    }

    /// <summary>
    /// The files of <paramref name="table"/>'s archive that can hold a row at or after <paramref name="windowStartUtc"/> (#11500): the
    /// listing of <see cref="ArchiveParquetFiles"/> through <see cref="CutArchiveFilesBefore"/>. The listing throws when the folder
    /// cannot be read, and the caller reads the archive view then.
    /// </summary>
    internal List<ArchiveFileStamp> ArchiveFilesFrom(string table, DateTime windowStartUtc) =>
        CutArchiveFilesBefore(ArchiveParquetFiles(table), table, windowStartUtc);

    /// <summary>
    /// Drops the day files of a daily-compaction table that cannot hold a row at or after <paramref name="windowStartUtc"/> (#11500).
    /// A day file is named <c>YYYYMMDD_{table}.parquet</c> or <c>YYYYMMDD_{table}_ptNNN.parquet</c> for the UTC day of the archive
    /// pass, which is never earlier than the newest row the file holds, so a file named before the start's day cannot hold a row at or
    /// after the start. A file named the day before the start's day is kept, a margin for a pass that runs on the next UTC day. Any
    /// other name (a monthly rollup, a per-cycle file, an imported file) is kept, and so is every file when the listing cannot be
    /// judged. The cut is a lower bound only: a file named after the window end can hold rows inside the window.
    /// </summary>
    internal static List<ArchiveFileStamp> CutArchiveFilesBefore(IReadOnlyList<ArchiveFileStamp> files, string table, DateTime windowStartUtc)
    {
        try
        {
            var firstKeptDay = windowStartUtc.Date.AddDays(-1);
            var dayFile = new System.Text.RegularExpressions.Regex(
                $@"^(\d{{8}})_{System.Text.RegularExpressions.Regex.Escape(table)}(_pt\d{{3}})?\.parquet$",
                System.Text.RegularExpressions.RegexOptions.IgnoreCase | System.Text.RegularExpressions.RegexOptions.CultureInvariant);
            var kept = new List<ArchiveFileStamp>(files.Count);
            foreach (var file in files)
            {
                var match = dayFile.Match(file.Name);
                if (match.Success
                    && DateTime.TryParseExact(match.Groups[1].Value, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture,
                        System.Globalization.DateTimeStyles.None, out var nameDay)
                    && nameDay < firstKeptDay)
                {
                    continue;
                }

                kept.Add(file);
            }

            return kept;
        }
        catch (Exception)
        {
            return files.ToList();
        }
    }

    /// <summary>One name pattern per table, built on first use: the bound is asked once per archive file per phase, and the tables are a short fixed set (#11623).</summary>
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, System.Text.RegularExpressions.Regex> ArchiveFileNameShapes = new();

    /// <summary>
    /// The instant after which a file of <paramref name="table"/> cannot hold a row, read from its name alone (#11246), or null when the
    /// name does not say. A file is named for the UTC day or month of the archive pass that wrote it, and a pass writes rows that are
    /// already collected, so no row is newer than the end of that period. The bound carries a day of margin for a collection time kept
    /// in local time. The shapes are <c>YYYYMMDD_HHMM_table</c> (a cycle's file), <c>YYYYMMDD_table</c> (a day file) and
    /// <c>YYYYMM_table</c> (a month file), each with an optional <c>_ptNNN</c>. Any other name (an import, a consolidation, a legacy
    /// month) has no bound. The bound is an upper limit only: a file named late can hold rows from long before.
    /// </summary>
    internal static DateTime? ArchiveFileNewestPossibleRow(string name, string table)
    {
        try
        {
            var shapes = ArchiveFileNameShapes.GetOrAdd(table, static t => new System.Text.RegularExpressions.Regex(
                $@"^(?:(\d{{8}})(?:_\d{{4}})?|(\d{{6}}))_{System.Text.RegularExpressions.Regex.Escape(t)}(_pt\d{{3}})?\.parquet$",
                System.Text.RegularExpressions.RegexOptions.IgnoreCase | System.Text.RegularExpressions.RegexOptions.CultureInvariant));
            var match = shapes.Match(name);
            if (!match.Success)
            {
                return null;
            }

            if (match.Groups[1].Success)
            {
                return DateTime.TryParseExact(match.Groups[1].Value, "yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture,
                    System.Globalization.DateTimeStyles.None, out var day) ? day.AddDays(2) : null;
            }

            return DateTime.TryParseExact(match.Groups[2].Value, "yyyyMM", System.Globalization.CultureInfo.InvariantCulture,
                System.Globalization.DateTimeStyles.None, out var month) ? month.AddMonths(1).AddDays(1) : null;
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>The files of <paramref name="files"/> that can hold a row newer than <paramref name="after"/> (#11246): every file whose
    /// name does not bound its rows, and each file whose bound (<see cref="ArchiveFileNewestPossibleRow"/>) is later than <paramref name="after"/>.
    /// With <paramref name="after"/> a snapshot's time these are the files that can hold that snapshot, as no name says how old a file's rows are.</summary>
    internal static List<ArchiveFileStamp> ArchiveFilesThatCanHoldAfter(IReadOnlyList<ArchiveFileStamp> files, string table, DateTime after) =>
        files.Where(f => ArchiveFileNewestPossibleRow(f.Name, table) is not DateTime bound || bound > after).ToList();

    private async Task<LockedConnection> OpenSpanConnectionAsync(CancellationToken cancellationToken)
    {
        var readLock = AcquireReadLock(cancellationToken);
        try
        {
            var connection = CreateConnection();
            await connection.OpenAsync(cancellationToken);
            return new LockedConnection(connection, readLock);
        }
        catch
        {
            readLock.Dispose();
            throw;
        }
    }

    /// <summary>True when the archive provably holds no row at or after <paramref name="windowStartUtc"/>: its span is known and
    /// its newest value is older than the start, or it holds no rows. An unknown span (null) is false. The start is compared cut to
    /// the microsecond (<see cref="CutToMicrosecond"/>): the statement filters on the start DuckDB receives, which is cut to it, and the
    /// archive's newest value has no finer resolution, so a start a few ticks past the newest microsecond still reaches the row there.</summary>
    internal static bool ArchiveHoldsNothingFrom(ArchiveSpan? span, DateTime windowStartUtc) =>
        span is ArchiveSpan s && (s.Newest is not DateTime newest || newest < CutToMicrosecond(windowStartUtc));

    /// <summary><paramref name="at"/> with the ticks below the microsecond dropped: the value DuckDB holds for a <see cref="DateTime"/> parameter,
    /// whose timestamps have no finer resolution.</summary>
    internal static DateTime CutToMicrosecond(DateTime at) => new(at.Ticks - at.Ticks % 10, at.Kind);

    /// <summary>The tables of <paramref name="windows"/> whose archive holds nothing at or after their own start (see
    /// <see cref="ArchiveHoldsNothingFrom"/>). Each table is judged on its own. Call with no database lock held.</summary>
    internal async Task<HashSet<string>> GetHotOnlyArchiveTablesAsync(
        IEnumerable<ArchiveWindow> windows, CancellationToken cancellationToken,
        ArchiveReadLimiter? limiter = null, Func<ReadPhaseTimer?, CancellationToken, Task<LockedConnection>>? open = null)
    {
        var hot = new HashSet<string>(StringComparer.Ordinal);
        foreach (var window in windows)
        {
            if (ArchiveHoldsNothingFrom(await GetArchiveSpanAsync(window.Table, window.TimeColumn, cancellationToken, limiter, open), window.StartUtc))
            {
                hot.Add(window.Table);
            }
        }

        return hot;
    }

    /// <summary>
    /// Decides, with no lock held, which archived tables a statement can read as the hot table alone, for a reader that takes
    /// the read lock itself and runs its statements on that connection (#7256). Take the plan first, then the read lock, then
    /// pass each statement's text through <see cref="ArchiveReadPlan.Apply"/>.
    /// </summary>
    internal async Task<ArchiveReadPlan> PlanArchiveReadAsync(CancellationToken cancellationToken, params ArchiveWindow[] windows)
    {
        var generation = ArchiveViewGeneration;
        var hot = await GetHotOnlyArchiveTablesAsync(windows, cancellationToken);
        var sources = ArchiveFileSourcesFor(windows, hot, out var optedIn);
        return new ArchiveReadPlan(this, generation, hot, sources, optedIn);
    }

    /// <summary>
    /// For each opted-in table of <paramref name="windows"/> that is not read as the hot table, the relation that reads the hot table
    /// and only the archive files that can hold a row at or after the table's earliest start (#11617). The folder is listed once per
    /// table, after the generation is sampled. A table whose view removes copies, and a listing that throws, keep the view.
    /// <paramref name="optedIn"/> holds what the plan decided for every opted-in table, the ones that keep the view and the ones read
    /// as the hot table included, with the files listed and kept for a table that is cut (#11657).
    /// </summary>
    private Dictionary<string, (DateTime Start, string Relation)> ArchiveFileSourcesFor(
        ArchiveWindow[] windows, HashSet<string> hot, out Dictionary<string, ArchiveTableFiles> optedIn)
    {
        var listing = ArchiveListingForTests ?? ArchiveParquetFiles;
        var sources = new Dictionary<string, (DateTime Start, string Relation)>(StringComparer.Ordinal);
        optedIn = new Dictionary<string, ArchiveTableFiles>(StringComparer.Ordinal);
        foreach (var group in windows.Where(w => w.PruneFiles).GroupBy(w => w.Table))
        {
            if (hot.Contains(group.Key))
            {
                optedIn[group.Key] = new ArchiveTableFiles(group.Key, ArchiveFilesOutcome.HotOnly);
                continue;
            }

            if (ArchiveViewDedups(group.Key))
            {
                optedIn[group.Key] = new ArchiveTableFiles(group.Key, ArchiveFilesOutcome.DedupView);
                continue;
            }

            try
            {
                var start = group.Min(w => w.StartUtc);
                var listed = listing(group.Key);
                var kept = ArchiveFilesThatCanHoldAfter(listed, group.Key, start);
                sources[group.Key] = (start, HotWithArchiveFilesSql(group.Key, kept));
                optedIn[group.Key] = new ArchiveTableFiles(group.Key, ArchiveFilesOutcome.Cut, listed.Count, kept.Count, kept);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                optedIn[group.Key] = new ArchiveTableFiles(group.Key, ArchiveFilesOutcome.ListingFailed);
                AppLogger.Warn("ArchiveSpan", $"Could not list the {group.Key} archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            }
        }

        return sources;
    }

    /// <summary>
    /// The relation that reads the hot table of <paramref name="table"/> and only the archive files that can hold a row at or after
    /// <paramref name="floorUtc"/> (#11695), for a windowed read the UI makes over the archive. Null when the files cannot be cut: the
    /// table's view removes copies, so no file can be left out, or the folder could not be listed. The caller reads the view then.
    /// A window whose archive holds no file the rule keeps gets the hot table alone. The caller samples
    /// <see cref="ArchiveViewGeneration"/> before this call and reads again over the view when it has moved by the end of the read.
    /// </summary>
    internal string? ArchiveFilesRelationFrom(string table, DateTime floorUtc)
    {
        if (ArchiveViewDedups(table))
        {
            return null;
        }

        try
        {
            var listing = ArchiveListingForTests ?? ArchiveParquetFiles;
            return HotWithArchiveFilesSql(table, ArchiveFilesThatCanHoldAfter(listing(table), table, floorUtc));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("ArchiveSpan", $"Could not list the {table} archive ({ex.GetType().Name}: {ex.Message}); reading the archive view instead");
            return null;
        }
    }

    /// <summary>
    /// The files <see cref="ArchiveFilesRelationFrom"/> reads at <paramref name="floorUtc"/>, each with its name, length and last write, in name order (#11757).
    /// A kept Query Store answer compares this list with the one it was read at: the same names with the same length and last write are the same
    /// files. Null when the files cannot be cut (the table's view removes copies, or the folder could not be listed), the same cases that send
    /// the read to the <c>v_</c> view.
    /// </summary>
    internal List<ArchiveFileStamp>? ArchiveFilesPickedAt(string table, DateTime floorUtc)
    {
        if (ArchiveViewDedups(table))
        {
            return null;
        }

        try
        {
            var listing = ArchiveListingForTests ?? ArchiveParquetFiles;
            return ArchiveFilesThatCanHoldAfter(listing(table), table, floorUtc).OrderBy(f => f.Name, StringComparer.Ordinal).ToList();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            AppLogger.Warn("ArchiveSpan", $"Could not list the {table} archive ({ex.GetType().Name}: {ex.Message}); its kept answer is not reused");
            return null;
        }
    }

    /// <summary>A test seam: the folder listing a plan takes for a table that opts in to the files cut, so a test makes the listing throw
    /// (#11657). Null in production, which lists with <see cref="ArchiveParquetFiles"/>.</summary>
    internal Func<string, List<ArchiveFileStamp>>? ArchiveListingForTests { get; set; }

    /// <summary>
    /// The relation that reads <paramref name="files"/> beside the hot table of <paramref name="table"/>, the way its <c>v_</c> view does
    /// (#11246, #11617): the hot table <c>UNION ALL BY NAME</c> a <c>read_parquet</c> of the listed files with <c>union_by_name</c>.
    /// No files read the hot table alone.
    /// </summary>
    internal static string HotWithArchiveFilesSql(string table, IReadOnlyList<ArchiveFileStamp> files)
    {
        var hot = LiteTextDimensions.HotSource(table);
        return files.Count == 0
            ? hot
            : $"(SELECT * FROM {hot} UNION ALL BY NAME SELECT * FROM read_parquet({ParquetSourceSql(files.Select(f => f.Path).ToList())}, union_by_name=true))";
    }

    /// <summary>The same plan for one table.</summary>
    internal Task<ArchiveReadPlan> PlanArchiveReadAsync(string table, string timeColumn, DateTime windowStartUtc, CancellationToken cancellationToken) =>
        PlanArchiveReadAsync(cancellationToken, new ArchiveWindow(table, timeColumn, windowStartUtc));

    /// <summary>The same plan for one pair of <see cref="FactArchiveSpans"/> (#12240).</summary>
    internal Task<ArchiveReadPlan> PlanArchiveReadAsync((string Table, string Column) span, DateTime windowStartUtc, CancellationToken cancellationToken) =>
        PlanArchiveReadAsync(span.Table, span.Column, windowStartUtc, cancellationToken);
}

/// <summary>
/// Which archived tables a reader's statements read as the hot table (#7256). <see cref="Apply"/> swaps each <c>v_</c> view of
/// those tables for the hot table, and only while the archive view generation is still the one the spans were taken at. The
/// archive-and-reset moves rows to Parquet and bumps the generation inside its write lock, so a caller that holds the read lock
/// when it calls <see cref="Apply"/> cannot see the generation change between that check and the end of its statement. A
/// generation that moved before the lock leaves the views in place, and the statement reads what it always read.
/// </summary>
internal sealed class ArchiveReadPlan
{
    private readonly DuckDbInitializer _duckDb;
    private readonly long _generation;
    private readonly HashSet<string> _hot;
    private readonly Dictionary<string, (DateTime Start, string Relation)> _fileSources;
    private readonly Dictionary<string, ArchiveTableFiles> _optedIn;
    private readonly System.Text.RegularExpressions.Regex? _views;

    internal ArchiveReadPlan(
        DuckDbInitializer duckDb, long generation, HashSet<string> hot, Dictionary<string, (DateTime Start, string Relation)>? fileSources = null,
        Dictionary<string, ArchiveTableFiles>? optedIn = null)
    {
        _duckDb = duckDb;
        _generation = generation;
        _hot = hot;
        _fileSources = fileSources ?? [];
        _optedIn = optedIn ?? [];
        var names = hot.Concat(_fileSources.Keys).OrderByDescending(t => t.Length).Select(System.Text.RegularExpressions.Regex.Escape).ToList();
        _views = names.Count == 0
            ? null
            : new System.Text.RegularExpressions.Regex("v_(?:" + string.Join("|", names) + ")", System.Text.RegularExpressions.RegexOptions.CultureInvariant);
    }

    /// <summary>The tables this plan reads as the hot table, while the generation holds.</summary>
    internal bool IsHot(string table) => _hot.Contains(table) && _duckDb.ArchiveViewGeneration == _generation;

    /// <summary>What a statement reads for <paramref name="table"/>: its hot rows when the plan reads it as hot (the table, or the
    /// <c>vh_</c> view for one whose query text is kept in a dimension, #9241), else its <c>v_</c> view.</summary>
    internal string SourceFor(string table) => IsHot(table) ? LiteTextDimensions.HotSource(table) : "v_" + table;

    /// <summary><paramref name="sql"/> with each hot table's <c>v_</c> view replaced by the hot table (its <c>vh_</c> view when its query text is kept in a dimension, #9241). The view names are
    /// distinct whole words in the statement's text, so a plain replace is exact. Call it with the read lock held.
    /// <para><paramref name="readsFrom"/> opts the statement in to the files cut (#11617): the earliest instant of the plan's time
    /// column any row of the statement can have. A table the plan listed files for reads the hot table and the files that can hold
    /// that instant, when <paramref name="readsFrom"/> is not before the start the plan listed them for. Otherwise the view stays.</para></summary>
    internal string Apply(string sql, DateTime? readsFrom = null)
    {
        if (_views is null)
        {
            return sql;
        }

        if (_duckDb.ArchiveViewGeneration != _generation)
        {
            /* #11657: the statement reads the view of every opted-in table the plan cut or read as hot, and the plan's description says so.
               #11664: a statement counts once for a table however many times it names the table's view. */
            HashSet<string>? movedTables = null;
            foreach (System.Text.RegularExpressions.Match view in _views.Matches(sql))
            {
                var table = view.Value[2..];
                if (_optedIn.TryGetValue(table, out var moved) && (movedTables ??= new HashSet<string>(StringComparer.Ordinal)).Add(table))
                {
                    moved.NoteViewForMovedGeneration();
                }
            }

            return sql;
        }

        /* One pass, so the paths a file relation carries are never read as a view name. The longest table name is tried first. */
        HashSet<string>? unboundedTables = null;
        return _views.Replace(sql, m =>
        {
            var table = m.Value[2..];
            if (_hot.Contains(table))
            {
                return LiteTextDimensions.HotSource(table);
            }

            if (readsFrom is DateTime from && from >= _fileSources[table].Start)
            {
                return _fileSources[table].Relation;
            }

            /* #11657: a statement that passes no start, or one before the start the files were listed for, keeps the view. */
            if (_optedIn.TryGetValue(table, out var unbounded) && (unboundedTables ??= new HashSet<string>(StringComparer.Ordinal)).Add(table))
            {
                unbounded.NoteViewForUnboundedStatement();
            }

            return m.Value;
        });
    }

    /// <summary>
    /// What the plan reads for each table that opted in to the files cut (#11657), as one comma separated phrase per table in table order:
    /// the archive files kept of those listed for a cut table, <c>hot only</c> for a table whose archive holds nothing in the window, and
    /// <c>view</c> with its reason for a table that fell back to the archive view (a view that removes copies, a listing that threw).
    /// A statement that read the view anyway, because the archive view generation moved after the plan was taken or because it passed no
    /// start the files were listed for, is counted as one view read on each table whose view it names, however many times it names it.
    /// Empty when no table opted in.
    /// </summary>
    internal string DescribeArchiveFiles() =>
        string.Join(", ", _optedIn.OrderBy(t => t.Key, StringComparer.Ordinal).Select(t => t.Value.Describe()));

    /// <summary>What the plan decided for <paramref name="table"/>, or null when the table did not opt in to the files cut (#11657).</summary>
    internal ArchiveTableFiles? ArchiveFilesOf(string table) => _optedIn.GetValueOrDefault(table);

    /// <summary>
    /// The archive files <see cref="Apply"/> reads beside the hot table of <paramref name="table"/> for a statement that passes
    /// <paramref name="readsFrom"/> (#11672), or null when it reads no file list: the table is read as the hot table, the archive view
    /// generation has moved, the statement starts before the files were listed for, or the table did not opt in to the files cut. Call it
    /// with the read lock held, as <see cref="Apply"/> is, so the generation cannot change between the two.
    /// </summary>
    internal IReadOnlyList<ArchiveFileStamp>? CutFilesFor(string table, DateTime readsFrom) =>
        _duckDb.ArchiveViewGeneration == _generation && !_hot.Contains(table)
        && _fileSources.TryGetValue(table, out var source) && readsFrom >= source.Start
        && _optedIn.TryGetValue(table, out var files) && files.Outcome == ArchiveFilesOutcome.Cut
            ? files.KeptFiles
            : null;
}

/// <summary>How a plan reads one table that opted in to the files cut (#11657).</summary>
internal enum ArchiveFilesOutcome
{
    /// <summary>The hot table and the archive files that can hold the window.</summary>
    Cut,

    /// <summary>The hot table alone: the archive holds nothing at or after the window start.</summary>
    HotOnly,

    /// <summary>The archive view: the table's view removes copies, so a file cannot be left out.</summary>
    DedupView,

    /// <summary>The archive view: the folder could not be listed.</summary>
    ListingFailed,
}

/// <summary>
/// What a plan decided for one table that opted in to the files cut (#11657): the outcome, the archive files listed and the files kept
/// for a cut table, and how many statements read the archive view after all (the view generation had moved, or the statement passed no
/// start the files were listed for). The counters are written by <see cref="ArchiveReadPlan.Apply"/>, which statements of one plan may call
/// from more than one thread.
/// </summary>
internal sealed class ArchiveTableFiles(string table, ArchiveFilesOutcome outcome, int listed = 0, int kept = 0, IReadOnlyList<ArchiveFileStamp>? keptFiles = null)
{
    private int _movedGenerationViews;
    private int _unboundedViews;

    internal string Table { get; } = table;

    internal ArchiveFilesOutcome Outcome { get; } = outcome;

    /// <summary>The files in the table's archive folder when the plan listed it: 0 unless the table is cut.</summary>
    internal int Listed { get; } = listed;

    /// <summary>The listed files the cut kept: 0 unless the table is cut.</summary>
    internal int Kept { get; } = kept;

    /// <summary>The listed files the cut kept, as the plan read them (#11672): empty unless the table is cut.</summary>
    internal IReadOnlyList<ArchiveFileStamp> KeptFiles { get; } = keptFiles ?? [];

    /// <summary>The statements that read the view because the archive view generation moved after the plan was taken: one for each statement, however many times it names the view.</summary>
    internal int MovedGenerationViews => Volatile.Read(ref _movedGenerationViews);

    /// <summary>The statements that read the view because they passed no start, or one before the start the files were listed for: one for each statement, however many times it names the view.</summary>
    internal int UnboundedViews => Volatile.Read(ref _unboundedViews);

    internal void NoteViewForMovedGeneration() => Interlocked.Increment(ref _movedGenerationViews);

    internal void NoteViewForUnboundedStatement() => Interlocked.Increment(ref _unboundedViews);

    /// <summary>The table's phrase of <see cref="ArchiveReadPlan.DescribeArchiveFiles"/>.</summary>
    internal string Describe()
    {
        var text = Outcome switch
        {
            ArchiveFilesOutcome.Cut => string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{Table} {Kept} of {Listed} files"),
            ArchiveFilesOutcome.HotOnly => $"{Table} hot only",
            ArchiveFilesOutcome.DedupView => $"{Table} view (the view removes copies)",
            _ => $"{Table} view (listing failed)",
        };

        /* A table that keeps the view anyway has nothing a statement could add to that. */
        if (Outcome is ArchiveFilesOutcome.DedupView or ArchiveFilesOutcome.ListingFailed)
        {
            return text;
        }

        if (MovedGenerationViews > 0)
        {
            text += string.Create(System.Globalization.CultureInfo.InvariantCulture, $" (view reads {MovedGenerationViews}: generation moved)");
        }

        if (UnboundedViews > 0)
        {
            text += string.Create(System.Globalization.CultureInfo.InvariantCulture, $" (view reads {UnboundedViews}: no start passed)");
        }

        return text;
    }
}
