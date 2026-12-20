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
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The derived newest-row file of each <c>query_store_stats</c> archive file (#9994 part 2): the interval table the
/// plan-regression cost read would otherwise rebuild from every raw row of the window. A derived file holds one row per
/// interval key and execution type of its source, the newest one, plus that key's bounds, so a reader takes the file's few
/// rows instead of the source's many. The cost read takes the Regular rows. The regressions read (#11245) takes the rows of all
/// three types it counts (Regular, Aborted, Exception), where its own statement otherwise ranks every snapshot row of the window.
///
/// <para><b>Where they live.</b> <c>archive/qs_newest/{sourceName}.{length}.{lastWriteTicks}.v4.parquet</c>. The
/// subfolder is the point: every archive listing (the views' globs, compaction, retention, the store health read, the
/// layout reader, import, slice repair) reads the archive's top level only, and DuckDB's <c>*</c> does not cross a
/// slash, so a file in <c>qs_newest/</c> is in no view, no compaction batch, no retention pass and no import. The only
/// directory sweep in the store (the reset's preserve directories) matches its own prefix.</para>
///
/// <para><b>Why the name carries the source's length and write time.</b> A source that is rewritten (compaction's
/// merge, a recut, slice repair, a re-import) is a different file with a different key, so its old derived file is
/// simply unmatched: a reader looks the name up from the source's current identity and never reads a stale file, and no
/// path is ever overwritten in place (a path DuckDB has already read can be served from its file cache, the trap
/// <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c> documents). <c>.v4</c> is the format generation (v3, #10262: the newest row carries <c>query_hash</c>. v4, #11245: a row per
/// execution type, with the type in the key) (<see cref="FormatVersion"/>): a file of another generation matches no source, so its source is read whole until the
/// next pass sweeps the file and builds this generation's.</para>
///
/// <para><b>Large row groups.</b> Every batch of a plan regression read reads every derived file three times (the
/// straddling-key query and the statement's two uses of the source), and each read parses the file's footer and opens
/// every row group the footer stats do not skip. The rows are written sorted by server, database and time at
/// <see cref="RowGroupSize"/> rows a group, so a server's keys of one source are a handful of groups.</para>
///
/// <para><b>No store lock.</b> The build reads one source on a private in-memory connection, the way compaction's merges
/// do, and takes one slot of the shared <see cref="ArchiveReadLimiter"/>. A source with no derived file is read whole by
/// the reader, so a build that has not run yet, or failed, costs time only.</para>
/// </summary>
internal static class QueryStoreDerivedFiles
{
    internal const string Table = "query_store_stats";

    /// <summary>The archive subfolder the derived files live in.</summary>
    internal const string DirectoryName = "qs_newest";

    /// <summary>The format generation in every derived file's name. A different format changes it, which orphans the old files.</summary>
    internal const string FormatVersion = "v4";

    /// <summary>
    /// The rows in a row group of a derived file: the size the sorted archive files are cut at. At the archive writer's
    /// 2,048 rows a day's derived file is hundreds of groups, its footer is over twice its source's, and the cost read takes
    /// longer over the derived files than over the raw sources they stand in for.
    /// </summary>
    internal const int RowGroupSize = ParquetCompaction.SortedArchiveRowGroupSize;

    internal const string TempSuffix = ".tmp";

    /// <summary>The memory limit of a build's private connection. A build's group count is one row per interval of one source.</summary>
    private const string BuildMemoryLimit = "1GB";

    /* One thread: a build runs beside the collectors and the UI on the user's machine, and a month's source takes
       seconds on one. */
    private const int BuildThreads = 1;

    /* Reconcile calls on one archive folder run one at a time: a second pass would otherwise sweep the first one's
       in-flight temp as an orphan. */
    private static readonly ConcurrentDictionary<string, SemaphoreSlim> s_folderGates = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>The gate of the archive's derived and day file folders: a pass sweeps every temp in them, so a writer of either holds it (#9994).</summary>
    internal static SemaphoreSlim FolderGateFor(string archivePath) => s_folderGates.GetOrAdd(Path.GetFullPath(archivePath), _ => new SemaphoreSlim(1, 1));

    /// <summary>What one <see cref="ReconcileAsync"/> pass did.</summary>
    internal readonly record struct ReconcileResult(int Built, int Swept, int Failed);

    /// <summary>The folder the derived files of <paramref name="archivePath"/> live in.</summary>
    internal static string FolderFor(string archivePath) => Path.Combine(archivePath, DirectoryName);

    /// <summary>
    /// The file name the derived file of <paramref name="sourcePath"/> has while the source is the file it is now: the source's
    /// name without its extension, its length, its last write time in ticks, and the format version. Null when the source is gone.
    /// </summary>
    internal static string? DerivedNameFor(string sourcePath)
    {
        var info = new FileInfo(sourcePath);
        return info.Exists ? DerivedNameFor(info) : null;
    }

    private static string DerivedNameFor(FileInfo source) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{Path.GetFileNameWithoutExtension(source.Name)}.{source.Length}.{source.LastWriteTimeUtc.Ticks}.{FormatVersion}.parquet");

    /// <summary>
    /// The archive's <c>query_store_stats</c> files, in the two name shapes the views read (<c>{prefix}_query_store_stats.parquet</c>
    /// and the part files <c>{month}_query_store_stats_ptNNN.parquet</c>), top level only.
    /// </summary>
    internal static List<string> SourceFiles(string archivePath)
    {
        if (!Directory.Exists(archivePath))
        {
            return [];
        }

        /* MatchType.Simple: '?' is exactly one character, as it is in the views' own part glob. */
        var exact = new EnumerationOptions { MatchType = MatchType.Simple, MatchCasing = MatchCasing.CaseInsensitive, AttributesToSkip = 0 };
        return new[] { $"*_{Table}.parquet", $"*_{Table}_pt???.parquet" }
            .SelectMany(pattern => Directory.EnumerateFiles(archivePath, pattern, exact))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(f => f, StringComparer.Ordinal)
            .ToList();
    }

    /// <summary>
    /// How many <c>query_store_stats</c> sources have no derived file in the current <see cref="FormatVersion"/> (#11388). Zero means a
    /// pass would build nothing, so the startup pass skips. A source's file of an older format counts as missing, because its name differs.
    /// </summary>
    internal static int SourcesWithoutCurrentFile(string archivePath)
    {
        var folder = FolderFor(archivePath);
        var missing = 0;
        foreach (var source in SourceFiles(archivePath))
        {
            var name = DerivedNameFor(source);
            if (name != null && !File.Exists(Path.Combine(folder, name)))
            {
                missing++;
            }
        }

        return missing;
    }

    /// <summary>
    /// Makes the derived files match the archive: builds the file of every <c>query_store_stats</c> source that has none, and
    /// deletes every file in the folder that no source names (a rewritten or retention-deleted source's file, a temp a crash left).
    /// One pass covers export, compaction, recut, import, slice repair, retention, a crash and a store migration, which is why
    /// every one of them calls it and none keeps its own bookkeeping. A failed build is logged and counted, never thrown: the
    /// source is read whole until the next pass builds it. <paramref name="beforeMoveForTests"/> (tests only, passed per call so no
    /// other caller sees it) is called with the temp path after a build wrote it and before it moves to its final name: a throw of
    /// <see cref="ArchiveService.SimulatedKillException"/> leaves the temp where a crash would, and a block holds the build there.
    /// </summary>
    internal static async Task<ReconcileResult> ReconcileAsync(
        string archivePath, ILogger? logger, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null,
        Action<string>? beforeMoveForTests = null, bool buildDayFiles = true)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);

        var gate = FolderGateFor(archivePath);
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        var watch = Stopwatch.StartNew();
        try
        {
            var folder = FolderFor(archivePath);
            var expected = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var source in SourceFiles(archivePath))
            {
                var info = new FileInfo(source);
                if (info.Exists)
                {
                    expected[DerivedNameFor(info)] = source;
                }
            }

            var swept = 0;
            if (Directory.Exists(folder))
            {
                foreach (var file in Directory.EnumerateFiles(folder))
                {
                    if (expected.ContainsKey(Path.GetFileName(file)))
                    {
                        continue;
                    }

                    try
                    {
                        File.Delete(file);
                        swept++;
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        logger?.LogWarning(ex, "Could not delete the orphan derived file {File}; the next pass retries", file);
                    }
                }
            }

            var built = 0;
            var failed = 0;
            foreach (var (name, source) in expected.OrderBy(e => e.Value, StringComparer.Ordinal))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var finalPath = Path.Combine(folder, name);
                if (File.Exists(finalPath))
                {
                    continue;
                }

                try
                {
                    using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken).ConfigureAwait(false);
                    await Task.Run(() => Build(source, finalPath, beforeMoveForTests), cancellationToken).ConfigureAwait(false);
                    built++;
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not ArchiveService.SimulatedKillException)
                {
                    failed++;
                    logger?.LogWarning(ex, "Could not build the derived newest-row file for {Source}; the reader uses the source's rows until the next pass builds it", source);
                }
            }

            if (built > 0 || swept > 0 || failed > 0)
            {
                logger?.LogInformation("Query Store derived files: built {Built}, removed {Swept}, failed {Failed} in {Elapsed} ms", built, swept, failed, watch.ElapsedMilliseconds);
            }

            /* #11484: the day-sum files follow the derived files, under this gate, unless the caller builds none (an import builds the derived files
               only: the next archive pass builds the days). The pass takes no store lock, throws only a cancellation and
               stops between days, so a cancelled pass keeps the derived files it just made. */
            if (buildDayFiles)
            {
                await QueryStoreDayFiles.ReconcileAsync(archivePath, logger, cancellationToken, limiter).ConfigureAwait(false);
            }

            return new ReconcileResult(built, swept, failed);
        }
        finally
        {
            gate.Release();
        }
    }

    /* Writes the source's derived rows to "<final>.tmp", then moves the temp to the final name. A reader lists the final
       names only, so it never sees a half-written file, and a crash leaves a temp the next pass deletes. */
    /// <summary>A test seam: called with the final path before a build reads its bounds, null in production.</summary>
    internal static Action<string>? BeforeKeepBoundsForTests;

    private static void Build(string sourcePath, string finalPath, Action<string>? beforeMoveForTests)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(finalPath)!);
        var tempPath = finalPath + TempSuffix;
        try
        {
            using var con = new DuckDBConnection("DataSource=:memory:");
            con.Open();

            var spillDir = Path.Combine(Path.GetDirectoryName(Path.GetDirectoryName(finalPath))!, "duckdb_tmp");
            Directory.CreateDirectory(spillDir);
            using (var pragma = con.CreateCommand())
            {
                pragma.CommandText = ParquetCompaction.BuildPragma(BuildMemoryLimit, BuildThreads, spillDir.Replace("\\", "/"));
                pragma.ExecuteNonQuery();
            }

            using var cmd = con.CreateCommand();
            cmd.CommandText = BuildCopySql(sourcePath, tempPath, ColumnsOf(con, sourcePath));
            cmd.ExecuteNonQuery();

            /* #11245: the file's bounds, kept under the final name with the length and write time a move to it keeps, so the first read of
               the file runs no bounds aggregate. Kept before the move: an entry for a file that never reaches its name is never looked up,
               and one whose length or write time differs from the file there is read again. */
            try
            {
                BeforeKeepBoundsForTests?.Invoke(finalPath);
                QueryStoreReducedSource.KeepBoundsOf(con, finalPath, tempPath);
                /* #11484: the file's day map, kept the same way, so the compare's read by day names its files with no read of them. */
                QueryStoreDayMap.KeepDaysOf(con, finalPath, tempPath);
            }
            catch (Exception ex) when (ex is DuckDBException or IOException or UnauthorizedAccessException)
            {
                /* #11245: a failed bounds read keeps no bounds and fails no build, the COPY worked. The first read of the file reads its own. */
            }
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
    }

    /// <summary>
    /// #11245: reads the bounds of every derived file that has no kept bounds, one file at a time on one private connection, so the first
    /// read after a start runs no bounds aggregate (those cost 0.6 s over 39 files). It holds no store lock, takes a slot of
    /// <paramref name="limiter"/> for each file so a read waits at most one file's aggregate, and yields between files. A file the
    /// archive pass removes or replaces under it is skipped: the read that needs it reads its bounds itself. Returns the files read.
    /// </summary>
    internal static async Task<int> WarmBoundsAsync(
        string archivePath, ILogger? logger, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);
        var folder = FolderFor(archivePath);
        var files = new List<string>();
        foreach (var source in SourceFiles(archivePath))
        {
            var name = DerivedNameFor(source);
            var derived = name is null ? null : Path.Combine(folder, name);
            if (derived is not null && File.Exists(derived))
            {
                files.Add(derived);
            }
        }

        /* #11484: a read that asks before its holds opens finds every file's bounds kept in the common case, and opens no connection. */
        files.RemoveAll(path =>
        {
            try
            {
                return QueryStoreReducedSource.BoundsAreKept(path) && QueryStoreDayMap.IsKept(path);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return false;
            }
        });
        if (files.Count == 0)
        {
            return 0;
        }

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
                if (QueryStoreReducedSource.BoundsAreKept(file) && QueryStoreDayMap.IsKept(file))
                {
                    continue;
                }

                using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken).ConfigureAwait(false);
                await Task.Run(() =>
                {
                    if (!QueryStoreReducedSource.BoundsAreKept(file)) QueryStoreReducedSource.KeepBoundsOf(con, file);
                    /* #11484: the file's day map is read in the same step, so the first compare after a start reads no file for it. */
                    if (!QueryStoreDayMap.IsKept(file)) QueryStoreDayMap.KeepDaysOf(con, file);
                }, cancellationToken).ConfigureAwait(false);
                read++;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException)
            {
                logger?.LogDebug(ex, "Could not read the bounds of the derived file {File}; the read that needs it reads them", file);
            }

            await Task.Yield();
        }

        return read;
    }

    private static void TryDelete(string path)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            /* The next pass sweeps it: a temp is in no expected name. */
        }
    }

    private static HashSet<string> ColumnsOf(DuckDBConnection con, string sourcePath)
    {
        using var cmd = con.CreateCommand();
        cmd.CommandText = $"SELECT column_name FROM (DESCRIBE SELECT * FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(sourcePath.Replace("\\", "/"))}'))";
        using var reader = cmd.ExecuteReader();
        var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        while (reader.Read())
        {
            columns.Add(reader.GetString(0));
        }

        return columns;
    }

    /* The type of every column a derived file reads, taken from the store's own table. A source written before a
       column existed reads it as NULL, as the views' union_by_name does, so a missing column is a typed NULL here and
       the derived rows carry what the full read would see. */
    private static readonly (string Name, string Type)[] s_sourceColumns =
    [
        ("server_id", "INTEGER"),
        ("database_name", "VARCHAR"),
        ("query_id", "BIGINT"),
        ("plan_id", "BIGINT"),
        ("replica_role", "VARCHAR"),
        ("runtime_stats_interval_id", "BIGINT"),
        ("first_execution_time", "TIMESTAMP"),
        ("execution_type_desc", "VARCHAR"),
        ("collection_time", "TIMESTAMP"),
        ("execution_count", "BIGINT"),
        ("collection_id", "BIGINT"),
        ("query_plan_hash", "VARCHAR"),
        ("avg_cpu_time_us", "BIGINT"),
        ("avg_duration_us", "BIGINT"),
        ("avg_rowcount", "BIGINT"),
        ("last_execution_time", "TIMESTAMP"),
        ("is_forced_plan", "BOOLEAN"),
        ("force_failure_count", "BIGINT"),
        ("query_hash", "VARCHAR"),
    ];

    /// <summary>
    /// The COPY that writes one source's derived rows to <paramref name="outputPath"/>: per interval key (the seven columns the
    /// cost read groups by, <c>server_id</c> included because a file holds every server) and execution type, the newest row and the
    /// key's bounds, from <see cref="QueryStoreIntervalNewestSql.AggregateSql"/> so the hot table and the files agree on which row wins.
    /// </summary>
    internal static string BuildCopySql(string sourcePath, string outputPath, ISet<string> sourceColumns)
    {
        var projection = string.Join(", ", s_sourceColumns.Select(c =>
            sourceColumns.Contains(c.Name) ? c.Name : $"CAST(NULL AS {c.Type}) AS {c.Name}"));

        var source = $"(SELECT {projection} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(sourcePath.Replace("\\", "/"))}'))";
        return $"COPY ({QueryStoreIntervalNewestSql.AggregateSql(source, allTypes: true)}\nORDER BY server_id, database_name, collection_time) " +
               $"TO '{DuckDbInitializer.EscapeSqlPath(outputPath.Replace("\\", "/"))}' ({ParquetCompaction.BuildArchiveCopyOptions(RowGroupSize)})";
    }
}
