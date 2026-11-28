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
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Database;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// The derived newest-row file of each <c>query_store_stats</c> archive file (#9994 part 2): the interval table the
/// plan-regression cost read would otherwise rebuild from every raw row of the window. A derived file holds one row per
/// interval key of its source, the newest one, plus that key's bounds, so a reader takes the file's few rows instead of
/// the source's many.
///
/// <para><b>Where they live.</b> <c>archive/qs_newest/{sourceName}.{length}.{lastWriteTicks}.v1.parquet</c>. The
/// subfolder is the point: every archive listing (the views' globs, compaction, retention, the store health read, the
/// layout reader, import, slice repair) reads the archive's top level only, and DuckDB's <c>*</c> does not cross a
/// slash, so a file in <c>qs_newest/</c> is in no view, no compaction batch, no retention pass and no import. The only
/// directory sweep in the store (the reset's preserve directories) matches its own prefix.</para>
///
/// <para><b>Why the name carries the source's length and write time.</b> A source that is rewritten (compaction's
/// merge, a recut, slice repair, a re-import) is a different file with a different key, so its old derived file is
/// simply unmatched: a reader looks the name up from the source's current identity and never reads a stale file, and no
/// path is ever overwritten in place (a path DuckDB has already read can be served from its file cache, the trap
/// <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c> documents). <c>.v1</c> orphans every file when the
/// derived format changes.</para>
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
    internal const string FormatVersion = "v1";

    internal const string TempSuffix = ".tmp";

    /// <summary>The memory limit of a build's private connection. A build's group count is one row per interval of one source.</summary>
    private const string BuildMemoryLimit = "1GB";

    /* One thread: a build runs beside the collectors and the UI on the user's machine, and a month's source takes
       seconds on one. */
    private const int BuildThreads = 1;

    /* Reconcile calls on one archive folder run one at a time: a second pass would otherwise sweep the first one's
       in-flight temp as an orphan. */
    private static readonly ConcurrentDictionary<string, SemaphoreSlim> s_folderGates = new(StringComparer.OrdinalIgnoreCase);

    /* Tests only: called with the temp path after a build wrote it and before it moves to its final name. A throw of
       ArchiveService.SimulatedKillException leaves the temp where a crash would. */
    internal static Action<string>? BeforeMoveForTests { get; set; }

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
    /// Makes the derived files match the archive: builds the file of every <c>query_store_stats</c> source that has none, and
    /// deletes every file in the folder that no source names (a rewritten or retention-deleted source's file, a temp a crash left).
    /// One pass covers export, compaction, recut, import, slice repair, retention, a crash and a store migration, which is why
    /// every one of them calls it and none keeps its own bookkeeping. A failed build is logged and counted, never thrown: the
    /// source is read whole until the next pass builds it.
    /// </summary>
    internal static async Task<ReconcileResult> ReconcileAsync(
        string archivePath, ILogger? logger, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(archivePath);

        var gate = s_folderGates.GetOrAdd(Path.GetFullPath(archivePath), _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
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
                    await Task.Run(() => Build(source, finalPath), cancellationToken).ConfigureAwait(false);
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
                logger?.LogInformation("Query Store derived files: built {Built}, removed {Swept}, failed {Failed}", built, swept, failed);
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
    private static void Build(string sourcePath, string finalPath)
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
        }
        catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
        {
            TryDelete(tempPath);
            throw;
        }

        try
        {
            BeforeMoveForTests?.Invoke(tempPath);
            File.Move(tempPath, finalPath, overwrite: false);
        }
        catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
        {
            TryDelete(tempPath);
            throw;
        }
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
    ];

    /// <summary>
    /// The COPY that writes one source's derived rows to <paramref name="outputPath"/>: per interval key (the seven columns the
    /// cost read groups by, <c>server_id</c> included because a file holds every server), the newest Regular row and the key's bounds.
    /// </summary>
    internal static string BuildCopySql(string sourcePath, string outputPath, ISet<string> sourceColumns)
    {
        var projection = string.Join(", ", s_sourceColumns.Select(c =>
            sourceColumns.Contains(c.Name) ? c.Name : $"CAST(NULL AS {c.Type}) AS {c.Name}"));

        return $@"COPY (
    SELECT
        server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
        'Regular' AS execution_type_desc,
        w.collection_time AS collection_time,
        w.execution_count AS execution_count,
        w.collection_id AS collection_id,
        w.query_plan_hash AS query_plan_hash,
        w.avg_cpu_time_us AS avg_cpu_time_us,
        w.avg_duration_us AS avg_duration_us,
        w.avg_rowcount AS avg_rowcount,
        w.last_execution_time AS last_execution_time,
        w.is_forced_plan AS is_forced_plan,
        w.force_failure_count AS force_failure_count,
        first_ct, min_let, max_let
    FROM
    (
        SELECT
            server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time,
            max(
            {{
                'collection_time': collection_time,
                'execution_rank': COALESCE(execution_count, -1),
                'collection_id': collection_id,
                'query_plan_hash': query_plan_hash,
                'execution_count': execution_count,
                'avg_cpu_time_us': avg_cpu_time_us,
                'avg_duration_us': avg_duration_us,
                'avg_rowcount': avg_rowcount,
                'last_execution_time': last_execution_time,
                'is_forced_plan': is_forced_plan,
                'force_failure_count': force_failure_count
            }}) AS w,
            min(collection_time) AS first_ct,
            CASE WHEN count(last_execution_time) < count(*) THEN NULL ELSE min(last_execution_time) END AS min_let,
            max(last_execution_time) AS max_let
        FROM (SELECT {projection} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(sourcePath.Replace("\\", "/"))}'))
        WHERE execution_type_desc = 'Regular'
        GROUP BY server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time
    )
    ORDER BY server_id, database_name, collection_time
) TO '{DuckDbInitializer.EscapeSqlPath(outputPath.Replace("\\", "/"))}' ({ParquetCompaction.ArchiveCopyOptions})";
    }
}
