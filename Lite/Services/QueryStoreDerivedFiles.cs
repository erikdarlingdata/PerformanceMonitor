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
/// interval key of its source, the newest one, plus that key's bounds, so a reader takes the file's few rows instead of
/// the source's many.
///
/// <para><b>Where they live.</b> <c>archive/qs_newest/{sourceName}.{length}.{lastWriteTicks}.v2.parquet</c>. The
/// subfolder is the point: every archive listing (the views' globs, compaction, retention, the store health read, the
/// layout reader, import, slice repair) reads the archive's top level only, and DuckDB's <c>*</c> does not cross a
/// slash, so a file in <c>qs_newest/</c> is in no view, no compaction batch, no retention pass and no import. The only
/// directory sweep in the store (the reset's preserve directories) matches its own prefix.</para>
///
/// <para><b>Why the name carries the source's length and write time.</b> A source that is rewritten (compaction's
/// merge, a recut, slice repair, a re-import) is a different file with a different key, so its old derived file is
/// simply unmatched: a reader looks the name up from the source's current identity and never reads a stale file, and no
/// path is ever overwritten in place (a path DuckDB has already read can be served from its file cache, the trap
/// <c>QueryStoreSliceRepairService.PromoteRewrittenFileAsync</c> documents). <c>.v2</c> is the format generation
/// (<see cref="FormatVersion"/>): a file of another generation matches no source, so its source is read whole until the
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
    internal const string FormatVersion = "v2";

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

    /// <summary>
    /// What one <see cref="ReconcileAsync"/> pass did. The partials counts are the plan partials of the derived files
    /// (<see cref="PartialDirectoryName"/>) the pass built, removed and failed to build.
    /// </summary>
    internal readonly record struct ReconcileResult(int Built, int Swept, int Failed)
    {
        internal int PartialsBuilt { get; init; }

        internal int PartialsSwept { get; init; }

        internal int PartialsFailed { get; init; }
    }

    /// <summary>The folder the derived files of <paramref name="archivePath"/> live in.</summary>
    internal static string FolderFor(string archivePath) => Path.Combine(archivePath, DirectoryName);

    /// <summary>
    /// The subfolder of <see cref="DirectoryName"/> the partials live in (#9994): one file per derived file, holding the plan aggregate
    /// of the slots the derived file can prove it holds alone (<see cref="BuildPartialCopySql"/>), so a read of a window the derived
    /// file lies wholly inside takes the partial's few rows in place of the derived file's many. A listing of the derived files'
    /// folder reads files only, so it never lists a partial.
    /// </summary>
    internal const string PartialDirectoryName = "pa";

    /// <summary>
    /// The generation in every partial's name. A different content changes it, which orphans the old partials: pa2 claims slots by per
    /// (server, database) edges, and pa3 also holds the derived rows of the unclaimed slots (<see cref="UnclaimedKind"/>), so a read of the
    /// partial does not open the derived file for them.
    /// </summary>
    internal const string PartialVersion = "pa3";

    /// <summary>The generation before <see cref="PartialVersion"/>: a reader still takes such a partial, and opens its derived file for the unclaimed rows, until a pass builds the current one.</summary>
    internal const string PreviousPartialVersion = "pa2";

    /// <summary>
    /// The seconds added to the longest span one key of a database was collected over in a derived file, for the margin from each edge of
    /// that database's rows inside which a slot is not claimed (<see cref="BuildPartialCopySql"/>): three cycles of the five-minute collection
    /// cadence, the time a closing collection of an interval can trail the cut it straddles.
    /// </summary>
    internal const int ClaimMarginSeconds = 900;

    /// <summary>A row of a partial that names a slot of the derived file and says whether the partial claims it.</summary>
    internal const int SlotKind = 0;

    /// <summary>A row of a partial that holds the plan aggregate of one plan over the claimed slots.</summary>
    internal const int AggregateKind = 1;

    /// <summary>A row of a partial that is a derived row of the file in a slot the partial does not claim, with the derived file's own columns the cost statement reads.</summary>
    internal const int UnclaimedKind = 2;

    /// <summary>The folder the partials of <paramref name="archivePath"/> live in.</summary>
    internal static string PartialFolderFor(string archivePath) => Path.Combine(FolderFor(archivePath), PartialDirectoryName);

    /// <summary>
    /// The path of the partial of the derived file at <paramref name="derivedPath"/> while that file is the file it is now: the derived
    /// file's name without its extension, its length, its last write time in ticks and the partial's generation. A derived file that
    /// changes has another name, so a partial built from earlier content is never the file a reader names. Null when the derived file is gone.
    /// </summary>
    internal static string? PartialPathFor(string archivePath, string derivedPath)
    {
        var info = new FileInfo(derivedPath);
        return info.Exists ? Path.Combine(PartialFolderFor(archivePath), PartialNameFor(info)) : null;
    }

    /// <summary><see cref="PartialPathFor"/> for the generation before the current one (<see cref="PreviousPartialVersion"/>).</summary>
    internal static string? PreviousPartialPathFor(string archivePath, string derivedPath)
    {
        var info = new FileInfo(derivedPath);
        return info.Exists ? Path.Combine(PartialFolderFor(archivePath), PartialNameFor(info, PreviousPartialVersion)) : null;
    }

    private static string PartialNameFor(FileInfo derived, string version = PartialVersion) =>
        string.Create(CultureInfo.InvariantCulture,
            $"{Path.GetFileNameWithoutExtension(derived.Name)}.{derived.Length}.{derived.LastWriteTimeUtc.Ticks}.{version}.parquet");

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
    /// source is read whole until the next pass builds it. <paramref name="beforeMoveForTests"/> (tests only, passed per call so no
    /// other caller sees it) is called with the temp path after a build wrote it and before it moves to its final name: a throw of
    /// <see cref="ArchiveService.SimulatedKillException"/> leaves the temp where a crash would, and a block holds the build there.
    /// </summary>
    internal static async Task<ReconcileResult> ReconcileAsync(
        string archivePath, ILogger? logger, CancellationToken cancellationToken, ArchiveReadLimiter? limiter = null,
        Action<string>? beforeMoveForTests = null, Action<string>? beforePartialMoveForTests = null)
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
                logger?.LogInformation("Query Store derived files: built {Built}, removed {Swept}, failed {Failed}", built, swept, failed);
            }

            /* The partials follow the derived files that exist now, so a derived file this pass built has its partial from the same pass, and
               the first pass after an upgrade builds the partial of every derived file already there. */
            var partials = await ReconcilePartialsAsync(
                archivePath, folder, expected.Keys, logger, limiter, beforePartialMoveForTests, cancellationToken).ConfigureAwait(false);

            return new ReconcileResult(built, swept, failed)
            {
                PartialsBuilt = partials.Built,
                PartialsSwept = partials.Swept,
                PartialsFailed = partials.Failed,
            };
        }
        finally
        {
            gate.Release();
        }
    }

    /* Writes the source's derived rows to "<final>.tmp", then moves the temp to the final name. A reader lists the final
       names only, so it never sees a half-written file, and a crash leaves a temp the next pass deletes. */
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

    /* Makes the partials match the derived files that exist: deletes every file in the partial folder that no derived file names (the partial of
       a derived file a rewritten or retention-deleted source took with it, one built for an earlier version of its derived file, a temp a crash
       left), then builds the partial of every derived file that has none. A failed build is logged and counted, never thrown: the reader takes
       the derived file's own rows until a pass builds it. */
    private static async Task<(int Built, int Swept, int Failed)> ReconcilePartialsAsync(
        string archivePath, string derivedFolder, IEnumerable<string> expectedDerivedNames, ILogger? logger, ArchiveReadLimiter? limiter,
        Action<string>? beforeMoveForTests, CancellationToken cancellationToken)
    {
        var partialFolder = PartialFolderFor(archivePath);
        var expected = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        /* A partial of the generation before the current one stays while its derived file has no current partial: the reader takes it
           until the pass that builds the current one, and the next pass sweeps it. */
        var kept = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in expectedDerivedNames)
        {
            var derivedPath = Path.Combine(derivedFolder, name);
            var info = new FileInfo(derivedPath);
            if (info.Exists)
            {
                expected[PartialNameFor(info)] = derivedPath;
                if (!File.Exists(Path.Combine(partialFolder, PartialNameFor(info))))
                {
                    kept.Add(PartialNameFor(info, PreviousPartialVersion));
                }
            }
        }

        var started = Stopwatch.GetTimestamp();
        var swept = 0;
        if (Directory.Exists(partialFolder))
        {
            foreach (var file in Directory.EnumerateFiles(partialFolder))
            {
                if (expected.ContainsKey(Path.GetFileName(file)) || kept.Contains(Path.GetFileName(file)))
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
                    logger?.LogWarning(ex, "Could not delete the orphan derived file partial {File}; the next pass retries", file);
                }
            }
        }

        var built = 0;
        var failed = 0;
        foreach (var (name, derivedPath) in expected.OrderBy(e => e.Value, StringComparer.Ordinal))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var finalPath = Path.Combine(partialFolder, name);
            if (File.Exists(finalPath))
            {
                continue;
            }

            try
            {
                using var slot = await (limiter ?? ArchiveReadLimiter.Shared).EnterAsync(cancellationToken).ConfigureAwait(false);
                await Task.Run(() => BuildPartial(archivePath, derivedPath, finalPath, beforeMoveForTests), cancellationToken).ConfigureAwait(false);
                built++;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not ArchiveService.SimulatedKillException)
            {
                failed++;
                logger?.LogWarning(ex, "Could not build the partial of the derived file {Derived}; the reader uses the derived file's rows until the next pass builds it", derivedPath);
            }
        }

        if (built > 0 || swept > 0 || failed > 0)
        {
            logger?.LogInformation(
                "Query Store derived file partials: built {Built}, removed {Swept}, failed {Failed} in {Ms} ms",
                built, swept, failed, (long)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
        }

        return (built, swept, failed);
    }

    /* The partial's build runs at below normal priority: it is background work beside the collectors and the UI, and the first pass after an
       upgrade builds one for every derived file. It writes "<final>.tmp" and moves it to the final name, as the derived file's build does. */
    private static void BuildPartial(string archivePath, string derivedPath, string finalPath, Action<string>? beforeMoveForTests)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(finalPath)!);
        var tempPath = finalPath + TempSuffix;
        var priority = Thread.CurrentThread.Priority;
        try
        {
            Thread.CurrentThread.Priority = ThreadPriority.BelowNormal;
            using var con = new DuckDBConnection("DataSource=:memory:");
            con.Open();

            var spillDir = Path.Combine(archivePath, "duckdb_tmp");
            Directory.CreateDirectory(spillDir);
            using (var pragma = con.CreateCommand())
            {
                pragma.CommandText = ParquetCompaction.BuildPragma(BuildMemoryLimit, BuildThreads, spillDir.Replace("\\", "/"));
                pragma.ExecuteNonQuery();
            }

            using var cmd = con.CreateCommand();
            cmd.CommandText = BuildPartialCopySql(derivedPath, tempPath);
            cmd.ExecuteNonQuery();
        }
        catch (Exception ex) when (ex is not ArchiveService.SimulatedKillException)
        {
            TryDelete(tempPath);
            throw;
        }
        finally
        {
            Thread.CurrentThread.Priority = priority;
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
    /// The COPY that writes one derived file's partial to <paramref name="outputPath"/>, three kinds of row in one file.
    /// <para>
    /// <see cref="SlotKind"/>: every slot of the derived file, a slot being (server_id, database_name, runtime_stats_interval_id), with
    /// <c>claimed</c>. A slot is claimed when its interval id is not NULL and no key of the slot was first collected within the margin of the
    /// first collection time, or last collected within the margin of the last collection time, of its own server and database in the file: an
    /// interval open at either edge of a database's rows may continue in the neighbouring file, and its closing collection trails the cut by
    /// the margin at most, so both copies of such a key stay unclaimed and are read raw, where the statement keeps the later one. The margin
    /// is the longest span one key of the database was collected over in the file (the derived rows carry no interval length) plus
    /// <see cref="ClaimMarginSeconds"/>, and 0 for a database none of whose keys was collected twice, which has no re-collection to bridge:
    /// there the edges are the instants themselves. A closing collection later than the margin (a catch-up after the service was down)
    /// leaves a claimed slot another file holds, which the reader's check finds and answers by reading that database whole, so the margin
    /// decides how often a database stands and never what the answer is. The edges are per (server, database) because the archive's cut is one instant for every
    /// database, so every database has an interval open at it, and a file's own first and last collection times belong to one batch: a
    /// file-wide edge would leave the open intervals of every other database claimed on one side of the cut and held on the other. The
    /// choice is a heuristic, because the reader proves it again for every read, per (file, database) (<c>QueryStoreReducedSource</c>). A
    /// slot is the whole of an interval of one database, shared by every query, so a slot is claimed or not as one: the claimed and
    /// unclaimed rows of a file never share a slot.
    /// </para>
    /// <para>
    /// <see cref="AggregateKind"/>: per (server_id, database_name, query_id, plan_id, replica_role) over the derived rows of the claimed slots,
    /// every input the plan aggregate of the cost statement takes, in a form that adds up across partials. A derived row is the newest row
    /// of its interval key in its source, so the rows here are already the deduplicated rows. The sums are exact integers (every column is a
    /// BIGINT, the sum of their products a HUGEINT), written as DECIMAL(38,0) because Parquet has no HUGEINT. <c>pt</c> and <c>ph</c> are the
    /// time and the hash of the pick <see cref="PlanIdHashPickSql"/> makes over the plan's rows (a NULL time is written as NULL, not
    /// -infinity), <c>min_h</c> and <c>max_h</c> the lowest and highest hash for the multi-plan step. A NULL hash is skipped by all of them.
    /// </para>
    /// <para>
    /// <see cref="UnclaimedKind"/>: every derived row of the file that no claimed slot matches (the anti join on the slot's server, database
    /// and interval a reader would make against the derived file), with the columns the cost statement reads. A reader that takes a database
    /// from the partial reads its aggregate rows and these rows, and opens the derived file for neither: only a database it drops is read
    /// whole from the derived file. A row with a NULL database or interval matches no slot and is one of these rows.
    /// </para>
    /// </summary>
    internal static string BuildPartialCopySql(string derivedPath, string outputPath)
    {
        const string nulls = @"NULL::BIGINT AS query_id, NULL::BIGINT AS plan_id, NULL::VARCHAR AS replica_role,
        NULL::DECIMAL(38,0) AS s_exec, NULL::DECIMAL(38,0) AS s_cpu, NULL::DECIMAL(38,0) AS s_dur, NULL::DECIMAL(38,0) AS s_rows,
        NULL::BIGINT AS n, NULL::BIGINT AS n_rc, NULL::TIMESTAMP AS max_let, NULL::BOOLEAN AS is_forced, NULL::BIGINT AS max_fail,
        NULL::BIGINT AS max_cid, NULL::TIMESTAMP AS pt, NULL::VARCHAR AS ph, NULL::VARCHAR AS min_h, NULL::VARCHAR AS max_h";
        var derived = DuckDbInitializer.EscapeSqlPath(derivedPath.Replace("\\", "/"));
        var unclaimedColumns = string.Join(", ", QueryStoreIntervalNewestSql.KeyColumns
            .Concat(["execution_type_desc"])
            .Concat(QueryStoreIntervalNewestSql.PayloadColumns)
            .Select(c => "d." + c));
        return $@"COPY (
SELECT * FROM (
WITH d AS (SELECT * FROM read_parquet('{derived}')),
edges AS (SELECT server_id, database_name, min(first_ct) AS lowest, max(collection_time) AS highest,
          CASE WHEN max(date_diff('second', first_ct, collection_time)) > 0
               THEN max(date_diff('second', first_ct, collection_time)) + {ClaimMarginSeconds} ELSE 0 END AS margin
          FROM d GROUP BY server_id, database_name),
slots AS (
    SELECT d.server_id, d.database_name, d.runtime_stats_interval_id,
           (d.runtime_stats_interval_id IS NOT NULL
            AND NOT coalesce(bool_or(epoch(d.first_ct) <= epoch(e.lowest) + e.margin OR epoch(d.collection_time) >= epoch(e.highest) - e.margin), false)) AS claimed
    FROM d JOIN edges AS e
      ON e.server_id IS NOT DISTINCT FROM d.server_id AND e.database_name IS NOT DISTINCT FROM d.database_name
    GROUP BY d.server_id, d.database_name, d.runtime_stats_interval_id
)
SELECT * FROM (
SELECT {SlotKind} AS kind, server_id, database_name, runtime_stats_interval_id, claimed,
        {nulls}
FROM slots
UNION ALL
SELECT {AggregateKind} AS kind, d.server_id, d.database_name, NULL::BIGINT AS runtime_stats_interval_id, NULL::BOOLEAN AS claimed,
        d.query_id, d.plan_id, d.replica_role,
        sum(d.execution_count)::DECIMAL(38,0), sum(d.avg_cpu_time_us * d.execution_count)::DECIMAL(38,0),
        sum(d.avg_duration_us * d.execution_count)::DECIMAL(38,0), sum(d.avg_rowcount * d.execution_count)::DECIMAL(38,0),
        count(*), count(d.avg_rowcount), max(d.last_execution_time), bool_or(d.is_forced_plan), max(d.force_failure_count),
        max(d.collection_id),
        NULLIF(max(coalesce(d.last_execution_time, '-infinity'::TIMESTAMP)) FILTER (WHERE d.query_plan_hash IS NOT NULL), '-infinity'::TIMESTAMP),
        {PerformanceMonitorLite.Analysis.PlanIdHashPickSql.Expression}, min(d.query_plan_hash), max(d.query_plan_hash)
FROM d
JOIN slots AS s
  ON  s.claimed
  AND s.server_id = d.server_id
  AND s.database_name = d.database_name
  AND s.runtime_stats_interval_id = d.runtime_stats_interval_id
GROUP BY d.server_id, d.database_name, d.query_id, d.plan_id, d.replica_role
) AS slots_and_aggregates
UNION ALL BY NAME
SELECT {UnclaimedKind} AS kind, {unclaimedColumns}
FROM d
ANTI JOIN (SELECT server_id, database_name, runtime_stats_interval_id FROM slots WHERE claimed) AS c
  ON  c.server_id = d.server_id
  AND c.database_name = d.database_name
  AND c.runtime_stats_interval_id = d.runtime_stats_interval_id
) ORDER BY kind, server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id) " +
               $"TO '{DuckDbInitializer.EscapeSqlPath(outputPath.Replace("\\", "/"))}' ({ParquetCompaction.BuildArchiveCopyOptions(RowGroupSize)})";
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

    /// <summary>
    /// Deletes the partial at <paramref name="partialPath"/> that a reader found unreadable (#10263), so the next pass builds it again: a
    /// pass leaves a partial whose final name exists alone. False when the file could not be deleted (a reader holds it open); the reader
    /// that set it aside keeps leaving it out until its length or write time change.
    /// </summary>
    internal static bool TryDeletePartial(string partialPath)
    {
        try
        {
            File.Delete(partialPath);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            return false;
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
    /// cost read groups by, <c>server_id</c> included because a file holds every server), the newest Regular row and the key's bounds,
    /// from <see cref="QueryStoreIntervalNewestSql.AggregateSql"/> so the hot table and the files agree on which row wins.
    /// </summary>
    internal static string BuildCopySql(string sourcePath, string outputPath, ISet<string> sourceColumns)
    {
        var projection = string.Join(", ", s_sourceColumns.Select(c =>
            sourceColumns.Contains(c.Name) ? c.Name : $"CAST(NULL AS {c.Type}) AS {c.Name}"));

        var source = $"(SELECT {projection} FROM read_parquet('{DuckDbInitializer.EscapeSqlPath(sourcePath.Replace("\\", "/"))}'))";
        return $"COPY ({QueryStoreIntervalNewestSql.AggregateSql(source)}\nORDER BY server_id, database_name, collection_time) " +
               $"TO '{DuckDbInitializer.EscapeSqlPath(outputPath.Replace("\\", "/"))}' ({ParquetCompaction.BuildArchiveCopyOptions(RowGroupSize)})";
    }
}
