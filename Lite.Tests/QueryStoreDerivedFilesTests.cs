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
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #9994 part 2: the derived newest-row file of each <c>query_store_stats</c> archive file. Every test runs on a temp folder.
/// The rows are checked against the rule the plan-regression cost read applies to the raw rows (the newest Regular row of an
/// interval key, by collection time, then execution count with a NULL count last, then collection id), and the folder
/// is checked against the archive it follows: a rewritten source leaves an unmatched file, a deleted source an orphan, and a
/// crash a temp, and one reconcile pass fixes each.
/// </summary>
[Collection("CollectionResetGate")] /* #12556: an archive pass that finds the process-wide archive lock taken exports nothing */
public sealed class QueryStoreDerivedFilesTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archive;
    private readonly DuckDbInitializer _duckDb;

    public QueryStoreDerivedFilesTests()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _archive = _duckDb.ArchivePath;
        Directory.CreateDirectory(_archive);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
            {
                Directory.Delete(_tempDir, recursive: true);
            }
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private string Folder => QueryStoreDerivedFiles.FolderFor(_archive);

    private string SourcePath(string name) => Path.Combine(_archive, name).Replace("\\", "/");

    private static void Exec(string sql)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private static List<string> Rows(string sql)
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        using var reader = cmd.ExecuteReader();
        var rows = new List<string>();
        while (reader.Read())
        {
            rows.Add(reader.GetString(0));
        }

        return rows;
    }

    private const string Columns =
        "server_id INTEGER, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, replica_role VARCHAR, runtime_stats_interval_id BIGINT, " +
        "first_execution_time TIMESTAMP, execution_type_desc VARCHAR, collection_time TIMESTAMP, execution_count BIGINT, collection_id BIGINT, " +
        "query_plan_hash VARCHAR, avg_cpu_time_us BIGINT, avg_duration_us BIGINT, avg_rowcount BIGINT, last_execution_time TIMESTAMP, " +
        "is_forced_plan BOOLEAN, force_failure_count BIGINT";

    /* One source row. Everything not named is a fixed value the tests do not care about. A null stays NULL. */
    private static string R(int server, string db, long query, long interval, string ct, long? count, long cid, long cpu,
        string? let, string type = "Regular", string? role = null) =>
        $"({server}, '{db}', {query}, 1, {(role is null ? "NULL" : $"'{role}'")}, {interval}, TIMESTAMP '2026-10-01 00:00:00', '{type}', " +
        $"TIMESTAMP '{ct}', {(count is null ? "NULL" : count.ToString())}, {cid}, 'h{cid}', {cpu}, 5, 6, " +
        $"{(let is null ? "NULL" : $"TIMESTAMP '{let}'")}, false, 0)";

    private string WriteSource(string fileName, params string[] rows)
    {
        var path = SourcePath(fileName);
        Exec($"CREATE TABLE s ({Columns}); INSERT INTO s VALUES {string.Join(", ", rows)}; COPY s TO '{path}' (FORMAT PARQUET)");
        return path;
    }

    private static Task<QueryStoreDerivedFiles.ReconcileResult> ReconcileAsync(
        string archive, ArchiveReadLimiter? limiter = null, Action<string>? beforeMove = null) =>
        QueryStoreDerivedFiles.ReconcileAsync(archive, logger: null, CancellationToken.None, limiter, beforeMove);

    private List<string> FolderFiles() =>
        Directory.Exists(Folder)
            ? Directory.GetFiles(Folder).Select(Path.GetFileName).Cast<string>().OrderBy(f => f, StringComparer.Ordinal).ToList()
            : [];

    private static string Derived(string path) =>
        "SELECT concat_ws('|', " + string.Join(", ", new[]
        {
            "server_id", "database_name", "replica_role", "runtime_stats_interval_id", "execution_type_desc", "collection_time",
            "execution_count", "collection_id", "query_plan_hash", "avg_cpu_time_us", "last_execution_time", "first_ct", "min_let", "max_let",
        }.Select(c => $"COALESCE(CAST({c} AS VARCHAR), 'NULL')")) + ") " +
        $"FROM read_parquet('{path}') ORDER BY server_id, database_name, runtime_stats_interval_id, replica_role NULLS FIRST, execution_type_desc";

    private string OnlyDerivedFile() => Path.Combine(Folder, Assert.Single(FolderFiles(), f => f.EndsWith(".parquet", StringComparison.Ordinal))).Replace("\\", "/");

    /// <summary>
    /// One row per interval key and execution type, across every server in the file (#11245): the newest row of the type by
    /// (collection_time, execution_count with a NULL last, collection_id), carrying that row's own values, plus the bounds over the
    /// key's rows of that type. A row of one type never wins or widens the bounds of another type's row of the same key.
    /// </summary>
    [Fact]
    public async Task ADerivedFile_HoldsTheNewestRowOfEveryKeyAndExecutionType_WithItsBounds()
    {
        WriteSource("202610_query_store_stats.parquet",
            /* Key A: the 10:05 rows tie on collection_time, so the higher count (9, id 3) wins. The Aborted row is newer and larger, and is the key's Aborted row, with bounds of its own. */
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"),
            R(1, "db1", 1, 10, "2026-10-01 10:05:00", 7, 2, 200, "2026-10-01 10:00:00"),
            R(1, "db1", 1, 10, "2026-10-01 10:05:00", 9, 3, 300, "2026-10-01 10:01:00"),
            R(1, "db1", 1, 10, "2026-10-01 10:10:00", 99, 4, 400, "2026-10-01 10:09:00", type: "Aborted"),
            /* Key B on another server: a NULL count ranks below a zero count (id 6 wins), and a NULL last_execution_time makes min_let NULL. */
            R(2, "db1", 1, 10, "2026-10-01 11:00:00", null, 5, 1, "2026-10-01 10:30:00"),
            R(2, "db1", 1, 10, "2026-10-01 11:00:00", 0, 6, 2, null),
            /* Key C: a replica_role, so it is not key A's. Key D: a different interval id. */
            R(1, "db2", 1, 10, "2026-10-01 12:00:00", 3, 7, 7, "2026-10-01 11:55:00", role: "PRIMARY"),
            R(1, "db1", 1, 11, "2026-10-01 09:00:00", 4, 8, 8, "2026-10-01 08:55:00"),
            /* Key E has only a non-Regular row, and has its row. */
            R(1, "db3", 1, 10, "2026-10-01 13:00:00", 4, 9, 9, "2026-10-01 12:55:00", type: "Aborted"));

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(
        [
            "1|db1|NULL|10|Aborted|2026-10-01 10:10:00|99|4|h4|400|2026-10-01 10:09:00|2026-10-01 10:10:00|2026-10-01 10:09:00|2026-10-01 10:09:00",
            "1|db1|NULL|10|Regular|2026-10-01 10:05:00|9|3|h3|300|2026-10-01 10:01:00|2026-10-01 10:00:00|2026-10-01 09:50:00|2026-10-01 10:01:00",
            "1|db1|NULL|11|Regular|2026-10-01 09:00:00|4|8|h8|8|2026-10-01 08:55:00|2026-10-01 09:00:00|2026-10-01 08:55:00|2026-10-01 08:55:00",
            "1|db2|PRIMARY|10|Regular|2026-10-01 12:00:00|3|7|h7|7|2026-10-01 11:55:00|2026-10-01 12:00:00|2026-10-01 11:55:00|2026-10-01 11:55:00",
            "1|db3|NULL|10|Aborted|2026-10-01 13:00:00|4|9|h9|9|2026-10-01 12:55:00|2026-10-01 13:00:00|2026-10-01 12:55:00|2026-10-01 12:55:00",
            "2|db1|NULL|10|Regular|2026-10-01 11:00:00|0|6|h6|2|NULL|2026-10-01 11:00:00|NULL|2026-10-01 10:30:00",
        ], Rows(Derived(OnlyDerivedFile())));
    }

    /// <summary>
    /// A source written before <c>replica_role</c> and <c>runtime_stats_interval_id</c> existed reads them as NULL, as the archive
    /// views' union_by_name does, so its rows group on the same key the full read uses and its derived file carries NULL there.
    /// </summary>
    [Fact]
    public async Task ASourceWithoutTheNewerColumns_IsDerivedAsIfThoseColumnsWereNull()
    {
        WriteSource("202609_full.parquet",
            R(1, "db1", 1, 10, "2026-09-01 10:00:00", 5, 1, 100, "2026-09-01 09:50:00"),
            R(1, "db1", 1, 10, "2026-09-01 10:05:00", 7, 2, 200, "2026-09-01 10:00:00"));
        Exec($"COPY (SELECT * EXCLUDE (replica_role, runtime_stats_interval_id, avg_rowcount, force_failure_count) " +
             $"FROM read_parquet('{SourcePath("202609_full.parquet")}')) TO '{SourcePath("202609_query_store_stats.parquet")}' (FORMAT PARQUET)");
        File.Delete(Path.Combine(_archive, "202609_full.parquet"));

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(0, result.Failed);
        Assert.Equal(
        [
            "1|db1|NULL|NULL|Regular|2026-09-01 10:05:00|7|2|h2|200|2026-09-01 10:00:00|2026-09-01 10:00:00|2026-09-01 09:50:00|2026-09-01 10:00:00",
        ], Rows(Derived(OnlyDerivedFile())));
    }

    /// <summary>
    /// A source that is rewritten is a different file, so its old derived file is no longer the one the source names. It stays
    /// on disk, unread, until the next pass deletes it and builds the new one.
    /// </summary>
    [Fact]
    public async Task ARewrittenSource_LeavesItsOldDerivedFileUnmatched_AndReconcileSweepsIt()
    {
        var source = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        await ReconcileAsync(_archive);
        var oldName = Assert.Single(FolderFiles());
        Assert.Equal(QueryStoreDerivedFiles.DerivedNameFor(source), oldName);

        File.Delete(source);
        WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"),
            R(1, "db1", 1, 10, "2026-10-02 10:00:00", 6, 2, 200, "2026-10-02 09:50:00"));

        var newName = QueryStoreDerivedFiles.DerivedNameFor(source)!;
        Assert.NotEqual(oldName, newName);
        Assert.Contains(oldName, FolderFiles());
        Assert.DoesNotContain(newName, FolderFiles());

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(1, result.Swept);
        Assert.Equal([newName], FolderFiles());
    }

    /// <summary>
    /// A process that dies after the build wrote its temp and before the move leaves a temp and no derived file, so the reader
    /// sees nothing for that source and reads it whole. The next pass deletes the temp and builds the file.
    /// </summary>
    [Fact]
    public async Task ACrashMidBuild_LeavesATempAndNoDerivedFile_AndTheNextPassRepairsIt()
    {
        var source = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        var name = QueryStoreDerivedFiles.DerivedNameFor(source)!;

        await Assert.ThrowsAsync<ArchiveService.SimulatedKillException>(
            () => ReconcileAsync(_archive, beforeMove: _ => throw new ArchiveService.SimulatedKillException()));

        Assert.Equal([name + QueryStoreDerivedFiles.TempSuffix], FolderFiles());

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(1, result.Swept);
        Assert.Equal([name], FolderFiles());
    }

    /// <summary>A source that retention (or a compaction) removed leaves its derived file an orphan, which the next pass deletes.</summary>
    [Fact]
    public async Task ADeletedSource_LeavesAnOrphan_AndReconcileSweepsIt()
    {
        var kept = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        var removed = WriteSource("202401_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2024-01-01 10:00:00", 5, 1, 100, "2024-01-01 09:50:00"));
        await ReconcileAsync(_archive);
        Assert.Equal(2, FolderFiles().Count);

        File.Delete(removed);
        var result = await ReconcileAsync(_archive);

        Assert.Equal(0, result.Built);
        Assert.Equal(1, result.Swept);
        Assert.Equal([QueryStoreDerivedFiles.DerivedNameFor(kept)!], FolderFiles());
    }

    /// <summary>
    /// Every batch of a plan regression read reads every derived file, and each read opens every row group the footer stats do not
    /// skip. 20,000 keys of one server are one row group, where the archive writer's 2,048-row groups cut them into ten.
    /// </summary>
    [Fact]
    public async Task ADerivedFile_KeepsItsKeysInLargeRowGroups()
    {
        var path = SourcePath("20261001_query_store_stats.parquet");
        Exec($@"COPY (
    SELECT 1 AS server_id, 'db' || (i % 4) AS database_name, i AS query_id, 1::BIGINT AS plan_id, NULL::VARCHAR AS replica_role,
        7::BIGINT AS runtime_stats_interval_id, TIMESTAMP '2026-10-01 00:00:00' AS first_execution_time, 'Regular' AS execution_type_desc,
        TIMESTAMP '2026-10-01 00:10:00' AS collection_time, 5::BIGINT AS execution_count, i AS collection_id, 'h' AS query_plan_hash,
        100::BIGINT AS avg_cpu_time_us, 5::BIGINT AS avg_duration_us, 6::BIGINT AS avg_rowcount,
        TIMESTAMP '2026-10-01 00:05:00' AS last_execution_time, false AS is_forced_plan, 0::BIGINT AS force_failure_count
    FROM range(20000) AS r(i)
) TO '{path}' (FORMAT PARQUET)");

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        var derived = OnlyDerivedFile();
        using (var count = connection.CreateCommand())
        {
            count.CommandText = $"SELECT count(*) FROM read_parquet('{derived}')";
            Assert.Equal(20000L, Convert.ToInt64(count.ExecuteScalar()));
        }

        var (groups, largest) = ParquetCompaction.RowGroupShape(connection, derived);
        Assert.True(groups == 1, $"a derived file of 20,000 keys has {groups} row groups, the largest of {largest} rows");
    }

    /// <summary>
    /// A derived file of an earlier format generation matches no source: a reader takes the source whole, and the next pass deletes
    /// the file and builds the current generation's.
    /// </summary>
    [Fact]
    public async Task ADerivedFileOfAnEarlierFormat_IsSwept_AndTheCurrentOneIsBuilt()
    {
        var source = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        var info = new FileInfo(source);
        var earlier = $"{Path.GetFileNameWithoutExtension(info.Name)}.{info.Length}.{info.LastWriteTimeUtc.Ticks}.v1.parquet";
        Directory.CreateDirectory(Folder);
        File.Copy(source, Path.Combine(Folder, earlier));

        var result = await ReconcileAsync(_archive);

        Assert.True(result is { Built: 1, Swept: 1, Failed: 0 }, $"the pass built {result.Built}, swept {result.Swept}, failed {result.Failed}");
        Assert.Equal([QueryStoreDerivedFiles.DerivedNameFor(source)!], FolderFiles());
    }

    /// <summary>A pass with nothing to do builds and deletes nothing, and a second pass over an up-to-date folder does not rebuild.</summary>
    [Fact]
    public async Task AnUpToDateFolder_IsLeftAlone()
    {
        WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        WriteSource("202610_query_store_stats_pt001.parquet",
            R(1, "db1", 2, 10, "2026-10-01 10:00:00", 5, 2, 100, "2026-10-01 09:50:00"));
        WriteSource("202610_query_stats.parquet", R(1, "db1", 3, 10, "2026-10-01 10:00:00", 5, 3, 100, "2026-10-01 09:50:00"));

        var first = await ReconcileAsync(_archive);
        var before = FolderFiles().Select(f => (f, new FileInfo(Path.Combine(Folder, f)).LastWriteTimeUtc)).ToList();
        var second = await ReconcileAsync(_archive);

        Assert.Equal(2, first.Built);
        Assert.Equal(new QueryStoreDerivedFiles.ReconcileResult(0, 0, 0), second);
        Assert.Equal(before, FolderFiles().Select(f => (f, new FileInfo(Path.Combine(Folder, f)).LastWriteTimeUtc)).ToList());
    }

    /// <summary>
    /// A build reads a source, so it runs inside a slot of the archive read limiter and gives the slot back when it ends. The build
    /// is held at its pre-move hook, so the slot count is read while the build is running.
    /// </summary>
    [Fact]
    public async Task ABuild_HoldsAnArchiveReadSlotWhileItRuns()
    {
        WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        var limiter = new ArchiveReadLimiter(1);
        using var release = new ManualResetEventSlim();
        var inBuild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var pass = ReconcileAsync(_archive, limiter, _ =>
        {
            inBuild.TrySetResult();
            release.Wait(TimeSpan.FromSeconds(30));
        });
        int availableDuringBuild;
        try
        {
            await inBuild.Task.WaitAsync(TimeSpan.FromSeconds(30));
            availableDuringBuild = limiter.Available;
        }
        finally
        {
            release.Set();
        }

        var result = await pass.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(0, availableDuringBuild);
        Assert.Equal(1, result.Built);
        Assert.Equal(1, limiter.Available);
    }

    /// <summary>
    /// A source that a compaction or a recut swaps while its build is running: the build named its file for the source it listed,
    /// so the file lands under a name no current source has. The next pass deletes it and builds the new source's file, and the
    /// file under the current source's name holds the current rows, never the old ones.
    /// </summary>
    [Fact]
    public async Task ASourceSwappedMidBuild_LeavesAnOrphanName_AndTheNextPassBuildsTheCurrentRows()
    {
        var source = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        var oldName = QueryStoreDerivedFiles.DerivedNameFor(source)!;

        var swapped = false;
        await ReconcileAsync(_archive, beforeMove: _ =>
        {
            File.Delete(source);
            WriteSource("202610_query_store_stats.parquet",
                R(1, "db1", 2, 10, "2026-10-01 10:00:00", 5, 2, 100, "2026-10-01 09:50:00"),
                R(1, "db1", 3, 10, "2026-10-01 10:00:00", 5, 3, 100, "2026-10-01 09:50:00"));
            swapped = true;
        });
        var newName = QueryStoreDerivedFiles.DerivedNameFor(source)!;

        Assert.True(swapped);
        Assert.NotEqual(oldName, newName);
        Assert.Equal([oldName], FolderFiles());

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(1, result.Swept);
        Assert.Equal([newName], FolderFiles());
        Assert.Equal(["2", "3"],
            Rows($"SELECT CAST(query_id AS VARCHAR) FROM read_parquet('{Path.Combine(Folder, newName).Replace("\\", "/")}') ORDER BY query_id"));
    }

    /// <summary>
    /// A source that cannot be read is counted and logged, not thrown, and leaves no temp: the reader uses the source's own rows
    /// for it, and the other sources still get their files.
    /// </summary>
    [Fact]
    public async Task AnUnreadableSource_IsCounted_AndTheOtherSourcesStillBuild()
    {
        File.WriteAllText(Path.Combine(_archive, "202609_query_store_stats.parquet"), "not a parquet file");
        var good = WriteSource("202610_query_store_stats.parquet",
            R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));

        var result = await ReconcileAsync(_archive);

        Assert.Equal(1, result.Built);
        Assert.Equal(1, result.Failed);
        Assert.Equal([QueryStoreDerivedFiles.DerivedNameFor(good)!], FolderFiles());
    }

    /// <summary>
    /// Every archive listing reads the top level only, so a folder of derived files changes none of their answers: the views' globs
    /// and file count, the store health read, the layout read, retention's pass, an import's copy and the slice repair's survey.
    /// </summary>
    [Fact]
    public async Task EveryArchiveListing_IsUnchanged_WhenTheDerivedFolderIsPresent()
    {
        WriteSource("202401_query_store_stats.parquet", R(1, "db1", 1, 10, "2024-01-01 10:00:00", 5, 1, 100, "2024-01-01 09:50:00"));
        var recent = $"{DateTime.UtcNow.Date.AddDays(-3):yyyyMMdd}";
        WriteSource($"{recent}_query_store_stats.parquet", R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 2, 100, "2026-10-01 09:50:00"));
        WriteSource($"{recent}_query_store_stats_pt001.parquet", R(1, "db1", 2, 10, "2026-10-01 10:00:00", 5, 3, 100, "2026-10-01 09:50:00"));

        await _duckDb.InitializeAsync();
        var repair = new QueryStoreSliceRepairService(_duckDb, _archive);
        var layoutReader = new ArchiveLayoutReader(_archive, Path.Combine(_tempDir, "test.duckdb"), _ => 1L << 40, TimeSpan.FromSeconds(60));

        object[] Listings() =>
        [
            _duckDb.ArchiveParquetGlobs("query_store_stats"),
            _duckDb.ArchiveParquetFileCount("query_store_stats"),
            StoreHealthReader.ReadArchiveFolder(_archive),
            LayoutOf(layoutReader.Read()),
            repair.SurveyAsync().GetAwaiter().GetResult().Archive.Select(a => a.Path).ToList(),
        ];

        var without = Listings();
        var built = await ReconcileAsync(_archive);
        var with = Listings();

        Assert.Equal(3, built.Built);
        Assert.Equal(3, FolderFiles().Count);

        /* #11484: the pass also wrote the day-sum file of the one day the sources hold, in qs_plan_days: a folder in no listing either. */
        var dayFiles = Directory.GetFiles(QueryStoreDayFiles.FolderFor(_archive)).Select(f => Path.GetFileName(f)).Order(StringComparer.Ordinal).ToList();
        Assert.NotEmpty(dayFiles);
        Assert.Equal(without.Length, with.Length);
        for (var i = 0; i < without.Length; i++)
        {
            Assert.Equal(without[i], with[i]);
        }

        /* Retention ages the 2024 file out and leaves the recent one. It never touches the derived folder (the next pass does). */
        var deleted = new RetentionService(_archive).CleanupOldArchives();
        Assert.Equal(1, deleted);
        Assert.Equal(3, FolderFiles().Count);
        Assert.Equal(dayFiles, Directory.GetFiles(QueryStoreDayFiles.FolderFor(_archive)).Select(f => Path.GetFileName(f)).Order(StringComparer.Ordinal).ToList());
        Assert.Equal(2, SourceCount());

        /* An import copies the source archive's top level, and a derived folder inside it goes nowhere. */
        var destination = Path.Combine(_tempDir, "destination");
        var copied = new DataImportService(_duckDb, destination).CopyParquetFiles(_tempDir);
        Assert.Equal(2, copied);
        Assert.False(Directory.Exists(Path.Combine(destination, QueryStoreDerivedFiles.DirectoryName)));
        Assert.False(Directory.Exists(Path.Combine(destination, QueryStoreDayFiles.DirectoryName)));
        Assert.Equal(2, Directory.GetFiles(destination).Length);
    }

    /// <summary>
    /// Compaction rewrites the top level and leaves the derived folder where it is, so a pass over a folder that holds one runs and ends
    /// the same. The files it replaced name sources that are gone, and the files it wrote have none, which one reconcile pass puts right.
    /// </summary>
    [Fact]
    public async Task Compaction_IgnoresTheDerivedFolder_AndReconcileFollowsItsRewrite()
    {
        WriteSource("20261001_0000_query_store_stats.parquet", R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00"));
        WriteSource("20261002_0000_query_store_stats.parquet", R(1, "db1", 1, 10, "2026-10-02 10:00:00", 6, 2, 200, "2026-10-02 09:50:00"));
        await ReconcileAsync(_archive);
        var derivedBefore = FolderFiles();
        Assert.Equal(2, derivedBefore.Count);

        var complete = new ArchiveService(_duckDb, _archive).CompactParquetFiles();

        Assert.True(complete);
        Assert.Equal(derivedBefore, FolderFiles());
        var sources = QueryStoreDerivedFiles.SourceFiles(_archive);
        Assert.NotEmpty(sources);
        Assert.DoesNotContain(sources, s => derivedBefore.Contains(QueryStoreDerivedFiles.DerivedNameFor(s)!));

        var result = await ReconcileAsync(_archive);

        Assert.Equal(sources.Count, result.Built);
        Assert.Equal(2, result.Swept);
        Assert.Equal(sources.Select(s => QueryStoreDerivedFiles.DerivedNameFor(s)!).Order(StringComparer.Ordinal).ToList(), FolderFiles());
    }

    /// <summary>
    /// The hourly archive pass calls reconcile after compaction: rows older than the hot window leave the store for an archive file, and
    /// that file has its derived file when the pass returns.
    /// </summary>
    [Fact]
    public async Task TheArchivePass_LeavesADerivedFileForTheFileItExported()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var old = DateTime.UtcNow.AddDays(-30).ToString("yyyy-MM-dd HH:mm:ss");
        using (var connection = new DuckDBConnection($"Data Source={Path.Combine(_tempDir, "test.duckdb")}"))
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var seed = connection.CreateCommand();
            seed.CommandText =
                "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
                "execution_count, last_execution_time, runtime_stats_interval_id) " +
                $"VALUES (1, TIMESTAMP '{old}', 1, 'x', 'db1', 1, 1, 'Regular', 4, TIMESTAMP '{old}', 7)";
            await seed.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await new ArchiveService(_duckDb, _archive).ArchiveOldDataAsync(hotDataDays: 7);

        var source = Assert.Single(QueryStoreDerivedFiles.SourceFiles(_archive));
        Assert.Equal([QueryStoreDerivedFiles.DerivedNameFor(source)!], FolderFiles());
    }

    /// <summary>An import copies the old install's archive files in, and the imported query_store_stats files have their derived files when it returns.</summary>
    [Fact]
    public async Task AnImport_LeavesADerivedFileForTheFilesItCopied()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var oldInstall = Path.Combine(_tempDir, "old");
        Directory.CreateDirectory(Path.Combine(oldInstall, "archive"));
        Exec($"CREATE TABLE s ({Columns}); INSERT INTO s VALUES {R(1, "db1", 1, 10, "2026-10-01 10:00:00", 5, 1, 100, "2026-10-01 09:50:00")}; " +
             $"COPY s TO '{Path.Combine(oldInstall, "archive", "202610_query_store_stats.parquet").Replace("\\", "/")}' (FORMAT PARQUET)");

        var result = await new DataImportService(_duckDb, _archive).RunImportAsync(oldInstall, _ => Task.FromResult(false));

        Assert.Equal(1, result.FilesImported);
        var source = Assert.Single(QueryStoreDerivedFiles.SourceFiles(_archive));
        Assert.Equal([QueryStoreDerivedFiles.DerivedNameFor(source)!], FolderFiles());

        /* #11484: the imported day is closed and has its derived file, and the import builds no day file: the next archive pass does. */
        Assert.False(Directory.Exists(QueryStoreDayFiles.FolderFor(_archive)), "the import built a day file");
    }

    private static (int Read, int Total, int Tmp, int Swap, int Replaced, int Tables) LayoutOf(ArchiveLayoutInfo info) =>
        (info.FilesRead, info.FilesTotal, info.LeftoverTmp, info.LeftoverSwap, info.LeftoverReplaced, info.Tables.Count);

    private int SourceCount() => Directory.GetFiles(_archive, "*.parquet").Length;
}
