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
/// #11484: the day-sum files, one for each closed UTC day of <c>first_execution_time</c>. Every test runs on real Parquet files in a temp folder.
/// A day file is checked against a full fold of the raw rows written independently here (the newest Regular row of each interval by
/// <c>ROW_NUMBER</c>, then the plan sums), and the folder is checked against the derived files it follows: a source that changes or adds rows
/// of one day leaves that day's file with a name nothing lists, and one pass replaces it and leaves the other days' files where they are.
/// </summary>
public sealed class QueryStoreDayFilesTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archive;

    public QueryStoreDayFilesTests()
    {
        _archive = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archive);
    }

    public void Dispose()
    {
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

    private string Folder => QueryStoreDayFiles.FolderFor(_archive);

    private List<string> FolderFiles() =>
        Directory.Exists(Folder)
            ? Directory.GetFiles(Folder).Select(f => Path.GetFileName(f)).OrderBy(f => f, StringComparer.Ordinal).ToList()
            : [];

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

    internal const string SourceColumns =
        "server_id INTEGER, database_name VARCHAR, query_id BIGINT, plan_id BIGINT, replica_role VARCHAR, runtime_stats_interval_id BIGINT, " +
        "first_execution_time TIMESTAMP, execution_type_desc VARCHAR, collection_time TIMESTAMP, execution_count BIGINT, collection_id BIGINT, " +
        "query_plan_hash VARCHAR, avg_cpu_time_us BIGINT, avg_duration_us BIGINT, avg_rowcount BIGINT, last_execution_time TIMESTAMP, " +
        "is_forced_plan BOOLEAN, force_failure_count BIGINT, query_hash VARCHAR";

    private static string Text(string? v) => v is null ? "NULL" : $"'{v}'";

    private static string Time(string? v) => v is null ? "NULL" : $"TIMESTAMP '{v}'";

    /* One source row. A null argument is NULL. The plan hash is "h{plan}" unless one is named. */
    internal static string Row(int server, string db, long query, long plan, long interval, string? first, string ct, long? count, long cid, string? let,
        string? role = null, string? planHash = null, string? queryHash = "qh", long cpu = 100, long? rowCount = 6, string type = "Regular") =>
        $"({server}, '{db}', {query}, {plan}, {Text(role)}, {interval}, {Time(first)}, '{type}', TIMESTAMP '{ct}', {(count is null ? "NULL" : count.ToString())}, {cid}, " +
        $"'{planHash ?? $"h{plan}"}', {cpu}, 5, {(rowCount is null ? "NULL" : rowCount.ToString())}, {Time(let)}, false, 0, {Text(queryHash)})";

    private string WriteSource(string fileName, params string[] rows)
    {
        var path = Path.Combine(_archive, fileName).Replace("\\", "/");
        Exec($"CREATE TABLE s ({SourceColumns}); INSERT INTO s VALUES {string.Join(", ", rows)}; COPY s TO '{path}' (FORMAT PARQUET)");
        return path;
    }

    private const string Day1 = "2026-01-10";
    private const string Day2 = "2026-01-11";

    /* Two sources and two days. Day 1 has an interval in both sources, a NULL query_hash, one plan_id with two plan hashes, a replica role beside the
       same plan with none, a second server, an interval whose older row has no last_execution_time, an Aborted row, a row with no avg_rowcount and a row
       with no first_execution_time (which belongs to no day). Day 2 has an interval in both sources and a row of the second server. */
    private void WriteTwoSources()
    {
        WriteSource("20260101_0000_query_store_stats.parquet",
            Row(1, "db1", 1, 1, 10, $"{Day1} 00:00:00", $"{Day1} 10:00:00", 5, 1, $"{Day1} 09:50:00"),
            Row(1, "db1", 1, 1, 11, $"{Day1} 01:00:00", $"{Day1} 12:00:00", 3, 3, $"{Day1} 11:50:00", cpu: 50),
            Row(1, "db1", 2, 2, 10, $"{Day1} 00:00:00", $"{Day1} 10:05:00", 4, 4, $"{Day1} 08:00:00", cpu: 10, queryHash: null),
            Row(1, "db1", 3, 3, 10, $"{Day1} 00:00:00", $"{Day1} 10:06:00", 2, 5, $"{Day1} 09:00:00", planHash: "hA"),
            Row(1, "db1", 3, 3, 11, $"{Day1} 01:00:00", $"{Day1} 10:07:00", 6, 6, $"{Day1} 09:10:00", planHash: "hB"),
            Row(1, "db1", 4, 4, 10, $"{Day1} 00:00:00", $"{Day1} 10:08:00", 1, 7, $"{Day1} 09:20:00", role: "SECONDARY", cpu: 30),
            Row(1, "db1", 4, 4, 10, $"{Day1} 00:00:00", $"{Day1} 10:09:00", 8, 8, $"{Day1} 09:30:00", cpu: 40),
            Row(2, "db2", 1, 1, 10, $"{Day1} 00:00:00", $"{Day1} 10:10:00", 9, 9, $"{Day1} 09:40:00", cpu: 70),
            Row(2, "db2", 5, 5, 10, $"{Day1} 00:00:00", $"{Day1} 10:00:00", 2, 10, null),
            Row(2, "db2", 5, 5, 10, $"{Day1} 00:00:00", $"{Day1} 11:00:00", 3, 11, $"{Day1} 10:30:00"),
            Row(1, "db1", 1, 1, 10, $"{Day1} 00:00:00", $"{Day1} 13:00:00", 99, 12, $"{Day1} 12:50:00", type: "Aborted"),
            Row(1, "db1", 6, 6, 10, $"{Day1} 00:00:00", $"{Day1} 10:11:00", 4, 13, $"{Day1} 09:50:00", rowCount: null),
            Row(1, "db1", 9, 9, 10, null, $"{Day1} 10:12:00", 4, 14, $"{Day1} 09:51:00"),
            Row(1, "db1", 1, 1, 20, $"{Day2} 03:00:00", $"{Day2} 05:00:00", 8, 15, $"{Day2} 04:50:00"));
        WriteSource("20260102_0000_query_store_stats.parquet",
            Row(1, "db1", 1, 1, 10, $"{Day1} 00:00:00", "2026-01-11 10:00:00", 7, 2, $"{Day1} 11:00:00", cpu: 120),
            Row(1, "db1", 1, 1, 20, $"{Day2} 03:00:00", "2026-01-12 10:00:00", 9, 16, $"{Day2} 12:00:00", cpu: 70),
            Row(2, "db2", 3, 3, 21, $"{Day2} 03:00:00", $"{Day2} 23:00:00", 1, 17, $"{Day2} 22:00:00"));
    }

    private const string DayColumns =
        "server_id, database_name, query_id, query_hash, plan_id, replica_role, query_plan_hash, execs, cpu_num, dur_num, last_exec, forced, fail, text_id, " +
        "rc_count, n, rc_num, min_let, max_let, max_ct";

    /* A day's rows or a fold's rows, one text for each, in key order. */
    private static string Canonical(string from) =>
        "SELECT concat_ws('|', " + string.Join(", ", ("day, " + DayColumns).Split(", ").Select(c => $"COALESCE(CAST({c} AS VARCHAR), 'NULL')")) + $") FROM {from} " +
        "ORDER BY day, server_id, database_name, query_id, query_hash NULLS FIRST, plan_id, replica_role NULLS FIRST, query_plan_hash";

    /* The full fold over the raw rows, written without the code under test: each interval's newest Regular row by ROW_NUMBER, the plan sums of those
       rows by day, and the bounds over every row of the interval. */
    private static string FullFold(IEnumerable<string> sources)
    {
        const string key = "server_id, database_name, query_id, plan_id, replica_role, runtime_stats_interval_id, first_execution_time";
        return $@"(
WITH iv AS
(
    SELECT *, row_number() OVER (PARTITION BY {key} ORDER BY collection_time DESC, COALESCE(execution_count, -1) DESC, collection_id DESC) AS rn,
           CASE WHEN count(last_execution_time) OVER (PARTITION BY {key}) < count(*) OVER (PARTITION BY {key}) THEN NULL
                ELSE min(last_execution_time) OVER (PARTITION BY {key}) END AS iv_min,
           max(last_execution_time) OVER (PARTITION BY {key}) AS iv_max
    FROM read_parquet([{string.Join(", ", sources.Select(s => $"'{s}'"))}])
    WHERE execution_type_desc = 'Regular' AND database_name IS NOT NULL AND query_id IS NOT NULL AND first_execution_time IS NOT NULL
)
SELECT CAST(first_execution_time AS DATE) AS day, server_id, database_name, query_id, query_hash, plan_id, replica_role, query_plan_hash,
       SUM(execution_count)::BIGINT AS execs, SUM(avg_cpu_time_us * execution_count)::DOUBLE AS cpu_num, SUM(avg_duration_us * execution_count)::DOUBLE AS dur_num,
       MAX(last_execution_time) AS last_exec, bool_or(is_forced_plan) AS forced, MAX(force_failure_count)::BIGINT AS fail, MAX(collection_id)::BIGINT AS text_id,
       COUNT(avg_rowcount)::BIGINT AS rc_count, COUNT(*)::BIGINT AS n, SUM(avg_rowcount * execution_count)::DOUBLE AS rc_num,
       CASE WHEN count(iv_min) < count(*) THEN NULL ELSE min(iv_min) END AS min_let, max(iv_max) AS max_let, max(collection_time) AS max_ct
FROM iv
WHERE rn = 1
GROUP BY CAST(first_execution_time AS DATE), server_id, database_name, query_id, query_hash, plan_id, replica_role, query_plan_hash
)";
    }

    private static string DayFilesUnion(IEnumerable<(DateOnly Day, string Path)> days) =>
        "(" + string.Join(" UNION ALL ", days.Select(d => $"SELECT DATE '{d.Day:yyyy-MM-dd}' AS day, * FROM read_parquet('{d.Path.Replace("\\", "/")}')")) + ")";

    private List<string> SourcePaths() =>
        QueryStoreDerivedFiles.SourceFiles(_archive).Select(s => s.Replace("\\", "/")).ToList();

    private void AssertDayFilesEqualTheFullFold()
    {
        var days = QueryStoreDayFiles.CurrentDays(_archive);
        Assert.NotEmpty(days);
        var expected = Rows(Canonical(FullFold(SourcePaths())));
        Assert.Equal(expected, Rows(Canonical(DayFilesUnion(days))));
    }

    private static Task<QueryStoreDerivedFiles.ReconcileResult> ReconcileAsync(string archive) =>
        QueryStoreDerivedFiles.ReconcileAsync(archive, logger: null, TestContext.Current.CancellationToken);

    /// <summary>
    /// A day file's sums are the full fold's sums of that day, over an interval held by two sources (the newest row wins over both), a NULL
    /// query_hash, one plan_id with two plan hashes, a replica role beside the same plan with none, two servers, an interval with a NULL
    /// last_execution_time (the day's earliest one is then NULL), an Aborted row and a row with no day. Days are listed newest first and each
    /// file is sorted by server, database and query id.
    /// </summary>
    [Fact]
    public async Task EachDayFile_HoldsTheSumsOfTheFullFoldOverTheRawRows()
    {
        WriteTwoSources();

        await ReconcileAsync(_archive);

        var days = QueryStoreDayFiles.CurrentDays(_archive);
        Assert.Equal([new DateOnly(2026, 1, 11), new DateOnly(2026, 1, 10)], days.Select(d => d.Day).ToList());
        Assert.Equal(2, FolderFiles().Count);
        AssertDayFilesEqualTheFullFold();

        foreach (var (_, path) in days)
        {
            var inFileOrder = Rows($"SELECT concat(server_id, '|', database_name, '|', query_id) FROM read_parquet('{path.Replace("\\", "/")}')");
            var sorted = Rows($"SELECT concat(server_id, '|', database_name, '|', query_id) FROM (SELECT * FROM read_parquet('{path.Replace("\\", "/")}') ORDER BY server_id, database_name, query_id)");
            Assert.Equal(sorted, inFileOrder);
        }

        /* The NULL last_execution_time of one interval's older row makes that plan's earliest NULL, and only that plan's. */
        var day1 = days.Single(d => d.Day == new DateOnly(2026, 1, 10)).Path.Replace("\\", "/");
        Assert.Equal(["2|db2|5"], Rows($"SELECT concat(server_id, '|', database_name, '|', query_id) FROM read_parquet('{day1}') WHERE min_let IS NULL"));
    }

    /// <summary>
    /// A source that adds rows of one day changes only that day's name: the old file is not current, is swept once the new one is in place, and
    /// the other day's file keeps its name and its write time. The new file holds the added rows.
    /// </summary>
    [Fact]
    public async Task AddingRowsToOneDay_ReplacesThatDaysFile_AndLeavesTheOthersInPlace()
    {
        WriteTwoSources();
        await ReconcileAsync(_archive);
        var before = QueryStoreDayFiles.CurrentDays(_archive).ToDictionary(d => d.Day, d => d.Path);
        var day1Written = File.GetLastWriteTimeUtc(before[new DateOnly(2026, 1, 10)]);

        WriteSource("20260103_0000_query_store_stats.parquet",
            Row(1, "db1", 7, 7, 30, $"{Day2} 03:00:00", $"{Day2} 06:00:00", 5, 40, $"{Day2} 05:50:00"));
        await ReconcileAsync(_archive);

        var after = QueryStoreDayFiles.CurrentDays(_archive).ToDictionary(d => d.Day, d => d.Path);
        Assert.Equal(before[new DateOnly(2026, 1, 10)], after[new DateOnly(2026, 1, 10)]);
        Assert.Equal(day1Written, File.GetLastWriteTimeUtc(after[new DateOnly(2026, 1, 10)]));
        Assert.NotEqual(before[new DateOnly(2026, 1, 11)], after[new DateOnly(2026, 1, 11)]);
        Assert.False(File.Exists(before[new DateOnly(2026, 1, 11)]), "the replaced day's old file is swept");
        Assert.Equal(2, FolderFiles().Count);
        AssertDayFilesEqualTheFullFold();
    }

    /// <summary>
    /// A source with no derived file leaves it unknown which days it holds, so no day is listed and a pass writes nothing and says why. When the
    /// derived file is built the days it holds get a new name, and the day it does not hold keeps its file.
    /// </summary>
    [Fact]
    public async Task ASourceWithNoDerivedFile_ListsNoDay_UntilItsDerivedFileIsBuilt()
    {
        WriteTwoSources();
        await ReconcileAsync(_archive);
        var before = QueryStoreDayFiles.CurrentDays(_archive).ToDictionary(d => d.Day, d => d.Path);

        WriteSource("20260103_0000_query_store_stats.parquet",
            Row(1, "db1", 7, 7, 30, $"{Day1} 03:00:00", $"{Day1} 06:00:00", 5, 40, $"{Day1} 05:50:00"));

        Assert.Empty(QueryStoreDayFiles.CurrentDays(_archive));
        var pass = await QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(0, pass.Built);
        Assert.Equal(0, pass.Swept);
        Assert.Contains("no derived file", pass.NotWritten);
        Assert.Equal(before.Values.Select(p => Path.GetFileName(p)).Order(StringComparer.Ordinal).ToList(), FolderFiles());

        await ReconcileAsync(_archive);

        var after = QueryStoreDayFiles.CurrentDays(_archive).ToDictionary(d => d.Day, d => d.Path);
        Assert.Equal(2, after.Count);
        Assert.NotEqual(before[new DateOnly(2026, 1, 10)], after[new DateOnly(2026, 1, 10)]);
        Assert.Equal(before[new DateOnly(2026, 1, 11)], after[new DateOnly(2026, 1, 11)]);
        AssertDayFilesEqualTheFullFold();
    }

    /// <summary>
    /// A pass cancelled before a day's slot leaves no temp and no file, a day that fails leaves no temp and no current file, and the next pass
    /// builds what is missing and leaves the rest.
    /// </summary>
    [Fact]
    public async Task ACancelledOrFailedDay_LeavesNoTempAndNoCurrentFile_AndTheNextPassBuildsIt()
    {
        WriteTwoSources();
        await QueryStoreDerivedFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken, new ArchiveReadLimiter(1));
        foreach (var file in Directory.GetFiles(Folder))
        {
            File.Delete(file);
        }

        var limiter = new ArchiveReadLimiter(1);
        using (var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken))
        {
            using var held = await limiter.EnterAsync(TestContext.Current.CancellationToken);
            var cancelled = QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, cts.Token, limiter);
            await Task.Delay(300, TestContext.Current.CancellationToken);
            Assert.False(cancelled.IsCompleted, "the pass waits for a slot");
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        }

        Assert.Empty(FolderFiles());

        /* The first day to build fails after its temp is written and the pass is then cancelled before it reaches its own sweep: the failed day's
           temp is gone because the day deleted it, and no file is current. */
        using (var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken))
        {
            var attempts = 0;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => QueryStoreDayFiles.ReconcileAsync(
                _archive, logger: null, stop.Token, limiter,
                beforeMoveForTests: _ =>
                {
                    Interlocked.Increment(ref attempts);
                    stop.Cancel();
                    throw new IOException("simulated failure before the move");
                }));
            Assert.Equal(1, attempts);
        }

        Assert.Empty(FolderFiles());
        Assert.Empty(QueryStoreDayFiles.CurrentDays(_archive));

        var built = await QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken, limiter);
        Assert.Equal(2, built.Built);
        Assert.Equal(0, built.Failed);

        /* A day whose file is missing fails once while the other day's file stays where it is, and the next pass builds it. */
        var newest = QueryStoreDayFiles.CurrentDays(_archive)[0];
        File.Delete(newest.Path);
        var calls = 0;
        var failed = await QueryStoreDayFiles.ReconcileAsync(
            _archive, logger: null, TestContext.Current.CancellationToken, limiter,
            beforeMoveForTests: _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    throw new IOException("simulated failure before the move");
                }
            });

        Assert.Equal(0, failed.Built);
        Assert.Equal(1, failed.Failed);
        Assert.Equal(1, calls);
        Assert.DoesNotContain(FolderFiles(), f => f.EndsWith(QueryStoreDayFiles.TempSuffix, StringComparison.Ordinal));
        Assert.Equal([new DateOnly(2026, 1, 10)], QueryStoreDayFiles.CurrentDays(_archive).Select(d => d.Day).ToList());

        var next = await QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken, limiter);

        Assert.Equal(1, next.Built);
        Assert.Equal(0, next.Failed);
        Assert.Equal(2, FolderFiles().Count);
        AssertDayFilesEqualTheFullFold();
    }

    /// <summary>
    /// Only closed days are built, the newest 22 of them, newest first. When the clock moves a day on, the day that just closed is built and
    /// the day that fell out of the 22 is swept. Rows with no day and the open days get no file.
    /// </summary>
    [Fact]
    public async Task OnlyTheNewest22ClosedDaysAreBuilt_AndTheOldestIsSweptWhenADayCloses()
    {
        var rows = Enumerable.Range(1, 25)
            .Select(d => Row(1, "db1", d, d, 10, $"2026-01-{d:00} 00:00:00", $"2026-01-{d:00} 10:00:00", 5, d, $"2026-01-{d:00} 09:00:00"))
            .ToArray();
        WriteSource("20260201_0000_query_store_stats.parquet", rows);
        await QueryStoreDerivedFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken);
        foreach (var file in Directory.GetFiles(Folder))
        {
            File.Delete(file);
        }

        var first = await QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken, today: new DateOnly(2026, 1, 24));

        Assert.Equal(22, first.Built);
        Assert.Equal(22, first.Rows);
        Assert.True(first.Bytes > 0);
        var listed = QueryStoreDayFiles.CurrentDays(_archive).Select(d => d.Day.Day).ToList();
        Assert.Equal(Enumerable.Range(2, 22).Reverse().ToList(), listed);

        var second = await QueryStoreDayFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken, today: new DateOnly(2026, 1, 25));

        Assert.Equal(1, second.Built);
        Assert.Equal(1, second.Swept);
        Assert.Equal(Enumerable.Range(3, 22).Reverse().ToList(), QueryStoreDayFiles.CurrentDays(_archive).Select(d => d.Day.Day).ToList());
        Assert.Equal(22, FolderFiles().Count);
    }
}

/// <summary>
/// #11484: the day files are built while another thread holds the store's write lock. The lock is process wide, so the class shares the
/// reset gate with the other tests that hold it.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class QueryStoreDayFilesLockTests : IDisposable
{
    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly string _archive;
    private readonly DuckDbInitializer _duckDb;

    public QueryStoreDayFilesLockTests()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _archive = Path.Combine(_tempDir, "archive");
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

    [Fact]
    public async Task TheDayFilesBuild_WhileAnotherThreadHoldsTheStoresWriteLock()
    {
        var path = Path.Combine(_archive, "20260101_0000_query_store_stats.parquet").Replace("\\", "/");
        using (var connection = new DuckDBConnection("DataSource=:memory:"))
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"CREATE TABLE s ({QueryStoreDayFilesTests.SourceColumns}); INSERT INTO s VALUES " +
                QueryStoreDayFilesTests.Row(1, "db1", 1, 1, 10, "2026-01-10 00:00:00", "2026-01-10 10:00:00", 5, 1, "2026-01-10 09:50:00") +
                $"; COPY s TO '{path}' (FORMAT PARQUET)";
            cmd.ExecuteNonQuery();
        }

        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = new Thread(() =>
        {
            using (_duckDb.AcquireWriteLock(TimeSpan.FromSeconds(30)))
            {
                held.Set();
                release.Wait(TimeSpan.FromSeconds(60));
            }
        })
        { IsBackground = true };
        holder.Start();
        Assert.True(held.Wait(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        try
        {
            var pass = Task.Run(() => QueryStoreDerivedFiles.ReconcileAsync(_archive, logger: null, TestContext.Current.CancellationToken), TestContext.Current.CancellationToken);
            await pass.WaitAsync(TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);
        }
        finally
        {
            release.Set();
            holder.Join();
        }

        Assert.Equal([new DateOnly(2026, 1, 10)], QueryStoreDayFiles.CurrentDays(_archive).Select(d => d.Day).ToList());
    }
}
