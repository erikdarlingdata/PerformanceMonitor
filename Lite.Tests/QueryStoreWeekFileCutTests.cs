/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11695: the Query Store by Duration grid and strip over a window the archive reaches read the hot table and only the archive files whose names
/// say they can hold a row at or after the collection floor, and the strip picks the newest snapshot of each interval with arg_max.
/// The cut is seen through rows: a file named for a day long before the window is not read, so a row it holds that carries an in-window
/// time is not returned, where the archive view returns it. The strip's dedup is compared to the ROW_NUMBER form over the same rows.
/// </summary>
public sealed class QueryStoreWeekFileCutTests : IDisposable
{
    private const int ServerId = 11695;
    private static readonly DateTime From = new(2026, 11, 8, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime To = new(2026, 11, 12, 0, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsWeekCut_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    /// <summary>One row: the id is also the query id, so a returned query id names the row it came from.</summary>
    private static string Row(long id, DateTime collected, string text) => string.Create(CultureInfo.InvariantCulture,
        $"({id}, {Ts(collected)}, {ServerId}, 'S', 'Sales', {id}, {id}, 'Regular', {Ts(collected.AddHours(-1))}, {Ts(collected)}, {Ts(collected.AddHours(1))}, 1, " +
        $"'{text}', '0xH{id}', 10, 1000, 2000, 10, '0xP{id}', false, 0)");

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private string FilePath(string name) => Path.Combine(_duckDb!.ArchivePath, name + "_query_store_stats.parquet").Replace('\\', '/');

    /// <summary>Writes one archive file named <paramref name="name"/> holding the given rows. The hot table is left empty.</summary>
    private void WriteFile(string name, params string[] rows)
    {
        Exec("DELETE FROM query_store_stats");
        Exec(InsertHead + string.Join(", ", rows));
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{FilePath(name)}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
    }

    private async Task OpenStoreAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);
    }

    [Fact]
    public async Task TheGridAndTheStrip_ReadTheKeptFilesAndTheHotTable_NotAFileNamedForADayBeforeTheFloor()
    {
        await OpenStoreAsync();
        /* The window is the 8th to the 12th, so the floor is the 7th. A file named for the 1st holds nothing at or after it, and its row 2 carries
           the 9th's time to show the file is not opened: the archive view returns it, the cut does not. */
        WriteFile("20261101_2300", Row(1, new DateTime(2026, 11, 2, 10, 0, 0), "text one"), Row(2, new DateTime(2026, 11, 9, 10, 0, 0), "text two, from the old file"));
        WriteFile("20261108_2300", Row(3, new DateTime(2026, 11, 8, 12, 0, 0), "text three"));
        WriteFile("20261110_2300", Row(4, new DateTime(2026, 11, 10, 12, 0, 0), "text four"));
        Exec(InsertHead + Row(5, new DateTime(2026, 11, 11, 12, 0, 0), "text five, hot"));
        await _duckDb!.CreateArchiveViewsAsync();
        var service = new LocalDataService(_duckDb);

        var rows = await service.GetQueryStoreTopQueriesAsync(ServerId, 0, 50, From, To);
        var strip = await service.GetQueryStoreSlicerDataAsync(ServerId, 0, From, To);

        Assert.Equal(new long[] { 3, 4, 5 }, rows.Select(r => r.QueryId).OrderBy(id => id).ToArray());
        Assert.Equal(
            new[] { "text three", "text four", "text five, hot" },
            rows.OrderBy(r => r.QueryId).Select(r => r.QueryText).ToArray());
        /* Three rows of 10 executions at 2 ms each: 60 ms of duration over three distinct queries. */
        Assert.Equal(3, strip.Sum(b => b.SessionCount));
        Assert.Equal(60.0, strip.Sum(b => b.TotalElapsed), precision: 6);
    }

    [Fact]
    public async Task AWindowWhoseArchiveHoldsNoFileTheNameRuleKeeps_ReadsTheHotTableAlone()
    {
        await OpenStoreAsync();
        /* The archive's newest row (the 9th) is inside the window, so the archive is not provably empty, yet its one file is named for the 1st. */
        WriteFile("20261101_2300", Row(1, new DateTime(2026, 11, 2, 10, 0, 0), "text one"), Row(2, new DateTime(2026, 11, 9, 10, 0, 0), "text two, from the old file"));
        Exec(InsertHead + Row(5, new DateTime(2026, 11, 11, 12, 0, 0), "text five, hot"));
        await _duckDb!.CreateArchiveViewsAsync();
        var service = new LocalDataService(_duckDb);

        var rows = await service.GetQueryStoreTopQueriesAsync(ServerId, 0, 50, From, To);
        var strip = await service.GetQueryStoreSlicerDataAsync(ServerId, 0, From, To);

        var only = Assert.Single(rows);
        Assert.Equal(5L, only.QueryId);
        Assert.Equal("text five, hot", only.QueryText);
        Assert.Equal(1, strip.Sum(b => b.SessionCount));
    }

    private string SnapshotRow(long collectionId, long queryId, DateTime collected, long? executionCount, long cpuUs) => string.Create(CultureInfo.InvariantCulture,
        $"({collectionId}, {Ts(collected)}, {ServerId}, 'S', 'Sales', {queryId}, {queryId}, 'Regular', {Ts(From)}, {Ts(collected)}, {Ts(From)}, 1, " +
        $"'q', '0xH{queryId}', {(executionCount is null ? "NULL" : executionCount.Value.ToString(CultureInfo.InvariantCulture))}, {cpuUs}, {cpuUs * 2}, 10, '0xP{queryId}', false, 0)");

    [Fact]
    public async Task TheStrip_PicksTheNewestSnapshotOfEachInterval_AsTheRowNumberFormDoes_OnNullCountsAndRepeatedSnapshots()
    {
        await OpenStoreAsync();
        /* A guard of exactness: the arg_max form and the ROW_NUMBER form return the same buckets on dev too.
           Query 10 is one interval snapshotted three times with a growing count. Query 11 has a NULL count on its older snapshot. Query 12 has two
           snapshots stamped alike, a NULL count and a count of 3, where the count decides. Query 13 is a second interval id of one plan. */
        var t = From.AddHours(30);
        Exec(InsertHead + string.Join(", ",
            SnapshotRow(1, 10, t.AddMinutes(5), 2, 1_000),
            SnapshotRow(2, 10, t.AddMinutes(10), 5, 2_000),
            SnapshotRow(3, 10, t.AddMinutes(15), 9, 3_000),
            SnapshotRow(4, 11, t.AddMinutes(5), null, 7_000),
            SnapshotRow(5, 11, t.AddMinutes(10), 4, 1_500),
            SnapshotRow(6, 12, t.AddMinutes(20), null, 9_000),
            SnapshotRow(7, 12, t.AddMinutes(20), 3, 500),
            SnapshotRow(8, 13, t.AddHours(5), 6, 4_000)));
        await _duckDb!.CreateArchiveViewsAsync();

        var strip = await new LocalDataService(_duckDb).GetQueryStoreSlicerDataAsync(ServerId, 0, From, To);

        var expected = new List<(DateTime Bucket, long Queries, double Cpu, double Elapsed, double Reads)>();
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            using var cmd = connection.CreateCommand();
            var bucketMinutes = SlicerBuckets.MinutesFor(From, To);
            cmd.CommandText = $@"
WITH deduped AS
(
    SELECT collection_time, interval_start_time_utc, query_id, execution_count, avg_cpu_time_us, avg_duration_us, avg_logical_io_reads,
           ROW_NUMBER() OVER (PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
                              ORDER BY collection_time DESC, execution_count DESC) AS rn
    FROM query_store_stats
    WHERE server_id = {ServerId}
)
SELECT time_bucket(to_minutes({bucketMinutes}), COALESCE(interval_start_time_utc, collection_time), {TrendBuckets.OriginSql}) AS bucket,
       COUNT(DISTINCT query_id),
       COALESCE(SUM(CAST(avg_cpu_time_us AS DOUBLE PRECISION) * execution_count), 0) / 1000.0,
       COALESCE(SUM(CAST(avg_duration_us AS DOUBLE PRECISION) * execution_count), 0) / 1000.0,
       COALESCE(SUM(CAST(avg_logical_io_reads AS DOUBLE PRECISION) * execution_count), 0)
FROM deduped
WHERE rn = 1
GROUP BY 1
ORDER BY 1";
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                expected.Add((reader.GetDateTime(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                    Convert.ToDouble(reader.GetValue(2), CultureInfo.InvariantCulture), Convert.ToDouble(reader.GetValue(3), CultureInfo.InvariantCulture),
                    Convert.ToDouble(reader.GetValue(4), CultureInfo.InvariantCulture)));
            }
        }

        Assert.NotEmpty(expected);
        Assert.Equal(
            expected.Select(b => (b.Bucket, b.Queries, b.Cpu, b.Elapsed, b.Reads)).ToList(),
            strip.OrderBy(b => b.BucketTime).Select(b => (b.BucketTime, b.SessionCount, b.TotalCpu, b.TotalElapsed, b.TotalReads)).ToList());
    }
}
