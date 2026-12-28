/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// Release walk V9: the File I/O Read Latency chart and the Overview "I/O Latency ms" lane were blank on a server whose log files
/// carry the most operations. The latency read took the ten files with the most reads + writes, which were all log files (a log has
/// writes and no reads), so no data file reached the read chart and the lane averaged zeros. Each chart now ranks its own subject:
/// the ten busiest files by reads feed the read chart and the ten busiest by writes feed the write chart.
/// </summary>
public sealed class FileIoLatencyTopFilesTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const int ServerId = 548900;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private DuckDBConnection? _conn;
    private long _nextId = 5489000;

    public FileIoLatencyTopFilesTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose() => _conn?.Dispose();

    /* One reading of the clock (#5496): built from several reads, the anchor tears when a minute, hour, day or year turns between them. */
    private readonly DateTime _anchor = MinuteOf(DateTime.UtcNow);

    private static DateTime MinuteOf(DateTime utc) => new(utc.Year, utc.Month, utc.Day, utc.Hour, utc.Minute, 0, DateTimeKind.Utc);

    private async Task SeedAsync(string db, string file, string fileType, int minutesAgo, long reads, long writes, long stallReadMs, long stallWriteMs)
    {
        if (_conn is null)
        {
            _conn = _duckDb.CreateConnection();
            await _conn.OpenAsync();
        }

        using var cmd = _conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO file_io_stats
            (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
             delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms,
             sample_interval_seconds)
            VALUES ($1, $2, $3, 'Srv', $4, $5, $6, '', 100, $7, $8, $9, $10, $11, $12, 60)";
        foreach (var v in new object[] { _nextId++, _anchor.AddMinutes(-minutesAgo), ServerId, db, file, fileType, reads, writes, reads * 8192, writes * 8192, stallReadMs, stallWriteMs })
        {
            cmd.Parameters.Add(new DuckDBParameter { Value = v });
        }

        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>Twelve databases whose log files write far more than anything else on the server and never read, and two data files with real reads.</summary>
    private async Task SeedLogHeavyServerAsync()
    {
        foreach (var minutes in new[] { 20, 10 })
        {
            for (var i = 0; i < 12; i++)
            {
                await SeedAsync($"Db{i}", $"Db{i}_log", "LOG", minutes, 0, 100_000, 0, 200_000);
            }

            await SeedAsync("Db0", "Db0_data", "ROWS", minutes, 500, 20, 4_000, 60);
            await SeedAsync("Db1", "Db1_data", "ROWS", minutes, 300, 10, 1_500, 30);
        }
    }

    [Fact]
    public async Task ReadChart_LogFilesWithTheLargestTotalsAndNoReads_DoNotCrowdOutTheDataFiles()
    {
        await SeedLogHeavyServerAsync();

        var points = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);

        var files = points.Select(p => p.FileName).Distinct().ToList();
        Assert.Contains("Db0_data", files);
        Assert.Contains("Db1_data", files);

        /* 4,000 ms of stall over 500 reads. */
        Assert.Contains(points, p => p.FileName == "Db0_data" && p.AvgReadLatencyMs == 8.0);
        Assert.Contains(points, p => p.FileName == "Db1_data" && p.AvgReadLatencyMs == 5.0);
    }

    [Fact]
    public async Task WriteChart_StillGetsTheTenBusiestWriters()
    {
        await SeedLogHeavyServerAsync();

        var points = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);

        /* Twelve log files write 100,000 each; the ten the write ranking keeps are the first ten by name, and they chart their 2 ms writes. */
        var logs = points.Where(p => p.FileName.EndsWith("_log", StringComparison.Ordinal)).Select(p => p.FileName).Distinct().ToList();
        Assert.Equal(10, logs.Count);
        Assert.All(points.Where(p => p.FileName.EndsWith("_log", StringComparison.Ordinal)), p => Assert.Equal(2.0, p.AvgWriteLatencyMs));
    }

    /// <summary>
    /// Release walk V9b: the Overview "I/O Latency ms" lane drew one point per time as the plain average of every charted file's
    /// read latency, so ten log files with no reads counted as ten 0 ms reads and pulled the figure down to a fraction of the data files'.
    /// The points now carry the read count, and the lane's figure is total stall over total reads across the files that had reads.
    /// </summary>
    [Fact]
    public async Task OverviewLaneFigure_IsWeightedByReads_AndIgnoresLogFilesWithNoReads()
    {
        await SeedLogHeavyServerAsync();

        var points = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);

        Assert.Contains(points, p => p.FileName == "Db0_data" && p.Reads > 0);
        Assert.All(points.Where(p => p.FileName.EndsWith("_log", StringComparison.Ordinal)), p => Assert.Equal(0, p.Reads));

        /* (4,000 + 1,500) ms of stall over (500 + 300) reads at each time the data files were charted. */
        var perTime = points.GroupBy(p => p.CollectionTime)
            .Where(g => g.Any(p => p.Reads > 0))
            .Select(g => IoLatencyWeighting.Weighted(g.Select(x => ((double?)x.AvgReadLatencyMs ?? 0, x.Reads))))
            .ToList();
        Assert.NotEmpty(perTime);
        Assert.All(perTime, v => Assert.Equal(6.875, v, 3));

        /* The old plain average of the same rows is far below it: the lane understated read latency. */
        var plain = points.GroupBy(p => p.CollectionTime).Select(g => g.Average(x => (double?)x.AvgReadLatencyMs ?? 0)).Max();
        Assert.True(plain < 2.0, $"plain average {plain}");
    }

    /// <summary>The series the Overview I/O Latency row drew before #6970: the per-file points grouped by time and collapsed through the weighting.</summary>
    private static List<(DateTime Time, double Value)> SeriesFromPerFilePoints(List<FileIoTrendPoint> points) =>
        points.GroupBy(p => p.CollectionTime)
            .OrderBy(g => g.Key)
            .Select(g => (g.Key, IoLatencyWeighting.Weighted(g.Select(x => ((double?)x.AvgReadLatencyMs ?? 0, x.Reads)))))
            .ToList();

    /// <summary>
    /// A server where a bucket is a zero case: a log file that never reads, a file whose reads are NULL (so its bucket is
    /// dropped), and a time at which only the log file reported (a point the row draws as 0).
    /// </summary>
    private async Task SeedOverviewShapesAsync()
    {
        foreach (var minutes in new[] { 20, 19, 18, 10, 9 })
        {
            for (var i = 0; i < 3; i++)
            {
                await SeedAsync($"Db{i}", $"Db{i}_log", "LOG", minutes, 0, 50_000, 0, 100_000);
            }

            await SeedAsync("Db0", "Db0_data", "ROWS", minutes, 500, 20, 4_000, 60);
            await SeedAsync("Db1", "Db1_data", "ROWS", minutes, 300 + minutes, 10, 1_500 + minutes * 3, 30);
        }

        /* Only the log file reports at 15 minutes ago: the row draws 0 there. */
        await SeedAsync("Db0", "Db0_log", "LOG", 15, 0, 50_000, 0, 100_000);

        if (_conn is null)
        {
            _conn = _duckDb.CreateConnection();
            await _conn.OpenAsync();
        }

        using var cmd = _conn.CreateCommand();
        cmd.CommandText = @"INSERT INTO file_io_stats
            (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
             delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
            VALUES ($1, $2, $3, 'Srv', 'Db9', 'nullreads_log', 'LOG', '', 100, NULL, 7, NULL, 7, NULL, 7, 60)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _anchor.AddMinutes(-10) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>
    /// #6970: the Overview I/O Latency row reads one row per bucket, and it must be the series the per-file rows gave. An hour is
    /// a one-minute bucket, so every bucket holds one collection and the points are stamped at their own collection times.
    /// </summary>
    [Fact]
    public async Task OverviewRead_SingletonBuckets_MatchesTheSeriesTheChartComputedFromPerFileRows()
    {
        await SeedOverviewShapesAsync();

        var expected = SeriesFromPerFilePoints(await _service.GetFileIoLatencyTrendAsync(ServerId, 1));
        var actual = await _service.GetFileIoOverviewLatencyTrendAsync(ServerId, 1);

        Assert.Equal(expected.Count, actual.Count);
        Assert.Contains(expected, e => e.Value == 0);
        Assert.Contains(expected, e => e.Value > 0);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].Time, actual[i].CollectionTime);
            Assert.Equal(expected[i].Value, actual[i].ReadLatencyMs, 9);
        }
    }

    /// <summary>
    /// #6970: a seven-day window buckets wide enough that neighbouring collections share a bucket, so the points are stamped at the
    /// bucket start, and a bucket holds several collections of each file.
    /// </summary>
    [Fact]
    public async Task OverviewRead_MergedBuckets_MatchesTheSeriesTheChartComputedFromPerFileRows()
    {
        await SeedOverviewShapesAsync();

        var perFile = await _service.GetFileIoLatencyTrendAsync(ServerId, 24 * 7);
        var expected = SeriesFromPerFilePoints(perFile);
        var actual = await _service.GetFileIoOverviewLatencyTrendAsync(ServerId, 24 * 7);

        Assert.True(expected.Count < 6, $"expected merged buckets, got {expected.Count} points");
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].Time, actual[i].CollectionTime);
            Assert.Equal(expected[i].Value, actual[i].ReadLatencyMs, 9);
        }

        Assert.True(actual.Count < perFile.Count, "the overview read returns fewer rows than the per-file read");
    }

    /// <summary>
    /// #7624: each point carries the reads its latency averages over, summed across the ranked files, and the bucket width the
    /// read used, so the lane can hold an anomaly marker to the web strip's read floor. A log file's zero reads add nothing.
    /// </summary>
    [Fact]
    public async Task OverviewRead_CarriesTheSummedReadsAndTheBucketWidth()
    {
        await SeedAsync("Db0", "Db0_data", "ROWS", 10, 500, 20, 4_000, 60);
        await SeedAsync("Db1", "Db1_data", "ROWS", 10, 310, 10, 1_500, 30);
        await SeedAsync("Db0", "Db0_log", "LOG", 10, 0, 50_000, 0, 100_000);
        await SeedAsync("Db0", "Db0_data", "ROWS", 5, 7, 20, 70, 60);

        var actual = await _service.GetFileIoOverviewLatencyTrendAsync(ServerId, 1);

        Assert.Equal(new long[] { 810, 7 }, actual.Select(a => a.Reads).ToArray());
        Assert.All(actual, a => Assert.Equal(1, a.BucketMinutes));
    }

    /// <summary>#6970: a server with no reads at all draws a 0 line, and one with no rows draws nothing, as the per-file path did.</summary>
    [Fact]
    public async Task OverviewRead_NoReads_DrawsZero_AndNoRows_DrawsNothing()
    {
        Assert.Empty(await _service.GetFileIoOverviewLatencyTrendAsync(ServerId, 1));

        await SeedAsync("Db0", "Db0_log", "LOG", 10, 0, 50_000, 0, 100_000);

        var actual = await _service.GetFileIoOverviewLatencyTrendAsync(ServerId, 1);
        var expected = SeriesFromPerFilePoints(await _service.GetFileIoLatencyTrendAsync(ServerId, 1));

        Assert.Single(actual);
        Assert.Equal(0, actual[0].ReadLatencyMs);
        Assert.Equal(expected.Single().Time, actual[0].CollectionTime);
    }

    [Fact]
    public void IoLatencyWeighting_FilesWithNoOperationsDoNotTakePart()
    {
        Assert.Equal(6.875, IoLatencyWeighting.Weighted(new[] { (8.0, 500L), (5.0, 300L), (0.0, 0L), (0.0, 0L) }), 3);
        Assert.Equal(0, IoLatencyWeighting.Weighted(new[] { (0.0, 0L) }));
        Assert.Equal(0, IoLatencyWeighting.Weighted(System.Array.Empty<(double, long)>()));
    }

    /// <summary>
    /// File I/O ranking, NULL and tie order: PostgreSQL sorts a NULL first under DESC and DuckDB last, so a file whose reads were all
    /// NULL (writes only) took a read-ranking slot in PostgreSQL alone. The ranking sums are COALESCEd to 0 and every key is NULLS
    /// LAST, and equally busy files tie-break on the database and file name in the byte order DuckDB uses (PostgreSQL pins
    /// COLLATE "C"), so both stores keep the same ten.
    /// </summary>
    [Fact]
    public async Task Ranking_NullReadsAndTiedFiles_KeepTheSameTenInEveryStore()
    {
        /* Eleven data files tied on reads and writes; one more with NULL reads and some writes. The byte order drops "a9". */
        var names = new[] { "C_data", "a0", "a1", "a2", "a3", "a4", "a5", "a6", "a7", "a8", "a9" };
        foreach (var name in names)
        {
            await SeedAsync("Db", name, "ROWS", 10, 100, 5, 500, 10);
        }

        if (_conn is null)
        {
            _conn = _duckDb.CreateConnection();
            await _conn.OpenAsync();
        }

        using (var cmd = _conn.CreateCommand())
        {
            cmd.CommandText = @"INSERT INTO file_io_stats
                (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type, physical_name, size_mb,
                 delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms, delta_stall_write_ms, sample_interval_seconds)
                VALUES ($1, $2, $3, 'Srv', 'Db', 'nullreads_log', 'LOG', '', 100, NULL, 7, NULL, 7, NULL, 7, 60)";
            cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
            cmd.Parameters.Add(new DuckDBParameter { Value = _anchor.AddMinutes(-10) });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await cmd.ExecuteNonQueryAsync();
        }

        var points = await _service.GetFileIoLatencyTrendAsync(ServerId, 1);
        var read = points.Where(p => p.Reads > 0).Select(p => p.FileName).Distinct().ToList();

        Assert.Equal(10, read.Count);
        Assert.Contains("C_data", read);
        Assert.DoesNotContain("a9", read);
        Assert.DoesNotContain("nullreads_log", read);

        /* Round 2, L4: the chart's ten are the read's ten (its flag columns), tie at rank 10 included: "a9" is out of both. */
        var chartRead = FileIoChartFiles.ReadChartFiles(points, p => p.FileName, p => p.InReadTen).Select(g => g.Key).ToList();
        Assert.Equal(read.OrderBy(n => n, StringComparer.Ordinal), chartRead.OrderBy(n => n, StringComparer.Ordinal));
        var chartWrite = FileIoChartFiles.WriteChartFiles(points, p => p.FileName, p => p.InWriteTen).Select(g => g.Key).ToList();
        Assert.Equal(points.Where(p => p.InWriteTen).Select(p => p.FileName).Distinct().OrderBy(n => n, StringComparer.Ordinal), chartWrite.OrderBy(n => n, StringComparer.Ordinal));
        Assert.DoesNotContain("a9", chartWrite);
    }

    /// <summary>
    /// The charts take the files the read gives them. Twelve log files at 3 ms writes and two data files at 1 ms reads: the read
    /// chart must show the two data files (the old chart cut the combined list to ten by summed latency and kept only logs), and the
    /// write chart the ten busiest writers, each file ranked on its own count.
    /// </summary>
    [Fact]
    public void ChartFiles_EachChartTakesItsOwnTen_NotASharedTenBySummedLatency()
    {
        var t = DateTime.UtcNow;
        var points = new System.Collections.Generic.List<FileIoTrendPoint>();
        /* The read flags the ten log files with the most writes (Db02..Db11) for the write chart and the two data files for the read chart. */
        for (var i = 0; i < 12; i++)
        {
            points.Add(new FileIoTrendPoint { CollectionTime = t, DatabaseName = $"Db{i:00}", FileName = "log", AvgWriteLatencyMs = 3.0, Writes = 1000 + i, InWriteTen = i >= 2 });
        }

        points.Add(new FileIoTrendPoint { CollectionTime = t, DatabaseName = "DbA", FileName = "data", AvgReadLatencyMs = 1.0, Reads = 50, Writes = 1, InReadTen = true });
        points.Add(new FileIoTrendPoint { CollectionTime = t, DatabaseName = "DbB", FileName = "data", AvgReadLatencyMs = 1.0, Reads = 40, Writes = 1, InReadTen = true });
        /* A file whose reads sit on interval-0 rows has no rated reads in the points, and is still in the read's ten: the chart keeps it. */
        points.Add(new FileIoTrendPoint { CollectionTime = t, DatabaseName = "DbC", FileName = "data", AvgReadLatencyMs = 1.0, Reads = 0, Writes = 0, InReadTen = true });

        var read = FileIoChartFiles.ReadChartFiles(points, p => $"{p.DatabaseName}.{p.FileName}", p => p.InReadTen);
        var write = FileIoChartFiles.WriteChartFiles(points, p => $"{p.DatabaseName}.{p.FileName}", p => p.InWriteTen);

        Assert.Equal(new[] { "DbA.data", "DbB.data", "DbC.data" }, read.Select(g => g.Key));

        Assert.Equal(10, write.Count);
        Assert.DoesNotContain(write, g => g.Key is "Db00.log" or "Db01.log");
        Assert.All(write, g => Assert.EndsWith(".log", g.Key, StringComparison.Ordinal));
    }

    /// <summary>
    /// #13745: a time without operations gets no point. The line runs on to the next real point over a short idle time and breaks over a
    /// long one, as it does for a missing bucket, and a file that was idle throughout has no line.
    /// </summary>
    [Fact]
    public void ChartLine_DrawsNoPointForATimeWithoutOperations()
    {
        var t = new DateTime(2026, 3, 11, 9, 0, 0);
        double?[] figures = [4, 0, null, 6, 5, null, null, null, null, 7];
        var file = figures.Select((ms, i) => (Time: t.AddMinutes(i), Ms: ms)).ToList();

        var (xs, ys) = FileIoChartFiles.LatencyLine(file, p => p.Time, p => p.Ms);

        Assert.Equal(new double[] { 4, 0, 6, 5, 7 }, ys);
        Assert.Equal(new[] { 0, 1, 3, 4, 9 }.Select(i => t.AddMinutes(i).ToOADate()), xs);
        Assert.Equal(new[] { 4, 0, 6, 5, double.NaN, 7 }, TimeSeriesGaps.BreakAtGaps(xs, ys).Ys);
        Assert.Empty(FileIoChartFiles.LatencyLine(file.Where(p => p.Ms is null), p => p.Time, p => p.Ms).Xs);

        Assert.Null(FileIoChartFiles.ReadPlusWrite(null, null));
        Assert.Equal(3, FileIoChartFiles.ReadPlusWrite(null, 3));
        Assert.Equal(0, FileIoChartFiles.ReadPlusWrite(0, null));
    }

    /// <summary>#13879: twelve tempdb files without a reading do not take the places of files that were measured, one at 0 ms included.</summary>
    [Fact]
    public void TempDbChart_ChoosesOnlyFilesWithAReading()
    {
        var points = Enumerable.Range(0, 12).Select(i => (File: $"idle{i:00}", Read: (double?)null, Write: (double?)null)).ToList();
        points.Add(("zero", 0, null));
        points.Add(("written", null, 2));
        points.Add(("written", null, null));

        var files = FileIoChartFiles.TempDbChartFiles(points, p => p.File, p => p.Read, p => p.Write);

        Assert.Equal(["written", "zero"], files.Select(g => g.Key));
    }

}
