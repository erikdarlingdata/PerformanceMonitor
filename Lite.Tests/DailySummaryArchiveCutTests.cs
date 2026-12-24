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
using System.Threading.Tasks;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11500: the Daily Summary's unique-queries count reads the hot table and the archive files that can hold a row at or after the
/// window start, not every file the <c>v_query_stats</c> view binds. The archive here is a temp folder of named files with fixed rows.
/// </summary>
[Collection(global::Lite.Tests.StoreLockRendezvousCollection.Name)]
public sealed class DailySummaryArchiveCutTests : IDisposable
{
    private const int ServerId = 11500;

    private static readonly DateTime From = new(2026, 6, 10, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime To = new(2026, 6, 14, 0, 0, 0, DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private long _nextId = 1;

    public DailySummaryArchiveCutTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static ArchiveFileStamp File(string name) => new(name, "/archive/" + name, 1, 1);

    private static string[] Names(IEnumerable<ArchiveFileStamp> files) => files.Select(f => f.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    /* Synchronous on purpose: the database lock is thread-affine (#2463), so no await may sit between taking it and releasing it. */
    private void Execute(params string[] statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    /// <summary>Writes one archive file of fixed rows (collection time, hash or null, sample interval or null) for the test server.</summary>
    private void WriteArchive(string name, params (string Time, string? Hash, int? Interval)[] rows)
    {
        var values = string.Join(", ", rows.Select(r =>
            $"({ServerId}, TIMESTAMP '{r.Time}', {(r.Hash is null ? "NULL" : $"'{r.Hash}'")}, {(r.Interval is null ? "NULL" : r.Interval.Value.ToString())})"));
        var path = Path.Combine(_archiveDir, name).Replace("\\", "/");
        Execute(
            $@"COPY (SELECT CAST(c1 AS INTEGER) AS server_id, CAST(c2 AS TIMESTAMP) AS collection_time, CAST(c3 AS VARCHAR) AS query_hash,
       CAST(c4 AS INTEGER) AS sample_interval_seconds FROM (VALUES {values}) t(c1, c2, c3, c4))
TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)");
    }

    private void InsertHot(string time, string hash) =>
        Execute($@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text)
VALUES ({_nextId++}, TIMESTAMP '{time}', {ServerId}, 'TestSrv', 'Db', '{hash}', '{hash}', TIMESTAMP '{time}', 10, 1, 1, 1, 'SELECT {hash}')");

    private async Task SeedAsync()
    {
        /* Named before the margin: cut. Its row is outside the window anyway. */
        WriteArchive("20260607_query_stats.parquet", ("2026-06-05 10:00:00", "old", 1));
        /* Named the day before the start: kept by the margin, and holds a row on the start day. */
        WriteArchive("20260609_query_stats.parquet", ("2026-06-09 23:00:00", "b_out", 1), ("2026-06-10 00:30:00", "b_in", 1));
        /* A part file, with a duplicate hash, a NULL hash, a restart row (interval 0) and a NULL interval row. */
        WriteArchive("20260611_query_stats_pt001.parquet",
            ("2026-06-10 08:00:00", "c1", 1), ("2026-06-10 09:00:00", "c1", 1), ("2026-06-10 10:00:00", null, 1),
            ("2026-06-11 01:00:00", "c2", null), ("2026-06-11 02:00:00", "restart", 0), ("2026-06-11 03:00:00", "c1", 1));
        /* Named after the window end, holds a row inside it. */
        WriteArchive("20260620_query_stats.parquet", ("2026-06-11 12:00:00", "d1", 1));
        /* Not a day file: never cut. */
        WriteArchive("imported_query_stats.parquet", ("2026-06-12 12:00:00", "e1", 1));
        InsertHot("2026-06-13 12:00:00", "h1");
        await _duckDb.CreateArchiveViewsAsync();
    }

    private static string[] Shape(IEnumerable<DailySummaryRow> rows) =>
        rows.Select(r => $"{r.SummaryDate:yyyy-MM-dd}={r.UniqueQueries}").ToArray();

    [Fact]
    public void CutArchiveFilesBefore_DayFilesAndParts_KeepsOnlyThoseThatCanHoldARowFromTheStart()
    {
        var files = new[]
        {
            File("20260607_query_stats.parquet"),
            File("20260607_query_stats_pt001.parquet"),
            File("20260609_query_stats.parquet"),
            File("20260609_query_stats_pt002.parquet"),
            File("20260610_query_stats.parquet"),
            File("20260611_query_stats_pt001.parquet"),
            File("20260620_query_stats.parquet"),
        };

        var kept = DuckDbInitializer.CutArchiveFilesBefore(files, "query_stats", new DateTime(2026, 6, 10, 15, 30, 0));

        /* The start's day is 06-10, so the margin keeps 06-09 and later. A file named after the window end stays: no upper cut. */
        Assert.Equal(
            ["20260609_query_stats.parquet", "20260609_query_stats_pt002.parquet", "20260610_query_stats.parquet",
             "20260611_query_stats_pt001.parquet", "20260620_query_stats.parquet"],
            Names(kept));
    }

    [Fact]
    public void CutArchiveFilesBefore_NamesThatAreNotDayFiles_AreKept_AndAnUnreadableListingKeepsEverything()
    {
        var odd = new[]
        {
            File("imported_query_stats.parquet"),
            File("202606_query_stats.parquet"),
            File("20260101_query_stats_pt1.parquet"),
            File("20269999_query_stats.parquet"),
            File("20260101_wait_stats.parquet"),
            File("20260101_query_stats.parquet"),
        };

        var kept = DuckDbInitializer.CutArchiveFilesBefore(odd, "query_stats", new DateTime(2026, 6, 10));

        Assert.Equal(
            ["20260101_query_stats_pt1.parquet", "20260101_wait_stats.parquet", "202606_query_stats.parquet",
             "20269999_query_stats.parquet", "imported_query_stats.parquet"],
            Names(kept));

        /* A listing that cannot be judged keeps every file. */
        var unreadable = new[] { File("20260101_query_stats.parquet"), new ArchiveFileStamp(null!, "/archive/x", 1, 1) };
        Assert.Equal(2, DuckDbInitializer.CutArchiveFilesBefore(unreadable, "query_stats", new DateTime(2026, 6, 10)).Count);
    }

    [Fact]
    public async Task DailySummary_TheCutRead_ReturnsTheRowsTheViewReturns()
    {
        await SeedAsync();

        /* The view's answer: a generation that moves between the listing and the read sends the read to v_query_stats. */
        _service.DailyArchiveListedForTests = () =>
        {
            _duckDb.BumpArchiveViewGeneration();
            return Task.CompletedTask;
        };
        var viaView = await _service.GetDailySummaryRangeAsync(ServerId, From, To);
        _service.DailyArchiveListedForTests = null;

        var viaCut = await _service.GetDailySummaryRangeAsync(ServerId, From, To);

        Assert.Equal(["2026-06-10=2", "2026-06-11=3", "2026-06-12=1", "2026-06-13=1"], Shape(viaView));
        Assert.Equal(Shape(viaView), Shape(viaCut));
    }

    [Fact]
    public async Task DailySummary_AnArchiveMoveBetweenTheListingAndTheRead_ReturnsTheViewsAnswer()
    {
        WriteArchive("20260611_query_stats_pt001.parquet", ("2026-06-10 08:00:00", "c1", 1));
        await _duckDb.CreateArchiveViewsAsync();

        /* After the listing, a new archive file lands and the views are rebuilt, which moves the generation. The cut list
           the read was built from does not hold the new file, so only the view reads it. */
        _service.DailyArchiveListedForTests = async () =>
        {
            WriteArchive("20260612_query_stats.parquet", ("2026-06-10 09:00:00", "late", 1));
            await _duckDb.CreateArchiveViewsAsync();
        };

        var rows = await _service.GetDailySummaryRangeAsync(ServerId, From, To);

        Assert.Equal(["2026-06-10=2"], Shape(rows));
    }

    [Fact]
    public async Task DailySummary_AFileNamedBeforeTheCut_IsNeverOpened()
    {
        await SeedAsync();
        var expected = Shape(await _service.GetDailySummaryRangeAsync(ServerId, From, To));

        /* The cut file is no longer readable. A read that still opens it fails, on the cut list and then on the view. */
        File_WriteGarbage(Path.Combine(_archiveDir, "20260607_query_stats.parquet"));

        var rows = await _service.GetDailySummaryRangeAsync(ServerId, From, To);

        Assert.Equal(expected, Shape(rows));
    }

    private static void File_WriteGarbage(string path) => System.IO.File.WriteAllText(path, "not a parquet file");

    /// <summary>#3525: a day still forming is rated over its elapsed hours, or a storm is diluted.</summary>
    [Fact]
    public void ADayStillForming_IsRatedOverItsElapsedHours_WithItsRunsAndPeakBlock()
    {
        var day = new DateTime(2026, 9, 1);
        var row = new DailySummaryRow
        {
            SummaryDate = day,
            ReferenceUtc = day.AddHours(1),
            CollectionRuns = 12,
            MaxBlockDurationMs = 60_000,
        };

        var signals = row.ToSignals();

        Assert.Equal(TimeSpan.FromHours(1), signals.Window);
        Assert.Equal(12, signals.CollectionRuns);
        Assert.Equal(60_000, signals.PeakBlockWaitMs);
    }
}
