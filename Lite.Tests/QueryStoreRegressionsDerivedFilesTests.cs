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
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the regressions read takes the archive's derived newest-row files (format v4, a row per interval key and execution type) in
/// place of every snapshot row of the window, and must return what the statement over the whole archive returns. The old read is the
/// statement itself over <c>v_query_store_stats</c> (the statement's text did not change, only its source did), mapped by the read's own row
/// mapper. The seed has Regular, Aborted and Exception rows, an interval key that spans two archive files, keys the window's end cuts
/// (rows collected after the as-of instant, in a Regular and an Aborted key), a key whose snapshots are in an archive file and the hot table,
/// a NULL execution count tied on collection time with a counted row, and rows before the baseline.
/// </summary>
public sealed class QueryStoreRegressionsDerivedFilesTests : IDisposable
{
    private const int ServerId = 7;
    private static readonly DateTime AsOf = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Utc);
    private const int HoursBack = 24;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsRegDerived_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;
    private long _nextId = 1;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static DateTime At(double hoursFromAsOf) => AsOf.AddHours(hoursFromAsOf);

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    /// <summary>One snapshot row. The interval's first execution time is its own start, so a key is (database, query, plan, interval).</summary>
    private string Snap(string db, long query, long plan, long interval, double ctHours, long? execs, string type, long cpuUs, double letHours)
    {
        var first = At(-200 + interval);
        return string.Create(CultureInfo.InvariantCulture,
            $"({_nextId++}, {Ts(At(ctHours))}, {ServerId}, 'S', '{db}', {query}, {plan}, '{type}', {Ts(first)}, {Ts(At(letHours))}, {Ts(first.AddHours(1))}, {interval}, " +
            $"'SELECT 1', '0xH{query}', {(execs is null ? "NULL" : execs.ToString())}, {cpuUs}, {cpuUs * 2}, 10, '0xP{plan}', false, 0)");
    }

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    private static void Exec(DuckDbInitializer store, string sql)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Writes the rows as one archive file and empties the hot table, the way the archive pass does.</summary>
    private void Archive(string fileName, IEnumerable<string> rows)
    {
        Exec(_duckDb!, InsertHead + string.Join(", ", rows));
        var file = Path.Combine(_duckDb!.ArchivePath, fileName).Replace('\\', '/');
        Exec(_duckDb, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec(_duckDb, "DELETE FROM query_store_stats");
    }

    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        const string a = "Db1";
        const string b = "Db2";

        /* File A, the baseline: a cheap plan of queries 1, 3 and 4 with two snapshots each (the newest of an interval counts), a timeout and no error
           for query 1, a NULL count tied on collection time with a counted row (the counted row is the newest), and rows before the baseline starts. */
        Archive("20261115_query_store_stats.parquet",
        [
            Snap(a, 1, 11, 1, -100, 50, "Regular", 1000, -100.1), Snap(a, 1, 11, 1, -99.5, 100, "Regular", 1000, -99.6),
            Snap(a, 1, 11, 2, -90.5, 60, "Aborted", 1000, -96), Snap(a, 1, 11, 2, -89, 100, "Aborted", 1000, -94),
            Snap(b, 3, 31, 3, -80, 100, "Regular", 1000, -80.1), Snap(b, 3, 31, 3, -79.9, 200, "Regular", 1000, -80.0),
            Snap(b, 4, 41, 4, -70, null, "Regular", 5000, -70.1), Snap(b, 4, 41, 4, -70, 100, "Regular", 1000, -70.1),
            Snap(b, 3, 31, 5, -60, 100, "Aborted", 1000, -60.1),
            Snap(a, 5, 51, 6, -400, 999, "Regular", 1000, -400.1),
        ]);

        /* File B, the first part of the window: query 1's costly plan and its timeouts, and the start of interval 8, which continues in file C. */
        Archive("20261119_query_store_stats.parquet",
        [
            Snap(a, 1, 12, 7, -10, 80, "Regular", 30_000, -10.1), Snap(a, 1, 12, 7, -9.5, 120, "Regular", 30_000, -9.6),
            Snap(a, 1, 12, 7, -9.5, 20, "Aborted", 1000, -9.6),
            Snap(a, 2, 21, 8, -6.2, 40, "Regular", 1000, -6.3),
        ]);

        /* File C, the rest of the window and the rows after the as-of instant: interval 8 goes on (its newest row is in this file), query 2's errors,
           and keys the window's end cuts: a Regular key (50, then 80, then 200 after the end) and an Aborted key (25, then 70 after the end). */
        Archive("20261120_query_store_stats.parquet",
        [
            Snap(a, 2, 21, 8, -5, 90, "Regular", 1000, -5.1),
            Snap(a, 2, 21, 9, -4, 30, "Exception", 1000, -4.1),
            Snap(b, 3, 32, 10, -3, 50, "Regular", 40_000, -3.1), Snap(b, 3, 32, 10, -1, 80, "Regular", 40_000, -1.1), Snap(b, 3, 32, 10, 1, 200, "Regular", 40_000, 0.9),
            Snap(b, 3, 32, 10, -2, 25, "Aborted", 1000, -2.1), Snap(b, 3, 32, 10, 2, 70, "Aborted", 1000, 1.9),
            Snap(b, 4, 42, 11, -4, 10, "Regular", 50_000, -4.1),
            Snap(b, 4, 42, 12, 3, 99, "Regular", 50_000, 2.9),
        ]);

        /* The hot table: interval 11 continues here (its newest row is the hot one), with a fresh Exception key. */
        Exec(_duckDb, InsertHead + string.Join(", ",
        [
            Snap(b, 4, 42, 11, -1, 30, "Regular", 50_000, -1.1),
            Snap(a, 1, 12, 13, -1, 40, "Exception", 1000, -1.1),
        ]));

        await _duckDb.CreateArchiveViewsAsync();
    }

    private static string Describe(IEnumerable<QueryStoreRegressionRow> rows, bool hasBaseline, bool hasRecent)
    {
        var sb = new StringBuilder();
        sb.Append(CultureInfo.InvariantCulture, $"coverage {hasBaseline} {hasRecent}\n");
        foreach (var row in rows)
        {
            row.QueryTextSample = "";
            sb.Append(JsonSerializer.Serialize(row)).Append('\n');
        }

        return sb.ToString();
    }

    /// <summary>The statement over the whole archive view: every snapshot row of the baseline and the window, as the read ran before #11245.</summary>
    private string Expected(int maxRows)
    {
        var start = AsOf.AddHours(-HoursBack);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var sql = LocalDataService.RegressionsSql("", 4, "", "168", "24", "FALSE", "CAST($5 AS INTEGER)");
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = start });
        cmd.Parameters.Add(new DuckDBParameter { Value = AsOf });
        cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = maxRows });
        using var reader = cmd.ExecuteReader();
        var rows = new List<QueryStoreRegressionRow>();
        var hasBaseline = false;
        var hasRecent = false;
        while (reader.Read())
        {
            hasBaseline = reader.GetBoolean(40);
            hasRecent = reader.GetBoolean(41);
            if (!reader.IsDBNull(39)) rows.Add(LocalDataService.ReadRegressionRow(reader));
        }

        return Describe(rows, hasBaseline, hasRecent);
    }

    private async Task<(string Answer, QueryStoreReducedSource.ReadTally Tally)> ActualAsync(int maxRows)
    {
        var tally = QueryStoreReducedSource.TallyForTests();
        var baselineStart = AsOf.AddHours(-HoursBack).AddDays(-LocalDataService.BaselineLookbackDays);
        var (rows, hasBaseline, hasRecent) = await new LocalDataService(_duckDb!).GetQueryStoreRegressionsWithCoverageAsync(
            ServerId, HoursBack, maxRows, null, asOfUtc: AsOf, excludedDatabases: null, dataStartUtc: baselineStart);
        return (Describe(rows, hasBaseline, hasRecent), tally);
    }

    private async Task BuildDerivedAsync()
    {
        var result = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(3, result.Built);
    }

    private string DerivedFileOf(string sourceName) =>
        Path.Combine(QueryStoreDerivedFiles.FolderFor(_duckDb!.ArchivePath), QueryStoreDerivedFiles.DerivedNameFor(Path.Combine(_duckDb.ArchivePath, sourceName))!);

    private void AssertTheSeedIsWorthComparing(string expected)
    {
        /* The seed must list the three reasons, or an equal answer proves nothing about the Aborted and Exception rows. */
        Assert.True(expected.Contains("\"RegressionReason\":\"cost", StringComparison.Ordinal), expected);
        Assert.True(expected.Contains("timeouts", StringComparison.Ordinal), expected);
        Assert.True(expected.Contains("errors", StringComparison.Ordinal), expected);
    }

    /// <summary>Every source has its derived file: the read takes the derived rows, reads the raw rows of the keys the window's end cuts, and returns the rows,
    /// order, values and coverage the statement over the whole view returns.</summary>
    [Fact]
    public async Task TheRegressionsRead_OverDerivedFiles_ReturnsWhatTheStatementOverTheWholeArchiveReturns()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        var expected = Expected(50);
        AssertTheSeedIsWorthComparing(expected);

        var (actual, tally) = await ActualAsync(50);

        Assert.Equal(expected, actual);
        Assert.True(tally.DerivedFileReads > 0, "the read did not use the derived files");
        Assert.True(tally.KeyReads > 0, "the keys the window's end cuts were not looked for");
    }

    /// <summary>A source with no derived file (its build has not run, or failed) is read whole, and the answer is the same.</summary>
    [Fact]
    public async Task TheRegressionsRead_WhenASourceHasNoDerivedFile_ReadsThatSourceRaw_AndReturnsTheSameRows()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        File.Delete(DerivedFileOf("20261120_query_store_stats.parquet"));
        File.Delete(DerivedFileOf("20261115_query_store_stats.parquet"));
        var expected = Expected(50);

        var (actual, tally) = await ActualAsync(50);

        Assert.Equal(expected, actual);
        Assert.True(tally.DerivedFileReads > 0, "the one source with a derived file was not read through it");
    }

    /// <summary>A derived file of the earlier format (v3, Regular rows only) matches no source: its source is read whole, and the old file's rows
    /// (here, wrong on purpose) are never read.</summary>
    [Fact]
    public async Task TheRegressionsRead_IgnoresADerivedFileOfTheEarlierFormat()
    {
        await SeedAsync();
        await BuildDerivedAsync();
        var expected = Expected(50);
        foreach (var name in new[] { "20261115_query_store_stats.parquet", "20261120_query_store_stats.parquet" })
        {
            var v4 = DerivedFileOf(name);
            var v3 = v4.Replace("." + QueryStoreDerivedFiles.FormatVersion + ".", ".v3.", StringComparison.Ordinal);
            Assert.NotEqual(v4, v3);
            Exec(_duckDb!, $"COPY (SELECT * REPLACE (execution_count * 1000 AS execution_count) FROM read_parquet('{v4.Replace('\\', '/')}')) TO '{v3.Replace('\\', '/')}' (FORMAT PARQUET)");
            File.Delete(v4);
        }

        var (actual, _) = await ActualAsync(50);

        Assert.Equal(expected, actual);
    }

    /// <summary>The cost read's source is Regular rows only, whatever a v4 file also holds: an Aborted key whose last runs straddle the window start
    /// does not make its file straddle (the file's cost bounds are over its Regular rows), and the rows the statement reads are the full view's.</summary>
    [Fact]
    public async Task TheCostSource_OverAV4File_HoldsTheRegularRowsOnly()
    {
        await SeedAsync();
        await BuildDerivedAsync();

        /* The cost statement's own filter over the source: the window starts 95 hours back and ends at the as-of instant. */
        var from = At(-95);
        const string statement = @"SELECT database_name, query_id, plan_id, runtime_stats_interval_id, execution_type_desc,
    max({'ct': collection_time, 'rank': COALESCE(execution_count, -1), 'id': collection_id}) AS w
FROM /*QSS*/v_query_store_stats
WHERE server_id = $1 AND execution_type_desc = 'Regular' AND last_execution_time >= $2 AND collection_time <= $3
GROUP BY ALL ORDER BY ALL";

        string ReadAll(DuckDBConnection connection, QueryStoreReducedSource? source)
        {
            using var cmd = connection.CreateCommand();
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = from });
            cmd.Parameters.Add(new DuckDBParameter { Value = AsOf });
            cmd.CommandText = source is null ? statement : source.Apply(cmd, statement);
            using var reader = cmd.ExecuteReader();
            var sb = new StringBuilder();
            while (reader.Read())
            {
                for (var i = 0; i < reader.FieldCount; i++) sb.Append(reader.GetValue(i)).Append('|');
                sb.Append('\n');
            }

            return sb.ToString();
        }

        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        var expected = ReadAll(connection, null);
        var plan = new ArchiveReadPlan(_duckDb, _duckDb.ArchiveViewGeneration, new HashSet<string>());
        var rawFiles = -1;
        var actual = await QueryStoreReducedSource.RunAsync(
            connection, _duckDb, plan, ServerId, [new QueryStoreReducedSource.Window(from, AsOf)],
            source =>
            {
                rawFiles = source.RawArchiveFiles;
                return Task.FromResult(ReadAll(connection, source));
            },
            TestContext.Current.CancellationToken);

        Assert.NotEqual("", expected);
        Assert.Equal(expected, actual);
        Assert.DoesNotContain("Aborted", actual, StringComparison.Ordinal);
        Assert.DoesNotContain("Exception", actual, StringComparison.Ordinal);

        /* Only the file with a Regular key cut by the end (query 3's interval 10, collected after it) is read raw. The first file's Aborted key
           straddles the start, and counted in its bounds it would make a second one. */
        Assert.Equal(1, rawFiles);
    }
}
