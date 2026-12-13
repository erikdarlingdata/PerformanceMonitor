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
/// #11245: the regressions statement ranks with a window only the rows of keys that more than one source row holds, and passes the rows of
/// every other key straight through. It must return what the statement with the window over every row returns. The old statement is its
/// <c>latest</c> CTE as it was, kept in <see cref="OldLatestCte"/>, joined to the rest of the new statement. Both run over the whole archive
/// view and over the derived files. The seed has keys held twice and three times across two derived files and across a derived file and the
/// hot table, ties on collection_time broken by execution_count (and by a NULL count), and key columns that are NULL.
/// </summary>
public sealed class QueryStoreRegressionsRepeatOnlyWindowTests : IDisposable
{
    private const int ServerId = 7;
    private static readonly DateTime AsOf = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Utc);
    private const int HoursBack = 24;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsRegRepeat_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;
    private long _nextId = 1;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    /// <summary>The <c>latest</c> CTE of the statement as it ranked every row, before #11245's repeat-only window ($1 server, $3 end, $4 baseline start).</summary>
    internal const string OldLatestCte = @"latest AS (
    SELECT
        collection_id, collection_time, database_name, query_id, plan_id, execution_type_desc, execution_count,
        avg_duration_us, avg_cpu_time_us, last_execution_time,
        ROW_NUMBER() OVER
        (
            PARTITION BY database_name, query_id, plan_id, runtime_stats_interval_id, first_execution_time, execution_type_desc, replica_role
            ORDER BY collection_time DESC, execution_count DESC
        ) AS rn
    FROM /*QSS*/v_query_store_stats
    WHERE server_id = $1
    AND   collection_time >= $4
    AND   collection_time <= $3
),
";

    internal static string NewSql() => LocalDataService.RegressionsSql("", 4, "", "168", "24", "FALSE", "CAST($5 AS INTEGER)");

    /// <summary>The new statement with its <c>source_rows</c>, <c>repeated_keys</c> and <c>latest</c> CTEs replaced by the old <c>latest</c>.</summary>
    internal static string OldSql()
    {
        var sql = NewSql();
        var rest = sql.IndexOf("deduped_baseline AS (", StringComparison.Ordinal);
        Assert.True(rest > 0);
        return "WITH " + OldLatestCte + sql[rest..];
    }

    private static DateTime At(double hoursFromAsOf) => AsOf.AddHours(hoursFromAsOf);

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    /// <summary>One snapshot row. The key is (database, query, plan, interval, first execution time, type, replica role).</summary>
    private string Snap(string db, long query, long interval, double ctHours, long? execs, string type, long cpuUs, double letHours,
        bool nullFirst = false, string? role = null)
    {
        var first = At(-200 + (interval % 1000));
        return string.Create(CultureInfo.InvariantCulture,
            $"({_nextId++}, {Ts(At(ctHours))}, {ServerId}, 'S', '{db}', {query}, {query * 10 + 1}, '{type}', {(nullFirst ? "NULL" : Ts(first))}, {Ts(At(letHours))}, {Ts(first.AddHours(1))}, {interval}, " +
            $"'SELECT 1', '0xH{query}', {(execs is null ? "NULL" : execs.ToString())}, {cpuUs}, {cpuUs * 2}, 10, '0xP{query}', false, 0, {(role is null ? "NULL" : "'" + role + "'")})");
    }

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count, replica_role) VALUES ";

    private static void Exec(DuckDbInitializer store, string sql)
    {
        using var readLock = store.AcquireReadLock();
        using var connection = store.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    private void Archive(string fileName, IEnumerable<string> rows)
    {
        Exec(_duckDb!, InsertHead + string.Join(", ", rows));
        var file = Path.Combine(_duckDb!.ArchivePath, fileName).Replace('\\', '/');
        Exec(_duckDb, $"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec(_duckDb, "DELETE FROM query_store_stats");
    }

    private static string Db(long q) => q % 2 == 0 ? "Db1" : "Db2";

    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        var a = new List<string>();
        var b = new List<string>();
        var c = new List<string>();
        var hot = new List<string>();
        for (long q = 1; q <= 60; q++)
        {
            var db = Db(q);
            var recentCpu = q % 2 == 0 ? 30_000 : 1000;

            /* The baseline: a cheap row of the key in the first file, held once. */
            a.Add(Snap(db, q, 1000 + q, -100, 100, "Regular", 1000, -100.1));

            /* The recent key, held in the second file and the third (a key held across two derived files), the hot table, or all three. */
            c.Add(Snap(db, q, 2000 + q, -5, 100 + q, "Regular", recentCpu, -5.1));
            if (q % 6 == 0) b.Add(Snap(db, q, 2000 + q, -10, 50, "Regular", 1000, -10.1));
            if (q % 7 == 0) hot.Add(Snap(db, q, 2000 + q, -2, 150 + q, "Regular", recentCpu * 2, -2.1));

            /* A tie on collection_time with the third file's row: the larger count wins, the hot row's when q % 20 = 0, else the file's. A NULL count loses or wins as the old window had it. */
            if (q % 10 == 0) hot.Add(Snap(db, q, 2000 + q, -5, 100 + q + (q % 20 == 0 ? 1 : -1), "Regular", recentCpu * 3, -5.1));
            if (q % 15 == 0) hot.Add(Snap(db, q, 2000 + q, -5, null, "Regular", recentCpu * 5, -5.1));

            /* Aborted rows of one key in two files, and a single Exception row. */
            if (q % 9 == 0)
            {
                b.Add(Snap(db, q, 2000 + q, -10, 3, "Aborted", 1000, -10.1));
                c.Add(Snap(db, q, 2000 + q, -4, 5, "Aborted", 1000, -4.1));
            }

            if (q % 11 == 0) c.Add(Snap(db, q, 2000 + q, -4, 7, "Exception", 1000, -4.1));

            /* Keys with a NULL first execution time and a NULL replica role, held twice. */
            if (q % 8 == 0)
            {
                b.Add(Snap(db, q, 3000 + q, -9, 20, "Regular", 1000, -9.1, nullFirst: true));
                c.Add(Snap(db, q, 3000 + q, -4, 40, "Regular", recentCpu, -4.1, nullFirst: true));
            }

            /* A NULL-keyed row held once, and a replica role that is not the NULL one: the same other columns, a different key. */
            if (q % 8 == 4) c.Add(Snap(db, q, 3500 + q, -3, 60, "Regular", recentCpu, -3.1, nullFirst: true));
            if (q % 16 == 3)
            {
                b.Add(Snap(db, q, 4000 + q, -8, 10, "Regular", 1000, -8.1, role: "SECONDARY"));
                c.Add(Snap(db, q, 4000 + q, -3, 30, "Regular", recentCpu, -3.1, role: "SECONDARY"));
                hot.Add(Snap(db, q, 4000 + q, -1, 99, "Regular", recentCpu, -1.1));
            }
        }

        Archive("20261115_query_store_stats.parquet", a);
        Archive("20261119_query_store_stats.parquet", b);
        Archive("20261120_query_store_stats.parquet", c);
        Exec(_duckDb, InsertHead + string.Join(", ", hot));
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

    private static void ReadRows(DuckDBCommand cmd, out string answer)
    {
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

        answer = Describe(rows, hasBaseline, hasRecent);
    }

    private static void AddParameters(DuckDBCommand cmd, DateTime start, DateTime baselineStart, int maxRows)
    {
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = start });
        cmd.Parameters.Add(new DuckDBParameter { Value = AsOf });
        cmd.Parameters.Add(new DuckDBParameter { Value = baselineStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = maxRows });
    }

    /// <summary>The statement over the whole archive view.</summary>
    private string OverTheView(string sql, int maxRows)
    {
        var start = AsOf.AddHours(-HoursBack);
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        AddParameters(cmd, start, start.AddDays(-LocalDataService.BaselineLookbackDays), maxRows);
        ReadRows(cmd, out var answer);
        return answer;
    }

    /// <summary>The statement over the derived files, the hot table and the raw rows the window's end cuts.</summary>
    private async Task<string> OverTheDerivedFilesAsync(string sql, int maxRows)
    {
        var token = TestContext.Current.CancellationToken;
        var start = AsOf.AddHours(-HoursBack);
        var baselineStart = start.AddDays(-LocalDataService.BaselineLookbackDays);
        var plan = await _duckDb!.PlanArchiveReadAsync("query_store_stats", "collection_time", baselineStart, token);
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        AddParameters(cmd, start, baselineStart, maxRows);
        var answer = "";
        await QueryStoreReducedSource.RunAsync(
            connection, _duckDb, plan, ServerId, [new QueryStoreReducedSource.Window(baselineStart, AsOf)],
            source =>
            {
                cmd.CommandText = source.Apply(cmd, cmd.CommandText);
                ReadRows(cmd, out answer);
                return Task.FromResult(0);
            }, token, QueryStoreReducedSource.Kind.Regressions);
        return answer;
    }

    /// <summary>
    /// The window over the repeated keys' rows alone answers what the window over every row answers: the same rows, order, values and coverage,
    /// over the view and over the derived files, at a cap that cuts the page and at one that does not.
    /// </summary>
    [Fact]
    public async Task TheRepeatOnlyWindow_ReturnsWhatTheWindowOverEveryRowReturns()
    {
        await SeedAsync();
        var result = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(3, result.Built);

        foreach (var maxRows in new[] { 50, 8 })
        {
            var oldOverView = OverTheView(OldSql(), maxRows);
            Assert.Contains("\"RegressionReason\":\"cost", oldOverView, StringComparison.Ordinal);

            Assert.Equal(oldOverView, OverTheView(NewSql(), maxRows));
            Assert.Equal(oldOverView, await OverTheDerivedFilesAsync(OldSql(), maxRows));
            Assert.Equal(oldOverView, await OverTheDerivedFilesAsync(NewSql(), maxRows));
        }
    }
}
