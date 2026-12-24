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
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the recent-plan pick of get_query_store_regressions takes the archive's derived newest-row files in place of every snapshot row of the
/// window, and must return the plan the statement over the whole archive returns. The seed has a query whose newest plan is in the hot table and
/// an older one in an archive file, one whose newest plan is archived, a key the window's start cuts (an out-of-window snapshot with a later
/// last_execution_time than any in-window one, which a bound over the whole key would take), a key the window's end cuts (its in-window snapshot
/// is older than the derived row's newest), a tie on last_execution_time, a query with nothing in the window, and a key spanning two files.
/// </summary>
public sealed class QueryStoreRecentPlansDerivedFilesTests : IDisposable
{
    private const int ServerId = 7;
    private static readonly DateTime AsOf = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Utc);
    private const int HoursBack = 24;

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsRecentPlans_" + Guid.NewGuid().ToString("N")[..8]);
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

    private string Snap(string db, long query, long plan, long interval, double ctHours, double letHours)
    {
        var first = At(-200 + interval);
        return string.Create(CultureInfo.InvariantCulture,
            $"({_nextId++}, {Ts(At(ctHours))}, {ServerId}, 'S', '{db}', {query}, {plan}, 'Regular', {Ts(first)}, {Ts(At(letHours))}, {Ts(first.AddHours(1))}, {interval}, " +
            $"'SELECT 1', '0xH{query}', 10, 1000, 2000, 10, '0xP{plan}', false, 0)");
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

        Archive("20261118_query_store_stats.parquet",
        [
            /* Query 2's older plan, in the window. */
            Snap(a, 2, 22, 2, -20, -20.1),
            /* Query 3: plan 31's key is cut by the window's start. Its snapshot before the start carries a later last_execution_time than
               its in-window one, and than plan 32's, but only the in-window snapshots count. */
            Snap(b, 3, 31, 20, -26, -1), Snap(b, 3, 31, 20, -20, -22), Snap(b, 3, 32, 23, -10, -10),
            /* Query 7 starts before the window, in this file and in the next. Query 6 has nothing in the window. */
            Snap(a, 7, 71, 30, -30, -30.1),
            Snap(a, 6, 61, 31, -50, -50.1),
            /* Query 5: two plans tied on last_execution_time, the higher plan_id wins. */
            Snap(a, 5, 51, 32, -8, -8), Snap(a, 5, 52, 33, -9, -8),
        ]);

        Archive("20261120_query_store_stats.parquet",
        [
            /* Query 1's older plan, archived. Query 2's newer plan, archived. */
            Snap(a, 1, 11, 5, -10, -10.1),
            Snap(a, 2, 21, 8, -6, -6.1), Snap(a, 2, 21, 8, -5, -5.1),
            /* Query 4: plan 41's key is cut by the window's end: its in-window snapshot beats plan 42's, its snapshot after the end does not count. */
            Snap(b, 4, 41, 21, -5, -2), Snap(b, 4, 41, 21, 3, 2.9), Snap(b, 4, 42, 22, -3, -4),
            Snap(a, 7, 71, 30, -12, -12.1),
        ]);

        /* The hot table: query 1's newest plan. */
        Exec(_duckDb, InsertHead + Snap(a, 1, 12, 9, -2, -2.1));

        await _duckDb.CreateArchiveViewsAsync();
    }

    private static readonly (string Db, long Query)[] Groups =
        [("Db1", 1), ("Db1", 2), ("Db2", 3), ("Db2", 4), ("Db1", 5), ("Db1", 6), ("Db1", 7)];

    /// <summary>The pick as the statement over the whole archive view makes it (the text of the read before #11245).</summary>
    private Dictionary<(string, long), long> Expected()
    {
        var start = AsOf.AddHours(-HoursBack);
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
SELECT database_name, query_id, plan_id
FROM
(
    SELECT database_name, query_id, plan_id,
        ROW_NUMBER() OVER (PARTITION BY database_name, query_id ORDER BY last_execution_time DESC, plan_id DESC) AS rn
    FROM v_query_store_stats
    WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3 AND last_execution_time >= $2 AND plan_id IS NOT NULL
)
WHERE rn = 1";
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = start });
        cmd.Parameters.Add(new DuckDBParameter { Value = AsOf });
        using var reader = cmd.ExecuteReader();
        var found = new Dictionary<(string, long), long>();
        while (reader.Read())
            found[(reader.GetString(0), Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture))] = Convert.ToInt64(reader.GetValue(2), CultureInfo.InvariantCulture);
        return found;
    }

    private async Task<(Dictionary<(string, long), long> Plans, QueryStoreReducedSource.ReadTally Tally)> ActualAsync()
    {
        var tally = QueryStoreReducedSource.TallyForTests();
        var found = await new LocalDataService(_duckDb!).GetQueryStoreRecentPlansAsync(ServerId, Groups.Select(g => (g.Db, g.Query)).ToList(), HoursBack, AsOf);
        return (found.ToDictionary(kv => (kv.Key.DatabaseName, kv.Key.QueryId), kv => kv.Value.PlanId), tally);
    }

    private static string Show(Dictionary<(string, long), long> plans) =>
        string.Join(", ", plans.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key.Item1}/{kv.Key.Item2}={kv.Value}"));

    [Fact]
    public async Task TheRecentPlanPick_OverDerivedFiles_ReturnsWhatTheStatementOverTheWholeArchiveReturns()
    {
        await SeedAsync();
        var built = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(2, built.Built);

        var expected = Expected();
        var (actual, tally) = await ActualAsync();

        /* The seed's own answer: the hot plan beats the archived ones, the in-window snapshots decide the cut keys, a tie takes the higher plan,
           and a query with nothing in the window is absent. */
        Assert.Equal("Db1/1=12, Db1/2=21, Db1/5=52, Db1/7=71, Db2/3=32, Db2/4=41", Show(expected));
        Assert.Equal(Show(expected), Show(actual));
        Assert.True(tally.DerivedFileReads > 0, "the pick did not use the derived files");
        Assert.True(tally.KeyReads > 0, "the keys the window cuts were not looked for");
    }

    [Fact]
    public async Task TheRecentPlanPick_WhenASourceHasNoDerivedFile_ReadsThatSourceRaw_AndReturnsTheSamePlans()
    {
        await SeedAsync();
        var built = await QueryStoreDerivedFiles.ReconcileAsync(_duckDb!.ArchivePath, logger: null, TestContext.Current.CancellationToken);
        Assert.Equal(2, built.Built);
        var folder = QueryStoreDerivedFiles.FolderFor(_duckDb.ArchivePath);
        File.Delete(Path.Combine(folder, QueryStoreDerivedFiles.DerivedNameFor(Path.Combine(_duckDb.ArchivePath, "20261118_query_store_stats.parquet"))!));

        var expected = Expected();
        var (actual, tally) = await ActualAsync();

        Assert.Equal(Show(expected), Show(actual));
        Assert.True(tally.DerivedFileReads > 0, "the source with a derived file was not read through it");
    }
}
