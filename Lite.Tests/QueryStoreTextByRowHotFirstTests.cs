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
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11245: the by-key query text read of the Query Store reads asks the hot table first. The rows it asks for are usually the newest row of each
/// query, in the hot table, and a statement over the archive view opens every archive file for them. A row the hot table does not hold, or
/// holds with no text, is still read through the relation the caller names.
/// </summary>
public sealed class QueryStoreTextByRowHotFirstTests : IDisposable
{
    private const int ServerId = 7;
    private static readonly DateTime At = new(2026, 11, 20, 12, 0, 0, DateTimeKind.Utc);

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "QsTextHot_" + Guid.NewGuid().ToString("N")[..8]);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        LocalDataService.QueryStoreTextStatements.Value = null;
        _duckDb?.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
        catch (UnauthorizedAccessException) { /* best-effort cleanup */ }
    }

    private static string Ts(DateTime t) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'");

    private static string Row(long id, DateTime collected, string? text) => string.Create(CultureInfo.InvariantCulture,
        $"({id}, {Ts(collected)}, {ServerId}, 'S', 'Db1', {id}, {id}, 'Regular', {Ts(collected.AddHours(-1))}, {Ts(collected)}, {Ts(collected.AddHours(1))}, 1, " +
        $"{(text is null ? "NULL" : "'" + text + "'")}, '0xH{id}', 10, 1000, 2000, 10, '0xP{id}', false, 0)");

    private const string InsertHead =
        "INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, " +
        "first_execution_time, last_execution_time, interval_end_time_utc, runtime_stats_interval_id, query_text, query_hash, execution_count, " +
        "avg_cpu_time_us, avg_duration_us, avg_logical_io_reads, query_plan_hash, is_forced_plan, force_failure_count) VALUES ";

    private void Exec(string sql)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.ExecuteNonQuery();
    }

    /// <summary>Row 1 (text) and row 3 (no text, a same-keyed row with text in the file) are archived, rows 2 (text) and 3 (no text) are hot.</summary>
    private async Task SeedAsync()
    {
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "store.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        Directory.CreateDirectory(_duckDb.ArchivePath);

        Exec(InsertHead + string.Join(", ", Row(1, At.AddDays(-2), "archived text"), Row(3, At, "text of three, archived")));
        var file = Path.Combine(_duckDb.ArchivePath, "20261120_query_store_stats.parquet").Replace('\\', '/');
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
        Exec(InsertHead + string.Join(", ", Row(2, At, "hot text"), Row(3, At, null)));
        await _duckDb.CreateArchiveViewsAsync();
    }

    [Fact]
    public async Task RowsTheHotTableHolds_AreAnsweredWithoutTheRelationBeingRead()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        /* The relation does not exist: a statement over it fails, so an answer came from the hot table alone. */
        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(connection, ServerId, [(2L, At)], "v_relation_that_is_not_there");

        Assert.Equal("hot text", Assert.Single(texts).Value);
    }

    [Fact]
    public async Task ARowTheHotTableLacks_OrHoldsWithNoText_IsReadThroughTheRelation_AsItWasBefore()
    {
        await SeedAsync();
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();

        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(
            connection, ServerId, [(1L, At.AddDays(-2)), (2L, At), (3L, At)], "v_query_store_stats");

        Assert.Equal(
            new Dictionary<(long, DateTime), string?> { [(1L, At.AddDays(-2))] = "archived text", [(2L, At)] = "hot text", [(3L, At)] = "text of three, archived" }
                .OrderBy(kv => kv.Key.Item1).ToList(),
            texts.OrderBy(kv => kv.Key.CollectionId).Select(kv => KeyValuePair.Create((kv.Key.CollectionId, kv.Key.CollectionTime), kv.Value)).ToList());
    }

    /// <summary>One statement asks the hot table and one asks the relation for the rest, however many UTC days the rows span (#14285).</summary>
    [Fact]
    public async Task RowsOverTenDays_AreReadInOneStatementPerSource()
    {
        const long HeldTwice = 1, NoText = 2, Absent = 9999;
        await SeedAsync();
        Exec("DELETE FROM query_store_stats");
        static bool IsArchived(long id) => id / 10 % 2 == 0;
        static DateTime TimeOf(long id) => At.AddDays(-(id % 10)).AddSeconds(id);

        /* Each of the ten days has rows in the file and rows in the hot table. */
        var ids = Enumerable.Range(1, 900).Select(i => (long)i).ToList();
        Exec(InsertHead + string.Join(", ", ids.Where(IsArchived).Select(id => Row(id, TimeOf(id), id == NoText ? null : $"text {id}"))));
        var file = Path.Combine(_duckDb!.ArchivePath, "20261121_query_store_stats.parquet").Replace('\\', '/');
        Exec($"COPY (SELECT * FROM {LiteTextDimensions.HotSource("query_store_stats")}) TO '{file}' ({ParquetCompaction.ArchiveCopyOptions})");
        Exec("DELETE FROM query_store_stats");
        Exec(InsertHead + string.Join(", ", ids.Where(id => !IsArchived(id)).Select(id => Row(id, TimeOf(id), $"text {id}")).Append(Row(HeldTwice, TimeOf(HeldTwice), null))));
        await _duckDb.CreateArchiveViewsAsync();
        using var connection = await new LocalDataService(_duckDb).OpenConnectionAsync();
        var statements = new List<string>();
        LocalDataService.QueryStoreTextStatements.Value = statements;

        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(
            connection, ServerId, ids.Append(Absent).Select(id => (id, TimeOf(id))), "v_query_store_stats");

        Assert.Equal(ids.Count, texts.Count);
        Assert.All(ids, id => Assert.Equal(id == NoText ? null : $"text {id}", texts[(id, TimeOf(id))]));
        Assert.Equal(2, statements.Count);
        Assert.Contains(LiteTextDimensions.HotSource("query_store_stats"), statements[0], StringComparison.Ordinal);
        Assert.Contains("FROM v_query_store_stats", statements[1], StringComparison.Ordinal);
    }

    [Fact]
    public async Task MoreRowsThanOneStatementCarries_AreReadInTwo()
    {
        await SeedAsync();
        Exec("DELETE FROM query_store_stats");
        static DateTime TimeOf(long id) => At.AddDays(-(id % 10)).AddSeconds(id);
        var ids = Enumerable.Range(1, 4100).Select(i => (long)i).ToList();
        Exec(InsertHead + string.Join(", ", ids.Select(id => Row(id, TimeOf(id), $"text {id}"))));
        using var connection = await new LocalDataService(_duckDb!).OpenConnectionAsync();
        var statements = new List<string>();
        LocalDataService.QueryStoreTextStatements.Value = statements;

        var texts = await LocalDataService.ReadQueryStoreTextByRowAsync(
            connection, ServerId, ids.Select(id => (id, TimeOf(id))), LiteTextDimensions.HotSource("query_store_stats"));

        Assert.Equal(ids.Count, texts.Count);
        Assert.All(ids, id => Assert.Equal($"text {id}", texts[(id, TimeOf(id))]));
        Assert.Equal(2, statements.Count);
    }
}
