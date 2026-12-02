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
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #5299 round 3 (O16): the Lite twin of Darling's <c>TheQueryStoreAndViewerTopStatements_RankOnATotalOrder</c>. Both top lists
/// rank on the metric, then the whole group key, so a tie at the candidate cut picks the same keys in every refill round and one
/// read cannot return a different page from the next. The test runs the reads: eight groups tied on the ranking value, a page of
/// one (the cut keeps the first six), the rows inserted in both orders, each read three times. Every read must name the same group.
/// </summary>
public sealed class TopListTotalOrderPinTests : IDisposable
{
    private const int ServerId = 10277;
    private const int TiedGroups = 8;
    private const int Reads = 3;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_10277_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DateTime _now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
    private DuckDbInitializer? _duckDb;

    public void Dispose()
    {
        _duckDb?.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private async Task<LocalDataService> OpenAsync()
    {
        Directory.CreateDirectory(_dir);
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "test.duckdb"));
        await _duckDb.InitializeFromTemplateAsync();
        return new LocalDataService(_duckDb);
    }

    private async Task ReplaceRowsAsync(string table, IEnumerable<string> insertStatements)
    {
        using var readLock = _duckDb!.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using (var clear = connection.CreateCommand())
        {
            clear.CommandText = "DELETE FROM " + table;
            await clear.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        foreach (var sql in insertStatements)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }
    }

    private static string Ts(DateTime t) => "TIMESTAMP '" + t.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture) + "'";

    /// <summary>The tied groups in a given insert order: forward, then reversed, then interleaved from both ends.</summary>
    private static IEnumerable<int[]> InsertOrders()
    {
        var forward = Enumerable.Range(0, TiedGroups).ToArray();
        yield return forward;
        yield return forward.Reverse().ToArray();
        yield return forward.Where(k => k % 2 == 1).Concat(forward.Where(k => k % 2 == 0).Reverse()).ToArray();
    }

    [Fact]
    public async Task TheQueryStatsTopList_NamesTheSameGroupOnATie_WhateverTheInsertOrder()
    {
        var service = await OpenAsync();
        var collected = _now.AddMinutes(-90);
        var answers = new List<string>();

        foreach (var order in InsertOrders())
        {
            var id = 0;
            await ReplaceRowsAsync("query_stats", order.Select(k => string.Create(CultureInfo.InvariantCulture,
                $"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text) VALUES ({++id}, {Ts(collected)}, {ServerId}, 'srv', 'db{k % 3}', '0xT{k}', '0xH{k}', {Ts(collected)}, 10, 5000, 5000, 1, 'SELECT {k}')")));

            for (var read = 0; read < Reads; read++)
            {
                var rows = await service.GetTopQueriesByCpuAsync(ServerId, hoursBack: 24, top: 1);
                var row = Assert.Single(rows);
                answers.Add(row.DatabaseName + "/" + row.QueryHash);
            }
        }

        Assert.Equal(1, answers.Distinct().Count());
    }

    [Fact]
    public async Task TheQueryStoreTopList_NamesTheSameGroupOnATie_WhateverTheInsertOrder()
    {
        var service = await OpenAsync();
        var collected = _now.AddHours(-2);
        var intervalStart = _now.AddHours(-3);
        var answers = new List<string>();

        foreach (var order in InsertOrders())
        {
            var id = 0;
            await ReplaceRowsAsync("query_store_stats", order.Select(k => string.Create(CultureInfo.InvariantCulture,
                $"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, query_hash, execution_count, avg_cpu_time_us, avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, replica_role, interval_start_time_utc) VALUES ({++id}, {Ts(collected)}, {ServerId}, 'srv', 'db{k % 3}', {k}, {k}, 'Regular', {Ts(intervalStart)}, {Ts(collected)}, '0xQH{k}', 10, 1000, 1000, '0xPH{k}', false, 0, 100, NULL, {Ts(intervalStart)})")));

            for (var read = 0; read < Reads; read++)
            {
                var rows = await service.GetQueryStoreTopQueriesAsync(ServerId, 24, 1, asOfUtc: _now);
                var row = Assert.Single(rows);
                answers.Add(row.DatabaseName + "/" + row.QueryId.ToString(CultureInfo.InvariantCulture));
            }
        }

        Assert.Equal(1, answers.Distinct().Count());
    }
}
