/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5988 part A: the viewer's Queries grids carry the query tag and filter by it, through the shared <see cref="QueryTagReadJoin"/>.
/// The seed is three hashes: a tagged-nowhere hog that tops the unfiltered page, a child-tagged query and a batch-tagged one.
/// With a page of ONE row the hog fills the unfiltered page, so a tag's rows can only appear if the filter acts before the cut.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerQueryTagColumnLiveTests
{
    private const string ServerName = "darling-viewer-query-tag-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "ViewerTagDb";
    private const string Hog = "0xVTAGHOG";
    private const string Ord = "0xVTAGORD";
    private const string Bat = "0xVTAGBAT";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunAsync(Func<ViewerDataService, DateTime, DateTime, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer query-tag tests.");
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            using (var connection = new NpgsqlConnection(cs))
            {
                await connection.OpenAsync(ct);
                await PgMigrations.MigrateAsync(connection, ct);
                await CleanupAsync(connection, ct);
                await SeedAsync(connection, ct);
            }

            await using var viewer = new ViewerDataService(new NpgsqlConnectionStringBuilder(cs!) { MaxPoolSize = 1, Timeout = 3 }.ConnectionString);
            var end = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc).AddMinutes(5);
            await body(viewer, end.AddHours(-2), end, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await CleanupAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Counts a seeded table's rows for the test server in the window, straight from the store. The table name is a fixed literal from the callers.</summary>
    private static async Task<long> CountRowsAsync(string table, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand($"SELECT count(*) FROM collect.{table} WHERE server_id = $1 AND collection_time >= $2 AND collection_time <= $3", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(start));
        command.Parameters.AddWithValue(DarlingMcpTestData.Naive(end));
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task CleanupAsync(NpgsqlConnection c, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(c, ct,
            $@"DELETE FROM query_stats WHERE server_id = {ServerId}; DELETE FROM procedure_stats WHERE server_id = {ServerId};
               DELETE FROM query_store_stats WHERE server_id = {ServerId}; DELETE FROM query_snapshots WHERE server_id = {ServerId};
               DELETE FROM long_query_completions WHERE server_id = {ServerId}; DELETE FROM config.query_tag_map WHERE server_id = {ServerId};
               DELETE FROM config.query_tags WHERE name IN ('ViewerTagProd', 'ViewerTagOrders', 'ViewerTagBatch'); DELETE FROM servers WHERE server_id = {ServerId}");

    /// <summary>Tags: ViewerTagProd with child ViewerTagOrders, and ViewerTagBatch. Map: Ord to Orders, Bat to Batch, Hog unmapped.</summary>
    private static async Task SeedAsync(NpgsqlConnection c, CancellationToken ct)
    {
        await DarlingMcpTestData.RegisterServerAsync(c, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.query_tags (name) VALUES ('ViewerTagProd')");
        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.query_tags (name, parent_id) SELECT 'ViewerTagOrders', id FROM config.query_tags WHERE name = 'ViewerTagProd'");
        await DarlingMcpTestData.ExecAsync(c, ct, "INSERT INTO config.query_tags (name) VALUES ('ViewerTagBatch')");
        foreach (var (kind, key, tag) in new[]
        {
            ("hash", Ord, "ViewerTagOrders"), ("hash", Bat, "ViewerTagBatch"), ("object", $"{Db}.dbo.usp_VTagOrders", "ViewerTagOrders"),
        })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO config.query_tag_map (server_id, key_kind, key, tag_id, source)
                  SELECT $1, $2, $3, id, 'rule' FROM config.query_tags WHERE name = $4",
                ServerId, kind, key, tag);
        }

        var at = DarlingMcpTestData.Naive(LiveClock.Now().AddMinutes(-10));
        foreach (var (hash, cpu) in new[] { (Hog, 9_000_000L), (Ord, 5_000_000L), (Bat, 1_000_000L) })
        {
            var text = "SELECT " + hash;
            var digest = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(text));
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
                                           query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, min_dop, max_dop)
                  VALUES ($1,$2,$3,$4,$5,$6,'0xPLAN','0xSQLH','0xPLANH',$7,$8,10,$9,$9,100,1,1)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, Db, hash, text, digest, cpu);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, query_hash, query_plan_hash,
                                                 query_text, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, avg_rowcount, min_dop, max_dop, last_execution_time)
                  VALUES ($1,$2,$3,$4,$5,$6,$6,'Regular',$7,'0xPLAN',$8,10,$9,4000,800,0,40,250,1,4,$2)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, Db, (long)Math.Abs(hash.GetHashCode() % 100000), hash, text, cpu / 10);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, query_hash, cpu_time_ms, total_elapsed_time_ms)
                  VALUES ($1,$2,$3,$4,$5,$6,$7,'running',$8,$9,$9)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, 50 + Math.Abs(hash.GetHashCode() % 40), Db, text, hash, cpu / 1000);
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, duration_microseconds, statement_text, query_hash)
                  VALUES ($1,$2,$3,$4,$2,'rpc_completed',$5,$6,$7,$8)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, Db, cpu, text, hash);
        }

        foreach (var (name, cpu) in new[] { ("usp_VTagPlain", 8_000_000L), ("usp_VTagOrders", 2_000_000L) })
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, object_type,
                                               delta_execution_count, delta_worker_time, delta_elapsed_time)
                  VALUES ($1,$2,$3,$4,$5,'dbo',$6,'SQL_STORED_PROCEDURE',10,$7,$7)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, Db, name, cpu);
        }
    }

    [Fact]
    public Task TopQueries_ASeededTaggedHash_ShowsItsTagPath_AndAnUntaggedOneShowsNone() => RunAsync(async (viewer, start, end, ct) =>
    {
        var rows = (await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 10, null, null, ct)).Rows;
        Assert.Equal("ViewerTagProd / ViewerTagOrders", rows.Single(r => r.QueryHash == Ord).QueryTag);
        Assert.Equal("ViewerTagBatch", rows.Single(r => r.QueryHash == Bat).QueryTag);
        Assert.Null(rows.Single(r => r.QueryHash == Hog).QueryTag);
    });

    [Fact]
    public Task TopQueries_TheTagFilter_ReturnsThatTagsRows_IncludingOneOutsideTheUnfilteredTopN_AndAParentMatchesItsChildren() => RunAsync(async (viewer, start, end, ct) =>
    {
        Assert.Equal([Hog], (await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 1, null, null, ct)).Rows.Select(r => r.QueryHash));

        var child = await viewer.ResolveQueryTagFilterAsync("ViewerTagProd / ViewerTagOrders", ct);
        Assert.Equal([Ord], (await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 1, null, child, ct)).Rows.Select(r => r.QueryHash));

        var parent = await viewer.ResolveQueryTagFilterAsync("ViewerTagProd", ct);
        Assert.Equal([Ord], (await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 10, null, parent, ct)).Rows.Select(r => r.QueryHash));
    });

    [Fact]
    public Task TopQueries_TheUntaggedChoice_ReturnsOnlyRowsWithNoTag() => RunAsync(async (viewer, start, end, ct) =>
    {
        var untagged = await viewer.ResolveQueryTagFilterAsync(ViewerDataService.UntaggedChoice, ct);
        var rows = (await viewer.GetTopQueriesByCpuRoutedAsync(ServerId, start, end, 10, null, untagged, ct)).Rows;
        Assert.Equal([Hog], rows.Select(r => r.QueryHash));
        Assert.All(rows, r => Assert.Null(r.QueryTag));
    });

    [Fact]
    public Task TheOtherGrids_ShowTheTag_AndFilterBeforeTheirCut() => RunAsync(async (viewer, start, end, ct) =>
    {
        var batch = await viewer.ResolveQueryTagFilterAsync("ViewerTagBatch", ct);
        var untagged = await viewer.ResolveQueryTagFilterAsync(ViewerDataService.UntaggedChoice, ct);

        var storedStoreRows = await CountRowsAsync("query_store_stats", start, end, ct);
        var store = await viewer.GetQueryStoreTopQueriesAsync(ServerId, start, end, 10, null, null, null, ct);
        var batchStoreRow = store.SingleOrDefault(r => r.QueryHash == Bat);
        Assert.True(batchStoreRow is not null,
            $"{Bat} was not in the Query Store read. query_store_stats rows in the store for server {ServerId} in the window: {storedStoreRows}. "
            + $"Hashes the read returned: [{string.Join(", ", store.Select(r => r.QueryHash))}].");
        Assert.Equal("ViewerTagBatch", batchStoreRow.QueryTag);
        Assert.Equal([Bat], (await viewer.GetQueryStoreTopQueriesAsync(ServerId, start, end, 1, null, null, batch, ct)).Select(r => r.QueryHash));
        Assert.Equal([Hog], (await viewer.GetQueryStoreTopQueriesAsync(ServerId, start, end, 10, null, null, untagged, ct)).Select(r => r.QueryHash));

        // #7361: this lookup failed once in CI with no matching row. Count the stored rows first so the next failure says whether
        // they were gone from the store or only missing from the read.
        var storedProcRows = await CountRowsAsync("procedure_stats", start, end, ct);
        var procs = await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, 10, null, null, ct);
        var ordersRow = procs.Rows.SingleOrDefault(r => r.ObjectName == "usp_VTagOrders");
        Assert.True(ordersRow is not null,
            $"usp_VTagOrders was not in the procedures read. procedure_stats rows in the store for server {ServerId} in the window: {storedProcRows}. "
            + $"Names the read returned: [{string.Join(", ", procs.Rows.Select(r => r.ObjectName))}].");
        Assert.Equal("ViewerTagProd / ViewerTagOrders", ordersRow.QueryTag);
        var orders = await viewer.ResolveQueryTagFilterAsync("ViewerTagOrders", ct);
        Assert.Equal(["usp_VTagOrders"], (await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, 1, null, orders, ct)).Rows.Select(r => r.ObjectName));
        Assert.Equal(["usp_VTagPlain"], (await viewer.GetTopProceduresByCpuRoutedAsync(ServerId, start, end, 10, null, untagged, ct)).Rows.Select(r => r.ObjectName));

        var storedLongRows = await CountRowsAsync("long_query_completions", start, end, ct);
        var longs = await viewer.GetRecentLongQueryCompletionsAsync(ServerId, start, end, null, null, cancellationToken: ct);
        var batchLongRow = longs.SingleOrDefault(r => r.QueryHash == Bat);
        Assert.True(batchLongRow is not null,
            $"{Bat} was not in the long query completions read. long_query_completions rows in the store for server {ServerId} in the window: {storedLongRows}. "
            + $"Hashes the read returned: [{string.Join(", ", longs.Select(r => r.QueryHash))}].");
        Assert.Equal("ViewerTagBatch", batchLongRow.QueryTag);
        Assert.Equal([Hog], (await viewer.GetRecentLongQueryCompletionsAsync(ServerId, start, end, null, untagged, cancellationToken: ct)).Select(r => r.QueryHash));
    });

    /// <summary>#13522: Compare reads the picked tag's own first 100 of each grid. 101 busier queries and procedures without a tag keep it out of the unfiltered 100.</summary>
    [Fact]
    public Task Compare_FiltersByTheTagBeforeItsCut_InTheThreeGrids() => RunAsync(async (viewer, start, end, ct) =>
    {
        await using (var connection = new NpgsqlConnection(ConnectionString))
        {
            await connection.OpenAsync(ct);
            var at = DarlingMcpTestData.Naive(LiveClock.Now().AddMinutes(-10));
            foreach (var (table, columns, values) in new[]
            {
                ("query_stats", "query_hash, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads", "'0xBUSY' || i, 1000 + i, 10, 10, 10"),
                ("procedure_stats", "schema_name, object_name, object_type, delta_execution_count, delta_worker_time, delta_elapsed_time", "'dbo', 'usp_busy' || i, 'SQL_STORED_PROCEDURE', 1000 + i, 10, 10"),
                ("query_store_stats", "query_id, plan_id, execution_type_desc, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, last_execution_time",
                    "200000 + i, 200000 + i, 'Regular', '0xBUSY' || i, 1000 + i, 10, 10, 10, $2"),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    $"INSERT INTO collect.{table} (collection_id, collection_time, server_id, server_name, database_name, {columns}) SELECT $1 + i, $2, $3, $4, $5, {values} FROM generate_series(1, 101) AS i",
                    CollectionIdGenerator.Next() * 1000, at, ServerId, ServerName, Db);
            }
        }

        var (from, to) = (start.AddDays(-1), end.AddDays(-1));
        async Task CheckAsync(string grid, string tag, string tagged, Func<QueryTagFilter, Task<List<string>>> read)
        {
            var all = await read(await viewer.ResolveQueryTagFilterAsync(null, ct));
            Assert.True(all.Count == 100 && !all.Contains(tagged), grid + " unfiltered: " + string.Join(", ", all));
            var one = await read(await viewer.ResolveQueryTagFilterAsync(tag, ct));
            Assert.True(one is [var only] && only == tagged, grid + " with the tag: " + string.Join(", ", one));
            var none = await read(await viewer.ResolveQueryTagFilterAsync(ViewerDataService.UntaggedChoice, ct));
            Assert.True(none.Count == 100 && !none.Contains(tagged), grid + " untagged: " + string.Join(", ", none));
        }

        await CheckAsync("Top Queries", "ViewerTagBatch", Bat, async tags =>
            (await viewer.GetQueryStatsComparisonAsync(ServerId, start, end, from, to, tags: tags, cancellationToken: ct)).Select(r => r.QueryHash).ToList());
        await CheckAsync("Top Procedures", "ViewerTagOrders", "usp_VTagOrders", async tags =>
            (await viewer.GetProcedureStatsComparisonAsync(ServerId, start, end, from, to, tags: tags, cancellationToken: ct)).Select(r => r.ObjectName).ToList());
        await CheckAsync("Query Store", "ViewerTagBatch", Bat, async tags =>
            (await viewer.GetQueryStoreComparisonAsync(ServerId, start, end, from, to, null, null, ct, tags: tags)).Select(r => r.QueryHash).ToList());
    });
}
