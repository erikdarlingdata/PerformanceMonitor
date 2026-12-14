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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres and never touches another test's
   rows, so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #10008: <c>get_query_trend</c>'s raw-tier read of one <c>query_hash</c> runs with the plain index scan off
/// (<see cref="DarlingTrendReader.QueryHistoryRawScanSettingSql"/>), so each uncompressed chunk reads through a Bitmap Heap
/// Scan. The seed is one TimescaleDB store with the product's hypertables and compression: the window's older day is a
/// compressed chunk among many other servers' segments, its newer day an uncompressed chunk where the statement's few rows
/// sit among thousands of other hashes' rows, so the planner's own choice there is the plain Index Scan.
/// <para>The oracle test reads the same text with and without the setting and asserts the same points and disclosure
/// fields. The plan pin explains the read as the product runs it.</para>
/// </summary>
public sealed class QueryTrendRawBitmapPlanLiveTests
{
    private const int ServerId = -1000801;
    private const string ServerName = "a10008-bitmap";
    private const string Db = "TrendDb";
    private const string QueryHash = "0xQ10008";
    private const int BucketMinutes = 60;

    /* The window's two days: D2 is compressed, D1 is not. Whole days of the live clock (LiveClock.Now, #5608), so the
       one-day chunks split exactly at D1 whatever the hour the test runs, two to three days back, inside the raw tier's four. */
    private static readonly DateTime Now = LiveClock.Now();
    private static readonly DateTime D1 = DateTime.SpecifyKind(Now.Date.AddDays(-1), DateTimeKind.Unspecified);
    private static readonly DateTime D2 = D1.AddDays(-1);
    private static readonly DateTime WindowStart = D2.AddHours(5).AddMinutes(30);
    private static readonly DateTime WindowEnd = D1.AddHours(6);

    [Fact]
    public async Task RawRead_UnderTheBitmapSetting_GivesTheSamePointsAndDisclosure_AsTheStoresOwnPlan()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live query trend plan test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            var oracle = await DarlingTrendReader.ReadQueryHistoryAsync(
                postgres, DarlingTrendReader.QueryHistorySql, ServerId, Db, QueryHash, WindowStart, WindowEnd, BucketMinutes, null, bitmapPlan: false, ct);
            var history = await DarlingTrendReader.GetQueryHistoryAsync(
                postgres, ServerId, Db, QueryHash, WindowStart, WindowEnd, nowUtc: Now, bucketMinutes: BucketMinutes, cancellationToken: ct);

            /* The oracle is the seed's own answer, so a read that lost a row on either side is caught here and not only
               as a difference between the two. */
            Assert.Equal(
                new[] { WindowStart, D2.AddHours(8), D2.AddHours(20), D1.AddHours(1), D1.AddHours(3), WindowEnd },
                oracle.Select(p => p.CollectionTime).ToArray());
            var first = oracle[0];
            Assert.Equal(5, first.DeltaExecutions);
            Assert.Equal(2, first.CollectionCount);
            Assert.Equal(D2.AddHours(5).AddMinutes(40), first.FirstCollectionTime);
            Assert.Equal("0xP1", first.QueryPlanHash);
            var idle = oracle[1];
            Assert.Equal(0, idle.DeltaExecutions);
            Assert.Null(idle.MinDop);
            Assert.Null(idle.MaxDop);
            Assert.Equal("0xP2", idle.QueryPlanHash);
            var twoPlans = oracle[2];
            Assert.Null(twoPlans.QueryPlanHash);
            Assert.Equal(2, twoPlans.PlanCount);
            Assert.Equal(1, twoPlans.MinDop);
            Assert.Equal(6, twoPlans.MaxDop);
            var nullPlan = oracle[3];
            Assert.Null(nullPlan.QueryPlanHash);
            Assert.Equal(0, nullPlan.PlanCount);
            Assert.Equal(7, nullPlan.DeltaExecutions);
            Assert.Equal("0xP1", oracle[4].QueryPlanHash);
            Assert.Equal(11, oracle[5].DeltaExecutions);

            Assert.Equal(oracle, history.Points);
            Assert.Equal("raw", history.Source);
            var (effectiveStart, truncated, olderThanTier) = DurationTrendRouting.DescribeCoverage(
                oracle[0].FirstCollectionTime, WindowStart,
                DurationTrendRouting.TierFloorUtc(RetentionTier.Raw, true, Now));
            Assert.Equal(effectiveStart, history.EffectiveStartUtc);
            Assert.Equal(truncated, history.Truncated);
            Assert.Equal(olderThanTier, history.StartOlderThanTier);
            Assert.Equal(DurationTrendRouting.TierKeepsDays(RetentionTier.Raw, true), history.TierKeepsDays);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task RawRead_AsTheProductRunsIt_IsABitmapHeapScan_AndKeepsTheCompressedChunksSeek()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live query trend plan test.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedAsync(scratch.ConnectionString, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            /* The seed is one where the planner's own choice on the uncompressed chunk is the plain Index Scan, so the
               pin below is about the setting and not about the seed. */
            var storePlan = Scans(await DarlingTrendReader.ExplainRawQueryHistoryAsync(
                postgres, ServerId, Db, QueryHash, WindowStart, WindowEnd, BucketMinutes, bitmapPlan: false, ct));
            Assert.Contains(storePlan, s => s.Node == "Index Scan" && IsRowChunk(s.Relation));

            var plan = await DarlingTrendReader.ExplainRawQueryHistoryAsync(
                postgres, ServerId, Db, QueryHash, WindowStart, WindowEnd, BucketMinutes, cancellationToken: ct);
            var scans = Scans(plan);
            Assert.Contains(scans, s => s.Node == "Bitmap Heap Scan" && IsRowChunk(s.Relation));
            Assert.DoesNotContain(scans, s => s.Node == "Index Scan" && IsRowChunk(s.Relation));
            Assert.DoesNotContain(scans, s => s.Node == "Seq Scan" && IsRowChunk(s.Relation));

            /* The window reaches the compressed chunk, and its compressed table is read through its index, never scanned whole. */
            Assert.Contains(scans, s => IsCompressedTable(s.Relation));
            Assert.DoesNotContain(scans, s => s.Node == "Seq Scan" && IsCompressedTable(s.Relation));
            Assert.Contains(scans, s => s.Node == "Bitmap Index Scan" && IsCompressedTableIndex(s.Index));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /* A chunk's rows live in _hyper_<n>_<m>_chunk. Its compressed table is _hyper_<n>_<m>_chunk_compressed on TimescaleDB
       2.22 and later and compress_hyper_<n>_<m>_chunk before, and each version names the table's indexes after it. */
    private static bool IsRowChunk(string? relation) =>
        relation is not null && relation.StartsWith("_hyper_", StringComparison.Ordinal) && !IsCompressedTable(relation);

    private static bool IsCompressedTable(string? relation) =>
        relation is not null
        && (relation.StartsWith("compress_hyper_", StringComparison.Ordinal) || relation.EndsWith("_chunk_compressed", StringComparison.Ordinal));

    private static bool IsCompressedTableIndex(string? index) =>
        index is not null
        && (index.StartsWith("compress_hyper_", StringComparison.Ordinal) || index.Contains("_chunk_compressed_", StringComparison.Ordinal));

    private sealed record ScanNode(string Node, string? Relation, string? Index);

    /// <summary>Every node of an <c>EXPLAIN (FORMAT JSON)</c> document, with its relation and index where it names them.</summary>
    private static List<ScanNode> Scans(string planJson)
    {
        var nodes = new List<ScanNode>();
        using var doc = JsonDocument.Parse(planJson);
        foreach (var statement in doc.RootElement.EnumerateArray())
        {
            Walk(statement.GetProperty("Plan"));
        }

        return nodes;

        void Walk(JsonElement node)
        {
            nodes.Add(new ScanNode(
                node.GetProperty("Node Type").GetString()!,
                node.TryGetProperty("Relation Name", out var relation) ? relation.GetString() : null,
                node.TryGetProperty("Index Name", out var index) ? index.GetString() : null));
            if (node.TryGetProperty("Plans", out var children))
            {
                foreach (var child in children.EnumerateArray())
                {
                    Walk(child);
                }
            }
        }
    }

    /// <summary>
    /// The store: migrated, TimescaleDB on, the product's hypertables and compression settings. D2 holds the statement's
    /// rows of the compressed day among 500 other servers' segments, then is compressed. D1 holds 24 hourly collections of
    /// 2,000 other hashes, written collection by collection as the collector writes them, among which the statement's rows
    /// of the uncompressed day sit. ANALYZEd last.
    /// </summary>
    private static async Task SeedAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The plan pin needs TimescaleDB: the compressed chunk exists only on a hypertable.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecAsync(connection, ct, TimescaleSupport.EnableCompressionSql("collect.query_stats"));
        /* The index the read seeks is created by the service at start (PgTableTuning.ApplyAsync), not by a migration, so the
           scratch store gets it here, with the tuning pass's own text. */
        await ExecAsync(connection, ct,
            "CREATE INDEX IF NOT EXISTS idx_query_stats_server_hash_time ON collect.query_stats (server_id, query_hash, collection_time DESC)");

        await ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, min_dop, max_dop,
    query_plan_hash, sample_interval_seconds)
SELECT 910080100000000 + s * 1000 + k, $1 + k * interval '3 minutes', $2 - 1 - s, 'other', 'OtherDb', '0xO' || k, '0xOH' || k,
    1, 10, 10, 1, 1, 1, 1, '0xOP', 180
FROM generate_series(0, 499) AS s (s)
CROSS JOIN generate_series(0, 399) AS k (k)", D2, ServerId);

        await ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, min_dop, max_dop,
    query_plan_hash, sample_interval_seconds)
SELECT 910080200000000 + c * 10000 + h, $1 + c * interval '1 hour' + interval '20 minutes', $2, $3, $4, '0xN' || h, '0xNH' || h,
    1, 10, 10, 1, 1, 1, 1, '0xNP', 3600
FROM generate_series(0, 23) AS c (c)
CROSS JOIN generate_series(0, 1999) AS h (h)
ORDER BY c, h", D1, ServerId, ServerName, Db);

        long id = 910080300000000;
        async Task Row(DateTime at, string handle, long executions, int minDop, int maxDop, string? plan) =>
            await ExecAsync(connection, ct, @"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_logical_writes, delta_physical_reads,
    delta_rows, delta_spills, total_logical_reads, min_dop, max_dop, query_plan_hash, sample_interval_seconds)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $8 * 10, $8 * 20, $8 * 3, $8, $8 * 2, $8 * 5, $8 * 7, $8 * 3, $9, $10, $11, 600)",
                id++, at, ServerId, ServerName, Db, QueryHash, handle, executions, minDop, maxDop, (object?)plan ?? DBNull.Value);

        /* On the window's start (outside it), then the partial first bucket. */
        await Row(WindowStart, "0xH1", 1000, 1, 1, "0xP1");
        await Row(D2.AddHours(5).AddMinutes(40), "0xH1", 3, 1, 2, "0xP1");
        await Row(D2.AddHours(5).AddMinutes(50), "0xH2", 2, 2, 4, "0xP1");
        /* A bucket where no row ran. */
        await Row(D2.AddHours(8).AddMinutes(10), "0xH1", 0, 4, 8, "0xP2");
        await Row(D2.AddHours(8).AddMinutes(40), "0xH2", 0, 4, 8, "0xP2");
        /* Two plans in one bucket. */
        await Row(D2.AddHours(20).AddMinutes(15), "0xH1", 5, 1, 2, "0xP1");
        await Row(D2.AddHours(20).AddMinutes(15), "0xH2", 4, 3, 6, "0xP3");
        /* The uncompressed day: a NULL plan hash, a bucket where one row ran beside one that did not, and the window's end. */
        await Row(D1.AddHours(1).AddMinutes(5), "0xH1", 7, 1, 1, null);
        await Row(D1.AddHours(3).AddMinutes(20), "0xH1", 9, 2, 2, "0xP1");
        await Row(D1.AddHours(3).AddMinutes(20), "0xH2", 0, 8, 8, "0xP4");
        await Row(WindowEnd, "0xH1", 11, 1, 1, "0xP1");

        await ExecAsync(connection, ct, @"
SELECT compress_chunk(ch, if_not_compressed => true)
FROM show_chunks('collect.query_stats', older_than => $1::timestamp) AS ch", D1);
        await ExecAsync(connection, ct, "ANALYZE collect.query_stats");
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] args)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 600 };
        foreach (var arg in args)
        {
            command.Parameters.AddWithValue(arg);
        }

        await command.ExecuteNonQueryAsync(ct);
    }
}
