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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so none is [Collection("live-postgres")]. */

/// <summary>
/// #10007, V324: the plan cache daily rollups compress ordered by <c>query_hash</c> then <c>bucket</c>, as the corrected daily Query Store rollup has
/// since V294. A fresh store gets the order from the builder. A store compressed in the bucket order is moved to it by the rung, its compressed chunks
/// keep their layout and read the same rows, and a chunk compressed afterwards carries min/max metadata on <c>query_hash</c>, so a read of one hash
/// can rule most of its batches out.
/// </summary>
public sealed class PlanCacheDailyCompressionOrderRungTests
{
    private const string View = TimescaleSupport.QueryStatsIntervalDailyView;
    private const string LegacyView = TimescaleSupport.QueryStatsDailyView;

    /* #10226: the plan cache daily the builder compresses. The interval daily is frozen, so a fresh store gives it no compression, and the rung's
       own two dailies are put into the bucket order below by hand, as a store from before V324 has them. */
    private const string IoView = TimescaleSupport.QueryStatsIoDailyView;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static PgMigrations.Migration Rung => PgMigrations.Scripts.Single(m => m.Version == PlanCacheDailyCompressionOrder.Version);

    private static string OrderSql(string view) => @"
SELECT string_agg(cs.attname || CASE WHEN cs.orderby_asc THEN ' ASC' ELSE ' DESC' END, ', ' ORDER BY cs.orderby_column_index)
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.compression_settings AS cs
    ON cs.hypertable_schema = ca.materialization_hypertable_schema
   AND cs.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect'
  AND ca.view_name = '" + view + @"'
  AND cs.orderby_column_index IS NOT NULL";

    private static string HistorySql(string view) =>
        "SELECT count(*) FROM collect.aggregate_compression_order_history WHERE view_name = '" + view + "' AND compress_orderby = '" + PlanCacheDailyCompressionOrder.OrderBy + "' AND outcome = 'applied'";

    private const string SentinelSql = "SELECT count(*) FROM pg_class WHERE relkind = 'i' AND relname = '" + PlanCacheDailyCompressionOrder.SentinelIndex + "'";

    /* The hash a read looks for, as hex. It is on both servers and sorts in the middle of the hashes the seed writes. */
    private const string Hash = "7e6f6c4b2f0e4d6e8f1a2b3c4d5e6f70";

    [Fact]
    public async Task AStoreCompressedInTheBucketOrder_IsMovedToTheHashOrder_ReadsTheSameRows_AndChunksCompressedAfterwardsLetAOneHashReadSkipBatches()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V324 live pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            /* The ladder runs before the aggregates exist, so the rung finds nothing to move and records nothing. */
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "V324 moves a continuous aggregate's order, which needs TimescaleDB.");
            Assert.Equal(1L, await ScalarAsync(connection, SentinelSql, ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.aggregate_compression_order_history WHERE view_name IN ('{View}', '{LegacyView}')", ct));

            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

            /* A fresh store gets the hash order from the builder on the live plan cache daily. The store under test is then put back to what a
               store from before V324 has: both of the rung's plan cache dailies compressed in the bucket order. */
            var fresh = (string?)await ScalarAsync(connection, OrderSql(IoView), ct);
            Assert.Equal("query_hash ASC, bucket DESC", fresh);
            Assert.Equal("bucket DESC", (string?)await ScalarAsync(connection, OrderSql(TimescaleSupport.ProcedureStatsIoDailyView), ct));
            foreach (var view in new[] { View, LegacyView })
            {
                await ExecAsync(connection,
                    $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = '{TimescaleSupport.AggregateCompressionSegmentBy}', timescaledb.compress_orderby = 'bucket DESC')", ct);
                Assert.Equal("bucket DESC", (string?)await ScalarAsync(connection, OrderSql(view), ct));
            }

            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, View, ct);
            Assert.NotNull(materialization);
            var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
            var seed = await SeedSqlAsync(connection, materialization.Value.Schema, materialization.Value.Name, relation, ct);

            await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-20), ct);
            await CompressAllAsync(connection, relation, ct);
            var oldChunks = await CompressedChunksAsync(connection, ct);
            Assert.NotEmpty(oldChunks);
            var rowsBefore = await FingerprintAsync(connection, relation, ct);
            var hash = await HashValueAsync(connection, relation, ct);
            Assert.NotNull(hash);
            var hashBefore = await OneHashReadAsync(connection, relation, hash, ct);
            Assert.Equal(600L, hashBefore.Rows);

            await RunRungAsync(connection, ct);

            Assert.Equal(fresh, (string?)await ScalarAsync(connection, OrderSql(View), ct));
            Assert.Equal(fresh, (string?)await ScalarAsync(connection, OrderSql(LegacyView), ct));
            Assert.Equal(1L, await ScalarAsync(connection, HistorySql(View), ct));
            Assert.Equal(1L, await ScalarAsync(connection, HistorySql(LegacyView), ct));

            /* The rung is catalog-only: a chunk compressed before it keeps its bucket layout and reads the same rows. */
            Assert.Equal(oldChunks, await CompressedChunksAsync(connection, ct));
            Assert.Equal(rowsBefore, await FingerprintAsync(connection, relation, ct));
            Assert.Equal(hashBefore, await OneHashReadAsync(connection, relation, hash, ct));
            foreach (var chunk in oldChunks)
            {
                var (total, candidates) = await BatchesForHashAsync(connection, chunk, firstOrderIsHash: false, hash, ct);
                Assert.True(total > 1, "the seed has to fill more than one batch per segment");
                Assert.Equal(total, candidates);
            }

            /* The same chunks recompressed in the new order read the same rows, and a one-hash read can rule most of their batches out. */
            Assert.True((long)(await ScalarAsync(connection,
                $"SELECT count(decompress_chunk(c, if_compressed => true)) FROM show_chunks('{relation}'::regclass) AS c", ct))! > 0);
            await CompressAllAsync(connection, relation, ct);
            Assert.Equal(rowsBefore, await FingerprintAsync(connection, relation, ct));
            Assert.Equal(hashBefore, await OneHashReadAsync(connection, relation, hash, ct));
            var newChunks = await CompressedChunksAsync(connection, ct);
            Assert.NotEmpty(newChunks);
            foreach (var chunk in newChunks)
            {
                var (total, candidates) = await BatchesForHashAsync(connection, chunk, firstOrderIsHash: true, hash, ct);
                Assert.True(total > 1, "the seed has to fill more than one batch per segment");
                Assert.InRange(candidates, 1, total / 2);
            }

            /* Re-run (a rewound journal): the same order, a second applied row for each rollup, and nothing refused. */
            await RunRungAsync(connection, ct);
            Assert.Equal(fresh, (string?)await ScalarAsync(connection, OrderSql(View), ct));
            Assert.Equal(2L, await ScalarAsync(connection, HistorySql(View), ct));
            Assert.Equal(2L, await ScalarAsync(connection, HistorySql(LegacyView), ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.aggregate_compression_order_history WHERE outcome <> 'applied'", ct));
            Assert.Equal(rowsBefore, await FingerprintAsync(connection, relation, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task OnPlainPostgres_TheRungMakesTheHistoryIndex_AndRecordsNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V324 live pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));
            Assert.Equal(1L, await ScalarAsync(connection, SentinelSql, ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.aggregate_compression_order_history", ct));

            /* A store from before the rung has no index, and the rung gives it one without recording anything. */
            await ExecAsync(connection, "DROP INDEX collect." + PlanCacheDailyCompressionOrder.SentinelIndex, ct);
            Assert.Equal(0L, await ScalarAsync(connection, SentinelSql, ct));
            await RunRungAsync(connection, ct);
            Assert.Equal(1L, await ScalarAsync(connection, SentinelSql, ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.aggregate_compression_order_history", ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* 30,000 rows over three days, 100 hashes, two servers: 5,000 rows per segment per day, so a chunk that holds the days has several batches per
       segment. The INSERT names every column of the materialization, so it follows the rollup's shape: the grouping columns by name, the hashes by
       their type, every number 1 and anything else NULL. */
    private static async Task<string> SeedSqlAsync(NpgsqlConnection connection, string schema, string name, string relation, CancellationToken ct)
    {
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(schema);
            command.Parameters.AddWithValue(name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetString(0);
                var type = reader.GetString(1);
                columns.Add("\"" + column + "\"");
                values.Add(column switch
                {
                    "server_id" => "1 + g % 2",
                    "server_name" => "'orderby-10007-' || (1 + g % 2)",
                    "database_name" => "'db'",
                    "bucket" => "$1::timestamp + make_interval(days => g / 10000)",
                    "query_hash" => Hex(type, "CASE WHEN g % 100 < 2 THEN $2 ELSE md5((g % 100)::text) END"),
                    "sql_handle" => Hex(type, "md5('handle' || (g % 100)::text)"),
                    _ when type is "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                    _ => "NULL",
                });
            }
        }

        Assert.Contains("\"query_hash\"", columns);
        return $"INSERT INTO {relation} ({string.Join(", ", columns)}) SELECT {string.Join(", ", values)} FROM generate_series(0, 29999) AS g";

        static string Hex(string type, string hex) => type == "bytea" ? $"decode({hex}, 'hex')" : hex;
    }

    private static async Task ExecSeedAsync(NpgsqlConnection connection, string sql, DateTime firstDay, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        seed.Parameters.AddWithValue(firstDay);
        seed.Parameters.AddWithValue(Hash);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task CompressAllAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
        => Assert.True((long)(await ScalarAsync(connection,
            $"SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('{relation}'::regclass) AS c", ct))! > 0);

    /* Every row of the rollup, in one digest. */
    private static async Task<string?> FingerprintAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
        => (string?)await ScalarAsync(connection, $"SELECT count(*)::text || ':' || md5(string_agg(t::text, '|' ORDER BY t::text)) FROM {relation} AS t", ct);

    /* The hash as the rollup stores it, so a comparison with it reads the column's own type. */
    private static async Task<object> HashValueAsync(NpgsqlConnection connection, string relation, CancellationToken ct)
        => (await ScalarAsync(connection, $"SELECT query_hash FROM {relation} WHERE query_hash::text LIKE '%{Hash}%' LIMIT 1", ct))!;

    /* The read the mid arm makes: one hash's rows and their sum, found through the compressed batches. */
    private static async Task<(long Rows, string? Sum)> OneHashReadAsync(NpgsqlConnection connection, string relation, object hash, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT count(*), sum(sample_count)::text FROM {relation} WHERE query_hash = $1", connection) { CommandTimeout = 120 };
        command.Parameters.Add(new NpgsqlParameter { Value = hash });
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.IsDBNull(1) ? null : reader.GetString(1));
    }

    /* The compressed chunk relations in the store, found by the batch row count column every compressed chunk table carries. The catalog's own
       chunk to compressed-chunk link changed shape in TimescaleDB 2.29, and the only chunks this scratch store compresses are the ones the test seeds. */
    private static async Task<List<string>> CompressedChunksAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var chunks = new List<string>();
        await using var command = new NpgsqlCommand(@"
SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_attribute AS a
JOIN pg_class AS c ON c.oid = a.attrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
WHERE a.attname = '_ts_meta_count' AND NOT a.attisdropped AND c.relkind = 'r'
ORDER BY c.oid", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            chunks.Add(reader.GetString(0));
        }

        return chunks;
    }

    /* How many batches the chunk holds, and how many of them a read of one hash cannot rule out from batch min/max metadata. A chunk with no min/max
       metadata on query_hash rules none out. The metadata column is named by the order's position on older TimescaleDB releases and by the column
       on newer ones, so both are looked up. */
    private static async Task<(long Total, long Candidates)> BatchesForHashAsync(NpgsqlConnection connection, string chunk, bool firstOrderIsHash, object hash, CancellationToken ct)
    {
        var total = (long)(await ScalarAsync(connection, $"SELECT count(*) FROM {chunk}", ct))!;
        string? min = null;
        string? max = null;
        var names = new List<string>();
        await using (var attributes = new NpgsqlCommand(
            "SELECT attname FROM pg_attribute WHERE attrelid = $1::regclass AND NOT attisdropped AND attname IN ('_ts_meta_v2_min_query_hash', '_ts_meta_v2_max_query_hash', '_ts_meta_min_1', '_ts_meta_max_1')", connection))
        {
            attributes.Parameters.AddWithValue(chunk);
            await using var reader = await attributes.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                names.Add(reader.GetString(0));
            }
        }

        if (names.Contains("_ts_meta_v2_min_query_hash") && names.Contains("_ts_meta_v2_max_query_hash"))
        {
            min = "_ts_meta_v2_min_query_hash";
            max = "_ts_meta_v2_max_query_hash";
        }
        else if (firstOrderIsHash && names.Contains("_ts_meta_min_1") && names.Contains("_ts_meta_max_1"))
        {
            min = "_ts_meta_min_1";
            max = "_ts_meta_max_1";
        }

        if (min is null || max is null)
        {
            return (total, total);
        }

        await using var candidates = new NpgsqlCommand($"SELECT count(*) FROM {chunk} WHERE {min} <= $1 AND {max} >= $1", connection);
        candidates.Parameters.Add(new NpgsqlParameter { Value = hash });
        return (total, (long)(await candidates.ExecuteScalarAsync(ct))!);
    }

    /* SET LOCAL needs a transaction, as the migration runner gives each rung. */
    private static async Task RunRungAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using var command = new NpgsqlCommand(Rung.Sql, connection, transaction) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return await command.ExecuteScalarAsync(ct);
    }
}
