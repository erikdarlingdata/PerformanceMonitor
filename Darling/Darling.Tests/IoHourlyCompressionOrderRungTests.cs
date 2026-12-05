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
/// #10415, V337: the query io hourly compresses ordered by <c>query_hash</c> then <c>bucket</c>, as the plan cache dailies have since V324. A fresh store
/// gets the order from the ensure. A store compressed in the bucket order is moved to it by the rung, which writes an <c>applied</c> history row, so the
/// recompress drain's candidate read lists the io hourly's old chunks, and one drain pass rewrites them in the new order with every row kept.
/// </summary>
public sealed class IoHourlyCompressionOrderRungTests
{
    private const string View = TimescaleSupport.QueryStatsIoHourlyView;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static PgMigrations.Migration Rung => PgMigrations.Scripts.Single(m => m.Version == IoHourlyCompressionOrder.Version);

    private const string Hash = "7e6f6c4b2f0e4d6e8f1a2b3c4d5e6f70";

    private const string SentinelSql = "SELECT count(*) FROM pg_class WHERE relkind = 'i' AND relname = '" + IoHourlyCompressionOrder.SentinelIndex + "'";

    private static string HistorySql(string outcomeFilter) =>
        "SELECT count(*) FROM collect.aggregate_compression_order_history WHERE view_name = '" + View + "' AND compress_orderby = '" + IoHourlyCompressionOrder.OrderBy + "' AND " + outcomeFilter;

    [Fact]
    public async Task AFreshStoresEnsure_GivesTheIoHourlyTheHashOrder_AndOtherHourliesKeepTheBucketOrder()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V337 live pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "V337 moves a continuous aggregate's order, which needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

            Assert.Equal("query_hash ASC, bucket DESC", await HypertableOrderAsync(connection, View, ct));
            Assert.Equal("bucket DESC", await HypertableOrderAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, ct));
            Assert.Equal("bucket DESC", await HypertableOrderAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnIoHourlyCompressedInTheBucketOrder_IsMovedByTheRung_TheDrainFindsItsChunks_AndOnePassRewritesThemInTheNewOrderWithEveryRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V337 live pins (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "V337 moves a continuous aggregate's order, which needs TimescaleDB.");
            Assert.Equal(1L, await ScalarAsync(connection, SentinelSql, ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.aggregate_compression_order_history", ct));

            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
            await ExecAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

            /* The store under test is put back to what a store from before V337 has: the io hourly compressed in the bucket order, with no history row. */
            await ExecAsync(connection, AlterSql(View, "bucket DESC"), ct);
            Assert.Equal("bucket DESC", await HypertableOrderAsync(connection, View, ct));

            var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, View, ct);
            Assert.NotNull(materialization);
            var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
            var seed = await SeedSqlAsync(connection, materialization.Value.Schema, materialization.Value.Name, relation, ct);

            /* Three daily buckets in each of two seeds, a month apart, so the io hourly holds more than one chunk. */
            await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-20), ct);
            await ExecSeedAsync(connection, seed, LiveClock.Now().Date.AddDays(-50), ct);
            await CompressAllAsync(connection, relation, ct);

            var oldChunks = await ChunkSettingsAsync(connection, View, ct);
            Assert.True(oldChunks.Count >= 2, "the seed has to fill more than one chunk");
            Assert.Empty((await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates);

            await ExecAsync(connection, $"CREATE TEMP TABLE snapshot_io AS SELECT * FROM {relation}", ct);

            await RunRungAsync(connection, ct);

            /* The rung moves the order and writes one applied row. It rewrites no chunk. */
            Assert.Equal("query_hash ASC, bucket DESC", await HypertableOrderAsync(connection, View, ct));
            Assert.Equal(1L, await ScalarAsync(connection, HistorySql("outcome = 'applied'"), ct));
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM collect.aggregate_compression_order_history WHERE outcome <> 'applied'", ct));
            Assert.Equal(oldChunks, await ChunkSettingsAsync(connection, View, ct));

            /* The drain's candidate read lists every old chunk of the io hourly, and nothing else. */
            var candidates = (await TimescaleSupport.ReadAggregateRecompressCandidatesAsync(connection, null, TimescaleSupport.AggregateRecompressReachDays, ct)).Candidates;
            Assert.Equal(
                oldChunks.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal),
                candidates.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal));

            var drain = new PerfmonRegroupDrain(
                async token =>
                {
                    var drainConnection = new NpgsqlConnection(scratch.ConnectionString);
                    await drainConnection.OpenAsync(token);
                    return drainConnection;
                },
                new CapturingTestLogger(), TimescaleSupport.PerfmonRegroupReachDays, TimeSpan.Zero,
                (_, _) => Task.CompletedTask);
            var pass = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(oldChunks.Count, pass.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, pass.End);

            /* Every chunk carries the hypertable's settings now, the order has the hash first, and the rows are the rows from before, both ways. */
            var wanted = await HypertableSettingsAsync(connection, View, ct);
            Assert.Contains("query_hash", wanted, StringComparison.Ordinal);
            var newChunks = await ChunkSettingsAsync(connection, View, ct);
            Assert.Equal(oldChunks.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal), newChunks.Select(c => c.Chunk).OrderBy(c => c, StringComparer.Ordinal));
            Assert.All(newChunks, chunk => Assert.Equal(wanted, chunk.Settings));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM {relation} EXCEPT ALL SELECT * FROM snapshot_io) AS x", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT * FROM snapshot_io EXCEPT ALL SELECT * FROM {relation}) AS x", ct));

            /* A second pass has nothing left. */
            var second = await drain.RunAggregatesDetailedAsync(ct);
            Assert.Equal(0, second.Done);
            Assert.Equal(PerfmonRegroupRunEnd.NothingLeft, second.End);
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
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V337 live pins (each mints its own scratch database).");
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
            await ExecAsync(connection, "DROP INDEX collect." + IoHourlyCompressionOrder.SentinelIndex, ct);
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

    private static string AlterSql(string view, string orderBy)
        => $"ALTER MATERIALIZED VIEW collect.{view} SET (timescaledb.compress, timescaledb.compress_segmentby = '{TimescaleSupport.AggregateCompressionSegmentBy}', timescaledb.compress_orderby = '{orderBy}')";

    /* The hypertable's order columns as the catalog spells them: "query_hash ASC, bucket DESC". */
    private static async Task<string?> HypertableOrderAsync(NpgsqlConnection connection, string view, CancellationToken ct)
        => (string?)await ScalarAsync(connection, @"
SELECT string_agg(cs.attname || CASE WHEN cs.orderby_asc THEN ' ASC' ELSE ' DESC' END, ', ' ORDER BY cs.orderby_column_index)
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.compression_settings AS cs
    ON cs.hypertable_schema = ca.materialization_hypertable_schema
   AND cs.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect'
  AND ca.view_name = '" + view + @"'
  AND cs.orderby_column_index IS NOT NULL", ct);

    /* Each compressed chunk's own settings, as the catalog spells them. */
    private static async Task<List<(string Chunk, string Settings)>> ChunkSettingsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var rows = new List<(string, string)>();
        await using var command = new NpgsqlCommand(@"
SELECT format('%I.%I', c.chunk_schema, c.chunk_name), coalesce(s.segmentby, '') || '|' || coalesce(s.orderby, '')
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON c.hypertable_schema = ca.materialization_hypertable_schema AND c.hypertable_name = ca.materialization_hypertable_name
LEFT JOIN timescaledb_information.chunk_compression_settings AS s
  ON s.chunk = to_regclass(format('%I.%I', c.chunk_schema, c.chunk_name))
WHERE ca.view_schema = 'collect' AND ca.view_name = $1 AND c.is_compressed
ORDER BY 1", connection);
        command.Parameters.AddWithValue(view);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.GetString(1)));
        }

        return rows;
    }

    private static async Task<string> HypertableSettingsAsync(NpgsqlConnection connection, string view, CancellationToken ct)
        => (string)(await ScalarAsync(connection, @"
SELECT coalesce(hs.segmentby, '') || '|' || coalesce(hs.orderby, '')
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.hypertable_compression_settings AS hs
  ON hs.hypertable = to_regclass(format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name))
WHERE ca.view_schema = 'collect' AND ca.view_name = '" + view + "'", ct))!;

    /* 30,000 rows over three days, 100 hashes, two servers. The INSERT names every column of the materialization, so it follows the rollup's shape:
       the grouping columns by name, the hashes by their type, every number 1 and anything else NULL. */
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
                    "server_name" => "'io-hourly-10415-' || (1 + g % 2)",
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
