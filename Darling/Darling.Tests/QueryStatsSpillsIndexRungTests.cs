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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so none shares a table with another class. */

/// <summary>
/// Darling rung V348 (#11050): <c>idx_query_stats_spills</c> on <c>collect.query_stats</c>, the partial covering index that holds only the rows
/// that spilled. The facts read the index's keys, INCLUDE columns and predicate from <c>pg_index</c> on a fresh store, a store one rung short and a
/// store without TimescaleDB, and check that the plan_risk spills read (<see cref="DarlingHeadroomReader.PlanRiskSpillsSql"/>) reads it on an
/// uncompressed chunk and returns the rows a run with no index scan returns.
/// </summary>
public sealed class QueryStatsSpillsIndexRungTests
{
    private const int RungVersion = 348;
    private const int ServerId = -1105001;
    private const string ServerName = "SPILLS-INDEX-SRV";
    private const int Hashes = 8;
    private const int RowsPerHash = 2880;

    private static readonly string[] Keys = ["server_id", "query_hash", "collection_time"];
    private static readonly string[] Included = ["delta_spills", "delta_execution_count"];
    private const string Predicate = "((delta_spills > 0) AND (delta_execution_count > 0))";

    private static string RequireLivePostgres()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live V348 tests (each mints its own scratch database).");
        return cs!;
    }

    [Fact]
    public void TheRungIsRegisteredAtItsVersion_UnderItsOwnCommandTimeout()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == RungVersion);
        Assert.Equal("query-stats-spills-index", rung.Name);
        Assert.Equal(QueryStatsSpillsIndex.MigrationSql, rung.Sql);
        Assert.Equal(PgMigrations.V348CommandTimeoutSeconds, PgMigrations.RungCommandTimeoutSeconds(RungVersion, PgMigrations.MigrationCommandTimeoutSeconds));
    }

    /// <summary>A fresh store has the index with its keys, INCLUDE columns and predicate.</summary>
    [Fact]
    public async Task AFreshStore_HasTheIndex_WithItsKeysIncludeColumnsAndPredicate()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await AssertTheIndexAsync(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store at V347 holding query_stats rows: the climb applies only V348 and builds the index, and the rung run again keeps the same index.</summary>
    [Fact]
    public async Task AStoreAt347_ClimbsToTheIndex_AndTheRungRunAgainChangesNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, RungVersion - 1, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM darling_schema_version WHERE version >= {RungVersion}");
            Assert.Null(await IndexOidAsync(connection, ct));
            await SeedAsync(connection, ct);

            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= RungVersion), await PgMigrations.MigrateAsync(connection, ct));
            await AssertTheIndexAsync(connection, ct);
            var built = await IndexOidAsync(connection, ct);

            await RunRungAsync(connection, ct);
            Assert.Equal(built, await IndexOidAsync(connection, ct));
            await AssertTheIndexAsync(connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store without TimescaleDB gets the index from the ladder, and the rung builds it again over the plain table's rows.</summary>
    [Fact]
    public async Task APlainPostgresStore_GetsTheIndex_AndTheRungBuildsItOverThePlainTable()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'", ct));
            await AssertTheIndexAsync(connection, ct);

            await DarlingMcpTestData.ExecAsync(connection, ct, $"DROP INDEX collect.{QueryStatsSpillsIndex.IndexName}");
            Assert.Null(await IndexOidAsync(connection, ct));
            await SeedAsync(connection, ct);
            await RunRungAsync(connection, ct);
            await AssertTheIndexAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");

            var (indexed, indexedRows) = await ReadSpillsAsync(connection, forceNoIndex: false, ct);
            var (_, plainRows) = await ReadSpillsAsync(connection, forceNoIndex: true, ct);
            Assert.True(indexed, "the spills read on the plain table does not read " + QueryStatsSpillsIndex.IndexName);
            Assert.Equal(ExpectedRows(), indexedRows);
            Assert.Equal(plainRows, indexedRows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// On a hypertable whose rows sit in uncompressed chunks, the spills read scans the index on a chunk, and returns the rows a second session
    /// returns with index and bitmap scans off.
    /// </summary>
    [Fact]
    public async Task OnAnUncompressedChunk_TheSpillsReadScansTheIndex_AndReturnsTheRowsOfARunWithNoIndexScan()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The chunk read needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            Assert.Equal(1L, await ScalarAsync(connection,
                "SELECT count(*) FROM timescaledb_information.hypertables WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats'", ct));

            await SeedAsync(connection, ct);
            Assert.Equal(0L, await ScalarAsync(connection,
                "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND is_compressed", ct));
            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");

            var (indexed, indexedRows) = await ReadSpillsAsync(connection, forceNoIndex: false, ct);
            Assert.True(indexed, "the spills read does not scan " + QueryStatsSpillsIndex.IndexName + " on an uncompressed chunk");

            await using var second = new NpgsqlConnection(scratch.ConnectionString);
            await second.OpenAsync(ct);
            var (secondIndexed, scanRows) = await ReadSpillsAsync(second, forceNoIndex: true, ct);
            Assert.False(secondIndexed, "the run with index and bitmap scans off still reads the index");

            Assert.Equal(ExpectedRows(), indexedRows);
            Assert.Equal(scanRows, indexedRows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The upgrade a TimescaleDB store takes: the rung runs over a hypertable at V347 that already holds rows in one-day chunks, the oldest of them
    /// compressed. The parent gets the index, every uncompressed chunk gets its own from the parent's, and the spills read over both kinds of chunk
    /// returns the worked-out rows, the same rows a run with index and bitmap scans off returns.
    /// </summary>
    [Fact]
    public async Task AHypertableAt347WithACompressedChunk_ClimbsToTheIndex_OnTheParentAndEveryUncompressedChunk()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The hypertable climb needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, RungVersion - 1, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM darling_schema_version WHERE version >= {RungVersion}");
            Assert.Null(await IndexOidAsync(connection, ct));

            await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT set_chunk_time_interval('collect.query_stats', INTERVAL '1 day')");
            await SeedAsync(connection, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "ALTER TABLE collect.query_stats SET (timescaledb.compress, timescaledb.compress_segmentby = 'server_id')");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"SELECT compress_chunk(format('%I.%I', chunk_schema, chunk_name)::regclass, if_not_compressed => true)
                  FROM timescaledb_information.chunks
                  WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats'
                  ORDER BY range_start
                  LIMIT 1");
            Assert.Equal(1L, await ScalarAsync(connection,
                "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND is_compressed", ct));
            Assert.True((long)(await ScalarAsync(connection,
                "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_schema = 'collect' AND hypertable_name = 'query_stats' AND NOT is_compressed", ct))! >= 1,
                "the seed left no uncompressed chunk");

            Assert.Equal(PgMigrations.Scripts.Count(m => m.Version >= RungVersion), await PgMigrations.MigrateAsync(connection, ct));
            await AssertTheIndexAsync(connection, ct);
            Assert.Equal(0L, await ScalarAsync(connection,
                @"SELECT count(*)
                  FROM timescaledb_information.chunks AS ch
                  WHERE ch.hypertable_schema = 'collect'
                  AND   ch.hypertable_name = 'query_stats'
                  AND   NOT ch.is_compressed
                  AND   NOT EXISTS
                        (
                            SELECT 1
                            FROM pg_index AS i
                            JOIN pg_class AS ic ON ic.oid = i.indexrelid
                            WHERE i.indrelid = format('%I.%I', ch.chunk_schema, ch.chunk_name)::regclass
                            AND   ic.relname LIKE '%" + QueryStatsSpillsIndex.IndexName + @"'
                            AND   pg_get_expr(i.indpred, i.indrelid) = '" + Predicate + @"'
                        )", ct));

            await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_stats");
            var (indexed, indexedRows) = await ReadSpillsAsync(connection, forceNoIndex: false, ct);
            Assert.True(indexed, "the spills read beside a compressed chunk does not scan " + QueryStatsSpillsIndex.IndexName);
            var (scanIndexed, scanRows) = await ReadSpillsAsync(connection, forceNoIndex: true, ct);
            Assert.False(scanIndexed, "the run with index and bitmap scans off still reads the index");
            Assert.Equal(ExpectedRows(), indexedRows);
            Assert.Equal(scanRows, indexedRows);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static DateTime s_end;

    /* The window the read asks for: the two seeded days, open at the start and closed at the end. */
    private static DateTime WindowEnd => s_end;

    private static DateTime WindowStart => s_end.AddDays(-2);

    /// <summary>
    /// One row a minute for two days for each of <see cref="Hashes"/> hashes. Hashes 0 to 3 spill on every 40th row (a spill count of 1 plus the
    /// row's minute mod 5), and one row in 100 of every hash ran no execution, spilling or not. Hashes 4 to 7 never spill.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var now = LiveClock.Now();
        s_end = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-1);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                  delta_worker_time, delta_elapsed_time, delta_execution_count, delta_spills, sample_interval_seconds)
              SELECT $1 + h * 100000 + g,
                     $2 - make_interval(mins => g),
                     $3, $4, 'db',
                     '0xSPILL' || h, '0xSQL' || h,
                     1000, 1000,
                     CASE WHEN g % 100 = 7 THEN 0 ELSE 3 END,
                     CASE WHEN h < 4 AND g % 40 = 7 THEN 1 + (g % 5) ELSE 0 END,
                     60
              FROM generate_series(0, $5 - 1) AS h
              CROSS JOIN generate_series(0, $6 - 1) AS g",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(s_end), ServerId, ServerName, Hashes, RowsPerHash);
    }

    /// <summary>What the read returns for hashes 0 to 5 over the window, worked out from <see cref="SeedAsync"/>'s rule.</summary>
    private static List<(string Hash, long Spills, long Executions, DateTime Last)> ExpectedRows()
    {
        var rows = new List<(string, long, long, DateTime)>();
        for (int h = 0; h < 4; h++)
        {
            long spills = 0, executions = 0;
            DateTime? last = null;
            for (int g = 0; g < RowsPerHash; g++)
            {
                var at = s_end.AddMinutes(-g);
                if (at <= WindowStart || at > WindowEnd || g % 40 != 7 || g % 100 == 7)
                {
                    continue;
                }

                spills += 1 + (g % 5);
                executions += 3;
                last = last is { } l && l > at ? l : at;
            }

            rows.Add(("0xSPILL" + h, spills, executions, last!.Value));
        }

        return rows;
    }

    private static async Task<(bool ReadsTheIndex, List<(string Hash, long Spills, long Executions, DateTime Last)> Rows)> ReadSpillsAsync(
        NpgsqlConnection connection, bool forceNoIndex, CancellationToken ct)
    {
        await using var tx = await connection.BeginTransactionAsync(ct);
        if (forceNoIndex)
        {
            await using var off = new NpgsqlCommand("SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;", connection, tx);
            await off.ExecuteNonQueryAsync(ct);
        }

        bool readsTheIndex;
        await using (var explain = SpillsCommand(connection, tx, "EXPLAIN (FORMAT JSON) "))
        {
            using var doc = JsonDocument.Parse((string)(await explain.ExecuteScalarAsync(ct))!);
            readsTheIndex = Nodes(doc.RootElement[0].GetProperty("Plan")).Any(n =>
                n.TryGetProperty("Index Name", out var index) && index.GetString()!.Contains(QueryStatsSpillsIndex.IndexName, StringComparison.Ordinal));
        }

        var rows = new List<(string, long, long, DateTime)>();
        await using (var read = SpillsCommand(connection, tx, ""))
        await using (var reader = await read.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetString(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetDateTime(3)));
            }
        }

        await tx.RollbackAsync(ct);
        return (readsTheIndex, rows.OrderBy(r => r.Item1, StringComparer.Ordinal).ToList());
    }

    private static NpgsqlCommand SpillsCommand(NpgsqlConnection connection, NpgsqlTransaction tx, string prefix)
    {
        var command = new NpgsqlCommand(prefix + DarlingHeadroomReader.PlanRiskSpillsSql, connection, tx);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(NpgsqlDbType.Array | NpgsqlDbType.Text, Enumerable.Range(0, 6).Select(h => "0xSPILL" + h).ToArray());
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(WindowStart));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DarlingMcpTestData.Naive(WindowEnd));
        return command;
    }

    private static IEnumerable<JsonElement> Nodes(JsonElement node)
    {
        yield return node;
        if (node.TryGetProperty("Plans", out var children))
        {
            foreach (var child in children.EnumerateArray())
            {
                foreach (var n in Nodes(child))
                {
                    yield return n;
                }
            }
        }
    }

    /// <summary>The index's key columns, INCLUDE columns and predicate, read from <c>pg_index</c>.</summary>
    private static async Task AssertTheIndexAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        const string sql = @"
SELECT array_agg(a.attname::text ORDER BY k.ord) FILTER (WHERE k.ord <= i.indnkeyatts),
       array_agg(a.attname::text ORDER BY k.ord) FILTER (WHERE k.ord > i.indnkeyatts),
       pg_get_expr(i.indpred, i.indrelid),
       (SELECT tn.nspname || '.' || tc.relname FROM pg_class AS tc JOIN pg_namespace AS tn ON tn.oid = tc.relnamespace WHERE tc.oid = i.indrelid)
FROM pg_index AS i
JOIN pg_class AS c ON c.oid = i.indexrelid
JOIN pg_namespace AS n ON n.oid = c.relnamespace
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute AS a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE n.nspname = 'collect'
AND   c.relname = $1
GROUP BY i.indnkeyatts, i.indpred, i.indrelid";
        await using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(QueryStatsSpillsIndex.IndexName);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "the store has no " + QueryStatsSpillsIndex.IndexName);
        Assert.Equal(Keys, reader.GetFieldValue<string[]>(0));
        Assert.Equal(Included, reader.GetFieldValue<string[]>(1));
        Assert.Equal(Predicate, reader.GetString(2));
        Assert.Equal("collect.query_stats", reader.GetString(3));
    }

    private static async Task RunRungAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var tx = await connection.BeginTransactionAsync(ct);
        await using (var command = new NpgsqlCommand(QueryStatsSpillsIndex.MigrationSql, connection, tx))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);
    }

    private static async Task<uint?> IndexOidAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'collect' AND c.relkind = 'i' AND c.relname = $1", connection);
        command.Parameters.AddWithValue(QueryStatsSpillsIndex.IndexName);
        return await command.ExecuteScalarAsync(ct) is uint oid ? oid : null;
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
