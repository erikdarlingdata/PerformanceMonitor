/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Index bloat, table bloat, column statistics and the extension list show the objects of the newest completed run, not
/// every object the window has a row for (#12636). #1776 own-store: a scratch database.
/// </summary>
[Collection("live-postgres")]
public sealed class PgDroppedObjectsLiveTests
{
    private const int Server = 912636;

    [Fact]
    public async Task ADroppedObjectLeavesTheReads_AndAFailedOrPartialRunRemovesNothing()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the dropped object test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var first = now.AddHours(-4);
        var second = now.AddHours(-3);

        /* The first run finds everything, the second no longer finds the dropped ones. The kept index only has a
           skip label in the second run, so its older answered row still represents it. */
        await IndexAsync(connection, first, "ix_kept", null, ct);
        await IndexAsync(connection, first, "ix_dropped", null, ct);
        await IndexAsync(connection, second, "ix_kept", "locked", ct);
        await ColumnAsync(connection, first, "kept", ct);
        await ColumnAsync(connection, first, "dropped", ct);
        await ColumnAsync(connection, second, "kept", ct);
        await ExtensionAsync(connection, first, "appdb", ct);
        await ExtensionAsync(connection, first, "gonedb", ct);
        await ExtensionAsync(connection, second, "appdb", ct);
        /* The dropped table has the same name as the kept one and is the larger of the two. */
        await TableAsync(connection, first, "public", 2_000_000, ct);
        await TableAsync(connection, first, "gone", 9_000_000, ct);
        await TableAsync(connection, second, "public", 2_000_000, ct);

        /* One run alone removes nothing. */
        await RunsAsync(connection, first, "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, ["ix_dropped", "ix_kept"], ["dropped", "kept"], ["appdb", "gonedb"], ["gone", "public"], ct);

        await RunsAsync(connection, second, "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, ["ix_kept"], ["kept"], ["appdb"], ["public"], ct);

        /* Later runs that failed, skipped a database or enumerated none, with no rows, are not captures. */
        await RunsAsync(connection, now.AddHours(-2), "ERROR", "canceled", ct);
        await RunsAsync(connection, now.AddMinutes(-100), "SUCCESS", "1 of 2 database(s) failed and were skipped", ct);
        await RunsAsync(connection, now.AddMinutes(-90), "SUCCESS", "enumeration yielded 0 items - nothing to collect this cycle", ct);
        await ExpectAsync(postgres, now, ["ix_kept"], ["kept"], ["appdb"], ["public"], ct);

        /* A clean run that stored nothing found nothing. */
        await RunsAsync(connection, now.AddHours(-1), "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, [], [], [], [], ct);
    }

    private static async Task ExpectAsync(
        NpgsqlDataSource postgres, DateTime now, string[] indexes, string[] columns, string[] databases, string[] schemas, CancellationToken ct)
    {
        var start = now.AddHours(-24);

        var bloat = await DarlingPgIndexBloatReader.GetPgIndexBloatAsync(postgres, Server, start, now, 100, cancellationToken: ct);
        Assert.Equal(indexes, bloat.Select(r => r.IndexName!).Order(StringComparer.Ordinal).ToArray());

        var coverage = await DarlingPgIndexBloatReader.GetCoverageEvidenceAsync(postgres, Server, start, now, ct);
        Assert.Equal(indexes.Length, coverage.Sum(g => g.IndexCount));

        var stats = await DarlingPgColumnStatsReader.GetPgColumnStatsAsync(postgres, Server, start, now, 100, ct);
        Assert.Equal(columns, stats.Select(r => r.ColumnName!).Order(StringComparer.Ordinal).ToArray());

        var extensions = await DarlingPgExtensionAvailabilityReader.GetPgExtensionAvailabilityAsync(
            postgres, Server, start, now, 100, cancellationToken: ct);
        Assert.Equal(databases, extensions.Select(r => r.DatabaseName!).Order(StringComparer.Ordinal).ToArray());

        var census = await DarlingPgExtensionAvailabilityReader.GetInstallCensusAsync(postgres, Server, start, now, cancellationToken: ct);
        Assert.Equal(databases.Length, census[0].DatabasesTotal);

        await using var trend = postgres.CreateCommand(PgTargetFactCollector.PgTargetIndexBloatTrendSql);
        foreach (var value in new object[] { Server, DarlingMcpTestData.Naive(start), DarlingMcpTestData.Naive(now), 0L, 0L, 0d, 10, 1 })
        {
            trend.Parameters.AddWithValue(value);
        }

        await using var reader = await trend.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(indexes.Length, Convert.ToInt32(reader.GetValue(reader.GetOrdinal("indexes_seen"))));
        await reader.CloseAsync();

        await ExpectTablesAsync(postgres, now, schemas, ct);
    }

    private static async Task ExpectTablesAsync(NpgsqlDataSource postgres, DateTime now, string[] schemas, CancellationToken ct)
    {
        var start = now.AddHours(-24);

        var tables = await DarlingPgTableBloatReader.GetPgTableBloatAsync(postgres, Server, start, now, 100, ct);
        Assert.Equal(schemas, tables.Select(r => r.SchemaName!).Order(StringComparer.Ordinal).ToArray());

        var totals = await DarlingPgTableBloatReader.GetPgTableBloatTotalsAsync(postgres, Server, start, now, ct);
        Assert.Equal(schemas.Length, totals.TableCount);

        var coverage = await DarlingPgColumnStatsReader.GetCoverageEvidenceAsync(postgres, Server, start, now, ct);
        Assert.Equal(schemas.Length, coverage.CandidateTables);

        await using var trend = postgres.CreateCommand(PgTargetFactCollector.PgTargetTableBloatTrendSql);
        foreach (var value in new object[] { Server, DarlingMcpTestData.Naive(start), DarlingMcpTestData.Naive(now), 0L, 0L, 0d, 10 })
        {
            trend.Parameters.AddWithValue(value);
        }

        await using (var reader = await trend.ExecuteReaderAsync(ct))
        {
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal(schemas.Length, Convert.ToInt32(reader.GetValue(reader.GetOrdinal("tables_seen"))));
        }

        /* The plan read takes a window shorter than the hourly runs and looks back a day before it. */
        await using var witness = postgres.CreateCommand(PgTargetFactCollector.PgTargetSeqScanWitnessSql);
        foreach (var value in new object[]
        {
            Server, DarlingMcpTestData.Naive(now.AddMinutes(-30)), DarlingMcpTestData.Naive(now), 1, new[] { 1L }, new[] { "t" },
        })
        {
            witness.Parameters.AddWithValue(value);
        }

        await using var sizes = await witness.ExecuteReaderAsync(ct);
        Assert.True(await sizes.ReadAsync(ct));
        var heap = sizes.GetOrdinal("heap_bytes");
        long? largest = sizes.IsDBNull(heap) ? null : sizes.GetInt64(heap);
        long? expected = schemas.Length == 0 ? null : schemas.Contains("gone") ? 9_000_000 : 2_000_000;
        Assert.Equal(expected, largest);
    }

    private static Task TableAsync(NpgsqlConnection connection, DateTime at, string schema, long heapBytes, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_table_bloat_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name,
    heap_bytes, heap_pages, live_tuples, bloat_bytes_estimate, estimate_unavailable)
VALUES ($1, $2, $3, 'dropped-objects', 'appdb', $4, 't', $5, 1000, 100, 1000, false)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Server, schema, heapBytes);

    private static Task IndexAsync(NpgsqlConnection connection, DateTime at, string index, string? skipped, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_index_bloat (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_bytes, skipped_reason)
VALUES ($1, $2, $3, 'dropped-objects', 'appdb', 'public', 't', $4, 1000000, $5::text)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Server, index, skipped);

    private static Task ColumnAsync(NpgsqlConnection connection, DateTime at, string column, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_column_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name)
VALUES ($1, $2, $3, 'dropped-objects', 'appdb', 'public', 't', $4)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Server, column);

    private static Task ExtensionAsync(NpgsqlConnection connection, DateTime at, string database, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_extension_availability (collection_id, collection_time, server_id, server_name, database_name, extension_name, state)
VALUES ($1, $2, $3, 'dropped-objects', $4, 'plpgsql', 'installed')",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), Server, database);

    /* One run of each of the four collectors, logged a minute after the time its rows carry. */
    private static async Task RunsAsync(NpgsqlConnection connection, DateTime startedAt, string status, string? note, CancellationToken ct)
    {
        foreach (var collector in new[] { "pg_index_bloat", "pg_column_stats", "pg_extension_availability", "pg_table_bloat_stats" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, 'dropped-objects', $3, $4, 12, $5, $6::text, 0)",
                CollectionIdGenerator.Next(), Server, collector, DarlingMcpTestData.Naive(startedAt.AddMinutes(1)), status, note);
        }
    }
}
