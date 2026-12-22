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
/// Index bloat, column statistics and the extension list show the objects of the newest completed run, not every object
/// the window has a row for (#12636). #1776 own-store: a scratch database.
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

        /* One run alone removes nothing. */
        await RunsAsync(connection, first, "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, ["ix_dropped", "ix_kept"], ["dropped", "kept"], ["appdb", "gonedb"], ct);

        await RunsAsync(connection, second, "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, ["ix_kept"], ["kept"], ["appdb"], ct);

        /* Later runs that failed, skipped a database or enumerated none, with no rows, are not captures. */
        await RunsAsync(connection, now.AddHours(-2), "ERROR", "canceled", ct);
        await RunsAsync(connection, now.AddMinutes(-100), "SUCCESS", "1 of 2 database(s) failed and were skipped", ct);
        await RunsAsync(connection, now.AddMinutes(-90), "SUCCESS", "enumeration yielded 0 items - nothing to collect this cycle", ct);
        await ExpectAsync(postgres, now, ["ix_kept"], ["kept"], ["appdb"], ct);

        /* A clean run that stored nothing found nothing. */
        await RunsAsync(connection, now.AddHours(-1), "SUCCESS", null, ct);
        await ExpectAsync(postgres, now, [], [], [], ct);
    }

    private static async Task ExpectAsync(
        NpgsqlDataSource postgres, DateTime now, string[] indexes, string[] columns, string[] databases, CancellationToken ct)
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
    }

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

    /* One run of each of the three collectors, logged a minute after the time its rows carry. */
    private static async Task RunsAsync(NpgsqlConnection connection, DateTime startedAt, string status, string? note, CancellationToken ct)
    {
        foreach (var collector in new[] { "pg_index_bloat", "pg_column_stats", "pg_extension_availability" })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, 'dropped-objects', $3, $4, 12, $5, $6::text, 0)",
                CollectionIdGenerator.Next(), Server, collector, DarlingMcpTestData.Naive(startedAt.AddMinutes(1)), status, note);
        }
    }
}
