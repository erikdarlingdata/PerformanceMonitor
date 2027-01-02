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
using Xunit;

namespace Darling.Tests;

/// <summary>The rows the index usage collector returns (#14673), from a throwaway database.</summary>
[Collection("live-postgres")]
public sealed class PgIndexUsageStatsRowsLiveTests
{
    [Fact]
    public async Task AnIndex_IsReturned_FromTheSizeFloorUp_AndAtAnySizeWhenInvalid()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecuteAsync(connection, """
            CREATE TABLE public.orders WITH (autovacuum_enabled = false) AS SELECT g AS id FROM generate_series(1, 2000) AS g;
            CREATE INDEX ix_at_floor ON public.orders (id);
            CREATE INDEX ix_below_floor ON public.orders (id) WHERE id <= 1650;
            CREATE INDEX ix_small_invalid ON public.orders (id) WHERE id <= 10;
            UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'public.ix_small_invalid'::regclass;
            """, ct);
        await using (var size = new NpgsqlCommand("SELECT pg_relation_size('public.ix_below_floor')", connection))
        {
            Assert.Equal(PgIndexUsageStatsCollector.MinimumIndexBytes - 8192, await size.ExecuteScalarAsync(ct));
        }

        var rows = (await CollectAsync(connection, connection.PostgreSqlVersion.Major, ct)).ToDictionary(r => r.IndexName, StringComparer.Ordinal);

        Assert.Equal(["ix_at_floor", "ix_small_invalid"], rows.Keys.Order(StringComparer.Ordinal));
        Assert.Equal((PgIndexUsageStatsCollector.MinimumIndexBytes, true), (rows["ix_at_floor"].IndexBytes, rows["ix_at_floor"].IsValid));
        Assert.False(rows["ix_small_invalid"].IsValid);
    }

    [Fact]
    public async Task LastScanAndStatsReset_AreUtc_AndTheStatementBelowSixteen_ReturnsNoLastScan()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var connection = await OpenAsync(scratch, ct);
        var major = connection.PostgreSqlVersion.Major;
        Assert.SkipWhen(major < 16, "last_idx_scan is a PostgreSQL 16 column.");
        await ExecuteAsync(connection, """
            CREATE TABLE public.orders WITH (autovacuum_enabled = false) AS SELECT g AS id FROM generate_series(1, 5000) AS g;
            CREATE INDEX ix_orders ON public.orders (id);
            SET TimeZone = 'Asia/Tokyo';
            SET enable_seqscan = off;
            """, ct);
        await ExecuteAsync(connection, "SELECT pg_stat_reset()", ct);
        await ExecuteAsync(connection, "SELECT count(*) FROM public.orders WHERE id = 5", ct);
        await ExecuteAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        var scanned = await UtcInstantAsync(connection, "SELECT last_idx_scan FROM pg_stat_user_indexes WHERE indexrelname = 'ix_orders'", ct);
        var reset = await UtcInstantAsync(connection, "SELECT stats_reset FROM pg_stat_database WHERE datname = current_database()", ct);

        foreach (var statement in new[] { 16, major })
        {
            var row = Assert.Single(await CollectAsync(connection, statement, ct));
            AssertNaiveUtc(scanned, row.LastScan);
            AssertNaiveUtc(reset, row.StatsReset);
        }

        /* A server below 16 has no such column, so its statement must not read it. This server would return a value. */
        foreach (var statement in new[] { 13, 14, 15 })
        {
            var row = Assert.Single(await CollectAsync(connection, statement, ct));
            Assert.Null(row.LastScan);
            AssertNaiveUtc(reset, row.StatsReset);
        }
    }

    private static async Task<DateTime> UtcInstantAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Assert.IsType<DateTime>(await command.ExecuteScalarAsync(ct));
    }

    /// <summary>The instant in UTC, and without a zone: the store's column takes no value of kind Utc.</summary>
    private static void AssertNaiveUtc(DateTime expected, DateTime? actual)
    {
        Assert.Equal(expected, actual);
        Assert.Equal(DateTimeKind.Unspecified, actual!.Value.Kind);
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<PgIndexUsageStatsCollector.Row>> CollectAsync(NpgsqlConnection connection, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = connection.Database,
        };
        await using var command = new NpgsqlCommand(PgIndexUsageStatsCollector.Instance.BuildQuery(context).Text, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgIndexUsageStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this test.");
        return connectionString!;
    }
}
