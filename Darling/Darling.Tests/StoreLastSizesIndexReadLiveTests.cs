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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static PerformanceMonitor.Darling.Storage.DarlingStoreTableHealthReader;

namespace Darling.Tests;

/// <summary>
/// #10112: the Viewer's first open reads the store's indexes from the last measured sizes without the bloat estimate, because the estimate
/// looks up the column statistics of every btree key column and on a store whose catalog pages are cold that is most of the read. These
/// tests hold what the cheaper read returns against the full read on one seeded store (a plain table with btree, expression, partial and
/// gin indexes, and a hypertable with chunks): every figure the first open shows is the full read's, and only the estimate is left out.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres and works entirely inside it. */
public sealed class StoreLastSizesIndexReadLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const string SkipMessage = "Set DARLING_TEST_PG to a Postgres connection string to run the #10112 live tests.";

    private const string SeedSql = @"
CREATE SCHEMA zz10112;
DO $$
BEGIN
    FOR i IN 1..20 LOOP
        EXECUTE format('CREATE TABLE zz10112.t%s (id integer PRIMARY KEY, v text, w integer, arr integer[])', i);
        EXECUTE format('CREATE INDEX t%s_v ON zz10112.t%s (v)', i, i);
        EXECUTE format('CREATE INDEX t%s_lower ON zz10112.t%s (lower(v))', i, i);
        EXECUTE format('CREATE INDEX t%s_part ON zz10112.t%s (w) WHERE w > 10', i, i);
        EXECUTE format('CREATE INDEX t%s_gin ON zz10112.t%s USING gin (arr)', i, i);
        EXECUTE format('INSERT INTO zz10112.t%s SELECT g, md5(g::text), g %% 50, ARRAY[g] FROM generate_series(1, 5000) AS g', i);
    END LOOP;
END $$;
CREATE TABLE zz10112.ht (ts timestamptz NOT NULL, dev integer NOT NULL, v double precision);
SELECT create_hypertable('zz10112.ht', 'ts', chunk_time_interval => interval '1 day');
CREATE INDEX ht_dev ON zz10112.ht (dev, ts DESC);
INSERT INTO zz10112.ht SELECT now() - (d || ' days')::interval, g, random() FROM generate_series(0, 7) AS d, generate_series(1, 300) AS g;
ANALYZE;";

    private static bool OwnTable(string schema, string table) =>
        schema == "collect" && table.StartsWith("store_relation_sizes_", StringComparison.Ordinal);

    private static StoreIndexHealthRow WithoutEstimate(StoreIndexHealthRow r) => r with
    {
        EstimatedReclaimableBytes = null,
        EstimatedBloatShare = null,
        EstimateIndexesUsable = 0,
        EstimateSkippedReason = EstimatePendingReason,
        EstimatedBasisBytes = null,
    };

    private static async Task<MeasuredSizePass> WriteAndReadPassAsync(NpgsqlDataSource store, CancellationToken ct)
    {
        var cache = new DarlingStoreTableHealthCache(static () => DateTime.UtcNow, GetAsync, GetIndexesAsync, GetIndexCoverageAsync)
        {
            OnSizesMeasured = async (source, measured, token) => await StoreRelationSizesStore.WriteAsync(source, measured, token),
        };
        await cache.GetTablesAsync(store, cancellationToken: ct);
        await cache.WhenIdleAsync();
        return (await StoreRelationSizesStore.ReadLastSizesAsync(store, ct))!;
    }

    private static async Task<string> ExplainAsync(NpgsqlDataSource store, string sql, RelationSizePass pass, CancellationToken ct)
    {
        await using var command = store.CreateCommand("EXPLAIN (COSTS OFF) " + sql);
        command.Parameters.Add(new NpgsqlParameter { Value = pass.Oids, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        command.Parameters.Add(new NpgsqlParameter { Value = pass.Main, NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Bigint });
        var plan = new StringBuilder();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            plan.AppendLine(reader.GetString(0));
        }

        return plan.ToString();
    }

    [Fact]
    public async Task TheReadWithoutTheEstimate_ReturnsEveryFigureOfTheFullRead_AndNoEstimate()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        var bodySucceeded = false;
        try
        {
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (var seed = store.CreateCommand(SeedSql))
            {
                seed.CommandTimeout = 300;
                await seed.ExecuteNonQueryAsync(ct);
            }

            var persisted = await WriteAndReadPassAsync(store, ct);
            var full = (await GetIndexesAsync(store, persisted.Pass, ct)).Where(r => !OwnTable(r.SchemaName, r.TableName)).ToList();
            var lite = (await GetIndexesWithoutEstimateAsync(store, persisted.Pass, ct)).Where(r => !OwnTable(r.SchemaName, r.TableName)).ToList();

            // The full read has estimates here, so the comparison below is not an empty one.
            Assert.Contains(full, r => r.SchemaName == "zz10112" && r.EstimateIndexesUsable > 0 && r.EstimatedReclaimableBytes is not null);
            Assert.Contains(full, r => r.SchemaName == "zz10112" && r.Kind == KindHypertable);
            Assert.Contains(full, r => r.SchemaName == "zz10112" && r.IndexName.EndsWith("_gin", StringComparison.Ordinal));
            Assert.True(full.Count >= 40, $"read {full.Count} index rows");

            // Same rows in the same order, every figure equal, and the estimate columns empty with the pending note.
            Assert.Equal(full.Select(WithoutEstimate), lite);
            Assert.All(lite, r =>
            {
                Assert.Null(r.EstimatedReclaimableBytes);
                Assert.Null(r.EstimatedBloatShare);
                Assert.Equal(0, r.EstimateIndexesUsable);
                Assert.Equal(EstimatePendingReason, r.EstimateSkippedReason);
            });
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The cost the cold first open paid was read I/O on <c>pg_statistic</c>, so the read without the estimate must not touch it at
    /// all, where the full read does.</summary>
    [Fact]
    public async Task TheReadWithoutTheEstimate_PlansNoColumnStatisticsAccess_WhereTheFullReadDoes()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipMessage);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not enabled on this cluster.");
        var bodySucceeded = false;
        try
        {
            await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
            await using (var seed = store.CreateCommand(SeedSql))
            {
                seed.CommandTimeout = 300;
                await seed.ExecuteNonQueryAsync(ct);
            }

            var persisted = await WriteAndReadPassAsync(store, ct);
            var withEstimate = await ExplainAsync(store, BuildIndexSql(timescale: true, presized: true), persisted.Pass, ct);
            var without = await ExplainAsync(store, BuildIndexSql(timescale: true, presized: true, estimate: false), persisted.Pass, ct);

            Assert.Contains("pg_statistic", withEstimate, StringComparison.Ordinal);
            Assert.DoesNotContain("pg_statistic", without, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
