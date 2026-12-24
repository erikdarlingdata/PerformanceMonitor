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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12640 on a live PostgreSQL: the index advice never offers a drop PostgreSQL refuses or that loses a uniqueness rule, and the bloat model matches a real index.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
public sealed class PgIndexAdviceLiveTests
{
    private const int ServerId = -1264001;
    private const string ServerName = "index-advice-e2e";

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the index advice live tests.");
        return connectionString!;
    }

    [Fact]
    public async Task AUniqueIndex_IsNeverDroppableUnlessTheKeeperEnforcesTheSame()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var major = connection.PostgreSqlVersion.Major;
        Assert.SkipWhen(major < 11, "A partitioned index needs PostgreSQL 11.");

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.pt (a int) PARTITION BY RANGE (a);
CREATE TABLE public.pt_1 PARTITION OF public.pt FOR VALUES FROM (0) TO (100);
CREATE INDEX ix_pt_a ON public.pt (a);
CREATE UNIQUE INDEX ux_pt_1_a ON public.pt_1 (a);
CREATE INDEX ix_pt_1_a ON public.pt_1 (a);
CREATE TABLE public.def_t (a int, CONSTRAINT def_t_a_key UNIQUE (a) DEFERRABLE);
CREATE UNIQUE INDEX ux_def_a ON public.def_t (a);
CREATE TABLE public.twin_t (a int);
CREATE UNIQUE INDEX ux_twin_1 ON public.twin_t (a);
CREATE UNIQUE INDEX ux_twin_2 ON public.twin_t (a);");
        if (major >= 15)
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.nnd_t (a int);
CREATE UNIQUE INDEX ux_nnd_plain ON public.nnd_t (a);
CREATE UNIQUE INDEX ux_nnd_strict ON public.nnd_t (a) NULLS NOT DISTINCT;
CREATE TABLE public.nndc_t (a int, CONSTRAINT nndc_t_a_key UNIQUE (a));
CREATE UNIQUE INDEX ux_nndc_strict ON public.nndc_t (a) NULLS NOT DISTINCT;");
        }

        await using var command = new NpgsqlCommand(PgIndexGapsCollector.BuildQueryText(major), connection);
        List<PgIndexGapsCollector.Row> rows;
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            rows = await PgIndexGapsCollector.Instance.ReadAsync(reader, null!, ct);
        }

        var found = rows.Where(r => r.Kind == PgIndexGapsCollector.KindDuplicate)
            .Select(r => (r.TableName, r.IndexName, r.CoveringIndexName, r.Droppable))
            .OrderBy(r => r.TableName, StringComparer.Ordinal).ThenBy(r => r.IndexName, StringComparer.Ordinal)
            .ToList();

        var expected = new List<(string?, string?, string?, bool?)>
        {
            ("def_t", "def_t_a_key", "ux_def_a", false),
            /* The plain standalone twin goes, against the unique index. The attached plain copy and the unique index are never offered. */
            ("pt_1", "ix_pt_1_a", "ux_pt_1_a", true),
            ("twin_t", "ux_twin_2", "ux_twin_1", true),
        };
        if (major >= 15)
        {
            expected.Add(("nnd_t", "ux_nnd_plain", "ux_nnd_strict", false));
            expected.Add(("nndc_t", "nndc_t_a_key", "ux_nndc_strict", false));
        }

        Assert.Equal(
            expected.OrderBy(r => r.Item1, StringComparer.Ordinal).ThenBy(r => r.Item2, StringComparer.Ordinal).ToList(),
            found);
    }

    [Fact]
    public async Task AnUnscannedPartitionIndex_IsStoredAsAttached_AndIsNotCalledDroppable()
    {
        var ct = TestContext.Current.CancellationToken;
        var server = RequireLivePostgres();
        await using var target = await ScratchPostgres.CreateAsync(server, ct, plainPostgres: true);
        await using var targetConnection = new NpgsqlConnection(target.ConnectionString);
        await targetConnection.OpenAsync(ct);
        Assert.SkipWhen(targetConnection.PostgreSqlVersion.Major < 11, "A partitioned index needs PostgreSQL 11.");

        await DarlingMcpTestData.ExecAsync(targetConnection, ct, @"
CREATE TABLE public.ev (id int, b int) PARTITION BY RANGE (id);
CREATE TABLE public.ev_1 PARTITION OF public.ev FOR VALUES FROM (0) TO (100000);
CREATE INDEX ix_ev_b ON public.ev (b);
CREATE TABLE public.solo (b int);
CREATE INDEX ix_solo_b ON public.solo (b);
INSERT INTO public.ev SELECT g, g FROM generate_series(1, 20000) AS g;
INSERT INTO public.solo SELECT g FROM generate_series(1, 20000) AS g;");

        await using var command = new NpgsqlCommand(PgIndexUsageStatsCollector.BuildQueryText(targetConnection.PostgreSqlVersion.Major), targetConnection);
        List<PgIndexUsageStatsCollector.Row> collected;
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            collected = await PgIndexUsageStatsCollector.Instance.ReadAsync(reader, null!, ct);
        }

        var attached = Assert.Single(collected, r => r.TableName == "ev_1");
        Assert.True(attached.IsAttached);
        Assert.False(Assert.Single(collected, r => r.TableName == "solo").IsAttached);

        await using var scratch = await ScratchPostgres.CreateAsync(server, ct);
        var bodySucceeded = false;
        try
        {
            await using var store = new NpgsqlConnection(scratch.ConnectionString);
            await store.OpenAsync(ct);
            await PgMigrations.MigrateAsync(store, ct);
            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            await DarlingMcpTestData.RegisterServerAsync(store, ServerId, ServerName, ct);

            var later = DateTime.UtcNow.AddHours(-1);
            foreach (var at in new[] { later.AddHours(-2), later })
            {
                await SeedAsync(store, at, attached.IndexName, attached.IsAttached, ct);
                await SeedAsync(store, at, "ix_solo_b", false, ct);
                /* A row from before the column: unknown. */
                await SeedAsync(store, at, "ix_old", null, ct);
            }

            using var doc = JsonDocument.Parse(await DarlingMcpPgIndexUsageTools.GetPgIndexUsage(dataSource, ServerName, 24, 25, null, null, ct));
            var indexes = doc.RootElement.GetProperty("indexes").EnumerateArray().ToDictionary(e => e.GetProperty("index").GetString()!);

            var child = indexes[attached.IndexName];
            Assert.True(child.GetProperty("is_attached").GetBoolean());
            Assert.Contains("refuses to drop it on its own", child.GetProperty("droppability_finding").GetString(), StringComparison.Ordinal);
            Assert.Equal("Healthy", child.GetProperty("severity").GetString());

            Assert.Equal("Warning", indexes["ix_solo_b"].GetProperty("severity").GetString());
            Assert.DoesNotContain("attached", indexes["ix_solo_b"].GetProperty("droppability_finding").GetString(), StringComparison.Ordinal);
            Assert.Contains("was not recorded", indexes["ix_old"].GetProperty("droppability_finding").GetString(), StringComparison.Ordinal);

            var end = DateTime.UtcNow;
            var totals = await DarlingPgIndexUsageReader.GetPgIndexUsageTotalsAsync(dataSource, ServerId, end.AddHours(-24), end, ct);
            Assert.Equal(2, totals.UnscannedCount);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* An 8 byte header, then 4 + 4, or 4, 4 of padding, 8, 4 and 4 of padding. */
    [Theory]
    [InlineData("a, b", 16)]
    [InlineData("a, c, b", 32)]
    public async Task AnIndexOfMixedWidths_IsModelledAtItsRealSize(string columns, long tupleBytes)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct, plainPostgres: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
CREATE TABLE public.two_int (a int NOT NULL, b int NOT NULL, c bigint NOT NULL);
INSERT INTO public.two_int SELECT g, g, g FROM generate_series(1, 100000) AS g;
CREATE INDEX ix_two_int ON public.two_int (" + columns + @");
ANALYZE public.two_int;");

        await using var command = new NpgsqlCommand(PgIndexBloatCollector.BuildQueryText("pg_catalog.pg_relation_size(c.oid)", string.Empty), connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal("ix_two_int", reader.GetString(reader.GetOrdinal("index_name")));

        var pages = reader.GetInt64(reader.GetOrdinal("index_pages"));
        var estimate = reader.GetInt64(reader.GetOrdinal("est_leaf_pages"));

        Assert.Equal(tupleBytes, reader.GetInt64(reader.GetOrdinal("est_tuple_bytes")));
        Assert.False(reader.IsDBNull(reader.GetOrdinal("est_bloat_pct")));
        Assert.InRange(estimate, (long)(pages * 0.95), pages);
    }

    private static Task SeedAsync(NpgsqlConnection store, DateTime at, string index, bool? isAttached, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(store, ct,
            @"INSERT INTO pg_index_usage_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, index_name, index_scans,
     tuples_read, tuples_fetched, blocks_read, blocks_hit, index_bytes, table_bytes, is_unique, is_primary_key, is_valid, is_ready,
     is_replica_identity, is_partial, is_expression, supports_constraint, index_method, column_count, index_definition, stats_reset, is_attached)
VALUES ($1,$2,$3,$4,'postgres','public','ev_1',$5, 0, 0,0,0,5000, 1000000, 20000000, false,false,true,true, false,false,false,false, 'btree', 1,
        'CREATE INDEX x ON public.ev_1 USING btree (b)', NULL, $6)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, index, (object?)isAttached ?? DBNull.Value);
}
