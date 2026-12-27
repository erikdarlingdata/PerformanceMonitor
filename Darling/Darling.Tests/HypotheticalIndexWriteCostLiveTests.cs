/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12330: the write cost note of a hypothetical index candidate reads its counters by column name. The note reads <c>PgTableCountersSql</c>, which the
/// table pages share, so a column added there must not move the inserts, updates and deletes it reports.
/// </summary>
/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
public sealed class HypotheticalIndexWriteCostLiveTests
{
    private const int ServerId = 912330;
    private const string ServerName = "idxwrite-srv";

    /* #13643: the composed statement, run against a real server, indexes the table and columns as they are spelled. */
    [Fact]
    public async Task TheComposedStatement_IndexesTheTableSpelledAsAsked()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the composed statement live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "CREATE TABLE public.\"Orders\" (\"order\" int, \"Amount\" int); CREATE TABLE public.orders (\"order\" int, amount int)");

        var request = new HypotheticalIndexRequest("1", "public", "Orders", ["order", "Amount"], null);
        await DarlingMcpTestData.ExecAsync(connection, ct, request.BuildCreateIndexStatement());

        await using var command = new NpgsqlCommand(
            "SELECT string_agg(tablename, ',') FROM pg_indexes WHERE schemaname = 'public'", connection);
        Assert.Equal("Orders", await command.ExecuteScalarAsync(ct));
    }

    [Fact]
    public async Task TheWriteCostNote_ReportsEachSeededCounterOnItsOwn_AndNullsForATableWithNoSamples()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the write cost note live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

        /* Every counter moves by a different amount, so a column read from the wrong position shows as a wrong figure. The first sample carries
           none of them (a row from before the counters existed), which must not start the series. */
        async Task CountersAsync(DateTime at, long? ins, long? upd, long? del, long? hot) =>
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_table_bloat_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, heap_bytes, heap_pages, toast_bytes,
     index_bytes, live_tuples, dead_tuples, mods_since_analyze, last_analyzed, estimated_tuple_bytes, estimated_heap_pages, fillfactor,
     bloat_bytes_estimate, bloat_pct_estimate, estimate_unavailable, alignment_bytes, pgstattuple_available, n_tup_ins, n_tup_upd, n_tup_del, n_tup_hot_upd)
VALUES ($1, $2, $3, $4, 'app', 'public', 'orders', 1000000000, 122070, 0, 0, 1000, 0, 0, $2, 100, 100, 100, 1000000, 50.00, false, 8, false, $5, $6, $7, $8)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, ins, upd, del, hot);
        await CountersAsync(now.AddDays(-3), null, null, null, null);
        await CountersAsync(now.AddDays(-2), 1_000, 400, 100, 300);
        await CountersAsync(now.AddDays(-1), 2_000, 900, 800, 550);

        var worker = new DarlingWorker(
            NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
            new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
            new ReadLatencyAccumulator())
        {
            StoreForTests = source,
        };

        var notes = await worker.ReadWriteCostNotesAsync(
            ServerId, "app", [("public", "orders"), null, ("public", "no_samples")], ct);

        Assert.Equal(3, notes.Count);
        using var seeded = JsonDocument.Parse(JsonSerializer.Serialize(notes[0]));
        Assert.Equal(1_000, seeded.RootElement.GetProperty("inserts").GetInt64());
        Assert.Equal(500, seeded.RootElement.GetProperty("updates").GetInt64());
        Assert.Equal(700, seeded.RootElement.GetProperty("deletes").GetInt64());
        Assert.Equal(250, seeded.RootElement.GetProperty("hot_updates").GetInt64());

        Assert.Null(notes[1]);

        using var none = JsonDocument.Parse(JsonSerializer.Serialize(notes[2]));
        Assert.Equal(JsonValueKind.Null, none.RootElement.GetProperty("inserts").ValueKind);
        Assert.NotEqual(JsonValueKind.Null, none.RootElement.GetProperty("reason").ValueKind);
    }
}
