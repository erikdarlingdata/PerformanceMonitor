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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact here mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so none is [Collection("live-postgres")]. */

/// <summary>
/// #12342, V392: the distributed availability group link tables. The tables a store has carry the collectors' payload columns in the
/// collectors' order, a link written through each collector's own payload (a two-group link as the global primary sees it and as the
/// forwarder sees it) reads back with its NULLs kept, the rung applies on a store again without error, and a store with no link rows
/// reads zero.
/// </summary>
public sealed class DagLinkTablesLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheTables_CarryThePayloadColumnsInOrder_AndTheRungAppliesAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V392 rung tests (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            foreach (var collector in new ICollectorSchemaInfo[] { DagLinkStatesCollector.Instance, DagLinkDatabaseStatesCollector.Instance })
            {
                var expected = new[] { "collection_id", "collection_time", "server_id", "server_name" }
                    .Concat(collector.PayloadColumns.Select(c => c.Name))
                    .ToArray();
                Assert.Equal(expected, await ColumnOrderAsync(connection, collector.TargetTable, ct));
                Assert.Equal(0L, await CountAsync(connection, collector.TargetTable, ct));
            }

            /* The rung is idempotent: a second run on a store that has the tables changes nothing and does not throw. */
            await using (var again = new NpgsqlCommand(PgDagLinkTables.MigrationSql, connection) { CommandTimeout = 120 })
            {
                await again.ExecuteNonQueryAsync(ct);
            }

            /* The rung is in the ladder: a later rung (V393, #12361) raises the newest version past it, so the check is a floor, not an equality. */
            Assert.True(StorageVersion.SchemaVersion >= PgDagLinkTables.Version);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ALinkWrittenThroughTheCollectorPayloads_ReadsBack_ForBothSidesOfATwoGroupDag()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V392 round trip (each mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var errorTime = new DateTime(2026, 12, 20, 9, 30, 0, DateTimeKind.Unspecified);
            const int globalPrimaryServer = -771201;
            const int forwarderServer = -771202;

            /* Global primary: its own group's row (local) and the forwarder's row (remote, disconnected, with the last connection error). */
            await WriteAsync(connection, DagLinkStatesCollector.Instance, globalPrimaryServer, new DagLinkStatesCollector.Row(
                "DAG1", "AGEAST", "PRIMARY", "ONLINE", "CONNECTED", "HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC", "TCP://east:5022", true,
                null, null, null, "33333333-3333-3333-3333-333333333333"), ct);
            await WriteAsync(connection, DagLinkStatesCollector.Instance, globalPrimaryServer, new DagLinkStatesCollector.Row(
                "DAG1", "AGWEST", "SECONDARY", null, "DISCONNECTED", "NOT_HEALTHY", "ASYNCHRONOUS_COMMIT", "MANUAL", "AUTOMATIC", "TCP://west:5022", false,
                10060, "A connection attempt failed", errorTime, "33333333-3333-3333-3333-333333333333"), ct);
            /* Forwarder: its own side only, with every state column NULL as quorum loss can leave them. */
            await WriteAsync(connection, DagLinkStatesCollector.Instance, forwarderServer, new DagLinkStatesCollector.Row(
                "DAG1", "AGWEST", null, null, null, null, null, null, null, null, null, null, null, null, null), ct);

            await WriteAsync(connection, DagLinkDatabaseStatesCollector.Instance, globalPrimaryServer, new DagLinkDatabaseStatesCollector.Row(
                "DAG1", "AGWEST", "Orders", false, "SYNCHRONIZING", "HEALTHY", false, null, 4096L, 512L, 2048L, 256L, 12L,
                errorTime, errorTime.AddSeconds(1), "33333333-3333-3333-3333-333333333333"), ct);
            await WriteAsync(connection, DagLinkDatabaseStatesCollector.Instance, globalPrimaryServer, new DagLinkDatabaseStatesCollector.Row(
                "DAG1", "AGWEST", "Billing", false, "NOT SYNCHRONIZING", "NOT_HEALTHY", true, "SUSPEND_FROM_USER", null, null, 1024L, 0L, 62L,
                null, null, null), ct);

            Assert.Equal("DISCONNECTED", (string)(await ScalarAsync(connection, "SELECT connected_state_desc FROM collect.dag_link_states WHERE server_id = " + globalPrimaryServer + " AND member_ag_name = 'AGWEST'", ct))!);
            Assert.Equal(10060, (int)(await ScalarAsync(connection, "SELECT last_connect_error_number FROM collect.dag_link_states WHERE server_id = " + globalPrimaryServer + " AND member_ag_name = 'AGWEST'", ct))!);
            Assert.Equal(errorTime, (DateTime)(await ScalarAsync(connection, "SELECT last_connect_error_time FROM collect.dag_link_states WHERE server_id = " + globalPrimaryServer + " AND member_ag_name = 'AGWEST'", ct))!);
            Assert.True((bool)(await ScalarAsync(connection, "SELECT is_local FROM collect.dag_link_states WHERE server_id = " + globalPrimaryServer + " AND member_ag_name = 'AGEAST'", ct))!);
            Assert.Equal(2L, await CountAsync(connection, "dag_link_states", ct, "server_id = " + globalPrimaryServer));
            Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT is_local FROM collect.dag_link_states WHERE server_id = " + forwarderServer, ct));
            Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT connected_state_desc FROM collect.dag_link_states WHERE server_id = " + forwarderServer, ct));

            Assert.Equal(2L, await CountAsync(connection, "dag_link_db_states", ct));
            Assert.Equal(4096L, (long)(await ScalarAsync(connection, "SELECT log_send_queue_size FROM collect.dag_link_db_states WHERE database_name = 'Orders'", ct))!);
            Assert.Equal(12L, (long)(await ScalarAsync(connection, "SELECT secondary_lag_seconds FROM collect.dag_link_db_states WHERE database_name = 'Orders'", ct))!);
            Assert.True((bool)(await ScalarAsync(connection, "SELECT is_suspended FROM collect.dag_link_db_states WHERE database_name = 'Billing'", ct))!);
            Assert.Equal(DBNull.Value, await ScalarAsync(connection, "SELECT log_send_queue_size FROM collect.dag_link_db_states WHERE database_name = 'Billing'", ct));

            /* The ordinary AG tables stay empty: the link rows never land in them, so no ordinary-group read changes its answer. */
            Assert.Equal(0L, await CountAsync(connection, "ag_replica_states", ct));
            Assert.Equal(0L, await CountAsync(connection, "ag_database_replica_states", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>Writes one row through the collector's own payload, so the column list the writer sends is the one under test.</summary>
    private static async Task WriteAsync<TRow>(NpgsqlConnection connection, ICollectorDefinition<TRow> definition, int serverId, TRow row, CancellationToken ct)
    {
        var runTime = new DateTime(2026, 12, 20, 12, 0, 0, DateTimeKind.Unspecified);
        var context = new CollectorContext { ServerId = serverId, ServerName = "dag-test", CollectionTime = runTime, Deltas = null! };

        var writer = new PgCollectorRowWriter();
        await using var importer = await connection.BeginBinaryImportAsync(PgCollectorRowWriter.CopyCommandFor(definition), ct);
        writer.Importer = importer;
        await importer.StartRowAsync(ct);
        writer.Value(CollectionIdGenerator.Next());
        writer.Value(runTime).Value(serverId).Value("dag-test");
        writer.BeginPayload();
        definition.WritePayload(row, writer, context);
        writer.EndPayload(definition.PayloadColumns.Count);
        await importer.CompleteAsync(ct);
    }

    private static async Task<string[]> ColumnOrderAsync(NpgsqlConnection connection, string table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = ('collect.' || $1)::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", connection)
        { CommandTimeout = 60 };
        command.Parameters.AddWithValue(table);
        var names = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return names.ToArray();
    }

    private static async Task<long> CountAsync(NpgsqlConnection connection, string table, CancellationToken ct, string? where = null)
    {
        return (long)(await ScalarAsync(connection, "SELECT count(*) FROM collect." + table + (where is null ? string.Empty : " WHERE " + where), ct))!;
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return await command.ExecuteScalarAsync(ct);
    }
}
