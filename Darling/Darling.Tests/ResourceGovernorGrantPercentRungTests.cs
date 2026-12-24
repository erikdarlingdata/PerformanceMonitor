/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact here mints its own scratch database through ScratchPostgres and never touches another
   test's rows, so none is [Collection("live-postgres")]. */

/// <summary>
/// #11042, V349: <c>collect.resource_governor_stats.request_max_memory_grant_percent</c>, the workload group's per-request memory grant cap as
/// a double. A row read the way the collector reads it and written through its own payload lands in the column, a fractional cap such as 12.5
/// intact, and a server that has only the integer column stores that integer. The table is a plain table, so the ADD COLUMN runs over a store
/// that already holds rows (the V344 table is never a hypertable and never compresses), and an old row reads NULL.
/// </summary>
public sealed class ResourceGovernorGrantPercentRungTests
{
    private const int TestServerId = -110421;
    private static readonly DateTime RunTime = new(2026, 12, 8, 12, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime Epoch = new(2026, 12, 1, 8, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == ResourceGovernorGrantPercent.Version);
        Assert.Equal(349, rung.Version);
        Assert.Equal("resource-governor-grant-percent", rung.Name);
        Assert.Equal(ResourceGovernorGrantPercent.MigrationSql, rung.Sql);
    }

    [Fact]
    public async Task AFreshStore_AndOneUpgradedFromV348_StoreACollectedCap_WithTheColumnLast_AndOldRowsReadNull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V349 rung test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            /* Fresh: the generated table already carries the column (from the collector's payload) and the rung's ALTER no-ops. */
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(connection, ct));
            var freshColumns = await ColumnOrderAsync(connection, ct);
            Assert.Equal("request_max_memory_grant_percent", freshColumns[^1]);
            Assert.Equal("sample_interval_seconds", freshColumns[^2]);
            Assert.Equal(("double precision", "YES", true), await ColumnShapeAsync(connection, ct));

            /* A fractional cap, a whole one from a server with only the integer column, and a row that carries none. */
            await WriteCollectedAsync(connection, 256, "reports", 12.5, ct);
            await WriteCollectedAsync(connection, 2, "default", 25.0, ct);
            await WriteCollectedAsync(connection, 3, "unread", null, ct);
            Assert.Equal(12.5, await CapAsync(connection, 256, ct));
            Assert.Equal(25.0, await CapAsync(connection, 2, ct));
            Assert.Equal(DBNull.Value, await CapAsync(connection, 3, ct));
            await ExecAsync(connection, "DELETE FROM collect.resource_governor_stats WHERE server_id = " + TestServerId, ct);

            /* Upgraded: a store at V348 holds a row with no such column, and the probe says so. The rung adds the column over the existing row. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 348, ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= 349", ct);
            Assert.DoesNotContain("request_max_memory_grant_percent", await ColumnOrderAsync(connection, ct));
            Assert.Equal(348, await ProbedVersionAsync(connection, ct));
            await ExecAsync(connection,
                "INSERT INTO collect.resource_governor_stats (collection_id, collection_time, server_id, server_name, group_id, group_name, pool_id, total_cpu_usage_ms, "
                + "total_request_count, delta_cpu_usage_ms, delta_request_count, delta_pool_cpu_usage_ms, sample_interval_seconds) VALUES ("
                + CollectionIdGenerator.Next() + ", timestamp '2026-12-08 10:00:00', " + TestServerId + ", 'grant-test', 2, 'default', 2, 1000, 10, 100, 1, 100, 300)", ct);

            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(connection, ct));
            Assert.Equal(freshColumns, await ColumnOrderAsync(connection, ct));
            Assert.Equal(DBNull.Value, await CapAsync(connection, 2, ct));

            await WriteCollectedAsync(connection, 256, "reports", 12.5, ct);
            Assert.Equal(12.5, await CapAsync(connection, 256, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// One group read from a result set in the statement's 27 ordinals (the way <c>ReadAsync</c> receives it) and written through the
    /// collector's own payload, so the column list the writer sends is the one under test.
    /// </summary>
    private static async Task WriteCollectedAsync(NpgsqlConnection connection, int groupId, string groupName, double? cap, CancellationToken ct)
    {
        var definition = ResourceGovernorStatsCollector.Instance;
        var context = new CollectorContext
        {
            ServerId = TestServerId,
            ServerName = "grant-test",
            CollectionTime = RunTime,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo(),
        };

        using var table = new DataTable();
        foreach (var column in definition.PayloadColumns.Take(26))
        {
            var type = column.Type switch
            {
                CollectorColumnType.Integer => typeof(int),
                CollectorColumnType.BigInt => typeof(long),
                CollectorColumnType.Timestamp => typeof(DateTime),
                CollectorColumnType.Boolean => typeof(bool),
                _ => typeof(string),
            };
            table.Columns.Add(column.Name, type);
        }

        table.Columns.Add("request_max_memory_grant_percent", typeof(double));
        table.Rows.Add(
            groupId, groupName, 2, Epoch, 1000L, 10L, 0L, 0L, 1, 0, 0, "MEDIUM", 0, 0, 0,
            "default", Epoch, 5000L, 0, 100, 100, 1024L, 512L, 0L, true, 0, (object?)cap ?? DBNull.Value);

        using var reader = table.CreateDataReader();
        var rows = await definition.ReadAsync(reader, context, ct);

        var writer = new PgCollectorRowWriter();
        await using var importer = await connection.BeginBinaryImportAsync(PgCollectorRowWriter.CopyCommandFor(definition), ct);
        writer.Importer = importer;
        foreach (var row in rows)
        {
            await importer.StartRowAsync(ct);
            writer.Value(CollectionIdGenerator.Next());
            writer.Value(RunTime).Value(TestServerId).Value("grant-test");
            writer.BeginPayload();
            definition.WritePayload(row, writer, context);
            writer.EndPayload(definition.PayloadColumns.Count);
        }

        await importer.CompleteAsync(ct);
    }

    private static async Task<object> CapAsync(NpgsqlConnection connection, int groupId, CancellationToken ct)
        => (await ScalarAsync(connection,
            "SELECT request_max_memory_grant_percent FROM collect.resource_governor_stats WHERE server_id = " + TestServerId + " AND group_id = " + groupId, ct))!;

    private static async Task<(string DataType, string IsNullable, bool NoDefault)> ColumnShapeAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT data_type, is_nullable, column_default FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'resource_governor_stats' AND column_name = 'request_max_memory_grant_percent'",
            connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), "request_max_memory_grant_percent is missing");
        return (reader.GetString(0), reader.GetString(1), reader.IsDBNull(2));
    }

    private static async Task<int> ProbedVersionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));

        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    private static async Task<string[]> ColumnOrderAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = 'collect.resource_governor_stats'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", connection)
        { CommandTimeout = 60 };
        var names = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return names.ToArray();
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 60 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
