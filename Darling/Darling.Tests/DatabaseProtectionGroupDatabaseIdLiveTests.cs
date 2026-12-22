/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// V329 (#10163) on a real store: a store at V328 that holds database protection rows takes the new <c>group_database_id</c> column with every
/// existing row reading NULL, the rung runs again without changing a value written after it, and the Viewer's probe reads the column as the
/// newest rung. The writer's own round trip of the value is in <c>DatabaseProtectionStoreLiveTests</c>.
/// </summary>
public sealed class DatabaseProtectionGroupDatabaseIdLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AStoreAtV328_WithProtectionRows_GainsTheColumnAtV329_AndTheExistingRowsReadNull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V329 live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);

            /* A store one rung behind: the column is gone, the version rows stop at V328, and the table holds rows. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, DatabaseProtectionGroupDatabaseId.Version - 1, ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + DatabaseProtectionGroupDatabaseId.Version, ct);
            await ExecAsync(connection,
                "INSERT INTO collect.database_protection (collection_id, collection_time, server_id, server_name, database_name, replica_role, platform) VALUES "
                + "(1, '2026-12-01 10:00', 1, 'a', 'Sales', 'PRIMARY', 'native'), "
                + "(2, '2026-12-01 10:00', 1, 'a', 'Stock', NULL, 'native')", ct);

            Assert.Equal(0L, await ScalarAsync(connection, "SELECT count(*) FROM pg_attribute WHERE attrelid = 'collect.database_protection'::regclass AND attname = 'group_database_id' AND NOT attisdropped", ct));
            Assert.Equal(DatabaseProtectionGroupDatabaseId.Version - 1, await ProbedVersionAsync(connection, ct));

            await PgMigrations.MigrateAsync(connection, ct);

            Assert.Equal(2L, await ScalarAsync(connection, "SELECT count(*) FROM collect.database_protection", ct));
            Assert.Equal(2L, await ScalarAsync(connection, "SELECT count(*) FROM collect.database_protection WHERE group_database_id IS NULL", ct));
            Assert.Equal("uuid", await ScalarAsync(connection, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'collect.database_protection'::regclass AND attname = 'group_database_id'", ct));
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(connection, ct));

            /* A value written after the rung survives the rung running again. */
            await ExecAsync(connection, "UPDATE collect.database_protection SET group_database_id = '6f2a1c3e-0b6d-4f0e-9a54-3c1d2e7b8a90' WHERE database_name = 'Sales'", ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + DatabaseProtectionGroupDatabaseId.Version, ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(1L, await ScalarAsync(connection, "SELECT count(*) FROM collect.database_protection WHERE group_database_id = '6f2a1c3e-0b6d-4f0e-9a54-3c1d2e7b8a90'", ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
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

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
