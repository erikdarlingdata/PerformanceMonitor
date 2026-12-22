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
/// #10165, V350: <c>collect.query_snapshots.command</c>, the request's <c>sys.dm_exec_requests.command</c>. A fresh store carries the column
/// last in the table, a store upgraded from V349 gets it added over the rows it already holds (they read NULL), the schema probe answers the
/// rung, and the view over the table carries the column.
/// </summary>
public sealed class QuerySnapshotCommandRungTests
{
    private const int TestServerId = -101651;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        var rung = PgMigrations.Scripts.Single(m => m.Version == QuerySnapshotCommand.Version);
        Assert.Equal(350, rung.Version);
        Assert.Equal("query-snapshot-command", rung.Name);
        Assert.Equal(QuerySnapshotCommand.MigrationSql, rung.Sql);
        Assert.Equal("command", QuerySnapshotsCollector.Instance.PayloadColumns[^1].Name);
    }

    [Fact]
    public async Task AFreshStore_AndOneUpgradedFromV349_CarryTheColumnLast_AndOldRowsReadNull()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the V350 rung test (it mints its own scratch database).");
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
            Assert.Equal("command", freshColumns[^1]);
            Assert.Equal("request_id", freshColumns[^2]);
            Assert.Equal("text", await ScalarAsync(connection,
                "SELECT data_type FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'query_snapshots' AND column_name = 'command'", ct));

            /* Upgraded: a store at V349 holds a row with no such column, and the probe says so. The rung adds the column over the existing row. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 349, ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= 350", ct);
            Assert.DoesNotContain("command", await ColumnOrderAsync(connection, ct));
            Assert.Equal(349, await ProbedVersionAsync(connection, ct));
            await ExecAsync(connection,
                "INSERT INTO collect.query_snapshots (collection_id, collection_time, server_id, server_name, session_id, query_text) VALUES ("
                + CollectionIdGenerator.Next() + ", timestamp '2026-12-08 10:00:00', " + TestServerId + ", 'command-test', 77, 'SELECT 1')", ct);

            await PgMigrations.MigrateAsync(connection, ct);
            Assert.Equal(PgStoreVersionsFunction.Version, await ProbedVersionAsync(connection, ct));
            Assert.Equal(freshColumns, await ColumnOrderAsync(connection, ct));
            Assert.Equal(DBNull.Value, await ScalarAsync(connection,
                "SELECT command FROM collect.query_snapshots WHERE server_id = " + TestServerId + " AND session_id = 77", ct));

            /* The view over the table carries the column, so a read through it can name it. */
            await ExecAsync(connection, "UPDATE collect.query_snapshots SET command = 'BACKUP DATABASE' WHERE server_id = " + TestServerId, ct);
            Assert.Equal("BACKUP DATABASE", await ScalarAsync(connection,
                "SELECT command FROM collect.v_query_snapshots WHERE server_id = " + TestServerId + " AND session_id = 77", ct));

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

    private static async Task<string[]> ColumnOrderAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = 'collect.query_snapshots'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum", connection)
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
