/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>V413 (#13213): the Google resource name of a server entry, against a real store.
/// #1776 own-store: the test mints its own database through <c>ScratchPostgres</c>.</summary>
public sealed class GoogleResourceNameLiveTests
{
    private const string CloudSql = "projects/example.com:orders-prod/instances/orders-db";
    private const string AlloyDb = "projects/orders-prod/locations/us-central1/clusters/orders/instances/orders-primary";

    private static async Task<int> ColumnCountAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'config' AND table_name = 'config_monitored_servers' AND column_name = 'google_resource_name' AND data_type = 'text'",
            connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task AStoreAtV412_GainsTheColumn_TheRungAppliesOnce_AndTheCheckHoldsTheShape()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the V413 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(1, await ColumnCountAsync(connection, ct));

        const string update = "UPDATE config_monitored_servers SET google_resource_name = $1 WHERE server_id = 913413";
        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config_monitored_servers (server_id, name, host, is_enabled) VALUES (913413, 'google-check', 'google-check', TRUE)");
        await DarlingMcpTestData.ExecAsync(connection, ct, update, CloudSql);
        await DarlingMcpTestData.ExecAsync(connection, ct, update, AlloyDb);
        foreach (var refused in new[] { "instances/orders-db", CloudSql + "\n", CloudSql.ToUpperInvariant(), CloudSql + "?x=1", "projects/" + new string('a', 400) })
        {
            var error = await Assert.ThrowsAsync<PostgresException>(() => DarlingMcpTestData.ExecAsync(connection, ct, update, refused));
            Assert.Equal(PgGoogleResourceName.ConstraintName, error.ConstraintName);
        }

        /* Back to V412: the column, its CHECK and the stamp are gone, as on a store that last ran an older build. */
        await using (var rewind = new NpgsqlCommand(
            "ALTER TABLE config.config_monitored_servers DROP COLUMN google_resource_name; DELETE FROM darling_schema_version WHERE version >= 413", connection))
        {
            await rewind.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(0, await ColumnCountAsync(connection, ct));
        Assert.Equal(LadderCounts.Above(412), await PgMigrations.MigrateAsync(connection, ct));
        Assert.Equal(1, await ColumnCountAsync(connection, ct));
        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }
}
