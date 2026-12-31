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

/// <summary>
/// #12299 (V390): a store at V389 gains <c>config.config_monitored_servers.azure_resource_id</c> and <c>collect.pg_cpu_utilization.memory_percent</c>
/// from the rung, the rung applies once, and the CHECK refuses a value that is not an ARM id of a flexible server while keeping a blank as NULL.
/// #1776 own-store: the test mints its own database through <c>ScratchPostgres</c>.
/// </summary>
public sealed class AzureResourceIdLiveTests
{
    private const string GoodId = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db";

    private const string HorizonId = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg-data/providers/Microsoft.HorizonDb/clusters/orders-hz";

    private static async Task<int> ColumnCountAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM information_schema.columns WHERE (table_schema = 'config' AND table_name = 'config_monitored_servers' AND column_name = 'azure_resource_id' AND data_type = 'text') "
            + "OR (table_schema = 'collect' AND table_name = 'pg_cpu_utilization' AND column_name = 'memory_percent' AND data_type = 'double precision')",
            connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    [Fact]
    public async Task AStoreAtV389_GainsBothColumnsFromV390_TheRungAppliesOnce_AndTheCheckHoldsTheShape()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the V390 live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(390, PgAzureResourceId.Version);
        Assert.Equal(2, await ColumnCountAsync(connection, ct));

        await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config_monitored_servers (server_id, name, host, is_enabled) VALUES (912390, 'azure-check', 'azure-check', TRUE)");
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = $1 WHERE server_id = 912390", GoodId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = $1 WHERE server_id = 912390", HorizonId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = $1 WHERE server_id = 912390", HorizonId.Replace("Microsoft.HorizonDb/clusters", "Microsoft.Sql/servers", StringComparison.Ordinal));
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = $1 WHERE server_id = 912390", HorizonId.Replace("Microsoft.HorizonDb/clusters", "Microsoft.Sql/managedInstances", StringComparison.Ordinal));
        await Assert.ThrowsAsync<PostgresException>(() => DarlingMcpTestData.ExecAsync(
            connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = $1 WHERE server_id = 912390", "/subscriptions/x/resourceGroups/rg/providers/Microsoft.Sql/servers/a"));
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config_monitored_servers SET azure_resource_id = NULL WHERE server_id = 912390");

        /* Back to V389: both columns, the CHECK and V390's stamp are gone, as on a store that last ran an older build. */
        await using (var rewind = new NpgsqlCommand(
            "ALTER TABLE config.config_monitored_servers DROP CONSTRAINT config_monitored_servers_azure_resource_id_check, DROP COLUMN azure_resource_id; "
            + "ALTER TABLE collect.pg_cpu_utilization DROP COLUMN memory_percent; DELETE FROM darling_schema_version WHERE version >= 390", connection))
        {
            await rewind.ExecuteNonQueryAsync(ct);
        }

        Assert.Equal(0, await ColumnCountAsync(connection, ct));
        Assert.Equal(LadderCounts.Above(389), await PgMigrations.MigrateAsync(connection, ct));
        Assert.Equal(2, await ColumnCountAsync(connection, ct));
        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }
}
