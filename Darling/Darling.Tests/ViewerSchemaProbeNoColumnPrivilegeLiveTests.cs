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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10991: the Viewer's store schema probe maps a fully migrated store to its real version for a role that holds USAGE on the store's
/// schemas and no table or column privilege. <c>information_schema.columns</c> shows only the columns a role holds a privilege on, so a
/// sentinel read there is false for such a role, and a top arm that needs it maps the store lower than it is. The sentinels the top arm
/// needs are found through <c>pg_attribute</c> and <c>to_regclass</c>, which answer whatever the role's privileges. The probe runs on a
/// scratch store, as the owner and then under the role, and both answers go through <c>MapProbedSchemaVersion</c>.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerSchemaProbeNoColumnPrivilegeLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the schema probe's role test (it mints its own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ARoleWithSchemaUsageAndNoColumnPrivilege_MapsAFullyMigratedStoreToTheTopVersion()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var map = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var names = map.GetParameters().Select(p => p.Name!).ToArray();
        var owner = await ProbeAsync(connection, names.Length, ct);
        Assert.Equal(PgStoreVersionsFunction.Version, (int)map.Invoke(null, owner.Cast<object>().ToArray())!);

        /* Roles are cluster-wide, so each run mints its own. CONNECT is PUBLIC's by default, and USAGE on both schemas lets to_regclass
           name their relations. No SELECT on any table, so information_schema shows the role none of their columns. */
        var role = "probe_nocol_" + Guid.NewGuid().ToString("N")[..8];
        var database = (string)(await ScalarAsync(connection, "SELECT current_database()", ct))!;
        await ExecAsync(connection, $"CREATE ROLE {role} NOLOGIN NOSUPERUSER", ct);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(connection, $"GRANT CONNECT ON DATABASE \"{database}\" TO {role}", ct);
            await ExecAsync(connection, $"GRANT USAGE ON SCHEMA collect, config TO {role}", ct);
            await ExecAsync(connection, $"SET ROLE {role}", ct);
            bool[] asRole;
            var roleBodySucceeded = false;
            try
            {
                Assert.False((bool)(await ScalarAsync(connection, "SELECT has_table_privilege('collect.database_size_stats', 'SELECT')", ct))!);
                Assert.False((bool)(await ScalarAsync(connection,
                    "SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'database_size_stats')", ct))!);
                asRole = await ProbeAsync(connection, names.Length, ct);
                roleBodySucceeded = true;
            }
            finally
            {
                /* RESET ROLE is a session setting: it has to run on the very session that took SET ROLE. */
                await LiveStoreCleanup.RunOwnedAsync(roleBodySucceeded, async () => await ExecAsync(connection, "RESET ROLE", ct));
            }

            var version = (int)map.Invoke(null, asRole.Cast<object>().ToArray())!;
            var lost = names.Where((_, i) => owner[i] && !asRole[i]).ToList();
            Assert.True(PgStoreVersionsFunction.Version == version,
                $"the role maps the store to {version}, not {PgStoreVersionsFunction.Version}; sentinels true for the owner and false for the role: {string.Join(", ", lost)}");
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecAsync(cleanup, $"DROP OWNED BY {role}", cleanupCt);
                await ExecAsync(cleanup, $"DROP ROLE IF EXISTS {role}", cleanupCt);
            });
        }
    }

    /// <summary>Runs the probe and reads every column, checking the probe has one column for each parameter of the map.</summary>
    private static async Task<bool[]> ProbeAsync(NpgsqlConnection connection, int arity, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(arity, reader.FieldCount);
        var values = new List<bool>(arity);
        for (var i = 0; i < reader.FieldCount; i++)
        {
            values.Add(reader.GetBoolean(i));
        }

        return values.ToArray();
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
