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
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V413 (#13213): the Google resource name of a server entry, against a real store: the rung, the seed, and the function that only the web and
/// mcp roles may call. #1776 own-store: each test mints its own database through <c>ScratchPostgres</c>.
/// </summary>
[Collection("pg-cluster-roles")]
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

    private static readonly string RolePassword = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));

    [Fact]
    public async Task TheFileSeedsTheValue_TheFunctionWritesItForWebAndMcp_AndTheViewerOnlyReadsIt()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the google_resource_name live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        var ownerString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath }.ConnectionString;
        await using (var connection = new NpgsqlConnection(ownerString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, null, ct);
        }

        await using var owner = NpgsqlDataSource.Create(ownerString);
        var config = new DarlingConfig
        {
            Servers = [new MonitoredServer { Name = "pg-seeded", Host = "pg-seeded.example.test", Engine = "postgres", Port = 5432, GoogleResourceName = " /" + CloudSql + " " }],
        };
        var provider = new StoreConfigProvider(owner);
        await provider.SeedIfEmptyAsync(config, ct);
        var server = (await provider.LoadViewAsync(new DarlingConfig(), ct))!.EnabledServers.Single();
        Assert.Equal(CloudSql, server.GoogleResourceName);

        await ExecAsync(owner, DarlingManagedRoles.BuildSetGoogleResourceNameFunctionSql("config"), ct);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var roles = new Dictionary<string, string> { ["web"] = "goo_web_" + suffix, ["mcp"] = "goo_mcp_" + suffix, ["viewer"] = "goo_view_" + suffix };
        var succeeded = false;
        try
        {
            foreach (var (product, role) in roles)
            {
                await ExecAsync(owner, $"CREATE ROLE {role} LOGIN NOSUPERUSER PASSWORD '{RolePassword}'", ct);
                foreach (var statement in Grants(product, role, scratch.DatabaseName))
                {
                    await ExecAsync(owner, statement, ct);
                }
            }

            var id = server.ServerId;
            var set = $"SELECT config.set_monitored_server_google_resource_name({id}, ' {AlloyDb} ')";
            var read = $"SELECT google_resource_name FROM config_monitored_servers WHERE server_id = {id}";
            foreach (var product in new[] { "web", "mcp" })
            {
                await using var source = SourceFor(ownerString, roles[product]);
                Assert.Equal("saved", await ScalarAsync(source, set, ct));
                Assert.Equal(AlloyDb, await ScalarAsync(source, read, ct));
                Assert.Equal("saved", await ScalarAsync(source, $"SELECT config.set_monitored_server_google_resource_name({id}, '  ')", ct));
                Assert.Null(await ScalarAsync(source, read, ct));
                Assert.Equal("invalid_value", await ScalarAsync(source, $"SELECT config.set_monitored_server_google_resource_name({id}, 'projects/Orders/instances/db')", ct));
            }

            await using var viewer = SourceFor(ownerString, roles["viewer"]);
            Assert.Null(await ScalarAsync(viewer, read, ct));
            var refused = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync(viewer, set, ct));
            Assert.Equal("42501", refused.SqlState);

            var check = await Assert.ThrowsAsync<PostgresException>(() =>
                ExecAsync(owner, $"UPDATE config_monitored_servers SET google_resource_name = 'projects/Orders/instances/db' WHERE server_id = {id}", ct));
            Assert.Equal(PgGoogleResourceName.ConstraintName, check.ConstraintName);
            succeeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(succeeded, async () =>
            {
                foreach (var role in roles.Values)
                {
                    await ExecAsync(owner, $"DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN DROP OWNED BY {role}; DROP ROLE {role}; END IF; END $$", CancellationToken.None);
                }
            });
        }
    }

    /* The batch's own grants and revokes for one product role, replayed for a throwaway role. The function grants are taken by name,
       because the replay helper skips functions a scratch store does not hold. */
    private static IEnumerable<string> Grants(string product, string role, string database)
    {
        var batch = DarlingManagedRoles.BuildProvisioningSql(ProvisioningTestSecrets.Admin, ProvisioningTestSecrets.Viewer, ProvisioningTestSecrets.Mcp);
        var uncommented = string.Join('\n', batch.Split('\n').Where(l => !l.TrimStart().StartsWith("--", StringComparison.Ordinal)));
        foreach (var raw in uncommented.Split(';'))
        {
            var statement = raw.Trim();
            var isGrant = statement.StartsWith("GRANT ", StringComparison.Ordinal);
            if (!isGrant && !statement.StartsWith("REVOKE ", StringComparison.Ordinal))
            {
                continue;
            }

            var marker = isGrant ? " TO " : " FROM ";
            var at = statement.LastIndexOf(marker, StringComparison.Ordinal);
            if (at < 0 || !statement[(at + marker.Length)..].Split(',').Select(t => t.Trim()).Contains(product, StringComparer.Ordinal))
            {
                continue;
            }

            var google = statement.Contains("google_resource_name", StringComparison.Ordinal);
            if (!google && ViewerGrantReplay.CannotReplayOnScratchStore(statement))
            {
                continue;
            }

            /* Table and schema grants give the role its reads; other functions do not exist here. */
            if (!google && statement.Contains(" FUNCTION ", StringComparison.Ordinal))
            {
                continue;
            }

            yield return ViewerGrantReplay.OnDatabase(statement[..at], database) + marker + role;
        }
    }

    private static NpgsqlDataSource SourceFor(string ownerString, string role) =>
        NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(ownerString) { Username = role, Password = RolePassword }.ConnectionString);

    private static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<string?> ScalarAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        return await command.ExecuteScalarAsync(ct) as string;
    }
}
