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
/// #12875 (V408): <c>patroni_urls</c> seeded from darling.json, read back by the provider, written through its function by the web and mcp
/// roles only, readable by the viewer, and bounded by the CHECK. #1776 own-store: the test mints its own database through <c>ScratchPostgres</c>.
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class PatroniUrlsLiveTests
{
    private static readonly string RolePassword = Convert.ToHexString(RandomNumberGenerator.GetBytes(16));

    [Fact]
    public async Task TheFileSeedsTheValue_TheFunctionWritesItForWebAndMcp_AndTheViewerOnlyReadsIt()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the patroni_urls live test.");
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
            Servers = [new MonitoredServer { Name = "pg-seeded", Host = "pg-seeded.example.test", Engine = "postgres", Port = 5432, PatroniUrls = " https://pg1:8008,https://pg2:8008 " }],
        };
        var provider = new StoreConfigProvider(owner);
        await provider.SeedIfEmptyAsync(config, ct);
        var server = (await provider.LoadViewAsync(new DarlingConfig(), ct))!.EnabledServers.Single();
        Assert.Equal("https://pg1:8008, https://pg2:8008", server.PatroniUrls);

        await ExecAsync(owner, DarlingManagedRoles.BuildSetPatroniUrlsFunctionSql("config"), ct);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var roles = new Dictionary<string, string> { ["web"] = "pat_web_" + suffix, ["mcp"] = "pat_mcp_" + suffix, ["viewer"] = "pat_view_" + suffix };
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
            var set = $"SELECT config.set_monitored_server_patroni_urls({id}, ' https://pg3:8008 ')";
            var read = $"SELECT patroni_urls FROM config_monitored_servers WHERE server_id = {id}";
            foreach (var product in new[] { "web", "mcp" })
            {
                await using var source = SourceFor(ownerString, roles[product]);
                Assert.Equal("saved", await ScalarAsync(source, set, ct));
                Assert.Equal("https://pg3:8008", await ScalarAsync(source, read, ct));
                Assert.Equal("saved", await ScalarAsync(source, $"SELECT config.set_monitored_server_patroni_urls({id}, '  ')", ct));
                Assert.Null(await ScalarAsync(source, read, ct));
                Assert.Equal("invalid_value", await ScalarAsync(source, $"SELECT config.set_monitored_server_patroni_urls({id}, repeat('a', 1001))", ct));
            }

            await using var viewer = SourceFor(ownerString, roles["viewer"]);
            Assert.Null(await ScalarAsync(viewer, read, ct));
            var refused = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync(viewer, set, ct));
            Assert.Equal("42501", refused.SqlState);

            var check = await Assert.ThrowsAsync<PostgresException>(() =>
                ExecAsync(owner, $"UPDATE config_monitored_servers SET patroni_urls = repeat('a', 1001) WHERE server_id = {id}", ct));
            Assert.Equal(PgPatroniUrlsColumn.ConstraintName, check.ConstraintName);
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

            var patroni = statement.Contains("patroni_urls", StringComparison.Ordinal);
            if (!patroni && ViewerGrantReplay.CannotReplayOnScratchStore(statement))
            {
                continue;
            }

            /* Table and schema grants give the role its reads; other functions do not exist here. */
            if (!patroni && statement.Contains(" FUNCTION ", StringComparison.Ordinal))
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
