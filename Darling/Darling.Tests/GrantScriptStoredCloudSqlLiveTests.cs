// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.IO;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#13192: a registered server is mostly an IP address, so <c>--grant-script</c> takes Cloud SQL from what the service stored.</summary>
public sealed class GrantScriptStoredCloudSqlLiveTests
{
    [Fact]
    public async Task TheConnectUpsert_StoresWhatTheProbeFound()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, source, _) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratch;
        await using var sourceHolder = source;
        foreach (var cloudSql in new[] { true, false })
        {
            await DarlingObservability.UpsertServerAsync(source, new ServerRuntime
            {
                Config = new MonitoredServer { Name = "alpha", Host = "alpha" },
                ConnectionString = "Server=alpha",
                Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.SqlServer, SqlMajorVersion = 16, IsCloudSql = cloudSql },
                StorageName = "alpha",
                ServerId = 1319203,
            }, null, ct);
            await using var read = source.CreateCommand("SELECT is_cloud_sql FROM servers WHERE server_id = 1319203");
            Assert.Equal(cloudSql, await read.ExecuteScalarAsync(ct));
        }
    }

    [Fact]
    public async Task ARegisteredServer_GetsTheCloudSqlForm_WhenTheStoreSaysItIsCloudSql()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, owner, ownerString) = await ServerAddViewerRoleLiveTests.OpenAsync(ct);
        await using var scratchHolder = scratch;
        await using var ownerHolder = owner;
        await using (var command = owner.CreateCommand(
            "INSERT INTO config_monitored_servers (server_id, name, host, auth, username) VALUES "
            + "(1319201, 'alpha', '203.0.113.10', 'sql', 'pm_monitor'), (1319202, 'beta', '203.0.113.11', 'sql', 'pm_monitor'); "
            + "INSERT INTO servers (server_id, server_name, is_cloud_sql) VALUES (1319201, 'alpha', true), (1319202, 'beta', false);"))
        {
            await command.ExecuteNonQueryAsync(ct);
        }

        var root = Directory.CreateTempSubdirectory("darling-grant-cloudsql-");
        try
        {
            var config = Path.Combine(root.FullName, "darling.json");
            await File.WriteAllTextAsync(
                config, "{ \"postgres\": { \"connectionString\": " + JsonSerializer.Serialize(ownerString) + " }, \"servers\": [] }", ct);

            Assert.Contains("GRANT VIEW SERVER STATE TO [pm_monitor] AS CustomerDbRootRole;", await RunAsync("alpha"), StringComparison.Ordinal);
            Assert.Contains("GRANT CONNECT ANY DATABASE TO [pm_monitor];", await RunAsync("beta"), StringComparison.Ordinal);

            async Task<string> RunAsync(string name)
            {
                var output = new StringWriter();
                var error = new StringWriter();
                var exit = await DarlingCliCommands.GrantScriptAsync([name, "--config", config], output, error, ct);
                Assert.True(exit == 0, error.ToString());
                return output.ToString();
            }
        }
        finally
        {
            root.Delete(true);
        }
    }
}
