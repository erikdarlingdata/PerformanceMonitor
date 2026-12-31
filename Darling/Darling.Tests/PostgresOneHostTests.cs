/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;
using Core = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>#12824: a PostgreSQL entry's host takes one server, on every way in; SQL Server keeps <c>host,port</c>.</summary>
/* #1776 own-store: the one live test mints its own database. */
public sealed class PostgresOneHostTests
{
    private static string? Cs => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Theory]
    [InlineData("pg1,pg2", PostgresHostSetting.OneServerMessage)]
    [InlineData("pg1,5432", PostgresHostSetting.PortMessage)]
    [InlineData("pg1, 5432 ", PostgresHostSetting.PortMessage)]
    [InlineData("pg1,", PostgresHostSetting.OneServerMessage)]
    [InlineData(",pg1", PostgresHostSetting.OneServerMessage)]
    [InlineData(",5432", PostgresHostSetting.OneServerMessage)]
    [InlineData("pg1.example.test", null)]
    [InlineData("fe80::1", null)]
    public void TheRule(string host, string? expected) => Assert.Equal(expected, PostgresHostSetting.Refusal(host));

    [Theory]
    [InlineData("postgres", "invalid")]
    [InlineData("sqlserver", "added")]
    public async Task AddServers_RefusesAComma_ForPostgresOnly(string engine, string status)
    {
        var definitions = new AddServerUnreadKeysTests.AcceptingDefinitions();
        var body = "[{\"host\":\"db1.example.test,5432\",\"engine\":\"" + engine
            + "\",\"auth\":\"SQL\",\"username\":\"monitor\",\"password\":\"Synth-Comma-Pw-1\"}]";

        var answer = await Core.AddServersAsync(
            definitions, body, AddServerUnreadKeysTests.Reachable, TestContext.Current.CancellationToken, ring: TestKeyRings.Healthy);

        var result = JsonNode.Parse(answer)!["results"]![0]!;
        Assert.Equal(status, result["status"]!.GetValue<string>());
        Assert.Equal(status == "added" ? 1 : 0, definitions.Written.Count);
    }

    [Theory]
    [InlineData("pg1", "pg1", null)]
    [InlineData("pg1", "pg1,pg2", PostgresHostSetting.OneServerMessage)]
    [InlineData("pg1,pg2", null, null)]
    [InlineData("pg1,pg2", "pg1,pg2", null)]
    public void TheViewer_HoldsOnlyANewOrChangedPostgresHost(string storedHost, string? host, string? expected)
    {
        var row = new MonitoredServerRow { Host = host ?? storedHost, Engine = MonitoredServerRow.EnginePostgres };
        Assert.Equal(expected, ViewerDataService.HostRefusal(row, storedHost, MonitoredServerRow.EnginePostgres));
    }

    [Fact]
    public async Task ConnectingAStoredCommaEntry_Warns()
    {
        var logger = new CapturingTestLogger();
        var config = new MonitoredServer { Name = "pg-comma", Host = "127.0.0.1,127.0.0.1", Engine = "postgres", Port = 1 };

        await Assert.ThrowsAnyAsync<Exception>(() => DarlingServerConnector.ConnectPostgresAsync(
            config, "Host=127.0.0.1;Port=1;Username=x;Password=x;Timeout=3", logger, TestContext.Current.CancellationToken));

        Assert.Contains(PostgresHostSetting.OneServerMessage, logger.Joined);
    }

    [Fact]
    public async Task TheSeed_LeavesOutAPostgresCommaEntry_AndAddsTheRest()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Cs), "Set DARLING_TEST_PG to run the live seed test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var config = new DarlingConfig();
        config.Servers.Add(new MonitoredServer { Name = "bad", Host = "pg1,pg2", Engine = "postgres", Auth = "sql", Username = "m", Password = "p" });
        config.Servers.Add(new MonitoredServer { Name = "good", Host = "pg3", Engine = "postgres", Auth = "sql", Username = "m", Password = "p" });
        config.Servers.Add(new MonitoredServer { Name = "sql", Host = "sql1,1433" });
        config.Servers.Add(new MonitoredServer { Name = "sql-again", Host = "sql1,1433" });

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var logger = new CapturingTestLogger();
        await new StoreConfigProvider(dataSource, logger).SeedIfEmptyAsync(config, ct);

        await using var command = dataSource.CreateCommand("SELECT name FROM config_monitored_servers ORDER BY name");
        await using var reader = await command.ExecuteReaderAsync(ct);
        var names = new System.Collections.Generic.List<string>();
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        Assert.Equal(new[] { "good", "sql" }, names.ToArray());
        Assert.Contains("sql-again", logger.Joined);
    }
}
