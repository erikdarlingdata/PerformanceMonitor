/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Edit = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>The optional columns of a new server definition: each value is stored in its own column and in no other.</summary>
/* #1776 own-store: the database is this class's own, made through ScratchPostgres. */
public sealed class AddServersOptionalColumnsRowsLiveTests
{
    private static readonly Edit.ServerProbe Reachable = (_, _) => Task.FromResult(
        new ConnectionProbeResult(true, 15, 3, "Enterprise", false, false, false, true, null));

    [Fact]
    public async Task EachOptionalValue_IsStoredInItsOwnColumn()
    {
        const string Role = "arn:aws:iam::123456789012:role/darling-monitor";
        const string Azure = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg1/providers/Microsoft.DBforPostgreSQL/flexibleServers/opt-azure";
        const string Google = "projects/test-project/instances/opt-google";
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var searchPath = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var store = NpgsqlDataSource.Create(searchPath.ConnectionString);
        const string Login = "\"auth\":\"SQL\",\"username\":\"monitor\",\"password\":\"pw-secret-1\"";
        (string Host, string Json, string Stored)[] cases =
        [
            ("opt-aws.example.test", $"\"engine\":\"postgres\",\"aws_role_arn\":\"{Role}\",\"aws_external_id\":\"tenant-1234\"", Role + "|tenant-1234|-|-|-|-"),
            ("opt-replica.example.test", "\"query_store_replica\":\"opt-listener.example.test\"", "-|-|opt-listener.example.test|-|-|-"),
            ("opt-azure.postgres.database.azure.com", $"\"engine\":\"postgres\",\"azure_resource_id\":\"{Azure}\"", "-|-|-|" + Azure + "|-|-"),
            ("opt-patroni.example.test", "\"engine\":\"postgres\",\"patroni_urls\":\"https://pg1:8008\"", "-|-|-|-|https://pg1:8008|-"),
            ("opt-google.example.test", $"\"engine\":\"postgres\",\"google_resource_name\":\"{Google}\"", "-|-|-|-|-|" + Google),
        ];

        var answer = await Edit.AddServersFromHostCommandLineAsync(store,
            "[" + string.Join(",", cases.Select(c => $"{{\"host\":\"{c.Host}\",{Login},{c.Json}}}")) + "]", TestKeyRings.Healthy, Reachable);

        foreach (var (host, _, stored) in cases)
        {
            await using var read = store.CreateCommand("""
                SELECT concat_ws('|', COALESCE(aws_role_arn, '-'), COALESCE(aws_external_id, '-'), COALESCE(query_store_replica, '-'),
                    COALESCE(azure_resource_id, '-'), COALESCE(patroni_urls, '-'), COALESCE(google_resource_name, '-'))
                FROM config_monitored_servers WHERE host = $1
                """);
            read.Parameters.AddWithValue(host);
            var row = (string?)await read.ExecuteScalarAsync(ct);
            Assert.True(stored == row, $"{host}: expected {stored}, stored {row ?? "nothing"}. The add answered {answer}");
        }
    }
}
