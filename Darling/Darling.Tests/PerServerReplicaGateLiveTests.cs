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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// #12027: the per-server <c>get_collection_health</c> reads the stored PostgreSQL role and major, as the fleet form does, so the four
/// writer-only collectors of a read replica read <c>not_collected</c> with the replica sentence while their old logged rows are still inside the
/// seven-day window. Once the stored role is a writer again they count as before, and a role no connect has reported (NULL) makes no claim.
/// </summary>
public sealed class PerServerReplicaGateLiveTests
{
    private const int ServerId = 12_027_001;
    private const string ServerName = "pg-failover";
    private const int Major = 17;
    private static readonly string[] WriterOnly = { "pg_autovacuum_stats", "pg_index_bloat", "pg_index_usage_stats", "pg_table_bloat_stats", "pg_subscription_stats" };

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AReplicasWriterOnlyCollectors_ReadNotCollectedWithTheReplicaSentence_UntilTheStoredRoleIsAWriterAgain()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the per-server replica gate test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

            await ExecuteAsync(connection, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date) VALUES (12027001, 'pg-failover', 'pg-failover', TRUE, 'postgres', 17, TRUE, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
            foreach (var name in WriterOnly.Append("pg_database_stats"))
            {
                await LogAsync(connection, name, ct);
            }

            /* The Viewer's own read of the same column feeds its Collection Health gate. */
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            Assert.True((await viewer.GetPostgresGateFactsAsync(ServerId, ct)).IsInRecovery);

            foreach (var full in new[] { false, true })
            {
                var replica = await NotCollectedAsync(postgres, full, ct);
                foreach (var name in WriterOnly)
                {
                    Assert.Equal(
                        CollectorEngineCapability.NotCollectedMessage(ServerName, 0, MonitoredEngineKind.Postgres, name, AwsRdsKind.None, null, 0, Major, true),
                        replica[name]);
                    Assert.Contains("read replica", replica[name], StringComparison.Ordinal);
                }

                Assert.DoesNotContain("pg_database_stats", replica.Keys);
            }

            await ExecuteAsync(connection, "UPDATE servers SET is_in_recovery = FALSE WHERE server_id = 12027001", ct);
            var promoted = await NotCollectedAsync(postgres, false, ct);
            Assert.All(WriterOnly, name => Assert.DoesNotContain(name, promoted.Keys));
            Assert.False((await viewer.GetPostgresGateFactsAsync(ServerId, ct)).IsInRecovery);

            await ExecuteAsync(connection, "UPDATE servers SET is_in_recovery = NULL WHERE server_id = 12027001", ct);
            var unreported = await NotCollectedAsync(postgres, false, ct);
            Assert.All(WriterOnly, name => Assert.DoesNotContain(name, unreported.Keys));
            Assert.Null((await viewer.GetPostgresGateFactsAsync(ServerId, ct)).IsInRecovery);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#12875, #12844: once the Patroni or PgBouncer address is removed, the old failed runs of its collectors count as failing on no fleet or
    /// per-server read, and the message names no engine gap. While the address is set they do count.</summary>
    [Theory]
    [InlineData("patroni_urls", "https://pg1:8008", "Patroni address", "pg_patroni_cluster", "pg_patroni_history")]
    [InlineData("pgbouncer_addresses", "pg1:6432", "PgBouncer address", "pg_pgbouncer_pools", "pg_pgbouncer_stats")]
    public async Task ARemovedAddress_TakesItsOldFailedRunsOutOfEveryHealthRead(string column, string address, string named, string first, string second)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the per-server address gate test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecuteAsync(connection, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date) VALUES (12027001, 'pg-failover', 'pg-failover', TRUE, 'postgres', 17, FALSE, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
        await ExecuteAsync(connection, "INSERT INTO config_monitored_servers (server_id, name, host, " + column + ") VALUES (12027001, 'pg-failover', 'pg.example.test', '" + address + "')", ct);
        await LogAsync(connection, "pg_database_stats", ct);
        await ExecuteAsync(connection, "INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, error_message, duration_ms, rows_collected) SELECT 900 + n, (now() AT TIME ZONE 'UTC') - make_interval(hours => n), 12027001, 'pg-failover', c, 'ERROR', 'address 1: HTTP 500.', 10, 0 FROM generate_series(1, 5) AS n CROSS JOIN LATERAL (VALUES (CASE WHEN n % 2 = 0 THEN '" + first + "' ELSE '" + second + "' END)) AS v(c)", ct);

        async Task<(int Fleet, int ViewerFleet, int ViewerTab)> FailingAsync()
        {
            var read = typeof(DarlingFleetReader).GetMethod("ReadFailingCollectorCountsAsync", BindingFlags.NonPublic | BindingFlags.Static)
                ?? throw new InvalidOperationException("ReadFailingCollectorCountsAsync not found");
            var fleet = await (Task<Dictionary<int, DarlingFleetReader.CollectorCounts>>)read.Invoke(null, [postgres, DateTime.UtcNow, ct])!;
            /* A new instance each time: the fleet read is cached for some seconds. */
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var viewerFleet = (await viewer.GetFleetCollectionHealthByServerAsync(ct))[ServerId];
            var tab = await viewer.GetCollectionHealthAsync(ServerId, ct);
            var facts = await viewer.GetPostgresGateFactsAsync(ServerId, ct);
            ViewerServerTab.ApplyEngineGate(tab, ServerName, 0, MonitoredEngineKind.Postgres, AwsRdsKind.None, null, 0, Major, facts.IsInRecovery, facts.Addresses);
            return (fleet[ServerId].Failing, viewerFleet.Count(r => r.HealthStatus == "FAILING" && !r.EngineGated), tab.Count(r => r.HealthStatus == "FAILING" && !r.EngineGated));
        }

        Assert.Equal((2, 2, 2), await FailingAsync());
        Assert.DoesNotContain(first, (await NotCollectedAsync(postgres, false, ct)).Keys);

        await ExecuteAsync(connection, "UPDATE config_monitored_servers SET " + column + " = ' ' WHERE server_id = 12027001", ct);

        Assert.Equal((0, 0, 0), await FailingAsync());
        var removed = await NotCollectedAsync(postgres, false, ct);
        Assert.All(new[] { first, second }, name => Assert.Contains(named, removed[name], StringComparison.Ordinal));
    }

    /// <summary>#12844: Amazon RDS runs no Patroni, so its collectors are not collected there with or without an address, and no message asks for one.
    /// PgBouncer can sit in front of RDS, so its collectors are due once their address is set.</summary>
    [Fact]
    public async Task AnRdsServer_IsGatedForPatroniWithOrWithoutAnAddress_AndNotForPgBouncer()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the RDS address gate test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecuteAsync(connection, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, is_aws_rds, postgres_major_version, is_in_recovery, created_date, modified_date) VALUES (12027001, 'pg-failover', 'pg-failover', TRUE, 'postgres', TRUE, 17, FALSE, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC')", ct);
        await ExecuteAsync(connection, "INSERT INTO config_monitored_servers (server_id, name, host) VALUES (12027001, 'pg-failover', 'pg.example.test')", ct);
        await LogAsync(connection, "pg_database_stats", ct);
        string[] patroni = ["pg_patroni_cluster", "pg_patroni_history"];

        foreach (var addressed in new[] { false, true })
        {
            if (addressed)
            {
                await ExecuteAsync(connection, "UPDATE config_monitored_servers SET patroni_urls = 'https://pg1:8008', pgbouncer_addresses = 'pg1:6432' WHERE server_id = 12027001", ct);
            }

            var gated = (await FleetEngineGatedCollectors.ReadAsync(postgres, 30, ct))[ServerId];
            var messages = await NotCollectedAsync(postgres, false, ct);
            Assert.All(patroni, name =>
            {
                Assert.Contains(name, gated);
                Assert.Contains("self-hosted", messages[name], StringComparison.Ordinal);
                Assert.DoesNotContain("address", messages[name], StringComparison.Ordinal);
            });
            Assert.Equal(!addressed, gated.Contains("pg_pgbouncer_pools"));
            Assert.Equal(!addressed, messages.ContainsKey("pg_pgbouncer_pools"));
        }
    }

    /// <summary>#12844: the fleet form lists a server with no address under <c>not_applicable</c>, and one with an address and no run as <c>no_run_in_window</c>.</summary>
    [Theory]
    [InlineData("pg_patroni_cluster", "patroni_urls")]
    [InlineData("pg_pgbouncer_pools", "pgbouncer_addresses")]
    public async Task TheFleetForm_ListsAServerWithNoAddressAsNotApplicable(string collector, string column)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to run the fleet address gate test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await ExecuteAsync(connection, "INSERT INTO servers (server_id, server_name, display_name, is_enabled, engine_kind, postgres_major_version, is_in_recovery, created_date, modified_date) SELECT id, name, name, TRUE, 'postgres', 17, FALSE, now() AT TIME ZONE 'UTC', now() AT TIME ZONE 'UTC' FROM (VALUES (12027001, 'pg-none'), (12027002, 'pg-set')) AS v(id, name)", ct);
        await ExecuteAsync(connection, "INSERT INTO config_monitored_servers (server_id, name, host, " + column + ") VALUES (12027001, 'pg-none', 'a.example.test', NULL), (12027002, 'pg-set', 'b.example.test', 'https://pg1:8008')", ct);

        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, "*", collector_name: collector, cancellationToken: ct));
        var root = doc.RootElement;
        Assert.Equal("pg-none", Assert.Single(root.GetProperty("not_applicable").EnumerateArray()).GetProperty("server_name").GetString());
        var due = Assert.Single(root.GetProperty("servers").EnumerateArray());
        Assert.Equal("pg-set", due.GetProperty("server_name").GetString());
        Assert.Equal("no_run_in_window", due.GetProperty("outcome").GetString());
        Assert.Equal(1, root.GetProperty("servers_with_no_run").GetInt32());
    }

    /// <summary>The collectors the tool lists as <c>not_collected</c>, with their messages.</summary>
    private static async Task<Dictionary<string, string>> NotCollectedAsync(NpgsqlDataSource postgres, bool full, CancellationToken ct)
    {
        using var doc = JsonDocument.Parse(await DarlingMcpDataTools.GetCollectionHealth(postgres, ServerName, full_detail: true, logger: null, collector_name: null, hours_back: null, responseByteBudget: full ? PerformanceMonitor.Common.McpResponseBudget.DefaultBytes : null, ct));
        return doc.RootElement.GetProperty("collectors").EnumerateArray()
            .Where(r => r.TryGetProperty("status", out var s) && s.GetString() == "not_collected")
            .ToDictionary(r => r.GetProperty("collector").GetString()!, r => r.GetProperty("message").GetString()!);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task LogAsync(NpgsqlConnection connection, string collector, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            """
            INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, status, duration_ms, rows_collected)
            VALUES ($1, $2, $3, $4, $5, 'SUCCESS', 100, 10)
            """, connection);
        command.Parameters.AddWithValue(CollectionIdGenerator.Next());
        command.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow.AddMinutes(-5), DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(ServerName);
        command.Parameters.AddWithValue(collector);
        await command.ExecuteNonQueryAsync(ct);
    }
}
