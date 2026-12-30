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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3299 gated live round-trip (DARLING_TEST_PG) for the evaluate-now tool's PLUMBING: server resolution
/// (<see cref="DarlingServerResolver.LoadEnabledAsync"/>) + scope filtering + the shared
/// <see cref="CustomAlertEvaluator.EvaluateScalarNowAsync"/> seam compiling and running the rule's metric on
/// the store + the JSON shape. It cannot be a pure test (the seam runs real compose SQL). On a freshly-migrated
/// store the collect tables are empty, so the metric reads no-data — which is exactly the wiring this proves:
/// the query runs against a real (empty) table and comes back null rather than throwing.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertEvaluateNowLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the evaluate-now live test.");
        return connectionString!;
    }

    [Fact]
    public async Task TestCustomAlertRule_RunsTheMetricPerInScopeServer_AndReportsNoDataOnAnEmptyStore()
    {
        var connectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using (var migrate = new NpgsqlConnection(connectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var dataSourceConnectionString = new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString;

        await using var dataSource = NpgsqlDataSource.Create(dataSourceConnectionString);

        const int serverId = 991301;
        var storageName = "car_eval_srv_" + Guid.NewGuid().ToString("N");
        var ruleName = "car_eval_" + Guid.NewGuid().ToString("N");
        var definition =
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}," +
            "\"scope\":{\"mode\":\"servers\",\"servers\":[\"" + storageName + "\"]}}";

        var bodySucceeded = false;
        long ruleId = 0;
        try
        {
            // Register the synthetic server so the resolver's in-scope filter finds exactly it (the rule is
            // scoped to this storage name, so no other server on the store is in scope — deterministic).
            await using (var insert = dataSource.CreateCommand(
                "INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $3)"))
            {
                insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = storageName });
                insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = "Eval Now Test Server" });
                await insert.ExecuteNonQueryAsync(ct);
            }

            var created = Assert.IsType<CustomAlertRuleResult.Ok>(
                await new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds).CreateAsync(ruleName, null, definition, true, "test", ct));
            ruleId = created.Rule!.Id;

            var json = await DarlingMcpCustomAlertTools.TestCustomAlertRule(dataSource, ruleId, definition: null);
            var response = (JsonObject)JsonNode.Parse(json)!;

            Assert.Equal(ruleId, (long?)response["rule_id"]);
            Assert.Equal(ruleName, (string?)response["name"]);
            Assert.False(string.IsNullOrEmpty((string?)response["note"])); // the hysteresis caveat is always present

            var results = (JsonArray)response["results"]!;
            var only = Assert.Single(results);
            var row = (JsonObject)only!;
            Assert.Equal("Eval Now Test Server", (string?)row["server"]);
            Assert.Null(row["current_value"]);          // empty store -> no data
            Assert.True((bool)row["no_data"]!);
            Assert.False((bool)row["breaching"]!);       // no-data is never a breach
            Assert.Null(row["severity"]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                // The cleanup connection has no search_path; `servers` is created unqualified (its schema
                // depends on the migrate session's path), so set the store's path and use bare names — one
                // statement per command since Npgsql positional params can't ride a multi-statement batch.
                using (var setPath = new NpgsqlCommand("SET search_path TO collect, config, public", cleanup))
                {
                    await setPath.ExecuteNonQueryAsync(cleanupCt);
                }

                using (var rule = new NpgsqlCommand("DELETE FROM custom_alert_rules WHERE name = $1", cleanup))
                {
                    rule.Parameters.AddWithValue(ruleName);
                    await rule.ExecuteNonQueryAsync(cleanupCt);
                }

                using var server = new NpgsqlCommand("DELETE FROM servers WHERE server_id = $1", cleanup);
                server.Parameters.AddWithValue(serverId);
                await server.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    /// <summary>#14157: a rule test and a replay answer the connection keys of two servers that share a display name, and the display name of
    /// a server that has its own.</summary>
    [Fact]
    public async Task RuleTestAndBacktest_TwoServersWithOneDisplayName_AnswerTheirConnectionKeys()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString);
        await using (var insert = dataSource.CreateCommand(
            "INSERT INTO servers (server_id, server_name, display_name) VALUES (1, 'sql-a.example.com', 'Sales Reporting'), "
            + "(2, 'sql-b.example.com', 'Sales Reporting'), (3, 'sql-c.example.com', 'Billing')"))
        {
            await insert.ExecuteNonQueryAsync(ct);
        }

        const string Rule =
            "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25},"
            + "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1},\"scope\":{\"mode\":\"all\"}}";
        string[] expected = ["Billing", "sql-a.example.com", "sql-b.example.com"];

        Assert.Equal(expected, Names(await DarlingMcpCustomAlertTools.TestCustomAlertRule(dataSource, null, Rule), "results"));
        Assert.Equal(expected, Names(await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(dataSource, definition: Rule, cancellationToken: ct), "servers"));
        Assert.Equal(["sql-b.example.com"], Names(await DarlingMcpCustomAlertTools.BacktestCustomAlertRule(
            dataSource, definition: Rule, servers: "sql-b.example.com", cancellationToken: ct), "servers"));

        static string[] Names(string json, string list) =>
            ((JsonArray)JsonNode.Parse(json)![list]!).Select(row => (string)row!["server"]!).Order(StringComparer.Ordinal).ToArray();
    }

    /// <summary>#13393: the service's stop token ends a rule test whose store read is stuck. The read waits on a table lock the test holds.</summary>
    [Fact]
    public async Task TheViewersRuleTestCommand_EndsWhenTheServiceStops()
    {
        var connectionString = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;

        await using var locker = new NpgsqlConnection(connectionString);
        await locker.OpenAsync(ct);
        await PgMigrations.MigrateAsync(locker, ct);

        var application = "rule_test_stop_" + Guid.NewGuid().ToString("N");
        await using var dataSource = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = "collect,config,public",
            ApplicationName = application,
        }.ConnectionString);

        const int serverId = 991302;
        var storageName = "car_stop_srv_" + Guid.NewGuid().ToString("N");
        var args = new JsonObject
        {
            ["definition"] = JsonNode.Parse(
                "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25}," +
                "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}," +
                "\"scope\":{\"mode\":\"servers\",\"servers\":[\"" + storageName + "\"]}}"),
        }.ToJsonString();

        var bodySucceeded = false;
        try
        {
            await using (var insert = dataSource.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $2)"))
            {
                insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
                insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = storageName });
                await insert.ExecuteNonQueryAsync(ct);
            }

            /* A first test fills the cached rollup probe, so the only read that meets the lock is the rule's own. */
            await DarlingMcpCustomAlertTools.TestCustomAlertRule(dataSource, null, JsonNode.Parse(args)!["definition"]!.ToJsonString());

            using var stop = new CancellationTokenSource();
            var executor = new DarlingCommandExecutor(dataSource, new NoHost(), "rule-test-stop", null, customAlertStore: dataSource);
            Task running;
            await using (var hold = await locker.BeginTransactionAsync(ct))
            {
                await using (var take = new NpgsqlCommand("LOCK TABLE collect.wait_stats IN ACCESS EXCLUSIVE MODE", locker, hold))
                {
                    await take.ExecuteNonQueryAsync(ct);
                }

                running = executor.ExecuteAndReportAsync(new ClaimedCommand(-1, "test_custom_alert_rule", null, args, "test"), stop.Token);
                await TestWait.UntilAsync(async () =>
                {
                    await using var probe = new NpgsqlCommand(
                        "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1 AND wait_event_type = 'Lock'", locker, hold);
                    probe.Parameters.AddWithValue(application);
                    return (long)(await probe.ExecuteScalarAsync(ct))! > 0;
                }, "the rule's read to wait on the lock", TimeSpan.FromSeconds(30), ct);

                await stop.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running.WaitAsync(TimeSpan.FromSeconds(20), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(connectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                using (var setPath = new NpgsqlCommand("SET search_path TO collect, config, public", cleanup))
                {
                    await setPath.ExecuteNonQueryAsync(cleanupCt);
                }

                using var server = new NpgsqlCommand("DELETE FROM servers WHERE server_id = $1", cleanup);
                server.Parameters.AddWithValue(serverId);
                await server.ExecuteNonQueryAsync(cleanupCt);
            });
        }
    }

    private sealed class NoHost : IDarlingCommandHost
    {
        public Task<CommandOutcome> SnapshotNowAsync(int serverId, IReadOnlyList<string>? collectors, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> AnalyzeNowAsync(int serverId, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> PurgeNowAsync(int? customRetentionDays, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> FetchPlanAsync(int serverId, PlanFetchRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> ExecuteActualPlanAsync(int serverId, ActualPlanRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> TestHypotheticalIndexAsync(int serverId, HypotheticalIndexRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<CommandOutcome> FetchActiveQueriesLiveAsync(int serverId, CancellationToken cancellationToken) => throw new NotSupportedException();
    }
}
