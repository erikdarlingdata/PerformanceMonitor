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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10193: a custom alert rule on a source whose rows exist only while something is happening (<c>running_jobs</c>) must CLEAR
/// when the rows stop, and must not be flagged as producing no data, while a rule on an always-collected source keeps freezing
/// on an empty window. The clear needs a successful collector run in the rule's window: with none the streak stays frozen. The replay halves run without a store. The sweep halves (DARLING_TEST_PG) drive the real
/// <see cref="CustomAlertEvaluator.EvaluateServerAsync"/> and its state store.
/// </summary>
[Collection("live-postgres")]
public sealed class CustomAlertNoRowsClearTests
{
    private const string RunningJobsRule =
        "{\"metric\":{\"source\":\"running_jobs\",\"measure\":\"runningjob_current_duration_s\",\"aggregate\":\"max\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":100}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":3}," +
        "\"scope\":{\"mode\":\"all\"}}";

    private const string CpuRule =
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25}," +
        "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":25}," +
        "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":3}," +
        "\"scope\":{\"mode\":\"all\"}}";

    private static readonly DateTime Start = new(2026, 10, 1, 12, 0, 0, DateTimeKind.Utc);

    private static CustomAlertRuleDefinition Parse(string json)
    {
        var (definition, error) = CustomAlertRuleDefinition.TryParse(json);
        Assert.True(definition is not null, error);
        return definition!;
    }

    private static CustomAlertBacktest.ServerReplay Replay(string json, int steps)
    {
        var times = Enumerable.Range(0, steps).Select(i => Start.AddMinutes(i)).ToArray();
        return new CustomAlertBacktest.ServerReplay(
            Parse(json), new CustomAlertBacktest.Target(7, "alpha-01", "alpha-01"), TimeSpan.FromMinutes(1), times);
    }

    // ---- The replay half: no store ----------------------------------------------------------------------------

    [Fact]
    public void TheReplay_OnRunningJobs_ClearsAfterClearSamplesEmptySteps()
    {
        var replay = Replay(RunningJobsRule, steps: 5);
        replay.Observe(replay.Steps[0], 500);
        Assert.True(replay.FiringAtEnd);

        replay.Observe(replay.Steps[1], null);
        replay.Observe(replay.Steps[2], null);
        Assert.True(replay.FiringAtEnd);
        Assert.Empty(replay.Clears);

        replay.Observe(replay.Steps[3], null);
        Assert.False(replay.FiringAtEnd);
        var clear = Assert.Single(replay.Clears);
        Assert.Equal(replay.Steps[3], clear.AtUtc);
        Assert.Null(clear.Value); // a no-rows clear has no value: not a 0 that was observed
        Assert.Equal(0, replay.NoDataSteps);
    }

    /// <summary>#10193: the backtest answer reports a no-rows clear's value as JSON null (the live resolve says "no rows in the
    /// window"), while the fire before it keeps the value that breached.</summary>
    [Fact]
    public async Task TheBacktestAnswer_ReportsANoRowsClearsValueAsJsonNull()
    {
        var replay = Replay(RunningJobsRule, steps: 5);
        var calls = 0;
        var run = await CustomAlertBacktest.ReplayAsync(
            new[] { replay }, (_, _, _) => Task.FromResult<double?>(calls++ == 0 ? 500 : null),
            CustomAlertBacktest.MaxQueries, TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);

        var answer = JsonNode.Parse(DarlingMcpCustomAlertTools.FormatBacktest(
            Parse(RunningJobsRule), null, null, TimeSpan.FromHours(1), Start.AddMinutes(5), run, Array.Empty<string>()))!;
        var server = answer["servers"]![0]!;
        Assert.Equal(500, (double)server["fires"]![0]!["value"]!);
        var clear = Assert.IsType<JsonObject>(Assert.Single(server["clears"]!.AsArray()));
        Assert.True(clear.ContainsKey("value"));
        Assert.Null(clear["value"]);
    }

    [Fact]
    public void TheReplay_OnAnAlwaysCollectedSource_FreezesOnEmptySteps()
    {
        var replay = Replay(CpuRule, steps: 7);
        replay.Observe(replay.Steps[0], 50);
        Assert.True(replay.FiringAtEnd);

        for (var i = 1; i < 7; i++)
        {
            replay.Observe(replay.Steps[i], null);
        }

        Assert.True(replay.FiringAtEnd);
        Assert.Empty(replay.Clears);
        Assert.Equal(6, replay.NoDataSteps);
    }

    [Fact]
    public void ARuleOnARowsOnlyWhileActiveSource_IsNotBreachedByAnEmptyWindow_WhateverTheOperator()
    {
        // "below 100" would breach a literal 0, so an empty window must not be tested against the predicate.
        var json = RunningJobsRule.Replace("\"ge\"", "\"lt\"", StringComparison.Ordinal);
        var replay = Replay(json, steps: 3);
        for (var i = 0; i < 3; i++)
        {
            replay.Observe(replay.Steps[i], null);
        }

        Assert.False(replay.FiringAtEnd);
        Assert.Empty(replay.Fires);
    }

    [Fact]
    public void TheReplay_OnRunningJobs_FreezesOnEmptyStepsWhereTheCollectorDidNotRun()
    {
        var replay = new CustomAlertBacktest.ServerReplay(
            Parse(RunningJobsRule), new CustomAlertBacktest.Target(7, "alpha-01", "alpha-01"), TimeSpan.FromMinutes(1),
            Enumerable.Range(0, 5).Select(i => Start.AddMinutes(i)).ToArray())
        {
            CollectorRanAt = _ => false,
        };
        replay.Observe(replay.Steps[0], 500);
        for (var i = 1; i < 5; i++)
        {
            replay.Observe(replay.Steps[i], null);
        }

        Assert.True(replay.FiringAtEnd);
        Assert.Empty(replay.Clears);
        Assert.Equal(4, replay.NoDataSteps);
    }

    [Fact]
    public void TheReplay_ClearsOnlyOnTheEmptyStepsWhereASuccessfulRunFallsInTheRuleWindow()
    {
        // A 15 minute window. The one run is at Start + 20 min: it covers the steps from Start + 20 min through Start + 35 min.
        var ran = CustomAlertBacktest.CollectorRanIn(new[] { Start.AddMinutes(20) }, TimeSpan.FromMinutes(15));
        Assert.False(ran(Start.AddMinutes(19)));
        Assert.True(ran(Start.AddMinutes(20)));
        Assert.True(ran(Start.AddMinutes(35)));
        Assert.False(ran(Start.AddMinutes(36)));
        Assert.False(CustomAlertBacktest.CollectorRanIn(Array.Empty<DateTime>(), TimeSpan.FromMinutes(15))(Start));
    }

    /// <summary>#12594: pg_session_states stores rows only while an old transaction exists, so the rule clears once it ends and the
    /// collector keeps running.</summary>
    [Fact]
    public async Task ASessionStateRule_ClearsAfterTheTransactionEnds()
    {
        const string Rule =
            "{\"metric\":{\"source\":\"pg_session_states\",\"measure\":\"pg_sess_xact_duration_ms\",\"aggregate\":\"max\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":100}," +
            "\"hysteresis\":{\"breachSamples\":1,\"clearSamples\":3}," +
            "\"scope\":{\"mode\":\"all\"}}";

        await RunAsync(
            Rule, "pg_session_states",
            @"INSERT INTO pg_session_states (collection_id, collection_time, server_id, server_name, xact_duration_ms)
              VALUES (1, (now() AT TIME ZONE 'UTC') - interval '1 minute', $1, $2, 60000)",
            expectClear: true, serverId: -125941, TestContext.Current.CancellationToken, collectorName: "pg_session_states");
    }

    // ---- The sweep half: the real evaluator and state store ---------------------------------------------------

    private sealed class CapturingDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Delivered { get; } = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            lock (Delivered)
            {
                Delivered.Add(outcome);
            }

            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return null;
        }
    }

    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the no-rows clear live test.");
        return connectionString!;
    }

    private static async Task<NpgsqlDataSource> MigrateAndOpenAsync(string connectionString, CancellationToken ct)
    {
        await using (var migrate = new NpgsqlConnection(connectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        var dataSourceConnectionString = new NpgsqlConnectionStringBuilder(connectionString)
        {
            SearchPath = "collect,config,public",
        }.ConnectionString;

        return NpgsqlDataSource.Create(dataSourceConnectionString);
    }

    private static async Task ExecAsync(NpgsqlDataSource dataSource, string sql, CancellationToken ct, params object[] values)
    {
        await using var command = dataSource.CreateCommand(sql);
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value });
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One sweep: clears the per-rule cadence gate (the evaluator clamps it to 30 s) so the pass runs now.</summary>
    private static async Task<CustomAlertRuleState> SweepAsync(
        CustomAlertEvaluator evaluator, CustomAlertStateStore state, long ruleId, int version, int serverId, string storage, CancellationToken ct)
    {
        var current = await state.LoadAsync(ruleId, serverId, version, ct);
        await state.SaveAsync(ruleId, serverId, current with { NextDueAt = null }, ct);
        await evaluator.EvaluateServerAsync(serverId, storage, storage, ct);
        return await state.LoadAsync(ruleId, serverId, version, ct);
    }

    private static async Task RunAsync(
        string ruleJson, string table, string seedSql, bool expectClear, int serverId, CancellationToken ct, bool logCollectorRun = true, string collectorName = "running_jobs")
    {
        var connectionString = RequireLivePostgres();
        await using var dataSource = await MigrateAndOpenAsync(connectionString, ct);

        var storage = "car_norows_srv_" + Guid.NewGuid().ToString("N");
        var ruleName = "car_norows_" + Guid.NewGuid().ToString("N");
        var json = ruleJson.Replace("\"mode\":\"all\"", "\"mode\":\"servers\",\"servers\":[\"" + storage + "\"]", StringComparison.Ordinal);
        var deliverer = new CapturingDeliverer();
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var state = new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(dataSource, "INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $3)", ct, serverId, storage, storage);
            var created = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync(ruleName, null, json, true, "test", ct));
            var ruleId = created.Rule!.Id;
            var version = created.Rule!.Version;
            var evaluator = new CustomAlertEvaluator(
                rules, state, dataSource, deliverer, isAlertMuted: null, alertsEnabled: static () => true,
                new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds), defaultIntervalSeconds: 0,
                cacheTtl: TimeSpan.Zero, NullLogger.Instance);

            // The condition holds: the rule fires on the first sweep. The source's collector logs a successful run inside the rule's
            // window (every sweep below falls in the same 15 minutes), unless the case is the collector that did not run.
            await ExecAsync(dataSource, seedSql, ct, serverId, storage);
            if (logCollectorRun)
            {
                await ExecAsync(
                    dataSource,
                    @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
                      VALUES ($1, $2, $3, $4, (now() AT TIME ZONE 'UTC') - interval '1 minute', 'SUCCESS')",
                    ct, CollectionIdGenerator.Next(), serverId, storage, collectorName);
            }

            var fired = await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
            Assert.True(fired.Persistence.Firing);
            Assert.Single(deliverer.Delivered);

            // The rows stop. clearSamples is 3, so two empty sweeps leave the incident open on either source.
            await ExecAsync(dataSource, "DELETE FROM " + table + " WHERE server_id = $1", ct, serverId);
            await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
            var afterTwo = await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
            Assert.True(afterTwo.Persistence.Firing);

            // The third empty sweep: a rows-only-while-active source clears. An always-collected one stays frozen, however many follow.
            var afterThree = await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
            if (expectClear)
            {
                Assert.False(afterThree.Persistence.Firing);
                Assert.Null(afterThree.FiredSeverity);
                Assert.Null(evaluator.NoDataSince(ruleId));
            }
            else
            {
                await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
                var afterFive = await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
                Assert.True(afterThree.Persistence.Firing);
                Assert.True(afterFive.Persistence.Firing);
                Assert.Equal("Warning", afterFive.FiredSeverity);
                Assert.NotNull(evaluator.NoDataSince(ruleId));
            }

            Assert.Single(deliverer.Delivered); // the one fire: no gap sweep sends another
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

                foreach (var sql in new[]
                {
                    "DELETE FROM custom_alert_rules WHERE name = $1",
                })
                {
                    using var rule = new NpgsqlCommand(sql, cleanup);
                    rule.Parameters.AddWithValue(ruleName);
                    await rule.ExecuteNonQueryAsync(cleanupCt);
                }

                foreach (var table in new[] { "running_jobs", "cpu_utilization_stats", "pg_session_states", "collection_log", "servers" })
                {
                    using var delete = new NpgsqlCommand("DELETE FROM " + table + " WHERE server_id = $1", cleanup);
                    delete.Parameters.AddWithValue(serverId);
                    await delete.ExecuteNonQueryAsync(cleanupCt);
                }
            });
        }
    }

    [Fact]
    public async Task ARunningJobsRule_ClearsAfterClearSamplesEmptySweeps_AndIsNeverFlaggedAsNoData() =>
        await RunAsync(
            RunningJobsRule, "running_jobs",
            @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds)
              VALUES ((now() AT TIME ZONE 'UTC'), $1, $2, 'Nightly ETL', 'job-guid-1', (now() AT TIME ZONE 'UTC') - interval '2 hours', 500)",
            expectClear: true, serverId: 991931, TestContext.Current.CancellationToken);

    /// <summary>#10193: the collector logged no successful run in the rule's window (it timed out under heavy blocking), so the empty
    /// windows prove nothing: the streak stays frozen, the fire stays open and no resolve goes out, however many sweeps follow.</summary>
    [Fact]
    public async Task ARunningJobsRule_WhoseCollectorDidNotRun_StaysFrozenAndNeverResolves() =>
        await RunAsync(
            RunningJobsRule, "running_jobs",
            @"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, start_time, current_duration_seconds)
              VALUES ((now() AT TIME ZONE 'UTC'), $1, $2, 'Nightly ETL', 'job-guid-1', (now() AT TIME ZONE 'UTC') - interval '2 hours', 500)",
            expectClear: false, serverId: 991933, TestContext.Current.CancellationToken, logCollectorRun: false);

    /// <summary>#10193: an empty window is a clear sample, never an observed 0. A "below 1" rule would breach a literal 0, so
    /// with the collector's successful runs logged (the clear path) every empty sweep must leave the rule quiet: no incident opens
    /// and no fire goes out, however many sweeps pass beyond breachSamples.</summary>
    [Fact]
    public async Task ABelowRuleOnRunningJobs_NeverFiresOnEmptyWindows_WhenTheCollectorRan()
    {
        var ct = TestContext.Current.CancellationToken;
        var connectionString = RequireLivePostgres();
        await using var dataSource = await MigrateAndOpenAsync(connectionString, ct);

        const int serverId = 991934;
        const int breachSamples = 2;
        var storage = "car_norows_srv_" + Guid.NewGuid().ToString("N");
        var ruleName = "car_norows_" + Guid.NewGuid().ToString("N");
        var json =
            "{\"metric\":{\"source\":\"running_jobs\",\"measure\":\"runningjob_current_duration_s\",\"aggregate\":\"max\",\"hours\":0.25}," +
            "\"predicate\":{\"op\":\"lt\",\"warnThreshold\":1}," +
            "\"hysteresis\":{\"breachSamples\":" + breachSamples + ",\"clearSamples\":3}," +
            "\"scope\":{\"mode\":\"servers\",\"servers\":[\"" + storage + "\"]}}";
        var deliverer = new CapturingDeliverer();
        var rules = new CustomAlertRuleStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var state = new CustomAlertStateStore(dataSource, StorageCommandDeadlines.McpReadSeconds);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(dataSource, "INSERT INTO servers (server_id, server_name, display_name) VALUES ($1, $2, $3)", ct, serverId, storage, storage);
            var created = Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync(ruleName, null, json, true, "test", ct));
            var ruleId = created.Rule!.Id;
            var version = created.Rule!.Version;
            var evaluator = new CustomAlertEvaluator(
                rules, state, dataSource, deliverer, isAlertMuted: null, alertsEnabled: static () => true,
                new PgAlertHistoryStore(dataSource, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds), defaultIntervalSeconds: 0,
                cacheTtl: TimeSpan.Zero, NullLogger.Instance);

            // The collector logged a successful run in the rule's window (every sweep falls in the same 15 minutes) and no job rows exist.
            await ExecAsync(
                dataSource,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
                  VALUES ($1, $2, $3, 'running_jobs', (now() AT TIME ZONE 'UTC') - interval '1 minute', 'SUCCESS')",
                ct, CollectionIdGenerator.Next(), serverId, storage);

            for (var sweep = 0; sweep < breachSamples + 2; sweep++)
            {
                var after = await SweepAsync(evaluator, state, ruleId, version, serverId, storage, ct);
                Assert.False(after.Persistence.Firing);
                Assert.Null(after.FiredSeverity);
                Assert.Null(evaluator.NoDataSince(ruleId));
            }

            Assert.Empty(deliverer.Delivered);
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

                using (var rule = new NpgsqlCommand("DELETE FROM custom_alert_rules WHERE name = $1", cleanup))
                {
                    rule.Parameters.AddWithValue(ruleName);
                    await rule.ExecuteNonQueryAsync(cleanupCt);
                }

                foreach (var table in new[] { "collection_log", "servers" })
                {
                    using var delete = new NpgsqlCommand("DELETE FROM " + table + " WHERE server_id = $1", cleanup);
                    delete.Parameters.AddWithValue(serverId);
                    await delete.ExecuteNonQueryAsync(cleanupCt);
                }
            });
        }
    }

    [Fact]
    public async Task AnAlwaysCollectedRule_StillFreezesOnEmptySweeps_AndStartsTheNoDataRun() =>
        await RunAsync(
            CpuRule, "cpu_utilization_stats",
            @"INSERT INTO cpu_utilization_stats
                  (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
              VALUES (1, (now() AT TIME ZONE 'UTC'), $1, $2, (now() AT TIME ZONE 'UTC'), 50, 0)",
            expectClear: false, serverId: 991932, TestContext.Current.CancellationToken);
}
