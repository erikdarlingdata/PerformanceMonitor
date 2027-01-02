/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres, so the class is deliberately NOT
   [Collection("live-postgres")]. */

/// <summary>
/// #14651, gated live (DARLING_TEST_PG): an open alert whose rule or source goes away closes its PagerDuty incident once and has
/// one closing history row. Every end runs on a deliverer that did not send the fire, as after a service restart.
/// </summary>
public sealed class TeardownResolutionLiveTests
{
    private const int ServerId = 990707;
    private const string ServerName = "SynServer";

    private const string Definition =
        "{\"metric\":{\"source\":\"wait_stats\",\"measure\":\"wait_time_ms\",\"aggregate\":\"sum\",\"hours\":0.25},\"predicate\":{\"op\":\"ge\",\"warnThreshold\":1}}";

    private sealed class Rig(NpgsqlDataSource store)
    {
        public List<string> PagerDuty { get; } = new();

        /// <summary>Runs after the first PagerDuty post.</summary>
        public Func<Task>? AfterFirstPost { get; set; }

        public PgAlertHistoryStore History { get; } =
            new(store, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds, NullLogger.Instance);

        public DarlingAlertDeliverer StartDeliverer()
        {
            var config = new DarlingConfig();
            config.Webhooks.PagerDutyRoutingKey = "rk-test";
            config.Webhooks.PagerDutyAutoResolve = true;
            var settings = new DarlingAlertSettings(config);
            var webhooks = new WebhookAlertService(
                settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, History);
            webhooks.PostPagerDutyAsyncOverride = async (_, json) =>
            {
                PagerDuty.Add(json);
                if (PagerDuty.Count == 1 && AfterFirstPost is { } act)
                {
                    await act();
                }

                return null;
            };
            return new DarlingAlertDeliverer(settings, History, webhooks, NullLogger.Instance);
        }

        public Task SendTeardownsAsync(CancellationToken ct)
        {
            var deliverer = StartDeliverer();
            return new TeardownResolutionSender(
                new TeardownResolutionStore(store, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
                alertsEnabled: static () => true, deliverer,
                (metric, server, key, detail, severities, token) => deliverer.TryResolvePagerDutyAsync(metric, server, key, detail, severities, token),
                NullLogger.Instance).SendAsync(ct);
        }

        public string[] Keys(string action) => PagerDuty
            .Select(json => JsonDocument.Parse(json).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == action)
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToArray();
    }

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, Rig, CancellationToken, Task> body)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run the teardown resolution live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
        {
            await migrate.OpenAsync(ct);
            await PgMigrations.MigrateAsync(migrate, ct);
        }

        await using var store = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = "collect,config,public" }.ConnectionString);
        await ExecAsync(store, DarlingManagedRoles.BuildCustomAlertResolveFunctionSql("config"), ct);
        await body(store, new Rig(store), ct);
    }

    private static async Task ExecAsync(NpgsqlDataSource store, string sql, CancellationToken ct)
    {
        await using var command = store.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<List<(string Detail, string? Context)>> ClosingRowsAsync(NpgsqlDataSource store, string title, CancellationToken ct)
    {
        await using var command = store.CreateCommand("SELECT detail_text, context_json FROM config_alert_log WHERE metric_name = $1");
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = title });
        var rows = new List<(string, string?)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        return rows;
    }

    /// <summary>A rule with an open alert that PagerDuty was told about, or that reached no channel.</summary>
    private static async Task<CustomAlertRule> OpenAlertAsync(NpgsqlDataSource store, Rig rig, bool delivered, CancellationToken ct)
    {
        var created = Assert.IsType<CustomAlertRuleResult.Ok>(
            await new CustomAlertRuleStore(store, StorageCommandDeadlines.McpReadSeconds).CreateAsync("slow_waits", null, Definition, true, "test", ct));
        var rule = created.Rule!;
        if (delivered)
        {
            await rig.StartDeliverer().DeliverAsync(
                new AlertOutcome(
                    ServerId.ToString(CultureInfo.InvariantCulture), ServerName, CustomAlertEvaluator.MetricNameFor(rule.Id), "97", "1",
                    Context: null, DetailText: null, NumericCurrentValue: 97, NumericThresholdValue: 1, Muted: false, Severity: AlertSeverityLevel.Warning), ct);
            Assert.Single(rig.Keys("trigger"));
        }

        await new CustomAlertStateStore(store, StorageCommandDeadlines.McpReadSeconds).SaveAsync(
            rule.Id, ServerId,
            new CustomAlertRuleState(
                new PersistenceState(ConsecutiveBreaches: 1, ConsecutiveClears: 0, Firing: true), rule.Version,
                delivered ? "Warning" : null, LastEvaluatedAt: null, NextDueAt: null), ct);
        return rule;
    }

    private static CustomAlertEvaluator EvaluatorFor(NpgsqlDataSource store, Rig rig, IAlertDeliverer deliverer) => new(
        new CustomAlertRuleStore(store, StorageCommandDeadlines.McpReadSeconds),
        new CustomAlertStateStore(store, StorageCommandDeadlines.McpReadSeconds),
        store, deliverer, isAlertMuted: null, alertsEnabled: static () => true, rig.History,
        defaultIntervalSeconds: 60, cacheTtl: TimeSpan.Zero, NullLogger.Instance);

    /// <summary>Sends through the real deliverer, then runs <paramref name="afterSend"/> before the evaluator gets the report.</summary>
    private sealed class ActingDeliverer(DarlingAlertDeliverer inner, Func<Task> afterSend) : IAlertDeliverer, IAlertResolutionSender
    {
        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            var delivery = await inner.DeliverAndReportAsync(outcome, cancellationToken);
            await afterSend();
            return delivery;
        }

        public Task DeliverResolutionAsync(
            AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default) =>
            inner.DeliverResolutionAsync(resolution, options, cancellationToken);
    }

    [Theory]
    [InlineData("disabled", true, 1, 1)]
    [InlineData("disabled", false, 0, 1)]
    [InlineData("out of scope", true, 1, 1)]
    [InlineData("unreadable", true, 1, 1)]
    [InlineData("edited, no data", true, 1, 1)]
    [InlineData("edited, no data, restarted", true, 0, 0)]
    [InlineData("renamed, no data", true, 0, 0)]
    [InlineData("no data", true, 0, 0)]
    public async Task ARuleThatCannotClearItsAlert_EndsItOnce_AndAPlainGapKeepsItOpen(string change, bool delivered, int resolves, int closingRows)
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            var rule = await OpenAlertAsync(store, rig, delivered, ct);
            var rules = new CustomAlertRuleStore(store, StorageCommandDeadlines.McpReadSeconds);
            var states = new CustomAlertStateStore(store, StorageCommandDeadlines.McpReadSeconds);
            var monitored = new Dictionary<int, (string StorageName, string DisplayName)> { [ServerId] = ("syn_storage", ServerName) };
            CustomAlertEvaluator StartEvaluator() => EvaluatorFor(store, rig, rig.StartDeliverer());
            var evaluator = StartEvaluator();
            await evaluator.EvaluateServerAsync(ServerId, "syn_storage", ServerName, ct);
            Assert.Empty(rig.Keys("resolve"));
            var name = rule.Name;
            switch (change)
            {
                case "disabled":
                    Assert.IsType<CustomAlertRuleResult.Ok>(
                        await rules.UpdateAsync(rule.Id, rule.Name, null, Definition, enabled: false, rule.Version, "test", null, ct));
                    break;
                case "out of scope":
                    monitored.Clear();
                    break;
                case "unreadable":
                    await ExecAsync(store, "UPDATE custom_alert_rules SET definition = '{\"metric\":{\"source\":\"no_such_source\"}}'", ct);
                    break;
                case "edited, no data":
                case "edited, no data, restarted":
                    Assert.IsType<CustomAlertRuleResult.Ok>(await rules.UpdateAsync(
                        rule.Id, name, null, Definition.Replace("\"warnThreshold\":1", "\"warnThreshold\":5", StringComparison.Ordinal),
                        enabled: true, rule.Version, "test", null, ct));
                    break;
                case "renamed, no data":
                    name = "slower_waits";
                    Assert.IsType<CustomAlertRuleResult.Ok>(await rules.UpdateAsync(
                        rule.Id, name, "new text", Definition, enabled: true, rule.Version, "test", DateTime.UtcNow.AddDays(1), ct));
                    break;
            }

            if (change.EndsWith("restarted", StringComparison.Ordinal))
            {
                evaluator = StartEvaluator();
            }

            for (var pass = 0; pass < 2; pass++)
            {
                await ExecAsync(store, "UPDATE custom_alert_state SET next_due_at = NULL", ct);
                await evaluator.EvaluateServerAsync(ServerId, "syn_storage", ServerName, ct);
                await evaluator.ReconcileStateAsync(monitored, ct);
            }

            Assert.Equal(resolves, rig.Keys("resolve").Length);
            Assert.All(rig.Keys("resolve"), key => Assert.Equal(rig.Keys("trigger")[0], key));
            Assert.Equal(closingRows, (await ClosingRowsAsync(store, name + " Resolved", ct)).Count);
            Assert.Equal(closingRows == 0, (await states.ListForRuleAsync(rule.Id, ct)).Any(s => s.Firing));
        });
    }

    [Fact]
    public async Task ADeletedRule_ClosesItsIncidentOnTheNextServicePass_Once()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            var rule = await OpenAlertAsync(store, rig, delivered: true, ct);
            Assert.IsType<CustomAlertRuleResult.Ok>(await CustomAlertEvaluator.ResolveAndDeleteRuleAsync(store, rule.Id, logger: null, ct));
            Assert.Single(await ClosingRowsAsync(store, rule.Name + " Resolved", ct));

            await rig.SendTeardownsAsync(ct);
            await rig.SendTeardownsAsync(ct);

            Assert.Equal(rig.Keys("trigger"), rig.Keys("resolve"));
            Assert.Single(await ClosingRowsAsync(store, rule.Name + " Resolved", ct));
        });
    }

    [Fact]
    public async Task ARuleDeletedWhileItsFirstAlertIsSent_ClosesTheIncident()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            var rules = new CustomAlertRuleStore(store, StorageCommandDeadlines.McpReadSeconds);
            var rule = Assert.IsType<CustomAlertRuleResult.Ok>(
                await rules.CreateAsync("slow_waits", null, Definition, true, "test", ct)).Rule!;
            await ExecAsync(store, @"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, wait_time_ms, delta_wait_time_ms)
VALUES (1, (now() AT TIME ZONE 'UTC') - interval '1 minute', 990707, 'syn_storage', 'SYN_WAIT', 500, 500)", ct);
            var deliverer = new ActingDeliverer(
                rig.StartDeliverer(),
                async () => Assert.IsType<CustomAlertRuleResult.Ok>(
                    await CustomAlertEvaluator.ResolveAndDeleteRuleAsync(store, rule.Id, logger: null, ct)));

            await EvaluatorFor(store, rig, deliverer).EvaluateServerAsync(ServerId, "syn_storage", ServerName, ct);
            Assert.Single(rig.Keys("trigger"));
            await rig.SendTeardownsAsync(ct);
            await rig.SendTeardownsAsync(ct);

            Assert.Equal(rig.Keys("trigger"), rig.Keys("resolve"));
            Assert.Single(await ClosingRowsAsync(store, rule.Name + " Resolved", ct));
        });
    }

    [Fact]
    public async Task ARuleThatFiresOnOneMoreServerDuringItsDelete_GetsAClosingRowThereToo()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            var rule = await OpenAlertAsync(store, rig, delivered: false, ct);
            await using var blocker = await store.OpenConnectionAsync(ct);
            await using var held = await blocker.BeginTransactionAsync(ct);
            await using (var hold = new NpgsqlCommand("LOCK TABLE config_alert_log IN SHARE MODE", blocker, held))
            {
                await hold.ExecuteNonQueryAsync(ct);
            }

            var delete = CustomAlertEvaluator.ResolveAndDeleteRuleAsync(store, rule.Id, logger: null, ct);
            await using (var waits = store.CreateCommand(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'config.config_alert_log'::regclass AND NOT granted)"))
            {
                for (var i = 0; await waits.ExecuteScalarAsync(ct) is not true; i++)
                {
                    Assert.True(i < 400, "The delete did not reach its first closing row.");
                    await Task.Delay(25, ct);
                }
            }

            await ExecAsync(store, $@"
INSERT INTO custom_alert_state
SELECT (jsonb_populate_record(s, '{{""server_id"": {ServerId + 1}}}')).*
FROM custom_alert_state AS s
WHERE s.rule_id = {rule.Id}", ct);
            await held.CommitAsync(ct);

            Assert.IsType<CustomAlertRuleResult.Ok>(await delete);
            Assert.Equal(2, (await ClosingRowsAsync(store, rule.Name + " Resolved", ct)).Count);
        });
    }

    private static Task AddFiringSourceAsync(NpgsqlDataSource store, string source, string serverKey, string serverName, CancellationToken ct) =>
        ExecAsync(store, $@"
INSERT INTO config.external_alert_source (source_name, role_name) VALUES ('{source}', 'darling_src_{source}');
INSERT INTO config.external_alert_state (source_id, alert_key, server_key, server_name, firing, fired_severity, fired_severities, last_fired_at)
SELECT source_id, 'nightly', '{serverKey}', '{serverName}', true, 'critical', 'critical', now()
FROM config.external_alert_source", ct);

    [Fact]
    public async Task ASourceThatIsBackAndFiresOnTheRenamedServer_KeepsItsNewIncidentOpen()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            await AddFiringSourceAsync(store, "builds", "7", "old_name", ct);
            await using (var owner = await store.OpenConnectionAsync(ct))
            {
                Assert.Equal(1, (await ExternalAlertSourceAdmin.RemoveAsync(owner, "builds", ct)).ClosedAlerts);
            }

            await AddFiringSourceAsync(store, "builds", "7", "new_name", ct);
            await rig.SendTeardownsAsync(ct);

            Assert.Empty(rig.Keys("resolve"));
        });
    }

    [Fact]
    public async Task ASourceThatIsBackAndFiresDuringThePass_KeepsItsNewIncidentOpen()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            async Task AddAsync()
            {
                await AddFiringSourceAsync(store, "builds", "7", "SQL7", ct);
                await ExecAsync(store, @"
INSERT INTO config.external_alert_state (source_id, alert_key, server_key, server_name, firing, fired_severity, fired_severities, last_fired_at)
SELECT source_id, 'weekly', server_key, server_name, firing, fired_severity, fired_severities, last_fired_at
FROM config.external_alert_state", ct);
            }

            await AddAsync();
            await using (var owner = await store.OpenConnectionAsync(ct))
            {
                Assert.Equal(2, (await ExternalAlertSourceAdmin.RemoveAsync(owner, "builds", ct)).ClosedAlerts);
            }

            rig.AfterFirstPost = AddAsync;
            await rig.SendTeardownsAsync(ct);

            Assert.Single(rig.Keys("resolve"));
        });
    }

    [Fact]
    public async Task ManyClosingRowsThatKeepFailing_DoNotHoldBackANewOne()
    {
        await WithStoreAsync(async (store, _, ct) =>
        {
            await ExecAsync(store, @"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, alert_sent, notification_type, muted, detail_text, context_json)
SELECT (now() AT TIME ZONE 'UTC') - n * interval '1 minute', 0, 'build01', CASE n WHEN 1 THEN 'newest' ELSE 'failing' END, 0, 0, false, 'none', false, 'closed', '{""Teardown"":{""ServerKey"":""external:build01""}}'
FROM generate_series(1, 400) AS n", ct);

            var rows = await new TeardownResolutionStore(store, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds)
                .ListUnsentAsync(DateTime.UtcNow, AlertFamily.ExternalMetricPrefix, ct);

            Assert.Contains(rows, row => row.Title == "newest");
        });
    }

    [Fact]
    public async Task AnAlertOfAnUnregisteredServer_IsFoundInTheHistoryUntilItCloses()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            const string serverKey = "external:build01";
            var metric = ExternalAlertDrain.MetricNameFor("builds", "nightly");
            var title = ExternalAlertDrain.ResolvedMetricNameFor("builds", "nightly");
            await rig.StartDeliverer().DeliverAsync(
                new AlertOutcome(
                    serverKey, "build01", metric, "failed", "", Context: null, DetailText: null,
                    NumericCurrentValue: null, NumericThresholdValue: null, Muted: false, Severity: AlertSeverityLevel.Critical), ct);

            Assert.Single((await rig.History.GetOpenDeliveredFiresAsync(serverKey, metric, title, cancellationToken: ct))!.Rows);
            Assert.Null(await rig.History.GetOpenDeliveredFiresAsync("external:build02", metric, title, cancellationToken: ct));

            await rig.StartDeliverer().DeliverResolutionAsync(new AlertResolution(serverKey, "build01", metric, title, "cleared"), cancellationToken: ct);
            Assert.Null(await rig.History.GetOpenDeliveredFiresAsync(serverKey, metric, title, cancellationToken: ct));
        });
    }

    [Fact]
    public async Task ARemovedSource_ClosesItsFiringAlerts_AndTheServiceTellsPagerDutyOnce()
    {
        await WithStoreAsync(async (store, rig, ct) =>
        {
            const string source = "builds";
            await ExecAsync(store, $@"
INSERT INTO config.external_alert_source (source_name, role_name) VALUES ('{source}', 'darling_src_{source}');
INSERT INTO config.external_alert_state (source_id, alert_key, server_key, server_name, firing, fired_severity, fired_severities, last_fired_at)
SELECT source_id, k.alert_key, 'external:build01', 'build01', k.firing, 'critical', 'critical', now()
FROM config.external_alert_source CROSS JOIN (VALUES ('nightly', true), ('weekly', false)) AS k (alert_key, firing)", ct);

            await using (var owner = await store.OpenConnectionAsync(ct))
            {
                Assert.Equal(1, (await ExternalAlertSourceAdmin.RemoveAsync(owner, source, ct)).ClosedAlerts);
            }

            var title = ExternalAlertDrain.ResolvedMetricNameFor(source, "nightly");
            Assert.Single(await ClosingRowsAsync(store, title, ct));
            Assert.Empty(await ClosingRowsAsync(store, ExternalAlertDrain.ResolvedMetricNameFor(source, "weekly"), ct));

            await rig.SendTeardownsAsync(ct);
            await rig.SendTeardownsAsync(ct);

            Assert.Single(rig.Keys("resolve"));
            var row = Assert.Single(await ClosingRowsAsync(store, title, ct));
            Assert.Equal(ExternalAlertDrain.MetricNameFor(source, "nightly"), AlertResolutionRecords.ReadResolves(row.Context));
        });
    }
}
