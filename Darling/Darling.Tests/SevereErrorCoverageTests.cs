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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11361: the Agent alerts check counts what the Severe Error alert covers. <see cref="AgentAlertStatus.Evaluate(IReadOnlyList{AgentAlertFact}, SevereErrorSources)"/>
/// over the facts, and <see cref="SevereErrorCoverage"/> over a live store, the one resolver every surface uses.
/// </summary>
public sealed class SevereErrorCoverageEvaluateTests
{
    private static AgentAlertFact Alert(int id, int severity = 0, int message = 0) =>
        new(id, "alert " + id, true, "MSSQLSERVER", message, severity, null, null, null, 300, null, null, 4, null, 1, 1, null, null);

    [Fact]
    public void NoAlertsAtAll_WithCoverage_LeavesOnlySeverity19_Error825_AndNoAlertsDefined()
    {
        var status = AgentAlertStatus.Evaluate([], SevereErrorSources.SystemHealth);

        var gaps = status.Gaps.ToDictionary(g => g.Code);
        Assert.Equal(
            [AgentAlertStatus.NoAlertsDefined, AgentAlertStatus.MissingSeverityAlerts, AgentAlertStatus.MissingErrorAlerts],
            status.Gaps.Select(g => g.Code).ToArray());
        Assert.Equal([19], gaps[AgentAlertStatus.MissingSeverityAlerts].Missing);
        Assert.Equal([825], gaps[AgentAlertStatus.MissingErrorAlerts].Missing);
        Assert.Equal("No alert for severity 19.", gaps[AgentAlertStatus.MissingSeverityAlerts].Message);
        Assert.Equal([20, 21, 22, 23, 24, 25], status.CoveredSeverities);
        Assert.Equal([823, 824], status.CoveredErrors);
    }

    [Fact]
    public void AlertsForSeverity19AndError825Only_WithCoverage_HaveNoGap_AndNameWhatIsCovered()
    {
        var status = AgentAlertStatus.Evaluate([Alert(1, severity: 19), Alert(2, message: 825)], SevereErrorSources.SystemHealth);

        Assert.Equal(AgentAlertStatus.Ok, status.Word);
        Assert.Empty(status.Gaps);
        Assert.Equal([20, 21, 22, 23, 24, 25], status.CoveredSeverities);
        Assert.Equal([823, 824], status.CoveredErrors);
    }

    [Fact]
    public void WithoutCoverage_TheAnswerIsTheOneBeforeTheSevereErrorAlertExisted()
    {
        var alerts = new List<AgentAlertFact> { Alert(1, severity: 19), Alert(2, message: 825) };

        var without = AgentAlertStatus.Evaluate(alerts, SevereErrorSources.None);

        Assert.Equal(AgentAlertStatus.Gaps, without.Word);
        Assert.Equal([AgentAlertStatus.MissingSeverityAlerts, AgentAlertStatus.MissingErrorAlerts], without.Gaps.Select(g => g.Code).ToArray());
        Assert.Equal([20, 21, 22, 23, 24, 25], without.Gaps[0].Missing);
        Assert.Equal([823, 824], without.Gaps[1].Missing);
        Assert.Empty(without.CoveredSeverities);
        Assert.Empty(without.CoveredErrors);
        Assert.Equal(without.Gaps.Select(g => g.Message), AgentAlertStatus.Evaluate(alerts).Gaps.Select(g => g.Message));
    }

    [Fact]
    public void TheGapsAboutDefinedAlerts_AreTheSameWithCoverage()
    {
        var noOperator = Alert(1, severity: 20) with { OperatorCount = 0, HasNotification = 0 };
        var disabled = Alert(2, severity: 19) with { Enabled = false };

        var status = AgentAlertStatus.Evaluate([noOperator, disabled, Alert(3, message: 825)], SevereErrorSources.SystemHealth);

        Assert.Equal([AgentAlertStatus.AlertWithoutOperator, AgentAlertStatus.AlertDisabled], status.Gaps.Select(g => g.Code).ToArray());
        /* Severity 20 has an alert of its own (that tells no one), so it is not "covered" in place of one. */
        Assert.Equal([21, 22, 23, 24, 25], status.CoveredSeverities);
    }

    [Fact]
    public void TheTabLine_NamesWhatIsCovered_AndIsEmptyWithoutCoverage()
    {
        Assert.Equal(
            "Covered by the Severe Error alert: severity 20, 21, 22, 23, 24, 25 and error 823, 824.",
            ViewerAgentAlertsText.CoveredLine(AgentAlertStatus.Evaluate([], SevereErrorSources.SystemHealth)));
        Assert.Equal("", ViewerAgentAlertsText.CoveredLine(AgentAlertStatus.Evaluate([])));
    }

    [Fact]
    public void TheDefaultTraceAlone_CoversOnlySeverity19()
    {
        var status = AgentAlertStatus.Evaluate([], SevereErrorSources.DefaultTrace);

        var gaps = status.Gaps.ToDictionary(g => g.Code);
        Assert.Contains(AgentAlertStatus.NoAlertsDefined, gaps.Keys);
        Assert.Equal([20, 21, 22, 23, 24, 25], gaps[AgentAlertStatus.MissingSeverityAlerts].Missing);
        Assert.Equal([823, 824, 825], gaps[AgentAlertStatus.MissingErrorAlerts].Missing);
        Assert.Equal([19], status.CoveredSeverities);
        Assert.Empty(status.CoveredErrors);
    }

    [Fact]
    public void BothSources_CoverEveryRequiredSeverity_AndLeaveError825()
    {
        const SevereErrorSources both = SevereErrorSources.SystemHealth | SevereErrorSources.DefaultTrace;

        var none = AgentAlertStatus.Evaluate([], both);
        Assert.Equal([AgentAlertStatus.NoAlertsDefined, AgentAlertStatus.MissingErrorAlerts], none.Gaps.Select(g => g.Code).ToArray());
        Assert.Equal([825], none.Gaps[1].Missing);
        Assert.Equal(AgentAlertStatus.RequiredSeverities, none.CoveredSeverities);
        Assert.Equal([823, 824], none.CoveredErrors);

        Assert.Equal(AgentAlertStatus.Ok, AgentAlertStatus.Evaluate([Alert(1, message: 825)], both).Word);
    }
}

/* #1776 own-store: each fact mints its own scratch database through ScratchPostgres and never touches another test's rows, so it is
   deliberately NOT [Collection("live-postgres")]. */

/// <summary>#11361: the resolver over a live store, and the Viewer chip it changes.</summary>
public sealed class SevereErrorCoverageLiveTests
{
    private const string ServerName = "severe-coverage-test";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task Exec(NpgsqlConnection c, CancellationToken ct, string sql, params object?[] values) =>
        DarlingMcpTestData.ExecAsync(c, ct, sql, values);

    private static Task Mute(NpgsqlConnection c, CancellationToken ct, string id, string? metric, int? serverId, string? database = null, bool enabled = true) =>
        Exec(c, ct, @"INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_id, server_name, metric_name, database_pattern, reason, action)
VALUES ($1, $2, now() AT TIME ZONE 'utc', $3, $4, $5, $6, 'test', 'mute')",
            id, enabled, serverId, serverId is null ? null : ServerName, metric, database);

    [Fact]
    public async Task TheResolver_CoversAServerOnlyWhenTheSevereErrorAlertWouldPageForIt()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Severe Error coverage test.");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database of its own, so no other class's rows or settings are in it. */
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await Exec(connection, ct, "INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var now = DateTime.UtcNow;

            async Task<bool> Covered() => await SevereErrorCoverage.ReadSourcesAsync(postgres, ServerId, now, cancellationToken: ct) == SevereErrorSources.SystemHealth;

            /* The switch is off on a fresh store. */
            Assert.False(await Covered());

            await Exec(connection, ct, "UPDATE config.config_alert_settings SET severe_error_enabled = TRUE WHERE id = 1");
            Assert.True(await Covered());
            Assert.Contains(ServerId, (await SevereErrorCoverage.ReadCoverageAsync(postgres, now, cancellationToken: ct)).Keys);

            /* The master alerts switch: with alerts off the engine returns before any check, so nothing pages whatever severe_error_enabled says. */
            await Exec(connection, ct, "UPDATE config.config_alert_settings SET enabled = FALSE WHERE id = 1");
            Assert.False(await Covered());
            Assert.DoesNotContain(ServerId, (await SevereErrorCoverage.ReadCoverageAsync(postgres, now, cancellationToken: ct)).Keys);
            await Exec(connection, ct, "UPDATE config.config_alert_settings SET enabled = TRUE WHERE id = 1");
            Assert.True(await Covered());

            /* A mute that cannot reach the Severe Error alert, or is switched off, changes nothing. */
            await Mute(connection, ct, "other-metric", "Blocking", ServerId);
            await Mute(connection, ct, "disabled", "Severe Error", ServerId, enabled: false);
            await Mute(connection, ct, "other-server", "Severe Error", ServerId + 1);
            Assert.True(await Covered());

            /* A mute of the Severe Error alert for this server removes coverage, whether it names the metric, names nothing but the server (a
               silenced server), or is narrowed to one database. Showing the gap is the safe side. */
            foreach (var (id, metric, database) in new[] { ("named", "Severe Error", (string?)null), ("whole-server", null, null), ("one-database", "Severe Error", "Sales") })
            {
                await Mute(connection, ct, id, metric, ServerId, database);
                Assert.False(await Covered());
                await Exec(connection, ct, "DELETE FROM config_mute_rules WHERE id = $1", id);
                Assert.True(await Covered());
            }

            /* A mute with no server and no metric mutes every alert of every server. */
            await Mute(connection, ct, "everything", null, null);
            Assert.False(await Covered());
            await Exec(connection, ct, "DELETE FROM config_mute_rules WHERE id = 'everything'");

            /* The system_health collector off, for the server or for the fleet. */
            await Exec(connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES ($1, 'system_health_events', 5, FALSE)", ServerId);
            Assert.False(await Covered());
            await Exec(connection, ct, "UPDATE config.config_collector_schedules SET enabled = TRUE WHERE collector_name = 'system_health_events'");
            Assert.True(await Covered());
            await Exec(connection, ct, "DELETE FROM config.config_collector_schedules WHERE collector_name = 'system_health_events'");
            await Exec(connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES (NULL, 'system_health_events', 5, FALSE)");
            Assert.False(await Covered());
            await Exec(connection, ct, "DELETE FROM config.config_collector_schedules WHERE collector_name = 'system_health_events'");
            Assert.True(await Covered());

            /* An Azure SQL Database has no system_health session. */
            await Exec(connection, ct, "UPDATE servers SET sql_engine_edition = 5 WHERE server_id = $1", ServerId);
            Assert.False(await Covered());
            Assert.DoesNotContain(ServerId, (await SevereErrorCoverage.ReadCoverageAsync(postgres, now, cancellationToken: ct)).Keys);
            await Exec(connection, ct, "UPDATE servers SET sql_engine_edition = 2 WHERE server_id = $1", ServerId);
            Assert.True(await Covered());

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task TheDefaultTrace_CoversAServerOnlyAfterASuccessThatFoundTheTraceOn()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Severe Error coverage test.");
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await Exec(connection, ct, "INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
            await Exec(connection, ct, "UPDATE config.config_alert_settings SET severe_error_enabled = TRUE WHERE id = 1");
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId + 1, ServerName + "-2", ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

            Task Run(int serverId, string collector, string status, double minutesAgo, string? note = null) =>
                Exec(connection, ct, @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, $3, $4, $5, 10, $6, $7, 0)",
                    CollectionIdGenerator.Next(), serverId, ServerName, collector, DarlingMcpTestData.Naive(now.AddMinutes(-minutesAgo)), status, note);

            /* The per-server and the fleet answer are asked together, so they cannot differ in any state below. */
            async Task<SevereErrorSources> Sources(int serverId)
            {
                var one = await SevereErrorCoverage.ReadSourcesAsync(postgres, serverId, now, cancellationToken: ct);
                var fleet = await SevereErrorCoverage.ReadCoverageAsync(postgres, now, cancellationToken: ct);
                Assert.Equal(one, fleet.GetValueOrDefault(serverId));
                Assert.Equal(one != SevereErrorSources.None, fleet.ContainsKey(serverId));
                return one;
            }

            const SevereErrorSources both = SevereErrorSources.SystemHealth | SevereErrorSources.DefaultTrace;

            /* No run, then only runs that prove nothing: older than a day, after now, failed, or another collector's. */
            Assert.Equal(SevereErrorSources.SystemHealth, await Sources(ServerId));
            await Run(ServerId, "default_trace_events", "SUCCESS", 25 * 60);
            await Run(ServerId, "default_trace_events", "SUCCESS", -5);
            await Run(ServerId, "default_trace_events", "ERROR", 50, "timeout");
            await Run(ServerId, "system_health_events", "SUCCESS", 50);
            Assert.Equal(SevereErrorSources.SystemHealth, await Sources(ServerId));

            await Run(ServerId, "default_trace_events", "SUCCESS", 40);
            Assert.Equal(both, await Sources(ServerId));
            Assert.Equal(SevereErrorSources.SystemHealth, await Sources(ServerId + 1));

            /* A newer failed run does not take the newest success away. */
            await Run(ServerId, "default_trace_events", "ERROR", 30, "timeout");
            Assert.Equal(both, await Sources(ServerId));

            /* The trace found off, then on again. */
            await Run(ServerId, "default_trace_events", "SUCCESS", 20, DefaultTraceOffNote.Label + "=1");
            Assert.Equal(SevereErrorSources.SystemHealth, await Sources(ServerId));
            await Run(ServerId, "default_trace_events", "SUCCESS", 10);
            Assert.Equal(both, await Sources(ServerId));

            /* The trace collector off for the server, then for the fleet. */
            foreach (var scope in new int?[] { ServerId, null })
            {
                await Exec(connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES ($1, 'default_trace_events', 5, FALSE)", scope);
                Assert.Equal(SevereErrorSources.SystemHealth, await Sources(ServerId));
                await Exec(connection, ct, "DELETE FROM config.config_collector_schedules WHERE collector_name = 'default_trace_events'");
                Assert.Equal(both, await Sources(ServerId));
            }

            /* The trace alone, when system_health is not collected. The second server then has neither source. */
            await Exec(connection, ct, "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, enabled) VALUES (NULL, 'system_health_events', 5, FALSE)");
            Assert.Equal(SevereErrorSources.DefaultTrace, await Sources(ServerId));
            Assert.Equal(SevereErrorSources.None, await Sources(ServerId + 1));

            /* A mute takes both sources away. */
            await Mute(connection, ct, "named", "Severe Error", ServerId);
            Assert.Equal(SevereErrorSources.None, await Sources(ServerId));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public async Task TheViewerChip_DropsItsGapsWhileTheSevereErrorAlertCoversThem()
    {
        var baseConnectionString = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Severe Error coverage test.");
        var ct = TestContext.Current.CancellationToken;

        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await Exec(connection, ct, "INSERT INTO config.config_alert_settings (id) VALUES (1) ON CONFLICT (id) DO NOTHING");
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* An Agent alert for severity 19 and one for error 825, each telling an operator: the rest of the required list has none. */
            var at = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5);
            foreach (var (alertId, severity, message) in new[] { (1, 19, 0), (2, 0, 825) })
            {
                await Exec(connection, ct, @"INSERT INTO collect.agent_alerts
(collection_id, collection_time, server_id, server_name, alert_id, alert_name, enabled, event_source, message_id, severity,
 delay_between_responses, occurrence_count, has_notification, operator_count)
VALUES ($1,$2,$3,$4,$5,$6,TRUE,'MSSQLSERVER',$7,$8,300,0,1,1)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, alertId, "alert " + alertId, message, severity);
            }

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var before = await viewer.GetAgentAlertGapsAsync(ServerId, DateTime.UtcNow, ct);
            Assert.Equal([AgentAlertStatus.MissingSeverityAlerts, AgentAlertStatus.MissingErrorAlerts], before.Select(g => g.Code).ToArray());

            /* The Severe Error alert is switched on: the chip has nothing left to count. */
            await Exec(connection, ct, "UPDATE config.config_alert_settings SET severe_error_enabled = TRUE WHERE id = 1");
            Assert.Empty(await viewer.GetAgentAlertGapsAsync(ServerId, DateTime.UtcNow, ct));

            /* Muted, the gaps are back. */
            await Mute(connection, ct, "named", "Severe Error", ServerId);
            Assert.Equal(2, (await viewer.GetAgentAlertGapsAsync(ServerId, DateTime.UtcNow, ct)).Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }
}
