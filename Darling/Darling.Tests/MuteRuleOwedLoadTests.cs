/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Investigations;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every live fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */

/// <summary>#14632: a failed load is tried again on the next poll, "Unsilence" keeps planned windows, and an investigation
/// lists the mute rules bound to its server's id.</summary>
public sealed class MuteRuleOwedLoadTests
{
    private const int ServerId = 7_614_632;
    private const string ServerName = "Prod OLTP";

    private static readonly DateTime Now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);

    private static DarlingWorker Worker() => new(
        NullLogger<DarlingWorker>.Instance, NullLoggerFactory.Instance, new McpRuntimeState(), new WebRuntimeState(),
        new MonitoredServerRegistryState(), new CollectorRuntimeState(), new WebTlsCertificateState(), new BaselineCache(),
        new ReadLatencyAccumulator());

    [Fact]
    public async Task AReloadWhoseMuteRuleReadFails_HasTheRulesInForceAfterTheNextPoll_WithoutAnotherReload()
    {
        var store = new ScriptedMuteRuleStore().Failing()
            .Returning(new MuteRule { Id = "a", Enabled = true, MetricName = "High CPU" });
        var rules = new MuteRuleService(store, NullLogger<MuteRuleService>.Instance);
        var context = new AlertMuteContext { ServerName = ServerName, MetricName = "High CPU" };
        var worker = Worker();
        var reloads = 0;
        async Task<long?> Reload()
        {
            reloads++;
            await worker.LoadMuteRulesAsync(rules);
            return 5;
        }

        Assert.True(await worker.PollControlPlaneAsync(5, Reload, rules));
        Assert.False(rules.IsAlertMuted(context));

        Assert.False(await worker.PollControlPlaneAsync(5, Reload, rules));
        Assert.True(rules.IsAlertMuted(context));

        /* Nothing is owed any more, so a quiet poll reads nothing. */
        await worker.PollControlPlaneAsync(5, Reload, rules);
        Assert.Equal((1, 2), (reloads, store.Loads));
    }

    [Fact]
    public async Task AReloadWhoseThresholdOverrideReadFails_HasTheOverrideInForceAfterTheNextPoll()
    {
        await RunAsync(async (dataSource, connection, ct) =>
        {
            var worker = Worker();
            typeof(DarlingWorker).GetField("_postgres", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(worker, dataSource);
            var rules = new MuteRuleService(new ScriptedMuteRuleStore(), NullLogger<MuteRuleService>.Instance);
            async Task<long?> Reload()
            {
                await worker.LoadThresholdOverridesAsync();
                return 5;
            }

            int Cpu() => worker.ThresholdOverrides.Resolve(AlertThresholdKey.CpuThresholdPercent, "7", null, 80);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES (7, 'srv-7', 'h7')");
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config.config_threshold_overrides (server_id, threshold_key, value, set_by) VALUES (7, 'cpu.threshold_percent', 95, 'test')");
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.config_threshold_overrides RENAME TO overrides_away");
            Assert.True(await worker.PollControlPlaneAsync(5, Reload, rules));
            Assert.Equal(80, Cpu());

            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.overrides_away RENAME TO config_threshold_overrides");
            Assert.False(await worker.PollControlPlaneAsync(5, Reload, rules));
            Assert.Equal(95, Cpu());
        });
    }

    private static MuteRule Silence(string id, int? serverId, DateTime? startsAtUtc = null) =>
        new() { Id = id, ServerId = serverId, ServerName = "host1", Enabled = true, StartsAtUtc = startsAtUtc };

    [Fact]
    public void Unsilence_DeletesTheSilenceInForce_AndKeepsThePlannedOnes()
    {
        var servers = new[] { (7, "host1") };
        var planned = new[] { Silence("planned", 7, Now.AddDays(1)), Silence("planned-by-name", null, Now.AddDays(1)) };

        var plan = ViewerDataService.PlanUnsilence(
            [Silence("active", 7), Silence("begun", 7, Now.AddHours(-1)), .. planned], 7, "host1", servers, Now);
        Assert.Equal(new[] { "active", "begun" }, plan.DeleteRuleIds);

        Assert.Empty(ViewerDataService.PlanUnsilence(planned, 7, "host1", servers, Now).DeleteRuleIds);
    }

    [Fact]
    public void Unsilence_KeepsASameNamedServerSilenced_WhenThatServerHasOnlyAPlannedWindow()
    {
        var plan = ViewerDataService.PlanUnsilence(
            [Silence("legacy", null), Silence("planned", 8, Now.AddDays(1))], 7, "host1", new[] { (7, "host1"), (8, "host1") }, Now);

        Assert.Equal(new[] { "legacy" }, plan.DeleteRuleIds);
        Assert.Equal(8, Assert.Single(plan.CreateRules).ServerId);
    }

    [Fact]
    public async Task AnInvestigation_ListsTheRulesOfItsServersId_WhateverNameTheyHold_AndNoneOfAnotherId()
    {
        await RunAsync(async (dataSource, connection, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
VALUES ($1, 'SQLPROD01', $2, TRUE, $3, $3)", ServerId, ServerName, DarlingMcpTestData.Naive(Now));
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO config_mute_rules (id, enabled, created_at_utc, server_id, server_name, reason)
VALUES ('m1', TRUE, $1, $2, 'Older name', 'own-id'),
       ('m2', TRUE, $1, $2 + 1, $3, 'other-id'),
       ('m3', TRUE, $1, NULL, upper($3), 'by-name'),
       ('m4', TRUE, $1, NULL, NULL, 'every-server'),
       ('m5', TRUE, $1, NULL, 'Elsewhere', 'other-name')", DarlingMcpTestData.Naive(Now.AddMinutes(-20)), ServerId, ServerName);

            var store = new InvestigationRequestStore(dataSource, 30, () => Now.AddMinutes(-10));
            var id = (await store.OpenOrJoinAsync(
                new InvestigationAlert(1, ServerId, ServerName, "blocking", "Blocking", Now.AddMinutes(-10), [ServerId + ":Blocking"], null,
                    20, 100, LeaseMinutes: 15, ExpiryMinutes: 240), ct)).RequestId!.Value;
            var sources = await new PgInvestigationBriefSourceReader(dataSource, utcNow: () => Now).ReadAsync(id, ct);

            var listed = sources!.RecentChanges.Where(c => c.Kind == "mute_rule").Select(c => c.Text.Split("reason: ")[1]).Order();
            Assert.Equal(new[] { "by-name", "every-server", "own-id" }, listed);
        });
    }

    private static async Task RunAsync(Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the mute rule load live tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(dataSource, connection, ct);
    }
}
