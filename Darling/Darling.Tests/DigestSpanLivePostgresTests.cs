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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Service.Reports;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test here mints its own scratch database through ScratchPostgres and touches
   nothing on the shared one, so serializing it against the live-postgres collection would cost suite time
   and buy no isolation. */

/// <summary>
/// #14647: a daily document covers the time since the last delivered one, so an alert is in exactly one of them, and a held
/// alert of a custom rule is listed by the rule's name. Each evaluator is a new process: it knows only what the store holds.
/// </summary>
public sealed class DigestSpanLivePostgresTests
{
    private const int ServerId = -1_464_701;
    private const string ServerName = "digest-span-sql";

    private static readonly DateTime Morning = new(2026, 9, 19, 8, 0, 0, DateTimeKind.Utc);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Fact]
    public async Task AnAlertSentByTheCatchUpDigest_IsNotInTheNextOne()
    {
        await using var store = await Store.CreateAsync();
        await store.HoldAsync("Seed Alert", Morning.AddHours(-25));
        Assert.Single(await store.DigestAsync(Morning.AddDays(-1)));
        Assert.Empty(await store.DigestAsync(Morning));

        await store.HoldAsync("Evening Alert", Morning.AddHours(12));
        Assert.Contains("Evening Alert", Assert.Single(await store.DigestAsync(Morning.AddHours(12.5))).DetailText, StringComparison.Ordinal);

        await store.HoldAsync("Night Alert", Morning.AddHours(20));
        var next = Assert.Single(await store.DigestAsync(Morning.AddDays(1)));
        Assert.Contains("Night Alert", next.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Evening Alert", next.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ADigestThatFailedForHours_StillListsWhatWasHeldAfterTheLastDeliveredOne()
    {
        await using var store = await Store.CreateAsync();
        await store.HoldAsync("Seed Alert", Morning.AddHours(-25));
        Assert.Single(await store.DigestAsync(Morning.AddDays(-1)));

        await store.HoldAsync("Early Alert", Morning.AddHours(-22));
        for (var hour = 0; hour < 6; hour++)
        {
            Assert.Single(await store.DigestAsync(Morning.AddHours(hour), fails: true));
        }

        var sent = Assert.Single(await store.DigestAsync(Morning.AddHours(6)));
        Assert.Contains("Early Alert", sent.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Seed Alert", sent.DetailText, StringComparison.Ordinal);
        Assert.Contains($"{Morning.AddDays(-1).AddMinutes(-10):yyyy-MM-ddTHH:mm}", sent.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ADigestAfterALongGap_ReachesBackSevenDays_AndSaysSo()
    {
        await using var store = await Store.CreateAsync();
        await store.HoldAsync("Seed Alert", Morning.AddDays(-10).AddHours(-1));
        Assert.Single(await store.DigestAsync(Morning.AddDays(-10)));

        await store.HoldAsync("Too Old Alert", Morning.AddDays(-8));
        await store.HoldAsync("Inside Alert", Morning.AddDays(-6));
        var sent = Assert.Single(await store.DigestAsync(Morning));
        Assert.Contains("Inside Alert", sent.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("Too Old Alert", sent.DetailText, StringComparison.Ordinal);
        Assert.Contains("7 days", sent.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARollupAfterALongGap_SaysThatOlderSweepsAreLeftOut()
    {
        await using var store = await Store.CreateAsync();
        await store.SweepAsync(1, Morning.AddDays(-10).AddMinutes(-5));
        Assert.Single(await store.RollupAsync(Morning.AddDays(-10)));

        await store.SweepAsync(2, Morning.AddMinutes(-5));
        Assert.Contains("7 days", Assert.Single(await store.RollupAsync(Morning)).DetailText, StringComparison.Ordinal);

        await store.SweepAsync(3, Morning.AddDays(1).AddMinutes(-5));
        Assert.DoesNotContain("7 days", Assert.Single(await store.RollupAsync(Morning.AddDays(1))).DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheFleetRollup_CountsEachSweepOnce_AcrossAFailedDelivery()
    {
        await using var store = await Store.CreateAsync();
        await store.SweepAsync(1, Morning.AddHours(-25));
        Assert.Equal("1", Assert.Single(await store.RollupAsync(Morning.AddDays(-1))).CurrentValue);

        await store.SweepAsync(2, Morning.AddHours(-22));
        await store.SweepAsync(3, Morning.AddHours(2));
        Assert.Single(await store.RollupAsync(Morning, fails: true));
        Assert.Equal("2", Assert.Single(await store.RollupAsync(Morning.AddHours(6))).CurrentValue);

        await store.SweepAsync(4, Morning.AddHours(12));
        Assert.Equal("1", Assert.Single(await store.RollupAsync(Morning.AddDays(1))).CurrentValue);
    }

    [Fact]
    public async Task AHeldAlertOfACustomRule_IsListedByTheRulesName_AndADeletedRuleByItsId()
    {
        await using var store = await Store.CreateAsync();
        var metric = CustomAlertEvaluator.MetricNameFor(await store.AddRuleAsync("Waits over budget"));
        var deleted = CustomAlertEvaluator.MetricNameFor(987_654);
        await store.HoldAsync(metric, Morning.AddHours(-2));
        await store.HoldAsync(deleted, Morning.AddHours(-3));

        var sent = Assert.Single(await store.DigestAsync(Morning));
        Assert.Contains("Waits over budget", sent.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain(metric + ":", sent.DetailText, StringComparison.Ordinal);
        Assert.Contains(deleted, sent.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheDailyHealthReport_CountsACustomRulesAlertsUnderItsName_AndADeletedRulesUnderItsId()
    {
        await using var store = await Store.CreateAsync();
        var metric = CustomAlertEvaluator.MetricNameFor(await store.AddRuleAsync("Waits over budget"));
        var deleted = CustomAlertEvaluator.MetricNameFor(987_654);
        var now = DateTime.UtcNow;
        await store.RegisterServerAsync();
        await store.HoldAsync(metric, now.AddHours(-2));
        await store.HoldAsync(metric, now.AddHours(-3));
        await store.HoldAsync(deleted, now.AddHours(-4));

        var data = await new DailyHealthReportBuilder(store.Postgres).BuildDataAsync(now, Ct);

        var text = DailyHealthReportBuilder.Render(data).Text;
        Assert.Contains("Waits over budget x2", text, StringComparison.Ordinal);
        Assert.Contains(deleted + " x1", text, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARowStampedBeforeADocumentAndStoredAfterIt_IsInTheNextOne()
    {
        await using var store = await Store.CreateAsync();
        var first = Morning.AddDays(-1);
        await store.HoldAsync("First Alert", first.AddHours(-2));
        await store.SweepAsync(1, first.AddHours(-2));
        Assert.Contains("First Alert", Assert.Single(await store.DigestAsync(first)).DetailText, StringComparison.Ordinal);
        Assert.Equal("1", Assert.Single(await store.RollupAsync(first)).CurrentValue);

        await store.HoldAsync("Late Alert", first.AddMinutes(-1));
        /* A sweep of many servers takes longer than the digest waits for a late row. */
        await store.SweepAsync(2, first.AddMinutes(-25));

        var next = Assert.Single(await store.DigestAsync(Morning));
        Assert.Contains("Late Alert", next.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("First Alert", next.DetailText, StringComparison.Ordinal);
        Assert.Equal("1", Assert.Single(await store.RollupAsync(Morning)).CurrentValue);
    }

    [Fact]
    public async Task ASpanEndThatCannotBeStored_LeavesNoSlotEither()
    {
        await using var store = await Store.CreateAsync();
        await store.ExecAsync($@"
ALTER TABLE collect.collector_state ADD CONSTRAINT refuse_span_end
CHECK (state_key <> '{PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestSpanEndStateKey}')");
        await store.HoldAsync("Held Alert", Morning.AddHours(-2));

        Assert.Single(await store.DigestAsync(Morning));

        var stamps = new PgSelfAlertDeliveryStampStore(store.Postgres);
        Assert.Null(await stamps.GetDeliveredAtUtcAsync(PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestSpanEndStateKey, Ct));
        Assert.Null(await stamps.GetDeliveredAtUtcAsync(PgSelfAlertDeliveryStampStore.AnalysisSinglesDigestStateKey, Ct));
    }

    [Fact]
    public async Task TheDailyHealthReport_IsBuiltWithTheRuleId_WhenTheRuleNamesCannotBeRead()
    {
        await using var store = await Store.CreateAsync();
        var metric = CustomAlertEvaluator.MetricNameFor(await store.AddRuleAsync("Waits over budget"));
        var now = DateTime.UtcNow;
        await store.RegisterServerAsync();
        await store.HoldAsync(metric, now.AddHours(-2));
        await store.ExecAsync("ALTER TABLE config.custom_alert_rules RENAME COLUMN name TO name_moved");
        var log = new CapturingTestLogger();

        var report = await new DailyHealthReportBuilder(store.Postgres, log).BuildAsync(now, Ct);

        Assert.Contains(metric + " x1", report.Text, StringComparison.Ordinal);
        Assert.Equal(1, log.CountAtLevel(LogLevel.Warning));
    }

    [Fact]
    public async Task ACustomRuleNamedLikeABuiltInAlert_KeepsItsOwnMetricInTheReportsJson()
    {
        await using var store = await Store.CreateAsync();
        var metric = CustomAlertEvaluator.MetricNameFor(await store.AddRuleAsync("High CPU"));
        await store.RegisterServerAsync();
        DateTime periodEnd;
        string day;
        using (var empty = JsonDocument.Parse(await DarlingMcpDailyReportTools.GetDailyHealthReport(store.Postgres, cancellationToken: Ct)))
        {
            periodEnd = empty.RootElement.GetProperty("period_end").GetDateTime().ToUniversalTime();
            day = empty.RootElement.GetProperty("local_date").GetString()!;
        }

        await store.HoldAsync("High CPU", periodEnd.AddHours(-2));
        await store.HoldAsync(metric, periodEnd.AddHours(-3));

        using var report = JsonDocument.Parse(await DarlingMcpDailyReportTools.GetDailyHealthReport(
            store.Postgres, day, Ct));
        var alerts = Assert.Single(report.RootElement.GetProperty("servers").EnumerateArray()).GetProperty("alerts").EnumerateArray().ToList();
        Assert.Equal(
            new[] { metric, "High CPU" }.Order(StringComparer.Ordinal),
            alerts.Select(a => a.GetProperty("metric").GetString()!).Order(StringComparer.Ordinal));
        var custom = Assert.Single(alerts, a => a.GetProperty("metric").GetString() == metric);
        Assert.Contains("High CPU", custom.GetProperty("display_name").GetString(), StringComparison.Ordinal);
    }

    private sealed class Deliverer(bool fails) : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.CompletedTask;
        }

        public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            await DeliverAsync(outcome, cancellationToken);
            return !fails ? null : AlertDelivery.FromFanout(
                new EmailFanoutResult(AlertChannelOutcome.NotAttempted, null, AlertChannelOutcome.Failed, "Slack: 500", AnyChannelConfigured: true), muted: false, trayChannelPresent: false);
        }
    }

    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;
        private int _looks;

        private Store(ScratchPostgres scratch)
        {
            _scratch = scratch;
            Postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        }

        public NpgsqlDataSource Postgres { get; }

        public static async Task<Store> CreateAsync()
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string to run the digest span tests (each mints its own scratch database).");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, Ct);
            await using (var migrate = new NpgsqlConnection(scratch.ConnectionString))
            {
                await migrate.OpenAsync(Ct);
                await PgMigrations.MigrateAsync(migrate, null, Ct);
            }

            return new Store(scratch);
        }

        public Task<List<AlertOutcome>> DigestAsync(DateTime now, bool fails = false) =>
            RunAsync(now, fails, e => e.EvaluateAnalysisSinglesDigestAsync(Postgres, Ct));

        public Task<List<AlertOutcome>> RollupAsync(DateTime now, bool fails = false) =>
            RunAsync(now, fails, e => e.EvaluateFleetSweepRollupAsync(Postgres, Ct));

        private async Task<List<AlertOutcome>> RunAsync(DateTime now, bool fails, Func<DarlingSelfAlertEvaluator, Task> evaluate)
        {
            var deliverer = new Deliverer(fails);
            /* Every look at the clock is later than the one before, as it is in the service. */
            await evaluate(new DarlingSelfAlertEvaluator(
                new DarlingAlertSettings(new DarlingConfig()), deliverer, new PgAlertHistoryStore(Postgres, 30), _ => false,
                logger: null, utcNow: () => now.AddMilliseconds(_looks++), deliveryStamps: new PgSelfAlertDeliveryStampStore(Postgres)));
            return deliverer.Outcomes;
        }

        public async Task HoldAsync(string metric, DateTime at)
        {
            await using var command = Postgres.CreateCommand(@"
INSERT INTO config.config_alert_log
    (alert_time, server_id, server_name, metric_name, current_value, threshold_value,
     alert_sent, notification_type, send_error, muted, dismissed, detail_text, context_json)
VALUES ($1, $2, $3, $4, 1, 1, FALSE, 'digest', NULL, FALSE, FALSE, NULL, NULL)");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(ServerId);
            command.Parameters.AddWithValue(ServerName);
            command.Parameters.AddWithValue(metric);
            await command.ExecuteNonQueryAsync(Ct);
        }

        public async Task ExecAsync(string sql)
        {
            await using var command = Postgres.CreateCommand(sql);
            await command.ExecuteNonQueryAsync(Ct);
        }

        public async Task<long> AddRuleAsync(string name)
        {
            await using var command = Postgres.CreateCommand(
                "INSERT INTO config.custom_alert_rules (name, definition) VALUES ($1, '{}'::jsonb) RETURNING id");
            command.Parameters.AddWithValue(name);
            return (long)(await command.ExecuteScalarAsync(Ct))!;
        }

        public async Task RegisterServerAsync()
        {
            await using var connection = await Postgres.OpenConnectionAsync(Ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, Ct);
        }

        public Task SweepAsync(long id, DateTime at) =>
            FleetSweepStore.RecordSweepAsync(
                Postgres,
                new FleetSweepRun(
                    SweepId: id, SweptAtUtc: at, SpanStartUtc: at.AddHours(-1), SpanEndUtc: at, PreviousSweepId: null,
                    AlertsEnabled: false, ServersExpected: 1, ServersReported: 1, InstrumentsAlive: true,
                    InstrumentLivenessJson: "{}", ReportJson: "{}"),
                [], [], [], Ct);

        public async ValueTask DisposeAsync()
        {
            await Postgres.DisposeAsync();
            await _scratch.DisposeAsync();
        }
    }
}
