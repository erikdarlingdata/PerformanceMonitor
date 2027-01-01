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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>A self-alert whose condition ended while the service was down gets its closing notice from the first clean look after the start.</summary>
/* #1776 own-store: each live fact mints its own scratch store database through ScratchPostgres. */
public sealed class StateAlertCloseAfterRestartTests
{
    private const int ServerId = 424244;
    private const string Name = "CLOSE-SRV";
    private static readonly DateTime T0 = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static DarlingSelfAlertTests.Harness NewHarness()
    {
        var h = new DarlingSelfAlertTests.Harness
        {
            AgentAlertSetupEnabled = true,
            BackupOverdueEnabled = true,
            LogBackupOverdueEnabled = true,
            CheckDbOverdueEnabled = true,
            IdentityCapacityEnabled = true,
        };
        /* Every alert sent is an open fire in the history, whatever closed it later: only the evaluator's own memory stops a second close.
           A held row is not one: the store's standing read leaves digest rows out. */
        h.History.StandingFor = (server, metric) => new AlertHistoryStanding(
            h.Deliverer.Outcomes.Where(o => o.ServerKey == server && o.MetricName == metric && o.Hold is null)
                .Select(o => new AlertHistoryFire(T0, 1, o.Context is { } context ? AlertContextSerializer.Serialize(context) : null)).ToList(),
            Array.Empty<AlertHistoryClear>());
        return h;
    }

    private static DatabaseProtectionFact Database(
        string name, DateTime capture, TimeSpan full, TimeSpan log, TimeSpan checkDb, string checkDbState = DatabaseProtectionCollector.CheckDbChecked) =>
        new(name, "ONLINE", "FULL", capture.AddDays(-400), null, DatabaseProtectionCollector.PlatformNative,
            capture - checkDb, checkDbState,
            capture - full, DatabaseProtectionCollector.BackupRecorded,
            capture - log, DatabaseProtectionCollector.BackupRecorded);

    private static DatabaseProtectionRead Protection(DateTime now, bool full = false, bool log = false, bool checkDb = false)
    {
        var capture = now.AddMinutes(-5);
        return new DatabaseProtectionRead(
            new[]
            {
                Database("Sales", capture, TimeSpan.FromDays(full ? 60 : 1), log ? TimeSpan.FromDays(3) : TimeSpan.FromMinutes(10), TimeSpan.FromDays(checkDb ? 90 : 3)),
            },
            capture);
    }

    private static AgentAlertRead AgentAlerts(DateTime now, bool complete)
    {
        var alerts = new List<AgentAlertFact>();
        if (complete)
        {
            foreach (var severity in AgentAlertStatus.RequiredSeverities)
            {
                alerts.Add(new(alerts.Count + 1, $"Severity {severity}", true, "MSSQLSERVER", 0, severity, null, null, null, 300, null, null, 0, null, 1, 1, null, null));
            }

            foreach (var error in AgentAlertStatus.RequiredErrors)
            {
                alerts.Add(new(alerts.Count + 1, $"Error {error}", true, "MSSQLSERVER", error, 0, null, null, null, 300, null, null, 0, null, 1, 1, null, null));
            }
        }

        return new AgentAlertRead(alerts, now.AddMinutes(-5), now.AddMinutes(-5), 1);
    }

    private static Task LookAsync(DarlingSelfAlertEvaluator e, string metric, DateTime now, bool broken) => metric switch
    {
        DarlingSelfAlertEvaluator.AgentDownMetric => e.ApplyAgentNotRunningAsync(ServerId, Name, !broken, true, Ct),
        DarlingSelfAlertEvaluator.AgentAlertSetupMetric => e.ApplyAgentAlertSetupAsync(ServerId, Name, AgentAlerts(now, complete: !broken), Ct),
        DarlingSelfAlertEvaluator.BackupOverdueMetric => e.ApplyDatabaseProtectionAsync(ServerId, Name, Protection(now, full: broken), Ct),
        DarlingSelfAlertEvaluator.LogBackupOverdueMetric => e.ApplyDatabaseProtectionAsync(ServerId, Name, Protection(now, log: broken), Ct),
        DarlingSelfAlertEvaluator.CheckDbOverdueMetric => e.ApplyDatabaseProtectionAsync(ServerId, Name, Protection(now, checkDb: broken), Ct),
        DarlingSelfAlertEvaluator.IdentityCapacityMetric => e.ApplyIdentityCapacityAsync(ServerId, Name, new IdentityCapacityRead(
            new[] { new IdentityColumnFact("Sales", "dbo", "Orders", "Id", "int", 10, null, null, null, broken ? 99 : 10, T0, null, null) },
            new[] { new IdentityScannedDatabase("Sales", T0) }), Ct),
        DarlingSelfAlertEvaluator.CustomRuleHealthMetric => e.ApplyCustomRuleHealthAsync(
            broken ? new CustomAlertHealthReport(new[] { new CustomAlertRuleHealthIssue(1, "rule", "invalid metric") }, Array.Empty<CustomAlertRuleHealthIssue>()) : CustomAlertHealthReport.Empty, Ct),
        DarlingSelfAlertEvaluator.ExternalAlertsUndeliveredMetric => e.ApplyExternalAlertsAsync(new DarlingSelfAlertEvaluator.ExternalAlertsReport(
            broken ? new[] { new ExternalAlertUndeliveredCount("etl", "failed", 1) } : Array.Empty<ExternalAlertUndeliveredCount>()), Ct),
        DarlingSelfAlertEvaluator.StoreSettingsMetric => e.ApplyStoreSettingsAsync(
            new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, HandEdited: broken, Array.Empty<string>()), Ct),
        DarlingSelfAlertEvaluator.StaleMuteMetric => e.ApplyStaleMuteRulesAsync(
            broken ? new[] { new MuteRule { Id = "old", Enabled = true, MetricName = "High CPU", CreatedAtUtc = T0.AddDays(-30) } } : Array.Empty<MuteRule>(), Ct),
        DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric => e.ApplyWebTlsCertificateAsync(Certificate(now, expiring: broken), Ct),
        DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric => e.ApplyMcpTlsCertificateAsync(Certificate(now, expiring: broken), Ct),
        DarlingSelfAlertEvaluator.StoreGrowthMetric => e.ApplyStoreGrowthAsync(Growth(broken ? 60 : 1), null, Ct),
        DarlingSelfAlertEvaluator.AutovacuumBehindMetric => TwiceWhenBrokenAsync(broken, () => e.ApplyAutovacuumBehindAsync(Autovacuum(broken), true, Ct)),
        DarlingSelfAlertEvaluator.VacuumStalledMetric => TwiceWhenBrokenAsync(broken, () => e.ApplyVacuumStalledAsync(Vacuum(broken), true, Ct)),
        DarlingSelfAlertEvaluator.CheckpointerPressureMetric => CheckpointerLookAsync(e, now, now.AddHours(1), requested: broken ? 2 : 0),
        DarlingSelfAlertEvaluator.ToastSlackMetric => e.ApplyToastSlackAsync(new[] { Toast(liveGb: broken ? 30 : 95) }, Ct),
        DarlingSelfAlertEvaluator.PlanContentDefaultRowsMetric => e.ApplyPlanContentDefaultRowsAsync(broken, Ct),
        DarlingSelfAlertEvaluator.PlanContentExpiryHeldMetric => e.ApplyPlanContentExpiryHeldAsync(broken ? 1 : 0, Ct),
        DarlingSelfAlertEvaluator.PlanContentDanglingStampsMetric => e.ApplyPlanContentDanglingStampsAsync(broken ? 7 : 0, Ct),
        _ => throw new ArgumentOutOfRangeException(nameof(metric), metric, null),
    };

    /// <summary>These two alerts are sent on the second broken read in a row.</summary>
    private static async Task TwiceWhenBrokenAsync(bool broken, Func<Task> look)
    {
        await look();
        if (broken)
        {
            await look();
        }
    }

    private static StoreAutovacuumReading Autovacuum(bool behind) =>
        behind ? new(3, "public.big", 20, 3, 3, 60, "public.big", 170000) : new(0, null, null, 0, 3, null, null, 170000);

    private static StoreVacuumStalledReading Vacuum(bool stalled) =>
        stalled ? new(2, 1, 1, "collect.a", 30, false, "collect.b", 5, T0) : new(0, 0, 0);

    /// <summary>One checkpointer interval, judged for harm at its end unless <paramref name="judged"/> is false.</summary>
    private static Task CheckpointerLookAsync(
        DarlingSelfAlertEvaluator e, DateTime from, DateTime to, long requested, bool judged = true) =>
        e.ApplyCheckpointerPressureAsync(
            DarlingStoreMetricsReader.CheckpointerReading.From(
                new(to, 12_500, 501_000, 40 + requested, null, Timed: 101), new(from, 10_000, 500_000, 40, null, Timed: 100)),
            Ct,
            judged ? new CheckpointHarmVerdict(to, Array.Empty<CheckpointSync>(), Array.Empty<CheckpointHarmFinding>()) : null);

    private const long Gb = 1024L * 1024 * 1024;

    /// <summary>A plan table whose TOAST file is 100 GB, of which <paramref name="liveGb"/> is live.</summary>
    private static DarlingStoreMetricsReader.StoreMetricRow Toast(long liveGb) =>
        new(StoreSelfMetrics.DimensionObjectKind, PayloadDimensions.QueryPlanDimTable, DateTime.SpecifyKind(T0, DateTimeKind.Unspecified),
            TotalBytes: 1, CompressedBeforeBytes: null, CompressedAfterBytes: null, ChunkCount: null, RowCount: null, EnabledServerCount: null,
            ToastBytes: 100 * Gb, ToastLiveBytes: liveGb * Gb);

    /// <summary>A store on 1 GB a day whose last day grew by <paramref name="lastDayGb"/>, with the days <paramref name="missing"/> names left out.</summary>
    private static StoreGrowthReading Growth(long lastDayGb, Func<int, bool>? missing = null)
    {
        var sizes = new long?[StoreGrowthJudge.BaselineDays + 2];
        for (var day = 0; day < sizes.Length; day++)
        {
            sizes[day] = missing?.Invoke(day) == true ? null : (day == 0 ? 499 + lastDayGb : 500 - day) * Gb;
        }

        return new(new[] { new StoreGrowthSeries("store", true, sizes, lastDayGb * Gb) });
    }

    /// <summary>A store below an older high that grew 60 GB on each of the last two days. Its newest hours rose by
    /// <paramref name="riseGb"/>: 0 is a climb that paused, null is not known.</summary>
    private static StoreGrowthReading GrowthTwoDaysRunning(long? riseGb)
    {
        var sizes = new long?[StoreGrowthJudge.BaselineDays + 2];
        for (var day = 0; day < sizes.Length; day++)
        {
            sizes[day] = (day switch { 0 => 320, 1 => 260, > 11 => 900 - day, _ => 202 - day }) * Gb;
        }

        return new(new[] { new StoreGrowthSeries("store", true, sizes, riseGb * Gb) });
    }

    private static DarlingSelfAlertEvaluator.WebTlsCertReport Certificate(DateTime now, bool expiring, string? loadRefusal = null) =>
        loadRefusal is null
            ? new(true, now.AddDays(-30), now.AddDays(expiring ? 3 : 300), "CN=test", "AB", RefusedNotYetValid: false)
            : new(true, default, default, "", "", RefusedNotYetValid: false, loadRefusal);

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.AgentDownMetric, "Agent Restarted")]
    [InlineData(DarlingSelfAlertEvaluator.AgentAlertSetupMetric, "Agent Alert Gaps Cleared")]
    [InlineData(DarlingSelfAlertEvaluator.BackupOverdueMetric, "Backup Overdue Cleared")]
    [InlineData(DarlingSelfAlertEvaluator.LogBackupOverdueMetric, "Log Backup Overdue Cleared")]
    [InlineData(DarlingSelfAlertEvaluator.CheckDbOverdueMetric, "CHECKDB Overdue Cleared")]
    [InlineData(DarlingSelfAlertEvaluator.IdentityCapacityMetric, "Identity Capacity Cleared")]
    [InlineData(DarlingSelfAlertEvaluator.CustomRuleHealthMetric, DarlingSelfAlertEvaluator.CustomRuleHealthResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.ExternalAlertsUndeliveredMetric, DarlingSelfAlertEvaluator.ExternalAlertsDeliveredAgainMetric)]
    [InlineData(DarlingSelfAlertEvaluator.StoreSettingsMetric, DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.StaleMuteMetric, DarlingSelfAlertEvaluator.StaleMuteResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.StoreGrowthMetric, DarlingSelfAlertEvaluator.StoreGrowthResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.AutovacuumBehindMetric, DarlingSelfAlertEvaluator.AutovacuumBehindResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.VacuumStalledMetric, DarlingSelfAlertEvaluator.VacuumStalledResolvedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.CheckpointerPressureMetric, DarlingSelfAlertEvaluator.CheckpointerPressureRecoveredMetric)]
    public async Task AnAlertThatEndedWhileTheServiceWasDown_IsClosedOnce_AndOnlyWhenOneIsOpen(string metric, string closing)
    {
        var h = NewHarness();
        await LookAsync(h.Build(), metric, h.Now, broken: false);
        Assert.Empty(h.History.Records);

        await LookAsync(h.Build(), metric, h.Now, broken: true);
        Assert.Equal(metric, Assert.Single(h.Deliverer.Outcomes).MetricName);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await LookAsync(restarted, metric, h.Now, broken: false);
        Assert.Equal(closing, Assert.Single(h.History.Records).MetricName);

        await LookAsync(restarted, metric, h.Now, broken: false);
        Assert.Single(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.StoreSettingsMetric)]
    [InlineData(DarlingSelfAlertEvaluator.StaleMuteMetric)]
    [InlineData(DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric)]
    [InlineData(DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric)]
    public async Task ADailyAlertStillBrokenAfterARestart_IsSentAgainOnlyWhenItsIntervalHasPassed(string metric)
    {
        var h = NewHarness();
        await LookAsync(h.Build(), metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddDays(1).AddMinutes(1);
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);
    }

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.ToastSlackMetric, DarlingSelfAlertEvaluator.ToastSlackClearedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.PlanContentDefaultRowsMetric, DarlingSelfAlertEvaluator.PlanContentDefaultRowsClearedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.PlanContentExpiryHeldMetric, DarlingSelfAlertEvaluator.PlanContentExpiryHeldClearedMetric)]
    public async Task ADailyStoreAlertStillBrokenAfterARestart_IsSentAgainAfterADay_AndClosesOnce(string metric, string closing)
    {
        var h = NewHarness();
        await LookAsync(h.Build(), metric, h.Now, broken: true);
        Assert.Equal(metric, Assert.Single(h.Deliverer.Outcomes).MetricName);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddHours(25);
        await LookAsync(restarted, metric, h.Now, broken: true);
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);

        await LookAsync(restarted, metric, h.Now, broken: false);
        await LookAsync(restarted, metric, h.Now, broken: false);
        Assert.Equal(closing, Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task DanglingStampsFoundAfterARestart_AreNewOnes_AndAreSentAtOnce()
    {
        var h = NewHarness();
        await h.Build().ApplyPlanContentDanglingStampsAsync(1, Ct);
        h.Now = T0.AddHours(1);
        Assert.True(await h.Build().ApplyPlanContentDanglingStampsAsync(500, Ct));
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.ToastSlackMetric, DarlingSelfAlertEvaluator.ToastSlackClearedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.PlanContentDefaultRowsMetric, DarlingSelfAlertEvaluator.PlanContentDefaultRowsClearedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.PlanContentExpiryHeldMetric, DarlingSelfAlertEvaluator.PlanContentExpiryHeldClearedMetric)]
    [InlineData(DarlingSelfAlertEvaluator.PlanContentDanglingStampsMetric, DarlingSelfAlertEvaluator.PlanContentDanglingStampsClearedMetric)]
    public async Task ADailyStoreAlertThatEndedDuringARestart_ClosesOnce_AndTheNextProblemIsSentAtOnce(string metric, string closing)
    {
        var h = NewHarness();
        await LookAsync(h.Build(), metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await LookAsync(restarted, metric, h.Now, broken: false);
        await LookAsync(restarted, metric, h.Now, broken: false);
        Assert.Equal(closing, Assert.Single(h.History.Records).MetricName);

        h.Now = T0.AddHours(2);
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Single(h.History.Records);
    }

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.StoreGrowthMetric)]
    [InlineData(DarlingSelfAlertEvaluator.AutovacuumBehindMetric)]
    [InlineData(DarlingSelfAlertEvaluator.VacuumStalledMetric)]
    [InlineData(DarlingSelfAlertEvaluator.CheckpointerPressureMetric)]
    public async Task AStoreAlertStillBrokenAfterARestart_IsNotSentAgainWithinTheCooldown_AndClosesOnce(string metric)
    {
        /* The hold is on for the restarted service: an alert that was already sent is not held a second time. */
        var h = NewHarness();
        await LookAsync(h.Build(), metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddMinutes(h.Settings.CooldownMinutes - 1);
        h.HoldSelfHealth = true;
        var restarted = h.Build();
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddMinutes(h.Settings.CooldownMinutes + 1);
        await LookAsync(restarted, metric, h.Now, broken: true);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Null(h.Deliverer.Outcomes[1].Hold);

        await LookAsync(restarted, metric, h.Now, broken: false);
        await LookAsync(restarted, metric, h.Now, broken: false);
        Assert.Single(h.History.Records);
    }

    [Theory]
    [InlineData("no size for the last day", false)]
    [InlineData("no typical day", false)]
    [InlineData("growing two days running, rise unknown", false)]
    [InlineData("growing two days running, climb paused", false)]
    [InlineData("growing two days running, climb paused", true)]
    public async Task AStoreGrowthAlertLeftOpen_StaysOpenAfterARestart_UntilTheGrowthIsProvenUsual(string look, bool brokenFirst)
    {
        var h = NewHarness();
        await LookAsync(h.Build(), DarlingSelfAlertEvaluator.StoreGrowthMetric, h.Now, broken: true);
        h.Now = T0.AddMinutes(1);
        var restarted = h.Build();
        if (brokenFirst)
        {
            await LookAsync(restarted, DarlingSelfAlertEvaluator.StoreGrowthMetric, h.Now, broken: true);
        }

        await restarted.ApplyStoreGrowthAsync(look switch
        {
            "no size for the last day" => Growth(1, day => day == 0),
            "no typical day" => Growth(1, day => day > 2),
            "growing two days running, rise unknown" => GrowthTwoDaysRunning(null),
            _ => GrowthTwoDaysRunning(0),
        }, null, Ct);
        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);

        await LookAsync(restarted, DarlingSelfAlertEvaluator.StoreGrowthMetric, h.Now, broken: false);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreGrowthResolvedMetric, Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task AStoreAlertLeftOpen_StaysOpenAfterARestart_OnALookThatProvesNothing()
    {
        var h = NewHarness();
        var before = h.Build();
        await LookAsync(before, DarlingSelfAlertEvaluator.AutovacuumBehindMetric, h.Now, broken: true);
        await LookAsync(before, DarlingSelfAlertEvaluator.VacuumStalledMetric, h.Now, broken: true);
        await LookAsync(before, DarlingSelfAlertEvaluator.CheckpointerPressureMetric, h.Now, broken: true);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyAutovacuumBehindAsync(null, true, Ct);
        await restarted.ApplyVacuumStalledAsync(null, true, Ct);
        /* The harm record is in memory: an interval from before the start is only partly in it, and an unjudged one not at all. */
        await CheckpointerLookAsync(restarted, h.Now.AddMinutes(-30), h.Now.AddMinutes(30), requested: 0);
        await CheckpointerLookAsync(restarted, h.Now.AddMinutes(30), h.Now.AddMinutes(90), requested: 0, judged: false);
        Assert.Empty(h.History.Records);

        await CheckpointerLookAsync(restarted, h.Now.AddMinutes(90), h.Now.AddMinutes(150), requested: 0);
        Assert.Equal(DarlingSelfAlertEvaluator.CheckpointerPressureRecoveredMetric, Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task ACheckpointerBreachThatWasOnlyHeld_ClosesNothingAfterARestart()
    {
        var h = NewHarness();
        h.HoldSelfHealth = true;
        await LookAsync(h.Build(), DarlingSelfAlertEvaluator.CheckpointerPressureMetric, h.Now, broken: true);
        Assert.NotNull(Assert.Single(h.Deliverer.Outcomes).Hold);

        h.Now = T0.AddHours(1);
        await LookAsync(h.Build(), DarlingSelfAlertEvaluator.CheckpointerPressureMetric, h.Now, broken: false);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task ACertificateThatFailsToLoadAfterARestart_IsAnnouncedAtOnce_AndTheEarlierWarningKeepsItsInterval()
    {
        var h = NewHarness();
        await h.Build().ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: true), Ct);
        Assert.Equal(AlertSeverityLevel.Warning, Assert.Single(h.Deliverer.Outcomes).Severity);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: true, loadRefusal: "the key cannot be read"), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Equal(AlertSeverityLevel.Critical, h.Deliverer.Outcomes[1].Severity);

        await restarted.ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: true), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <summary>The history row the deliverer stores for a sent alert.</summary>
    private static async Task<AlertHistoryFire> StoredRowAsync(AlertOutcome sent, DateTime at)
    {
        var settings = new DarlingAlertSettings(new DarlingConfig());
        var history = new DarlingSelfAlertTests.FakeHistoryStore();
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, Microsoft.Extensions.Logging.Abstractions.NullLogger<WebhookAlertService>.Instance, history);
        await new DarlingAlertDeliverer(settings, history, webhooks, Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance)
            .DeliverAndReportAsync(sent, Ct);
        return new AlertHistoryFire(at, 1, Assert.Single(history.Records).ContextJson);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ACertificateRefusedAfterARestart_IsAnnouncedAtOnce_AfterOnlyAWarning_AndNotRepeatedByTheNextStart(bool notYetValid)
    {
        var h = NewHarness();
        var rows = new List<AlertHistoryFire>();
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(rows.ToList(), Array.Empty<AlertHistoryClear>());

        await h.Build().ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: true), Ct);
        rows.Insert(0, await StoredRowAsync(Assert.Single(h.Deliverer.Outcomes), h.Now));
        Assert.Equal(AlertSeverityLevel.Warning, AlertContextSerializer.TryReadSeverity(rows[0].ContextJson));

        h.Now = T0.AddHours(1);
        var refused = notYetValid
            ? new DarlingSelfAlertEvaluator.WebTlsCertReport(true, T0.AddDays(2), T0.AddDays(300), "CN=test", "AB", RefusedNotYetValid: true)
            : new DarlingSelfAlertEvaluator.WebTlsCertReport(true, T0.AddDays(-30), T0.AddMinutes(30), "CN=test", "AB", RefusedNotYetValid: false);
        await h.Build().ApplyWebTlsCertificateAsync(refused, Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        rows.Insert(0, await StoredRowAsync(h.Deliverer.Outcomes[1], h.Now));
        Assert.Equal(AlertSeverityLevel.Critical, AlertContextSerializer.TryReadSeverity(rows[0].ContextJson));

        h.Now = T0.AddHours(2);
        var restarted = h.Build();
        await restarted.ApplyWebTlsCertificateAsync(refused, Ct);
        await h.Build().ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: true), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        await restarted.ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: false), Ct);
        await restarted.ApplyWebTlsCertificateAsync(Certificate(h.Now, expiring: false), Ct);
        Assert.Equal(DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task AFailedSettingsMigration_IsClosedAfterARestart_OnlyByAVerificationThatSucceeded()
    {
        var h = NewHarness();
        DarlingSelfAlertEvaluator.StoreSettingsReport Report(ManagedConfVerificationStatus? status, params string[] rejected) => new(
            true, false, false, rejected,
            status is { } known ? new ManagedConfMigrationOutcome(known, Array.Empty<string>(), "backup", ManagedConfMigrationStep.A) : null,
            ConfWriteRan: false);

        await h.Build().ApplyStoreSettingsAsync(Report(ManagedConfVerificationStatus.Failed), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = T0.AddHours(1);
        foreach (var unproven in new ManagedConfVerificationStatus?[] { null, ManagedConfVerificationStatus.Unknown, ManagedConfVerificationStatus.Failed })
        {
            await h.Build().ApplyStoreSettingsAsync(Report(unproven), Ct);
            Assert.Empty(h.History.Records);
        }

        /* A rejected setting is news, and when it goes it says nothing about what the earlier alert was sent for. */
        var adopted = h.Build();
        await adopted.ApplyStoreSettingsAsync(Report(null, "work_mem"), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        await adopted.ApplyStoreSettingsAsync(Report(null), Ct);
        Assert.Empty(h.History.Records);

        var restarted = h.Build();
        await restarted.ApplyStoreSettingsAsync(Report(ManagedConfVerificationStatus.Verified), Ct);
        await restarted.ApplyStoreSettingsAsync(Report(ManagedConfVerificationStatus.Verified), Ct);
        Assert.Equal(DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, Assert.Single(h.History.Records).MetricName);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    /// <param name="firstKey">The setting the first failure names, or null when it names none.</param>
    /// <param name="secondKey">The setting the failure after the restart names.</param>
    /// <param name="sentAgain">How many more alerts are sent.</param>
    /// <param name="oldRow">The alert was sent by a version whose row does not say which setting failed.</param>
    [Theory]
    [InlineData("shared_buffers", "shared_buffers", false, 0)]
    [InlineData("shared_buffers", "work_mem", false, 1)]
    [InlineData("shared_buffers", "work_mem", true, 0)]
    [InlineData(null, "work_mem", false, 1)]
    public async Task AFailedSettingsVerification_IsSentAgainAfterARestart_OnlyForAnotherSetting(string? firstKey, string secondKey, bool oldRow, int sentAgain)
    {
        var h = NewHarness();
        static DarlingSelfAlertEvaluator.StoreSettingsReport Failed(string? key) => new(
            true, false, false, Array.Empty<string>(),
            new ManagedConfMigrationOutcome(ManagedConfVerificationStatus.Failed, key is null ? Array.Empty<string>() : new[] { key }, null, ManagedConfMigrationStep.A));

        await h.Build().ApplyStoreSettingsAsync(Failed(firstKey), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        if (oldRow)
        {
            var context = AlertContextSerializer.Serialize(new AlertContext { StandingFor = new List<string> { "failed verification" } });
            h.History.StandingFor = (_, _) => new AlertHistoryStanding(
                new[] { new AlertHistoryFire(T0, 1, context) }, Array.Empty<AlertHistoryClear>());
        }

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyStoreSettingsAsync(Failed(secondKey), Ct);
        await restarted.ApplyStoreSettingsAsync(Failed(secondKey), Ct);
        Assert.Equal(1 + sentAgain, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ADailyAlertLeftOpen_StaysOpenAfterARestart_UntilTheClearStateIsProven()
    {
        var h = NewHarness();
        var before = h.Build();
        await LookAsync(before, DarlingSelfAlertEvaluator.StoreSettingsMetric, h.Now, broken: true);
        await LookAsync(before, DarlingSelfAlertEvaluator.StaleMuteMetric, h.Now, broken: true);
        await LookAsync(before, DarlingSelfAlertEvaluator.WebTlsCertExpiryMetric, h.Now, broken: true);
        await LookAsync(before, DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, h.Now, broken: true);
        Assert.Equal(4, h.Deliverer.Outcomes.Count);

        h.Now = T0.AddHours(1);
        var restarted = h.Build();
        var settings = new DarlingSelfAlertEvaluator.StoreSettingsReport(true, false, false, Array.Empty<string>(), ConfWriteRan: false);
        var rules = new MuteRuleService(
            new ScriptedMuteRuleStore().Failing().Returning(), Microsoft.Extensions.Logging.Abstractions.NullLogger<MuteRuleService>.Instance);
        await Assert.ThrowsAsync<InvalidOperationException>(rules.LoadAsync);
        var certificate = new PerformanceMonitor.Darling.Service.Mcp.WebTlsCertificateState();
        /* A start that published its certificate and then failed says nothing about the certificate either. */
        certificate.Publish(h.Now.AddDays(-1), h.Now.AddDays(3), "CN=test", "AB", refusedNotYetValid: false);
        certificate.ClearUnlessRefusal(h.Now);

        await restarted.ApplyStoreSettingsAsync(settings, Ct);
        await restarted.EvaluateStaleMuteRulesAsync(rules, Ct);
        await restarted.ApplyWebTlsCertificateAsync(DarlingWorker.ReadWebTlsCertReport(certificate), Ct);
        Assert.Empty(h.History.Records);

        /* A renewed certificate is loaded before the listener starts, and that start can still fail. */
        var renewed = new PerformanceMonitor.Darling.Service.Mcp.McpTlsCertificateState();
        renewed.Publish(h.Now.AddDays(-1), h.Now.AddDays(300), "CN=test", "CD", refusedNotYetValid: false);
        await restarted.ApplyMcpTlsCertificateAsync(DarlingWorker.ReadWebTlsCertReport(renewed), Ct);
        Assert.Empty(h.History.Records);

        /* The same for a start that saw the earlier alert's certificate still expiring and then failed. */
        var retried = h.Build();
        await LookAsync(retried, DarlingSelfAlertEvaluator.McpTlsCertExpiryMetric, h.Now, broken: true);
        await retried.ApplyMcpTlsCertificateAsync(DarlingWorker.ReadWebTlsCertReport(renewed), Ct);
        Assert.Empty(h.History.Records);

        await rules.LoadAsync();
        certificate.MarkSettled();
        renewed.MarkSettled();
        await restarted.ApplyStoreSettingsAsync(settings with { ConfWriteRan = true }, Ct);
        await restarted.EvaluateStaleMuteRulesAsync(rules, Ct);
        await restarted.ApplyWebTlsCertificateAsync(DarlingWorker.ReadWebTlsCertReport(certificate), Ct);
        await restarted.ApplyMcpTlsCertificateAsync(DarlingWorker.ReadWebTlsCertReport(renewed), Ct);
        Assert.Equal(
            new[]
            {
                DarlingSelfAlertEvaluator.StoreSettingsResolvedMetric, DarlingSelfAlertEvaluator.StaleMuteResolvedMetric,
                DarlingSelfAlertEvaluator.WebTlsCertRenewedMetric, DarlingSelfAlertEvaluator.McpTlsCertRenewedMetric,
            },
            h.History.Records.Select(r => r.MetricName));
    }

    [Fact]
    public async Task AnOverdueAlert_WaitsAfterARestart_WhileADatabaseIsNotJudged()
    {
        var h = NewHarness();
        await LookAsync(h.Build(), DarlingSelfAlertEvaluator.CheckDbOverdueMetric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        var good = Protection(h.Now);
        var capture = good.NewestCapture!.Value;
        var unread = Database("Sales", capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10), TimeSpan.FromDays(3), DatabaseProtectionCollector.CheckDbUnknown) with { LastGoodCheckDbTime = null };
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, new DatabaseProtectionRead(new[] { unread }, capture), Ct);
        Assert.Empty(h.History.Records);

        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, good, Ct);
        Assert.Equal("CHECKDB Overdue Cleared", Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task AFleetGateAlertOpenInTheHistory_KeepsStandingAfterARestart_AndClosesAfterItsQuietHour()
    {
        var h = NewHarness();
        DarlingSelfAlertEvaluator.FleetGateReport Report(long run, long skipped) =>
            new(run, skipped, QueueWaits: 12, QueueWaitTotal: TimeSpan.FromSeconds(6), QueueWaitMax: TimeSpan.FromSeconds(2), GateWidth: 4, WindowEndUtc: h.Now);

        await h.Build().EvaluateFleetGateAsync(Report(300, 100), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        Assert.True(await restarted.EvaluateFleetGateAsync(Report(2000, 0), Ct));
        Assert.Empty(h.History.Records);

        h.Now = h.Now.AddMinutes(61);
        Assert.False(await restarted.EvaluateFleetGateAsync(Report(2000, 0), Ct));
        Assert.False(await restarted.EvaluateFleetGateAsync(Report(2000, 0), Ct));
        Assert.Equal(DarlingSelfAlertEvaluator.FleetGateClearedMetric, Assert.Single(h.History.Records).MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    private static DatabaseProtectionRead CheckDbs(DateTime now, params (string Name, string State)[] databases)
    {
        var capture = now.AddMinutes(-5);
        return new DatabaseProtectionRead(
            databases.Select(d =>
            {
                var fact = Database(d.Name, capture, TimeSpan.FromDays(1), TimeSpan.FromMinutes(10), TimeSpan.FromDays(d.State == "overdue" ? 90 : 3),
                    d.State == "unread" ? DatabaseProtectionCollector.CheckDbUnknown : DatabaseProtectionCollector.CheckDbChecked);
                return d.State == "unread" ? fact with { LastGoodCheckDbTime = null } : fact;
            }).ToArray(),
            capture);
    }

    [Fact]
    public async Task AnOverdueAlertSeededAfterARestart_StaysOpen_WhileAnUnjudgedDatabaseMayBeItsReason()
    {
        var h = NewHarness();
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue"), ("Hr", "good")), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "unread"), ("Hr", "overdue")), Ct);
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "unread"), ("Hr", "good")), Ct);
        Assert.Empty(h.History.Records);

        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "good"), ("Hr", "good")), Ct);
        Assert.Equal("CHECKDB Overdue Cleared", Assert.Single(h.History.Records).MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AnOverdueAlertOpenInTheHistory_IsNotSentAgain_WhenTheFirstLookCouldNotJudgeItsDatabase()
    {
        var h = NewHarness();
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue")), Ct);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "unread")), Ct);
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue")), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>A look that scanned <paramref name="scanned"/> only, one identity column in each.</summary>
    private static IdentityCapacityRead Identities(DateTime now, string? omitted, params (string Name, double Percent)[] scanned) => new(
        scanned.Select(d => new IdentityColumnFact(d.Name, "dbo", "Orders", "Id", "int", 10, null, null, null, d.Percent, now, null, null)).ToArray(),
        scanned.Select(d => new IdentityScannedDatabase(d.Name, now)).ToArray(),
        OmittedDatabases: omitted is null ? null : new[] { omitted });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnIdentityAlert_WaitsAfterARestart_ForEveryDatabaseItNamed_AndClosesOnce(bool dropped)
    {
        var h = NewHarness();
        await h.Build().ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 99), ("Hr", 80)), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 10)), Ct);
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 10)), Ct);
        Assert.Empty(h.History.Records);

        var last = dropped ? Identities(h.Now, "Hr", ("Sales", 10)) : Identities(h.Now, null, ("Sales", 10), ("Hr", 10));
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, last, Ct);
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, last, Ct);
        Assert.Equal("Identity Capacity Cleared", Assert.Single(h.History.Records).MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AnIdentityAlertSeenAgainAfterARestart_WaitsForADatabaseItNamedThatNoLookScanned()
    {
        var h = NewHarness();
        await h.Build().ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 99), ("Hr", 99)), Ct);

        h.Now = h.Now.AddMinutes(1);
        var restarted = h.Build();
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 99)), Ct);
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 10)), Ct);
        Assert.Empty(h.History.Records);

        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 10), ("Hr", 10)), Ct);
        Assert.Equal("Identity Capacity Cleared", Assert.Single(h.History.Records).MetricName);
    }

    [Theory]
    [InlineData(DarlingSelfAlertEvaluator.IdentityCapacityMetric)]
    [InlineData(DarlingSelfAlertEvaluator.CheckDbOverdueMetric)]
    [InlineData(DarlingSelfAlertEvaluator.CaptureDownMetric)]
    public async Task AnAlertHeldAfterARestart_IsClosedOnce_WhenItsServerWasDisabledAndEnabledMeanwhile(string metric)
    {
        var h = NewHarness();
        /* A look at Sales, which the alert is about: broken, not judged, or clean. Hr is always clean. */
        Task SalesAsync(DarlingSelfAlertEvaluator e, string state)
        {
            switch (metric)
            {
                case DarlingSelfAlertEvaluator.IdentityCapacityMetric:
                    return e.ApplyIdentityCapacityAsync(ServerId, Name, state == "unread"
                        ? Identities(h.Now, null, ("Hr", 10))
                        : Identities(h.Now, null, ("Sales", state == "overdue" ? 99 : 10), ("Hr", 10)), Ct);
                case DarlingSelfAlertEvaluator.CheckDbOverdueMetric:
                    return e.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", state), ("Hr", "good")), Ct);
                default:
                    var statuses = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        ["blocked_process_report"] = "SUCCESS", ["attention"] = "SUCCESS",
                    };
                    if (state != "unread")
                    {
                        statuses["deadlocks"] = state == "overdue" ? "SESSION_MISSING" : "SUCCESS";
                    }

                    return e.ApplyCaptureDownAsync(
                        ServerId, Name, state == "overdue" ? new[] { "Deadlock" } : Array.Empty<string>(), Array.Empty<string>(), Ct,
                        ensure: CaptureSessionEnsureReport.Empty with { LastRowStatuses = statuses });
            }
        }

        await SalesAsync(h.Build(), "overdue");
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await SalesAsync(restarted, "unread");
        restarted.Forget(ServerId);
        await SalesAsync(restarted, "unread");
        Assert.Empty(h.History.Records);

        await SalesAsync(restarted, "good");
        await SalesAsync(restarted, "good");
        Assert.Single(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AnOverdueAlertHeldAfterARestart_KeepsItsDatabase_WhenAnotherOneIsOverdueRightAfterADisableAndEnable()
    {
        var h = NewHarness();
        Task LookAsync(DarlingSelfAlertEvaluator e, string sales, string hr) =>
            e.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", sales), ("Hr", hr)), Ct);

        await LookAsync(h.Build(), "overdue", "good");
        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await LookAsync(restarted, "unread", "good");
        restarted.Forget(ServerId);
        await LookAsync(restarted, "unread", "overdue");
        await LookAsync(restarted, "unread", "good");
        Assert.Empty(h.History.Records);

        await LookAsync(restarted, "good", "good");
        Assert.Single(h.History.Records);
    }

    /// <summary>The held alert is not sent again at the same severity, and a warning that became critical is.</summary>
    [Theory]
    [InlineData(99, 1)]
    [InlineData(80, 2)]
    public async Task AnIdentityAlertHeldAfterARestart_IsSentAgain_OnlyWhenItGotWorse(double before, int sent)
    {
        var h = NewHarness();
        await h.Build().ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", before)), Ct);
        var row = await StoredRowAsync(Assert.Single(h.Deliverer.Outcomes), h.Now);
        h.History.StandingFor = (_, _) => new AlertHistoryStanding(new[] { row }, Array.Empty<AlertHistoryClear>());

        h.Now = h.Now.AddMinutes(1);
        var restarted = h.Build();
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Hr", 10)), Ct);
        await restarted.ApplyIdentityCapacityAsync(ServerId, Name, Identities(h.Now, null, ("Sales", 99), ("Hr", 10)), Ct);
        Assert.Empty(h.History.Records);
        Assert.Equal(sent, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task AnOverdueAlertSeededAfterARestart_Closes_WhenOnlyADatabaseItNeverNamedIsUnread()
    {
        var h = NewHarness();
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue"), ("Audit", "unread")), Ct);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue"), ("Audit", "unread")), Ct);
        Assert.Empty(h.History.Records);

        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "good"), ("Audit", "unread")), Ct);
        Assert.Equal("CHECKDB Overdue Cleared", Assert.Single(h.History.Records).MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task AnOverdueAlertThatEndedDuringARestart_Closes_AndTheNextOneIsSent_WhileAnotherDatabaseIsAlwaysUnread()
    {
        var h = NewHarness();
        await h.Build().ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "overdue"), ("Hr", "good"), ("Audit", "unread")), Ct);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "good"), ("Hr", "good"), ("Audit", "unread")), Ct);
        Assert.Equal("CHECKDB Overdue Cleared", Assert.Single(h.History.Records).MetricName);

        await restarted.ApplyDatabaseProtectionAsync(ServerId, Name, CheckDbs(h.Now, ("Sales", "good"), ("Hr", "overdue"), ("Audit", "unread")), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
    }

    [Fact]
    public async Task ARuleTheOpenAlertDidNotName_IsSentAfterARestart()
    {
        static CustomAlertHealthReport Broken(long id) =>
            new(new[] { new CustomAlertRuleHealthIssue(id, "rule " + id, "invalid metric") }, Array.Empty<CustomAlertRuleHealthIssue>());

        var h = NewHarness();
        await h.Build().ApplyCustomRuleHealthAsync(Broken(1), Ct);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        await restarted.ApplyCustomRuleHealthAsync(CustomAlertHealthReport.Empty with { EveryRuleJudged = false }, Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await restarted.ApplyCustomRuleHealthAsync(Broken(2), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AStoreSettingsConditionTheOpenAlertDidNotName_IsSentAfterARestart()
    {
        static DarlingSelfAlertEvaluator.StoreSettingsReport Look(bool lastGood, params string[] rejected) =>
            new(true, lastGood, HandEdited: true, rejected);

        var h = NewHarness();
        await h.Build().ApplyStoreSettingsAsync(Look(lastGood: false, "work_mem"), Ct);
        h.Now = h.Now.AddHours(1);
        await h.Build().ApplyStoreSettingsAsync(Look(lastGood: false, "work_mem"), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        var restarted = h.Build();
        await restarted.ApplyStoreSettingsAsync(Look(lastGood: true, "work_mem"), Ct);
        await restarted.ApplyStoreSettingsAsync(Look(lastGood: true, "work_mem"), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        await h.Build().ApplyStoreSettingsAsync(Look(lastGood: true, "work_mem", "jit"), Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AFleetGateAlertOpenInTheHistory_IsNotSentAgain_AfterAQuietLookWhoseHistoryReadFailed()
    {
        var h = NewHarness();
        DarlingSelfAlertEvaluator.FleetGateReport Report(long run, long skipped) =>
            new(run, skipped, QueueWaits: 12, QueueWaitTotal: TimeSpan.FromSeconds(6), QueueWaitMax: TimeSpan.FromSeconds(2), GateWidth: 4, WindowEndUtc: h.Now);

        await h.Build().EvaluateFleetGateAsync(Report(300, 100), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        h.History.OpenFireThrows = true;
        await restarted.EvaluateFleetGateAsync(Report(2000, 0), Ct);

        h.History.OpenFireThrows = false;
        h.Now = h.Now.AddMinutes(5);
        await restarted.EvaluateFleetGateAsync(Report(300, 100), Ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AServerDisabledDuringTheHistoryRead_GetsItsClosingNotice_WhenItIsEnabledAgain()
    {
        var h = NewHarness();
        await LookAsync(h.Build(), DarlingSelfAlertEvaluator.AgentDownMetric, h.Now, broken: true);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        Task RunningAsync() => restarted.ApplyAgentNotRunningAsync(ServerId, Name, true, true, Ct, sweepGeneration: restarted.GenerationOf(ServerId));

        var answer = h.History.StandingFor!;
        h.History.StandingFor = (server, metric) =>
        {
            restarted.Forget(ServerId);
            return answer(server, metric);
        };
        await RunningAsync();
        Assert.Empty(h.History.Records);

        h.History.StandingFor = answer;
        await RunningAsync();
        await RunningAsync();
        Assert.Equal("Agent Restarted", Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task AServerBackBeforeTheFirstConnect_IsReportedRestoredOnce_AlsoAfterAFailedHistoryRead()
    {
        var h = NewHarness();
        int Restored() => h.Deliverer.Outcomes.Count(o => o.MetricName == "Server Restored");
        var first = h.Build();
        await first.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        await first.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, "refused", Ct);
        Assert.Equal("Server Unreachable", Assert.Single(h.Deliverer.Outcomes).MetricName);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        h.NotifyConnectionChanges = false;
        await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        h.NotifyConnectionChanges = true;
        h.History.OpenFireThrows = true;
        await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        Assert.Equal(0, Restored());

        h.History.OpenFireThrows = false;
        await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        Assert.Equal(1, Restored());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AServerRestoredAfterARestart_DoesNotEndACollectionStoppedThatStillStands(bool firstConnectFails)
    {
        var h = NewHarness();
        int Sent(string metric) => h.Deliverer.Outcomes.Count(o => o.MetricName == metric);
        var fires = h.History.StandingFor!;
        h.History.StandingFor = (server, metric) => new AlertHistoryStanding(
            fires(server, metric).Fires,
            Enumerable.Repeat(new AlertHistoryClear(T0.AddHours(1), null, null),
                h.History.OpenFireQuestions[^1].Titles.Contains("Server Restored") ? Sent("Server Restored") : 0).ToList());
        Task CollectionAsync(DarlingSelfAlertEvaluator e, bool runs) =>
            e.JudgeAndApplyCollectionStoppedAsync(ServerId, Name, runs ? h.Now : T0.AddHours(-3), 10, runs ? 1 : 0, Ct);

        var first = h.Build();
        await first.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        await CollectionAsync(first, runs: false);
        await first.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, "refused", Ct);
        Assert.Equal((1, 1), (Sent("Collection Stopped"), Sent("Server Unreachable")));

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        if (firstConnectFails)
        {
            await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: false, "refused", Ct);
        }

        await restarted.ApplyConnectionOutcomeAsync(ServerId, Name, online: true, null, Ct);
        await CollectionAsync(restarted, runs: false);
        Assert.Equal((1, 1), (Sent("Collection Stopped"), Sent("Server Restored")));
        Assert.Empty(h.History.Records);

        h.Now = h.Now.AddMinutes(5);
        await CollectionAsync(restarted, runs: true);
        await CollectionAsync(restarted, runs: true);
        Assert.Equal("Collection Resumed", Assert.Single(h.History.Records).MetricName);
        Assert.Equal((1, 1), (Sent("Collection Stopped"), Sent("Server Restored")));
    }

    private static readonly (int, string)[] Monitored = { (1, "host-a") };

    private static string CpuRule(string scope) =>
        "{\"metric\":{\"source\":\"cpu_utilization_stats\",\"measure\":\"sqlserver_cpu_utilization\",\"aggregate\":\"avg\",\"hours\":0.25},"
        + "\"predicate\":{\"op\":\"ge\",\"warnThreshold\":99},\"scope\":" + scope + "}";

    private static async Task<CustomAlertRule> AddRuleAsync(CustomAlertRuleStore rules, string name, string scope) =>
        Assert.IsType<CustomAlertRuleResult.Ok>(await rules.CreateAsync(name, null, CpuRule(scope), true, "test", Ct)).Rule!;

    private static CustomAlertEvaluator NewRules(NpgsqlDataSource source) => new(
        new CustomAlertRuleStore(source, StorageCommandDeadlines.McpReadSeconds),
        new CustomAlertStateStore(source, StorageCommandDeadlines.McpReadSeconds), source, new DarlingSelfAlertTests.RecordingDeliverer(),
        isAlertMuted: _ => false, alertsEnabled: static () => true,
        new PgAlertHistoryStore(source, DarlingAlertReadAdapter.AlertPassCommandTimeoutSeconds),
        defaultIntervalSeconds: 60, cacheTtl: TimeSpan.Zero, new CapturingTestLogger());

    private static async Task CheckRulesAsync(DarlingSelfAlertEvaluator alerts, CustomAlertEvaluator rules) =>
        await alerts.ApplyCustomRuleHealthAsync((await rules.BuildHealthReportAsync(Monitored, Ct))!, Ct);

    private static string RequireStore()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to a Postgres connection string (owner/superuser) to run this test.");
        return connectionString!;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARuleWithoutData_KeepsItsAlertOpenAfterARestart_UntilItBringsAValue(bool valueAtFirstRun)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(RequireStore(), Ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var server = source.CreateCommand("INSERT INTO servers (server_id, server_name, display_name) VALUES (1, 'host-a', 'host-a')"))
        {
            await server.ExecuteNonQueryAsync(Ct);
        }

        var rule = await AddRuleAsync(new CustomAlertRuleStore(source, StorageCommandDeadlines.McpReadSeconds), "no data", "{\"mode\":\"all\"}");
        var h = NewHarness();
        await h.Build().ApplyCustomRuleHealthAsync(new CustomAlertHealthReport(
            Array.Empty<CustomAlertRuleHealthIssue>(), new[] { new CustomAlertRuleHealthIssue(rule.Id, rule.Name, "no data") }), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(1);
        var restarted = h.Build();
        var rules = NewRules(source);
        await CheckRulesAsync(restarted, rules);
        Assert.Empty(h.History.Records);
        if (!valueAtFirstRun)
        {
            await rules.EvaluateServerAsync(1, "host-a", "host-a", Ct);
            Assert.NotNull(rules.NoDataSince(rule.Id));
            await CheckRulesAsync(restarted, rules);
            Assert.Empty(h.History.Records);
            await new CustomAlertStateStore(source, StorageCommandDeadlines.McpReadSeconds).DeleteAsync(rule.Id, 1, Ct);
        }

        await using (var sample = source.CreateCommand(
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, "
            + "sqlserver_cpu_utilization, other_process_cpu_utilization, sample_time_utc) "
            + "SELECT 1, t, 1, 'host-a', t, 10, 0, t FROM (SELECT (now() AT TIME ZONE 'UTC') - interval '1 minute' AS t) AS s"))
        {
            await sample.ExecuteNonQueryAsync(Ct);
        }

        await rules.EvaluateServerAsync(1, "host-a", "host-a", Ct);
        await CheckRulesAsync(restarted, rules);
        await CheckRulesAsync(restarted, rules);
        Assert.Equal(DarlingSelfAlertEvaluator.CustomRuleHealthResolvedMetric, Assert.Single(h.History.Records).MetricName);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnUnjudgedRule_HoldsOnlyAnAlertFromBeforeTheRestart(bool restart)
    {
        await using var scratch = await ScratchPostgres.CreateAsync(RequireStore(), Ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var store = new CustomAlertRuleStore(source, StorageCommandDeadlines.McpReadSeconds);
        await AddRuleAsync(store, "unjudged", "{\"mode\":\"all\"}");
        var broken = await AddRuleAsync(store, "nowhere", "{\"mode\":\"servers\",\"servers\":[\"NOT_MONITORED\"]}");

        var h = NewHarness();
        var alerts = h.Build();
        var rules = NewRules(source);
        await CheckRulesAsync(alerts, rules);
        if (restart)
        {
            h.Now = h.Now.AddHours(1);
            alerts = h.Build();
            rules = NewRules(source);
            await CheckRulesAsync(alerts, rules);
        }

        Assert.Single(h.Deliverer.Outcomes);
        await store.DeleteAsync(broken.Id, Ct);
        await CheckRulesAsync(alerts, rules);
        Assert.Equal(restart ? 0 : 1, h.History.Records.Count);
        Assert.Single(h.Deliverer.Outcomes);
    }
}
