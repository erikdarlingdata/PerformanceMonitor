/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>A request is resolved by the clears of its own alerts only, and an alert after the mark makes it live again (#14635).</summary>
public sealed class LiteInvestigationResolvedMatchTests : IDisposable
{
    private const string Metric = "High CPU";

    private static readonly DateTime T0 = new(2026, 10, 14, 12, 0, 0, DateTimeKind.Utc);
    private readonly string _tempDir;
    private readonly DuckDbInitializer _db;
    private readonly DuckDbInvestigationStore _store;

    /// <summary>The store's clock. Null is the real one, which the alert service stamps its alerts with.</summary>
    private DateTime? _now;

    public LiteInvestigationResolvedMatchTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteInvestigationResolvedMatchTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _db = new DuckDbInitializer(Path.Combine(_tempDir, "lite.duckdb"));
        _db.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _store = new DuckDbInvestigationStore(_db, () => _now ?? DateTime.UtcNow, DuckDbInvestigationStoreTests.TestLockBudget);
    }

    public void Dispose()
    {
        _db.Dispose();
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best effort */ }
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoSubjectsOfOneMetric_AreResolvedOnlyWhenEachHasItsOwnClear(bool firstClearsBeforeTheSecondFires)
    {
        var history = new DuckDbAlertHistoryStore(_db);
        var settings = new AlertWebhookCancelTests.GenericWebhookSettings("")
        {
            NotificationRoutes = new[]
            {
                new NotificationRoute(1, AlertFamily.Performance, "", "", "", "", "", Enabled: true)
                { AgentLevel = NotificationRoute.AgentLevelInvestigate },
            },
        };
        var alerts = new EmailAlertService(
            settings, history, new WebhookAlertService(settings, EmailAlertService.Branding, new AppLoggerAdapter<WebhookAlertService>()),
            new AppLoggerAdapter<EmailAlertService>(),
            new InvestigationDispatchCore(_store.OpenOrJoinAsync, settings, new AppLoggerAdapter<InvestigationDispatchCore>()));
        Task Fire(string subject) => alerts.TrySendAlertEmailAsync(
            Metric, "srv-7", "3", "1", 7, numericCurrentValue: 3, numericThresholdValue: 1, subject: subject, cancellationToken: Ct);
        Task Clear(string subject) => history.RecordAlertAsync(AlertResolutionRecords.BuildResolutionRecord(
            new AlertResolution("7", "srv-7", Metric, "CPU Resolved", "back to normal") { Subject = subject })
            with { AlertTimeUtc = DateTime.UtcNow });

        await Fire("A");
        if (firstClearsBeforeTheSecondFires)
        {
            await Clear("A");
            await Fire("B");
        }
        else
        {
            await Fire("B");
            await Clear("A");
        }

        Assert.Equal("1|2", Scalar("SELECT count(DISTINCT request_id) || '|' || count(*) FROM investigation_request_alerts"));
        Assert.Equal(0, (await _store.SweepAsync(Ct)).Resolved);

        await Clear("B");
        Assert.Equal(1, (await _store.SweepAsync(Ct)).Resolved);
    }

    [Fact]
    public async Task AnAlertAfterTheMark_IsAnEvent_AndTheNextClearMarksTheRequestOnceMore()
    {
        _now = T0;
        var id = (await _store.OpenOrJoinAsync(Alert(T0), Ct)).RequestId!.Value;
        ClearAt(T0.AddMinutes(1));
        _now = T0.AddMinutes(2);
        Assert.Equal(1, (await _store.SweepAsync(Ct)).Resolved);

        _now = T0.AddMinutes(3);
        var again = await _store.OpenOrJoinAsync(Alert(_now.Value), Ct);
        Assert.Equal((InvestigationOpenOutcome.Joined, id, true), (again.Outcome, again.RequestId!.Value, again.Evented));
        Assert.Equal("1", Journal(InvestigationEvents.Joined));
        Assert.Equal(0, (await _store.SweepAsync(Ct)).Resolved);

        /* The request is live, so one more alert of the same kind is no news. */
        _now = T0.AddMinutes(4);
        Assert.False((await _store.OpenOrJoinAsync(Alert(_now.Value), Ct)).Evented);

        ClearAt(T0.AddMinutes(5));
        _now = T0.AddMinutes(6);
        Assert.Equal(1, (await _store.SweepAsync(Ct)).Resolved);
        _now = T0.AddMinutes(7);
        Assert.Equal(0, (await _store.SweepAsync(Ct)).Resolved);
        Assert.Equal("2", Journal(InvestigationEvents.Resolved));
    }

    private static InvestigationAlert Alert(DateTime at) =>
        new(1, 7, "srv-7", "resources", Metric, at, Array.Empty<string>(), null, 50, 500, LeaseMinutes: 15, ExpiryMinutes: 240);

    private void ClearAt(DateTime at) => Scalar($@"
INSERT INTO config_alert_log (alert_time, server_id, server_name, metric_name, current_value, threshold_value, context_json)
VALUES ('{at:yyyy-MM-dd HH:mm:ss}', 7, 'srv-7', 'CPU Resolved', 0, 0, '{AlertResolutionRecords.ResolutionContextJson(null, Metric)}')");

    private string? Journal(string evt) => Scalar($"SELECT count(*) FROM investigation_journal WHERE event = '{evt}'");

    private string? Scalar(string sql)
    {
        using var connection = _db.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture);
    }
}
