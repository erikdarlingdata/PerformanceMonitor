/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>#14601: an alert the history still shows as open over 7 days after its page, and whose trouble is gone at the first look
/// after a start, gets its closing row and no message.</summary>
public sealed class OldRecoveryAfterStartTests
{
    private const string Unreachable = ConnectionAlertEvaluator.UnreachableMetric;

    private sealed class App
    {
        private readonly string _metric;
        private readonly List<(string Metric, bool Told)> _sent = [];
        private ConnectionAlertEvaluator _connection = null!;
        private AgAlertEvaluator _ag = null!;
        private DagAlertEvaluator _dag = null!;

        public App(string metric)
        {
            _metric = metric;
            Restart();
        }

        public AgAlertSequenceModel.History History { get; } = new();

        public DateTime Now { get; set; } = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);

        public void Restart()
        {
            _connection = new ConnectionAlertEvaluator(History, () => TimeSpan.FromMinutes(5), () => Now);
            _ag = new AgAlertEvaluator(() => Now, History);
            _dag = new DagAlertEvaluator(() => Now, History);
        }

        /// <summary>What was sent, or only written to the history, since the last call.</summary>
        public List<(string Metric, bool Told)> Taken()
        {
            var taken = _sent.ToList();
            _sent.Clear();
            return taken;
        }

        /// <summary>One check in the order of the window: judge, then send and write the row.</summary>
        public async Task LookAsync(bool broken)
        {
            Now = Now.AddMinutes(1);
            switch (_metric)
            {
                case Unreachable:
                    var check = _connection.Judge("srv", 1, !broken, "refused", new ConnectionAlertSettings(true, false, 0));
                    Send(check.Notice);
                    _connection.Store("srv", !broken);
                    if (check.AskHistory)
                    {
                        Send(await _connection.EndedWhileClosedAsync("srv", 1, () => true));
                    }

                    break;
                case AgAlertPolicy.DatabaseSuspendedMetric or AgAlertPolicy.SyncFellBehindMetric:
                    AgDatabaseReading[] databases = [Database(_metric, broken)];
                    await _ag.SeedStandingAsync(1, databases, 300, 0);
                    Send(_ag.EvaluateDatabases(1, databases, 300, 0, TimeSpan.Zero), a => _ag.NoteSent(a, null, TimeSpan.FromMinutes(5)));
                    break;
                default:
                    await _dag.SeedAsync(1);
                    Send(
                        _metric == DagAlertPolicy.LagMetric
                            ? _dag.EvaluateLag(1, [new("the-group", "ag-two", "SalesDb", broken ? 900 : 0, false)], 300, null, Now, "srv")
                            : _dag.EvaluateLinks(1, [Link(_metric, broken)], null, null, Now, "srv"),
                        a => _dag.NoteSent(a, null, TimeSpan.FromMinutes(5)));
                    break;
            }
        }

        private void Send(ConnectionNotice? notice)
        {
            if (notice is not null)
            {
                _sent.Add((notice.MetricName, !notice.HistoryOnly));
                History.Add(notice.MetricName, Now, null, notice.DetailText, "1");
            }
        }

        private void Send(List<AgAlert> alerts, Action<AgAlert> noteSent)
        {
            foreach (var alert in alerts)
            {
                _sent.Add((alert.MetricName, !alert.HistoryOnly));
                History.Add(alert.MetricName, Now, alert.Context, alert.DetailText, "1");
                noteSent(alert);
            }
        }
    }

    private static AgDatabaseReading Database(string metric, bool broken)
    {
        var suspended = broken && metric == AgAlertPolicy.DatabaseSuspendedMetric;
        return new("AG1", "Sales", "NODE2", broken && !suspended ? 900 : 0, 0, suspended, suspended ? "SUSPEND_FROM_USER" : null);
    }

    private static DagLinkReading Link(string metric, bool broken) => new(
        "the-group", "ag-two", "SECONDARY",
        broken && metric == DagAlertPolicy.LinkDisconnectedMetric ? "DISCONNECTED" : "CONNECTED",
        broken && metric == DagAlertPolicy.LinkNotHealthyMetric ? "NOT_HEALTHY" : "HEALTHY", false);

    private static readonly string[] Dag = [DagAlertPolicy.LinkDisconnectedMetric, DagAlertPolicy.LinkNotHealthyMetric, DagAlertPolicy.LagMetric];

    public static TheoryData<string> DagAlerts => new(Dag);

    public static TheoryData<string> Alerts => new((string[])[Unreachable, AgAlertPolicy.DatabaseSuspendedMetric, AgAlertPolicy.SyncFellBehindMetric, .. Dag]);

    /// <summary>A process that pages, and the next one <paramref name="later"/>.</summary>
    private static async Task<App> RestartAfterAPageAsync(string metric, TimeSpan later)
    {
        var app = new App(metric);
        await app.LookAsync(broken: false);
        await app.LookAsync(broken: true);
        Assert.Equal((metric, true), Assert.Single(app.Taken()));
        app.Now += later;
        app.Restart();
        return app;
    }

    [Theory]
    [MemberData(nameof(Alerts))]
    public async Task AnAlertThatEndedBeforeTheStart_IsToldOnlyWhenRecent_AndTheNextOutageIsNew(string metric)
    {
        foreach (var (age, told) in new[] { (TimeSpan.FromHours(1), true), (TimeSpan.FromDays(8), false) })
        {
            var app = await RestartAfterAPageAsync(metric, age);
            await app.LookAsync(broken: false);
            await app.LookAsync(broken: false);
            var end = Assert.Single(app.Taken());
            Assert.NotEqual(metric, end.Metric);
            Assert.True(told == end.Told, $"{metric}, {age.TotalHours} hours old: told {end.Told}");

            app.Now = app.Now.AddHours(1);
            app.Restart();
            /* These two alert on a change, and their first look after a start is the baseline. */
            if (metric is Unreachable or AgAlertPolicy.DatabaseSuspendedMetric)
            {
                await app.LookAsync(broken: false);
            }

            await app.LookAsync(broken: true);
            Assert.Equal((metric, true), Assert.Single(app.Taken()));
        }
    }

    [Theory]
    [MemberData(nameof(Alerts))]
    public async Task AnOldAlertThatStillStandsAtTheStart_IsNotSentAgain_AndItsLaterEndIsTold(string metric)
    {
        var app = await RestartAfterAPageAsync(metric, TimeSpan.FromDays(8));
        await app.LookAsync(broken: true);
        await app.LookAsync(broken: true);
        Assert.Empty(app.Taken());

        await app.LookAsync(broken: false);
        await app.LookAsync(broken: false);
        var end = Assert.Single(app.Taken());
        Assert.NotEqual(metric, end.Metric);
        Assert.True(end.Told);
    }

    /// <summary>The history can first be read after this process sent its own page, and that page is not the old one.</summary>
    [Theory]
    [MemberData(nameof(DagAlerts))]
    public async Task AnOldAlertReadOnlyAfterANewPage_TheEndIsTold(string metric)
    {
        var app = await RestartAfterAPageAsync(metric, TimeSpan.FromDays(8));
        app.History.ReadsFail = true;
        await app.LookAsync(broken: true);
        Assert.Equal((metric, true), Assert.Single(app.Taken()));

        app.History.ReadsFail = false;
        await app.LookAsync(broken: false);
        Assert.True(Assert.Single(app.Taken()).Told);
    }
}
