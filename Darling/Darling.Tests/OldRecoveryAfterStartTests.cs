using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#14601: an alert the history still shows as open over 7 days after its page, and whose trouble is gone at the first look
/// after a start, gets its closing row and no message.</summary>
public sealed class OldRecoveryAfterStartTests
{
    private const string Unreachable = "Server Unreachable";

    private sealed class App : IAlertDeliverer, IAlertResolutionSender
    {
        private readonly string _metric;
        private readonly List<(string Metric, bool Told)> _sent = [];
        private DarlingSelfAlertEvaluator _evaluator;

        public App(string metric)
        {
            _metric = metric;
            _evaluator = Build();
        }

        public AgAlertSequenceModel.History History { get; } = new();

        public DateTime Now { get; set; } = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);

        public void Restart() => _evaluator = Build();

        /// <summary>What was sent, or only written to the history, since the last call.</summary>
        public List<(string Metric, bool Told)> Taken()
        {
            var taken = _sent.ToList();
            _sent.Clear();
            return taken;
        }

        public async Task LookAsync(bool broken)
        {
            Now = Now.AddMinutes(1);
            switch (_metric)
            {
                case Unreachable:
                    await _evaluator.ApplyConnectionOutcomeAsync(1, "srv", !broken, broken ? "refused" : null, CancellationToken.None);
                    break;
                case AgAlertPolicy.DatabaseSuspendedMetric or AgAlertPolicy.SyncFellBehindMetric:
                    await _evaluator.ApplyAgDatabaseHealthAsync(1, "srv", [Database(_metric, broken)], CancellationToken.None);
                    break;
                case DagAlertPolicy.LagMetric:
                    await _evaluator.ApplyDagLagAsync(
                        1, "srv", [new("the-group", "ag-two", "SalesDb", broken ? 900 : 0, false)], CancellationToken.None);
                    break;
                default:
                    await _evaluator.ApplyDagLinkHealthAsync(1, "srv", [Link(_metric, broken)], CancellationToken.None);
                    break;
            }
        }

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            _sent.Add((outcome.MetricName, !outcome.Muted));
            History.Add(outcome.MetricName, Now, outcome.Context, outcome.DetailText, outcome.ServerKey);
            return Task.FromResult<AlertDelivery?>(null);
        }

        public Task DeliverResolutionAsync(
            AlertResolution resolution, AlertResolutionSendOptions? options = null, CancellationToken cancellationToken = default)
        {
            /* An open Viewer shows a toast for every row that is not muted. */
            Assert.Equal(resolution.ReachedNobody, DarlingSelfAlertEvaluator.BuildResolutionRecord(resolution).Muted);
            _sent.Add((resolution.Title, !resolution.ReachedNobody));
            History.Add(resolution.Title, Now, null, resolution.Message, resolution.ServerKey);
            return Task.CompletedTask;
        }

        private DarlingSelfAlertEvaluator Build() => new(
            new DarlingSelfAlertTests.FakeSettings { CooldownMinutes = 5 }, this, History, _ => false,
            logger: new DarlingSelfAlertTests.CapturingLogger(), utcNow: () => Now, agLagAlertSeconds: () => 300);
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
