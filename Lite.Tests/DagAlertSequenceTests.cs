/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>Lite's distributed availability group alerts against the model in <see cref="DagAlertSequences"/>, which Darling's
/// alerts are held to as well.</summary>
public sealed class DagAlertSequenceTests
{
    private sealed class App : IDagAlertApp
    {
        private readonly AgAlertSequenceModel.History _history = new();
        private DagAlertEvaluator _evaluator;

        public App() => _evaluator = new DagAlertEvaluator(() => Now, _history);

        public DateTime Now { get; set; } = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        public bool SendsFail { get; set; }
        public bool Muted { get; set; }
        public HashSet<int> Silenced { get; } = [];
        public bool RepeatOvertakesFailedSend => false;
        public int DisconnectRefireMinutes { get; set; }

        /* The order of MainWindow's sweep: both grains are judged, then every alert is sent. */
        public async Task<IReadOnlyList<DagSent>> SweepAsync(int serverId, DagLinkReading[] links, DagLagReading[] databases)
        {
            var name = serverId.ToString(CultureInfo.InvariantCulture);
            TimeSpan? refire = DisconnectRefireMinutes > 0 ? TimeSpan.FromMinutes(DisconnectRefireMinutes) : null;
            await _evaluator.SeedAsync(serverId);
            var alerts = _evaluator.EvaluateLinks(serverId, links, refire, TimeSpan.Zero, Now, name);
            alerts.AddRange(_evaluator.EvaluateLag(serverId, databases, DagAlertSequences.LagSeconds, TimeSpan.Zero, Now, name));
            if (Silenced.Contains(serverId))
            {
                alerts.ForEach(_evaluator.NoteSuppressed);
                alerts.RemoveAll(a => !a.IsResolution);
            }

            foreach (var alert in alerts.Where(_ => !Silenced.Contains(serverId)))
            {
                _evaluator.NoteSent(
                    alert, SendsFail && !Muted ? AlertDelivery.DelivererFailed("refused") : null, TimeSpan.FromMinutes(DagAlertSequences.CooldownMinutes));
            }

            foreach (var alert in alerts.Where(a => a.IsResolution || Muted || !SendsFail))
            {
                _history.Add(alert.MetricName, Now, alert.Context, alert.DetailText, alert.ServerId.ToString(CultureInfo.InvariantCulture));
            }

            return alerts.Select(a => new DagSent(
                a.MetricName, DagAlertSequences.MemberIn(a.DetailText),
                a.IsResolution ? "clear" : Muted ? "muted" : SendsFail ? "failed" : "told", a.ServerId)).ToList();
        }

        public void Remove(int serverId) => _evaluator.Forget(serverId);

        public void Restart() => _evaluator = new DagAlertEvaluator(() => Now, _history);
    }

    [Fact]
    public async Task AServerRemovedDuringTheHistoryRead_KeepsNothing()
    {
        DagAlertEvaluator? evaluator = null;
        var history = new RemovingHistory(() => evaluator!.Forget(1));
        evaluator = new DagAlertEvaluator(history: history);
        DagLinkReading[] links = [new("the-group", "ag-two", "SECONDARY", "DISCONNECTED", "NOT_HEALTHY", false)];

        var generation = evaluator.GenerationOf(1);
        await evaluator.SeedAsync(1, generation);
        Assert.Empty(evaluator.EvaluateLinks(1, links, null, null, sweepGeneration: generation));
        Assert.Empty(evaluator.EvaluateLag(1, [new("the-group", "ag-two", "SalesDb", 900, false)], 300, null, sweepGeneration: generation));
        Assert.Equal(1, history.Reads);

        /* The other server judges the link at once, so no claim was left behind. */
        Assert.Equal(2, evaluator.EvaluateLinks(2, links, null, null).Count);
    }

    /// <summary>The store waits for its read lock before its first await, so no history read may start on the window's thread.</summary>
    [Fact]
    public async Task TheHistoryReads_DoNotRunOnTheCallersContext()
    {
        var window = new WindowContext();
        List<bool> onWindow = [];
        var history = new RemovingHistory(() => onWindow.Add(SynchronizationContext.Current is WindowContext));
        var dag = new DagAlertEvaluator(history: history);
        var ag = new AgAlertEvaluator(history: history);
        SynchronizationContext.SetSynchronizationContext(window);

        await dag.SeedAsync(1);
        Assert.Same(window, SynchronizationContext.Current);
        await ag.SeedReplicasAsync(1, [new("ag-one", "replica-one", "SECONDARY", "CONNECTED")]);
        Assert.Same(window, SynchronizationContext.Current);
        await ag.SeedStandingAsync(1, [new("ag-one", "SalesDb", "replica-one", 900, 0, false, null)], 300, 0);

        /* Three distributed AG alerts, the replica disconnect, and the suspended and lag alerts. */
        Assert.Equal(6, onWindow.Count);
        Assert.DoesNotContain(true, onWindow);
    }

    /// <summary>Stands in for the window's dispatcher: a continuation posted to it runs with it as the current context.</summary>
    private sealed class WindowContext : SynchronizationContext
    {
        public override void Post(SendOrPostCallback d, object? state) => ThreadPool.QueueUserWorkItem(_ =>
        {
            SetSynchronizationContext(this);
            d(state);
        });
    }

    /// <summary>An empty history that runs an action while it is read.</summary>
    private sealed class RemovingHistory(Action onRead) : IAlertHistoryStore
    {
        public int Reads { get; private set; }

        public Task RecordAlertAsync(AlertHistoryRecord record) => Task.CompletedTask;
        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) => Task.FromResult<DateTime?>(null);
        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);

        public Task<AlertHistoryStanding> GetStandingAsync(
            string serverId, string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc,
            bool countMuted = true)
        {
            Reads++;
            onRead();
            return Task.FromResult(AlertHistoryStanding.Empty);
        }

        public Task<AlertHistoryStanding> GetStandingAcrossServersAsync(
            string metricName, IReadOnlyList<string> resolutionMetricNames, DateTime? sinceUtc, DateTime? untilUtc, bool countMuted = true) =>
            Task.FromResult(AlertHistoryStanding.Empty);
    }

    [Theory]
    [InlineData(DagAlertPolicy.LinkDisconnectedMetric)]
    [InlineData(DagAlertPolicy.LinkNotHealthyMetric)]
    [InlineData(DagAlertPolicy.LagMetric)]
    public Task TheAlertsAgreeWithTheRules_OverLongSequences(string metric) =>
        DagAlertSequences.AssertAgreesAsync(metric, () => new App());

    [Fact]
    public Task Lag_EndsWhenTheLaggingSideBecomesTheGlobalPrimary() =>
        DagAlertSequences.AssertAgreesAsync(
            "both:0:1 both:1:1 failover both:0:1 failover both:0:1 both:1:1", DagAlertPolicy.LagMetric, new App());

    [Fact]
    public Task AnAlertThatReachedNobody_IsSentAgain_WhenTheLinkGetsItsEndpoint() =>
        DagAlertSequences.AssertAgreesAsync(
            "endpoint:0 restart:0 both:0:1 sendfails sweep0:1:1 sendfails endpoint:1 sweep0:1:5", DagAlertPolicy.LinkNotHealthyMetric, new App());
}
