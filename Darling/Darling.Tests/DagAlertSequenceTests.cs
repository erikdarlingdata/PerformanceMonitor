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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>Darling's distributed availability group alerts against the model in <see cref="DagAlertSequences"/>.</summary>
public sealed class DagAlertSequenceTests
{
    private sealed class App : IDagAlertApp, IAlertDeliverer
    {
        private readonly DarlingSelfAlertTests.Harness _h = new();
        private readonly AgAlertSequenceModel.History _history = new();
        private DarlingSelfAlertEvaluator _evaluator;

        public App()
        {
            _h.Settings.CooldownMinutes = DagAlertSequences.CooldownMinutes;
            _h.AgLagAlertSeconds = DagAlertSequences.LagSeconds;
            _h.Deliverer.Inner = this;
            _h.History.StandingFrom = _history;
            _evaluator = _h.Build();
        }

        public DateTime Now { get => _h.Now; set => _h.Now = value; }
        public bool SendsFail { get; set; }
        public bool Muted { get => _h.Muted; set => _h.Muted = value; }
        public HashSet<int>? Silenced => null;
        public bool RepeatOvertakesFailedSend => true;
        public int DisconnectRefireMinutes { get => _h.AgDisconnectRefireMinutes; set => _h.AgDisconnectRefireMinutes = value; }

        public async Task<IReadOnlyList<DagSent>> SweepAsync(int serverId, DagLinkReading[] links, DateTime linksAt, DagLagReading[] databases)
        {
            var (outcomes, records) = (_h.Deliverer.Outcomes.Count, _h.History.Records.Count);
            var name = serverId.ToString(CultureInfo.InvariantCulture);
            await _evaluator.ApplyDagLinkHealthAsync(serverId, name, links, CancellationToken.None, snapshotUtc: linksAt);
            await _evaluator.ApplyDagLagAsync(serverId, name, databases, CancellationToken.None, snapshotUtc: Now);
            foreach (var outcome in _h.Deliverer.Outcomes.Skip(outcomes).Where(o => o.Muted || !SendsFail))
            {
                _history.Add(outcome.MetricName, Now, outcome.Context, outcome.DetailText, outcome.ServerName);
            }

            foreach (var end in _h.History.Records.Skip(records))
            {
                _history.Add(end.MetricName, Now, null, end.DetailText, end.ServerName);
            }

            return _h.Deliverer.Outcomes.Skip(outcomes)
                .Select(o => new DagSent(o.MetricName, DagAlertSequences.MemberIn(o.DetailText), o.Muted ? "muted" : SendsFail ? "failed" : "told", int.Parse(o.ServerName, CultureInfo.InvariantCulture)))
                .Concat(_h.History.Records.Skip(records)
                    .Select(r => new DagSent(r.MetricName, DagAlertSequences.MemberIn(r.DetailText), "clear", int.Parse(r.ServerName, CultureInfo.InvariantCulture))))
                .ToList();
        }

        public void Remove(int serverId) => _evaluator.Forget(serverId);

        public void Restart() => _evaluator = _h.Build();

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult(SendsFail && !outcome.Muted ? AlertDelivery.DelivererFailed("refused") : null);
    }

    /// <summary>The global primary takes over one link while the forwarder's history read runs. The forwarder stays silent about that
    /// link and still judges its other one.</summary>
    [Theory]
    [InlineData(DagAlertPolicy.LinkDisconnectedMetric)]
    [InlineData(DagAlertPolicy.LinkNotHealthyMetric)]
    [InlineData(DagAlertPolicy.LagMetric)]
    public async Task ALinkTakenOverDuringTheHistoryRead_IsLeftToTheGlobalPrimary(string metric)
    {
        const int forwarder = 1, primary = 2;
        var h = new DarlingSelfAlertTests.Harness { AgLagAlertSeconds = 300 };
        var evaluator = h.Build();
        DagLinkReading[] primaryLinks =
        [
            new("moved-group", "ag-one", "PRIMARY", "CONNECTED", "HEALTHY", true),
            new("moved-group", "ag-two", "SECONDARY", "CONNECTED", "HEALTHY", false),
        ];
        Task? takeover = null;
        h.History.StandingFor = (server, read) =>
        {
            if (takeover is null && read == metric && server == forwarder.ToString(CultureInfo.InvariantCulture))
            {
                takeover = Task.CompletedTask;
                takeover = evaluator.ApplyDagLinkHealthAsync(primary, "primary", primaryLinks, CancellationToken.None);
            }

            return AlertHistoryStanding.Empty;
        };

        var connected = metric == DagAlertPolicy.LinkDisconnectedMetric ? "DISCONNECTED" : null;
        var health = metric == DagAlertPolicy.LinkNotHealthyMetric ? "NOT_HEALTHY" : null;
        DagLinkReading[] links =
        [
            new("moved-group", "ag-two", "SECONDARY", connected, health, true),
            new("kept-group", "ag-two", "SECONDARY", connected, health, true),
        ];
        await evaluator.ApplyDagLinkHealthAsync(forwarder, "forwarder", links, CancellationToken.None);
        if (metric == DagAlertPolicy.LagMetric)
        {
            await evaluator.ApplyDagLagAsync(
                forwarder, "forwarder",
                [new("moved-group", "ag-two", "SalesDb", 900, false), new("kept-group", "ag-two", "SalesDb", 900, false)],
                CancellationToken.None);
        }

        Assert.NotNull(takeover);
        await takeover;
        var sent = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(metric, sent.MetricName);
        Assert.Contains("kept-group", AlertContextSerializer.Serialize(sent.Context!), StringComparison.Ordinal);
        Assert.Empty(h.History.Records);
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
    public Task Lag_DoesNotEndOnARoleReadBeforeTheFailover() =>
        DagAlertSequences.AssertAgreesAsync(
            "sweep0:0:1 failover sweep1:1:1 failover sweep1:0:1 old0:0:1 sweep0:0:1", DagAlertPolicy.LagMetric, new App());

    [Fact]
    public Task AnOpenLag_EndsOnlyOnANewerRole_AfterARestart() =>
        DagAlertSequences.AssertAnOpenLagEndsOnlyOnANewerRoleAfterARestartAsync(new App());

    [Fact]
    public Task AnAlertThatReachedNobody_IsSentAgain_WhenTheLinkGetsItsEndpoint() =>
        DagAlertSequences.AssertAgreesAsync(
            "endpoint:0 restart:0 both:0:1 sendfails sweep0:1:1 sendfails endpoint:1 sweep0:1:5", DagAlertPolicy.LinkNotHealthyMetric, new App());
}
