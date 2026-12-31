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
        private readonly DarlingSelfAlertEvaluator _evaluator;

        public App()
        {
            _h.Settings.CooldownMinutes = DagAlertSequences.CooldownMinutes;
            _h.AgLagAlertSeconds = DagAlertSequences.LagSeconds;
            _h.Deliverer.Inner = this;
            _evaluator = _h.Build();
        }

        public DateTime Now { get => _h.Now; set => _h.Now = value; }
        public bool SendsFail { get; set; }
        public int DisconnectRefireMinutes { get => _h.AgDisconnectRefireMinutes; set => _h.AgDisconnectRefireMinutes = value; }

        public async Task<IReadOnlyList<DagSent>> SweepAsync(int serverId, DagLinkReading[] links, DagLagReading[] databases)
        {
            var (outcomes, records) = (_h.Deliverer.Outcomes.Count, _h.History.Records.Count);
            var name = serverId.ToString(CultureInfo.InvariantCulture);
            await _evaluator.ApplyDagLinkHealthAsync(serverId, name, links, CancellationToken.None);
            await _evaluator.ApplyDagLagAsync(serverId, name, databases, CancellationToken.None);
            return _h.Deliverer.Outcomes.Skip(outcomes)
                .Select(o => new DagSent(o.MetricName, DagAlertSequences.MemberIn(o.DetailText), SendsFail ? "failed" : "told", int.Parse(o.ServerName, CultureInfo.InvariantCulture)))
                .Concat(_h.History.Records.Skip(records)
                    .Select(r => new DagSent(r.MetricName, DagAlertSequences.MemberIn(r.DetailText), "clear", int.Parse(r.ServerName, CultureInfo.InvariantCulture))))
                .ToList();
        }

        public void Remove(int serverId) => _evaluator.Forget(serverId);

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            Task.FromResult(SendsFail ? AlertDelivery.DelivererFailed("refused") : null);
    }

    [Theory]
    [InlineData(DagAlertPolicy.LinkDisconnectedMetric)]
    [InlineData(DagAlertPolicy.LinkNotHealthyMetric)]
    [InlineData(DagAlertPolicy.LagMetric)]
    public Task TheAlertsAgreeWithTheRules_OverLongSequences(string metric) =>
        DagAlertSequences.AssertAgreesAsync(metric, () => new App());

    [Fact]
    public Task Lag_EndsWhenTheLaggingSideBecomesTheGlobalPrimary() =>
        DagAlertSequences.AssertAgreesAsync("both:1:1 failover both:1:1", DagAlertPolicy.LagMetric, new App());
}
