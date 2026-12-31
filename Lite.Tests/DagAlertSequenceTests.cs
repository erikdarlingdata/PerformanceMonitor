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
        private readonly DagAlertEvaluator _evaluator;

        public App() => _evaluator = new DagAlertEvaluator(() => Now);

        public DateTime Now { get; set; } = new(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        public bool SendsFail { get; set; }
        public int DisconnectRefireMinutes { get; set; }

        /* The order of MainWindow's sweep: both grains are judged, then every alert is sent. */
        public Task<IReadOnlyList<DagSent>> SweepAsync(int serverId, DagLinkReading[] links, DagLagReading[] databases)
        {
            var name = serverId.ToString(CultureInfo.InvariantCulture);
            TimeSpan? refire = DisconnectRefireMinutes > 0 ? TimeSpan.FromMinutes(DisconnectRefireMinutes) : null;
            var alerts = _evaluator.EvaluateLinks(serverId, links, refire, TimeSpan.Zero, Now, name);
            alerts.AddRange(_evaluator.EvaluateLag(serverId, databases, DagAlertSequences.LagSeconds, TimeSpan.Zero, Now, name));
            foreach (var alert in alerts)
            {
                _evaluator.NoteSent(
                    alert, SendsFail ? AlertDelivery.DelivererFailed("refused") : null, TimeSpan.FromMinutes(DagAlertSequences.CooldownMinutes));
            }

            return Task.FromResult<IReadOnlyList<DagSent>>(alerts.Select(a => new DagSent(
                a.MetricName, DagAlertSequences.MemberIn(a.DetailText),
                a.IsResolution ? "clear" : SendsFail ? "failed" : "told", a.ServerId)).ToList());
        }

        public void Remove(int serverId) => _evaluator.Forget(serverId);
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
