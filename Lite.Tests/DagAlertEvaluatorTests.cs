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
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>#12342: Lite's distributed availability group alerts, the twin of Darling's <c>DagLinkAlertTests</c>. Each alert is a
/// standing condition per link, fires once when two monitored servers report the same link, and sends one recovery notice.</summary>
public class DagAlertEvaluatorTests
{
    private const int PrimaryServerId = 100;
    private const int ForwarderServerId = 200;
    private const string Dag = "dag-one";
    private const string Member = "ag-forwarder";

    private static DagLinkReading[] PrimaryView(string connected = "CONNECTED", string health = "HEALTHY") => new[]
    {
        new DagLinkReading(Dag, "ag-primary", "PRIMARY", "CONNECTED", "HEALTHY", true),
        new DagLinkReading(Dag, Member, "SECONDARY", connected, health, false),
    };

    private static DagLinkReading[] ForwarderView(string connected = "CONNECTED", string health = "HEALTHY") => new[]
    {
        new DagLinkReading(Dag, Member, "SECONDARY", connected, health, true),
    };

    private static DagLagReading[] Lag(long seconds, long other = 1) => new[]
    {
        new DagLagReading(Dag, Member, "SalesDb", seconds, false),
        new DagLagReading(Dag, Member, "OtherDb", other, false),
    };


    private static readonly TimeSpan Cap = TimeSpan.FromMinutes(15);

    [Fact]
    public void WhenTheJudgingServerStopsReporting_TheOtherServerTakesOver()
    {
        var now = new DateTime(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        var e = new DagAlertEvaluator(() => now);
        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(), null, null));
        Assert.Empty(Links(e, ForwarderServerId, ForwarderView("DISCONNECTED"), null, null));

        now = now.AddMinutes(31);

        var alert = Assert.Single(Links(e, ForwarderServerId, ForwarderView("DISCONNECTED"), null, null));
        Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, alert.MetricName);
    }

    private static AlertDelivery Failed() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
            WebhookOutcome: AlertChannelOutcome.Failed, WebhookSendError: "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>A sweep the caller delivers: the evaluation, then each alert handed back as sent, as the alert engine does.</summary>
    private static List<AgAlert> Links(
        DagAlertEvaluator e, int serverId, DagLinkReading[] links, TimeSpan? disconnectRefire, TimeSpan? stateRefire)
    {
        var alerts = e.EvaluateLinks(serverId, links, disconnectRefire, stateRefire);
        foreach (var alert in alerts)
        {
            e.NoteSent(alert, null, Cap);
        }

        return alerts;
    }

    private static List<AgAlert> LagSweep(
        DagAlertEvaluator e, int serverId, DagLagReading[] databases, int threshold, TimeSpan? stateRefire)
    {
        var alerts = e.EvaluateLag(serverId, databases, threshold, stateRefire);
        foreach (var alert in alerts)
        {
            e.NoteSent(alert, null, Cap);
        }

        return alerts;
    }

    [Fact]
    public void Disconnected_FiresOnceForTheLink_ThenResolves_AndAConnectedLinkIsQuiet()
    {
        var e = new DagAlertEvaluator();

        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(), null, null));

        var fired = Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), null, null));
        Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, fired.MetricName);
        Assert.False(fired.IsResolution);
        Assert.Contains(Member, fired.DetailText, StringComparison.Ordinal);

        Assert.Empty(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), null, null));

        var resolved = Assert.Single(Links(e, PrimaryServerId, PrimaryView(), null, null));
        Assert.Equal(DagAlertPolicy.LinkReconnectedMetric, resolved.MetricName);
        Assert.True(resolved.IsResolution);
    }

    [Fact]
    public void Disconnected_TwoServersViewsOfOneLink_AlertOnce_InEitherOrder()
    {
        foreach (var forwarderFirst in new[] { true, false })
        {
            var e = new DagAlertEvaluator();
            var fired = 0;
            for (var i = 0; i < 4; i++)
            {
                var forwarder = (i % 2 == 0) == forwarderFirst;
                fired += forwarder
                    ? Links(e, ForwarderServerId, ForwarderView("DISCONNECTED"), null, null).Count
                    : Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), null, null).Count;
            }

            Assert.Equal(1, fired);
        }
    }

    [Fact]
    public void Disconnected_RefiresOnTheAgDisconnectInterval()
    {
        var now = new DateTime(2026, 5, 1, 12, 0, 0, DateTimeKind.Utc);
        var e = new DagAlertEvaluator(() => now);
        var every = TimeSpan.FromMinutes(10);

        Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        now = now.AddMinutes(5);
        Assert.Empty(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        now = now.AddMinutes(6);
        var again = Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        Assert.Contains("STILL", again.DetailText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("NOT_HEALTHY")]
    [InlineData("PARTIALLY_HEALTHY")]
    public void NotHealthy_FiresOnce_ForTwoServersViews_ThenResolves(string health)
    {
        var e = new DagAlertEvaluator();

        var alerts = Links(e, ForwarderServerId, ForwarderView(health: health), null, null)
            .Concat(Links(e, PrimaryServerId, PrimaryView(health: health), null, null))
            .Concat(Links(e, ForwarderServerId, ForwarderView(health: health), null, null))
            .ToList();
        var fired = Assert.Single(alerts);
        Assert.Equal(DagAlertPolicy.LinkNotHealthyMetric, fired.MetricName);

        var resolved = Assert.Single(Links(e, PrimaryServerId, PrimaryView(health: "HEALTHY"), null, null));
        Assert.Equal(DagAlertPolicy.LinkHealthyMetric, resolved.MetricName);
        Assert.True(resolved.IsResolution);
    }

    [Fact]
    public void Lag_FiresForTheWorstDatabase_OnceForTwoServers_ThenResolves()
    {
        var e = new DagAlertEvaluator();
        Links(e, PrimaryServerId, PrimaryView(), null, null);

        var alerts = LagSweep(e, PrimaryServerId, Lag(600), 300, null)
            .Concat(LagSweep(e, ForwarderServerId, Lag(600), 300, null))
            .ToList();
        var fired = Assert.Single(alerts);
        Assert.Equal(DagAlertPolicy.LagMetric, fired.MetricName);
        Assert.Contains("SalesDb", fired.DetailText, StringComparison.Ordinal);

        var resolved = Assert.Single(LagSweep(e, PrimaryServerId, Lag(5), 300, null));
        Assert.Equal(DagAlertPolicy.LagRecoveredMetric, resolved.MetricName);
    }

    [Fact]
    public void HealthyLinkUnderTheThreshold_AndAServerWithNoDag_AreQuiet()
    {
        var e = new DagAlertEvaluator();

        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(), null, null));
        Assert.Empty(LagSweep(e, PrimaryServerId, Lag(299, other: 10), 300, null));
        Assert.Empty(LagSweep(e, PrimaryServerId, Lag(9999), 0, null));
        Assert.Empty(Links(e, ForwarderServerId, Array.Empty<DagLinkReading>(), null, null));
        Assert.Empty(LagSweep(e, ForwarderServerId, Array.Empty<DagLagReading>(), 300, null));
    }

    /* #12342: the re-fire window opens on delivery, as for the AG alerts (#2426). A sweep for an acknowledged or silenced server
       decides every alert and sends none of them, so an alert decided there and dropped must be decided again by the next sweep that
       delivers, whatever the re-fire setting. Stamped at decision time, the dropped alert took the window and, with re-fire off, was
       never announced. */
    [Fact]
    public void Disconnected_DecidedOnASuppressedSweep_IsAnnouncedByTheNextSweepThatDelivers()
    {
        foreach (TimeSpan? refire in new TimeSpan?[] { null, TimeSpan.FromMinutes(10) })
        {
            var now = new DateTime(2026, 5, 1, 12, 0, 0, DateTimeKind.Utc);
            var e = new DagAlertEvaluator(() => now);

            var decided = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), refire, null));
            Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, decided.MetricName);

            now = now.AddMinutes(1);
            var announced = Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), refire, null));
            Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, announced.MetricName);

            now = now.AddMinutes(1);
            Assert.Empty(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), refire, null));
        }
    }

    [Fact]
    public void NotHealthy_DecidedOnASuppressedSweep_IsAnnouncedByTheNextSweepThatDelivers()
    {
        var e = new DagAlertEvaluator();

        Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView(health: "NOT_HEALTHY"), null, null));
        var announced = Assert.Single(Links(e, PrimaryServerId, PrimaryView(health: "NOT_HEALTHY"), null, null));
        Assert.Equal(DagAlertPolicy.LinkNotHealthyMetric, announced.MetricName);
        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(health: "NOT_HEALTHY"), null, null));
    }

    [Fact]
    public void Lag_DecidedOnASuppressedSweep_IsAnnouncedByTheNextSweepThatDelivers()
    {
        var e = new DagAlertEvaluator();
        Links(e, PrimaryServerId, PrimaryView(), null, null);

        Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(600), 300, null));
        var announced = Assert.Single(LagSweep(e, PrimaryServerId, Lag(600), 300, null));
        Assert.Equal(DagAlertPolicy.LagMetric, announced.MetricName);
        Assert.Empty(LagSweep(e, PrimaryServerId, Lag(600), 300, null));
    }

    [Fact]
    public void Disconnected_WhenEveryChannelFailed_WaitsForTheRetryThenAnnouncesAgain()
    {
        var now = new DateTime(2026, 5, 1, 12, 0, 0, DateTimeKind.Utc);
        var e = new DagAlertEvaluator(() => now);
        var every = TimeSpan.FromMinutes(10);

        var first = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        e.NoteSent(first, Failed(), Cap);

        /* Inside the failed-send delay the alert waits, though nothing was ever delivered and the re-fire window is open. */
        now = now.AddSeconds(30);
        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));

        now = now.AddMinutes(2);
        var retried = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        e.NoteSent(retried, null, Cap);

        now = now.AddMinutes(1);
        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
    }
}
