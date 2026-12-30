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
    private const string LocalUrl = "tcp://primary.one.test:5022";
    private const string MemberUrl = "tcp://forwarder.one.test:5022";
    private const string OtherMemberUrl = "tcp://forwarder.two.test:5022";

    private static DagLinkReading[] PrimaryView(
        string connected = "CONNECTED", string health = "HEALTHY", string? endpoint = null) => new[]
    {
        new DagLinkReading(Dag, "ag-primary", "PRIMARY", "CONNECTED", "HEALTHY", true, EndpointUrl: endpoint is null ? null : LocalUrl),
        new DagLinkReading(Dag, Member, "SECONDARY", connected, health, false, EndpointUrl: endpoint),
    };

    private static DagLinkReading[] ForwarderView(
        string connected = "CONNECTED", string health = "HEALTHY", string? endpoint = null) => new[]
    {
        new DagLinkReading(Dag, Member, "SECONDARY", connected, health, true, EndpointUrl: endpoint),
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

    /// <summary>#14102: two links in one sweep have a key each, for the alert and for its recovery.</summary>
    [Fact]
    public void TwoLinksInOneSweep_EachHaveTheirOwnKey_AndSoDoTheirRecoveries()
    {
        var e = new DagAlertEvaluator();
        List<AgAlert> Sweep(string connected, string health) => Links(
            e, PrimaryServerId,
            new[]
            {
                new DagLinkReading(Dag, "ag-primary", "PRIMARY", "CONNECTED", "HEALTHY", true),
                new DagLinkReading(Dag, "ag-two", "SECONDARY", connected, health, false),
                new DagLinkReading(Dag, "ag-three", "SECONDARY", connected, health, false),
            }, null, null);
        List<AgAlert> LagOf(long seconds) => LagSweep(
            e, PrimaryServerId,
            new[] { new DagLagReading(Dag, "ag-two", "SalesDb", seconds, false), new DagLagReading(Dag, "ag-three", "SalesDb", seconds, false) },
            300, null);

        AgAlertEvaluatorTests.AssertTwoKeys(Sweep("DISCONNECTED", "HEALTHY"));
        AgAlertEvaluatorTests.AssertTwoKeys(Sweep("CONNECTED", "HEALTHY"));
        AgAlertEvaluatorTests.AssertTwoKeys(Sweep("CONNECTED", "NOT_HEALTHY"));
        AgAlertEvaluatorTests.AssertTwoKeys(Sweep("CONNECTED", "HEALTHY"));
        AgAlertEvaluatorTests.AssertTwoKeys(LagOf(900));
        AgAlertEvaluatorTests.AssertTwoKeys(LagOf(0));
    }

    /// <summary>#14114: the forwarder takes over a link whose alerts the primary sent, and repeats one of them. Each recovery goes to every
    /// server its alert went out under, also when the link's key changes in between.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ARecoverySeenByAnotherServer_GoesToEveryServerThatSentTheAlert(bool endpointAppears)
    {
        var now = new DateTime(2026, 11, 1, 12, 0, 0, DateTimeKind.Utc);
        var e = new DagAlertEvaluator(() => now);
        List<AgAlert> Send(List<AgAlert> alerts)
        {
            alerts.ForEach(a => e.NoteSent(a, null, Cap));
            return alerts;
        }

        var hour = TimeSpan.FromHours(1);
        Send(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED", "NOT_HEALTHY"), hour, null, serverName: "primary"));
        Send(e.EvaluateLag(PrimaryServerId, Lag(900), 300, null, serverName: "primary"));

        now = now.AddHours(2);
        var repeat = Assert.Single(Send(e.EvaluateLinks(
            ForwarderServerId, ForwarderView("DISCONNECTED", "NOT_HEALTHY"), hour, null, serverName: "forwarder")));
        Assert.Equal((DagAlertPolicy.LinkDisconnectedMetric, ForwarderServerId, "forwarder"), (repeat.MetricName, repeat.ServerId, repeat.ServerName));

        var endpoint = endpointAppears ? MemberUrl : null;
        var recovered = Send(e.EvaluateLinks(ForwarderServerId, ForwarderView(endpoint: endpoint), hour, null, serverName: "forwarder"));
        recovered.AddRange(Send(e.EvaluateLag(ForwarderServerId, Lag(0), 300, null, serverName: "forwarder")));
        Assert.All(recovered, a => Assert.True(a.IsResolution));
        Assert.Equal(
            new[]
            {
                (DagAlertPolicy.LagRecoveredMetric, PrimaryServerId, "primary"),
                (DagAlertPolicy.LinkHealthyMetric, PrimaryServerId, "primary"),
                (DagAlertPolicy.LinkReconnectedMetric, PrimaryServerId, "primary"),
                (DagAlertPolicy.LinkReconnectedMetric, ForwarderServerId, "forwarder"),
            },
            recovered.Select(a => (a.MetricName, a.ServerId, a.ServerName)).OrderBy(a => a.MetricName, StringComparer.Ordinal).ThenBy(a => a.ServerId));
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

    /* #13882: two unrelated distributed groups can have the same names. */
    [Fact]
    public void TwoUnrelatedGroupsWithTheSameNames_EachRaiseTheirOwnDisconnectAlert()
    {
        var e = new DagAlertEvaluator();

        var alerts = Links(e, PrimaryServerId, PrimaryView("DISCONNECTED", endpoint: MemberUrl), null, null)
            .Concat(Links(e, ForwarderServerId, PrimaryView("DISCONNECTED", endpoint: OtherMemberUrl), null, null))
            .ToList();

        Assert.Equal(new[] { PrimaryServerId, ForwarderServerId }, alerts.Select(a => a.ServerId));
        Assert.All(alerts, a => Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, a.MetricName));
    }

    [Fact]
    public void TwoUnrelatedGroupsWithTheSameNames_EachRaiseTheirOwnLagAlert()
    {
        var e = new DagAlertEvaluator();
        Links(e, PrimaryServerId, PrimaryView(endpoint: MemberUrl), null, null);
        Links(e, ForwarderServerId, PrimaryView(endpoint: OtherMemberUrl), null, null);

        var alerts = LagSweep(e, PrimaryServerId, Lag(600), 300, null)
            .Concat(LagSweep(e, ForwarderServerId, Lag(600), 300, null))
            .ToList();

        Assert.Equal(new[] { PrimaryServerId, ForwarderServerId }, alerts.Select(a => a.ServerId));
        Assert.All(alerts, a => Assert.Equal(DagAlertPolicy.LagMetric, a.MetricName));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void OneLinkSeenFromBothSides_WithTheEndpointInAnotherLetterCase_AlertsOnce(bool forwarderFirst)
    {
        var e = new DagAlertEvaluator();
        var fired = 0;
        for (var i = 0; i < 4; i++)
        {
            fired += (i % 2 == 0) == forwarderFirst
                ? Links(e, ForwarderServerId, ForwarderView("DISCONNECTED", endpoint: MemberUrl.ToUpperInvariant()), null, null).Count
                : Links(e, PrimaryServerId, PrimaryView("DISCONNECTED", endpoint: MemberUrl), null, null).Count;
        }

        Assert.Equal(1, fired);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ADisconnectFromAWrongUrl_EndsWhenTheUrlIsCorrected(bool forwarderReportsTheRightUrl)
    {
        var e = new DagAlertEvaluator();

        if (forwarderReportsTheRightUrl)
        {
            Assert.Empty(Links(e, ForwarderServerId, ForwarderView(endpoint: MemberUrl), null, null));
        }

        Assert.False(Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED", endpoint: OtherMemberUrl), null, null)).IsResolution);
        var ended = Assert.Single(Links(e, PrimaryServerId, PrimaryView(endpoint: MemberUrl), null, null));

        Assert.Equal(DagAlertPolicy.LinkReconnectedMetric, ended.MetricName);
    }

    /* The database rows can be stored before the first link row that has a URL. */
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AlertsOpenedBeforeTheUrlIsKnown_EndOnceItIs(bool linkRowWithoutAUrl)
    {
        var e = new DagAlertEvaluator();

        if (linkRowWithoutAUrl)
        {
            Assert.False(Assert.Single(Links(e, PrimaryServerId, PrimaryView("DISCONNECTED"), null, null)).IsResolution);
        }

        Assert.False(Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(900), 300, null)).IsResolution);
        var links = Links(e, PrimaryServerId, PrimaryView(endpoint: MemberUrl), null, null);
        var lag = Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(1), 300, null));

        Assert.Equal(linkRowWithoutAUrl ? new[] { DagAlertPolicy.LinkReconnectedMetric } : Array.Empty<string>(), links.Select(a => a.MetricName));
        Assert.Equal(DagAlertPolicy.LagRecoveredMetric, lag.MetricName);
    }

    /* Two unrelated links with the same names: the second server learns its URL while the first one's alert is still under the names alone. */
    [Fact]
    public void AnAlertOpenedBeforeTheUrlIsKnown_IsNotEndedByAnotherLinkOfTheSameNames()
    {
        var e = new DagAlertEvaluator();
        Assert.False(Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(900), 300, null)).IsResolution);
        Assert.Empty(e.EvaluateLag(ForwarderServerId, Lag(1), 300, null));

        Assert.Empty(Links(e, ForwarderServerId, PrimaryView(endpoint: OtherMemberUrl), null, null));
        Assert.Empty(e.EvaluateLag(ForwarderServerId, Lag(1), 300, null));

        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(endpoint: MemberUrl), null, null));
        Assert.Equal(DagAlertPolicy.LagRecoveredMetric, Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(1), 300, null)).MetricName);
    }

    /// <summary>The views after the distributed group failed over: the old primary has only its own row, the new one has both.</summary>
    private static (DagLinkReading[] Old, DagLinkReading[] New) AfterFailover(string disconnectedMember) =>
    (
        new[] { new DagLinkReading(Dag, "ag-primary", "SECONDARY", "CONNECTED", "HEALTHY", true, EndpointUrl: LocalUrl) },
        new[]
        {
            new DagLinkReading(Dag, "ag-primary", "SECONDARY", disconnectedMember == Member ? "CONNECTED" : "DISCONNECTED", "HEALTHY", false, EndpointUrl: LocalUrl),
            new DagLinkReading(Dag, Member, "PRIMARY", disconnectedMember == Member ? "DISCONNECTED" : "CONNECTED", "HEALTHY", true, EndpointUrl: MemberUrl),
        });

    [Theory]
    [InlineData("ag-primary")]
    [InlineData(Member)]
    public void AfterAFailover_TheNewPrimaryAlertsOnItsFirstSweep(string disconnectedMember)
    {
        var e = new DagAlertEvaluator();
        var (oldPrimary, newPrimary) = AfterFailover(disconnectedMember);

        Assert.Empty(Links(e, PrimaryServerId, PrimaryView(endpoint: MemberUrl), null, null));
        Assert.Empty(Links(e, PrimaryServerId, oldPrimary, null, null));

        var fired = Assert.Single(Links(e, ForwarderServerId, newPrimary, null, null));
        Assert.Equal(ForwarderServerId, fired.ServerId);
        Assert.Contains(disconnectedMember, fired.DetailText, StringComparison.Ordinal);
    }
}
