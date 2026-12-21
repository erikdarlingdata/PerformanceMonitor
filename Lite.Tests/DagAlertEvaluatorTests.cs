/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;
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

    [Fact]
    public void Disconnected_FiresOnceForTheLink_ThenResolves_AndAConnectedLinkIsQuiet()
    {
        var e = new DagAlertEvaluator();

        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView(), null, null));

        var fired = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), null, null));
        Assert.Equal(DagAlertPolicy.LinkDisconnectedMetric, fired.MetricName);
        Assert.False(fired.IsResolution);
        Assert.Contains(Member, fired.DetailText, StringComparison.Ordinal);

        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), null, null));

        var resolved = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView(), null, null));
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
                    ? e.EvaluateLinks(ForwarderServerId, ForwarderView("DISCONNECTED"), null, null).Count
                    : e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), null, null).Count;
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

        Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        now = now.AddMinutes(5);
        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        now = now.AddMinutes(6);
        var again = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView("DISCONNECTED"), every, null));
        Assert.Contains("STILL", again.DetailText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("NOT_HEALTHY")]
    [InlineData("PARTIALLY_HEALTHY")]
    public void NotHealthy_FiresOnce_ForTwoServersViews_ThenResolves(string health)
    {
        var e = new DagAlertEvaluator();

        var alerts = e.EvaluateLinks(ForwarderServerId, ForwarderView(health: health), null, null)
            .Concat(e.EvaluateLinks(PrimaryServerId, PrimaryView(health: health), null, null))
            .Concat(e.EvaluateLinks(ForwarderServerId, ForwarderView(health: health), null, null))
            .ToList();
        var fired = Assert.Single(alerts);
        Assert.Equal(DagAlertPolicy.LinkNotHealthyMetric, fired.MetricName);

        var resolved = Assert.Single(e.EvaluateLinks(PrimaryServerId, PrimaryView(health: "HEALTHY"), null, null));
        Assert.Equal(DagAlertPolicy.LinkHealthyMetric, resolved.MetricName);
        Assert.True(resolved.IsResolution);
    }

    [Fact]
    public void Lag_FiresForTheWorstDatabase_OnceForTwoServers_ThenResolves()
    {
        var e = new DagAlertEvaluator();
        e.EvaluateLinks(PrimaryServerId, PrimaryView(), null, null);

        var alerts = e.EvaluateLag(PrimaryServerId, Lag(600), 300, null)
            .Concat(e.EvaluateLag(ForwarderServerId, Lag(600), 300, null))
            .ToList();
        var fired = Assert.Single(alerts);
        Assert.Equal(DagAlertPolicy.LagMetric, fired.MetricName);
        Assert.Contains("SalesDb", fired.DetailText, StringComparison.Ordinal);

        var resolved = Assert.Single(e.EvaluateLag(PrimaryServerId, Lag(5), 300, null));
        Assert.Equal(DagAlertPolicy.LagRecoveredMetric, resolved.MetricName);
    }

    [Fact]
    public void HealthyLinkUnderTheThreshold_AndAServerWithNoDag_AreQuiet()
    {
        var e = new DagAlertEvaluator();

        Assert.Empty(e.EvaluateLinks(PrimaryServerId, PrimaryView(), null, null));
        Assert.Empty(e.EvaluateLag(PrimaryServerId, Lag(299, other: 10), 300, null));
        Assert.Empty(e.EvaluateLag(PrimaryServerId, Lag(9999), 0, null));
        Assert.Empty(e.EvaluateLinks(ForwarderServerId, Array.Empty<DagLinkReading>(), null, null));
        Assert.Empty(e.EvaluateLag(ForwarderServerId, Array.Empty<DagLagReading>(), 300, null));
    }
}
