/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>#12342: the three distributed availability group alerts in Darling's self-alert evaluator. Each fires on a standing
/// condition per link, fires once when two monitored servers report the same link, and writes one recovery row.</summary>
public sealed class DagLinkAlertTests
{
    private const int PrimaryServerId = 100;
    private const int ForwarderServerId = 200;
    private const string Dag = "dag-one";
    private const string Member = "ag-forwarder";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>The global primary's view: its own row is local and PRIMARY, and it also carries the forwarder's row.</summary>
    private static DagLinkReading[] PrimaryView(string connected = "CONNECTED", string health = "HEALTHY") => new[]
    {
        new DagLinkReading(Dag, "ag-primary", "PRIMARY", "CONNECTED", "HEALTHY", true),
        new DagLinkReading(Dag, Member, "SECONDARY", connected, health, false),
    };

    /// <summary>The forwarder's view: only its own side, local and SECONDARY.</summary>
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
    public async Task WhenTheJudgingServerStopsReporting_TheOtherServerTakesOver()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(), Ct);
        await e.ApplyDagLinkHealthAsync(ForwarderServerId, "forwarder-server", ForwarderView("DISCONNECTED"), Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        h.Now = h.Now.AddHours(2);
        await e.ApplyDagLinkHealthAsync(ForwarderServerId, "forwarder-server", ForwarderView("DISCONNECTED"), Ct);

        Assert.Equal("Distributed AG Link Disconnected", Assert.Single(h.Deliverer.Outcomes).MetricName);
    }

    [Fact]
    public async Task ASyncLagThatEndedWhileTheServiceWasDown_WritesItsRecovery()
    {
        var h = new DarlingSelfAlertTests.Harness();
        h.History.StandingFor = (_, metric) => metric == DarlingSelfAlertEvaluator.AgSyncFellBehindMetric
            ? new AlertHistoryStanding(
                new[] { new AlertHistoryFire(h.Now.AddHours(-5), 0, AlertContextSerializer.Serialize(AgAlertContexts.ForDatabase("a]b", "AG1", "NODE2"))) },
                Array.Empty<AlertHistoryClear>())
            : AlertHistoryStanding.Empty;
        var e = h.Build();

        await e.ApplyAgDatabaseHealthAsync(PrimaryServerId, "primary-server",
            new[] { new AgDatabaseReading("AG1", "a]b", "NODE2", SecondaryLagSeconds: 0, RedoQueueSizeKb: 0, IsSuspended: false, SuspendReasonDesc: null) }, Ct);

        Assert.Equal("AG Sync Recovered", Assert.Single(h.History.Records).MetricName);
    }

    [Fact]
    public async Task Disconnected_FiresOnceForTheLink_AndStaysQuietForAConnectedLink()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(), Ct);
        Assert.Empty(h.Deliverer.Outcomes);

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(connected: "DISCONNECTED"), Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Distributed AG Link Disconnected", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Critical, fired.Severity);
        Assert.Contains(Dag, fired.DetailText, StringComparison.Ordinal);
        Assert.Contains(Member, fired.DetailText, StringComparison.Ordinal);

        /* Standing and re-fire off: one alert per outage. */
        h.Now = h.Now.AddMinutes(30);
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(connected: "DISCONNECTED"), Ct);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task Disconnected_TwoServersViewsOfOneLink_AlertOnce_InEitherOrder()
    {
        foreach (var forwarderFirst in new[] { true, false })
        {
            var h = new DarlingSelfAlertTests.Harness();
            var e = h.Build();

            async Task Sweep(bool forwarder)
            {
                if (forwarder)
                {
                    await e.ApplyDagLinkHealthAsync(ForwarderServerId, "forwarder-server", ForwarderView("DISCONNECTED"), Ct);
                }
                else
                {
                    await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED"), Ct);
                }
            }

            await Sweep(forwarderFirst);
            await Sweep(!forwarderFirst);
            await Sweep(forwarderFirst);
            await Sweep(!forwarderFirst);

            Assert.Single(h.Deliverer.Outcomes);
        }
    }

    [Fact]
    public async Task Disconnected_RefiresOnTheAgDisconnectSetting_ThenResolvesWhenConnectedAgain()
    {
        var h = new DarlingSelfAlertTests.Harness { AgDisconnectRefireMinutes = 10 };
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED"), Ct);
        h.Now = h.Now.AddMinutes(5);
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED"), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        h.Now = h.Now.AddMinutes(6);
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED"), Ct);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);
        Assert.Contains("STILL", h.Deliverer.Outcomes.Last().DetailText, StringComparison.Ordinal);

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("CONNECTED"), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Distributed AG Link Reconnected", resolution.MetricName);
        Assert.Equal(2, h.Deliverer.Outcomes.Count);

        /* A new outage starts a fresh episode. */
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED"), Ct);
        Assert.Equal(3, h.Deliverer.Outcomes.Count);
    }

    [Theory]
    [InlineData("NOT_HEALTHY")]
    [InlineData("PARTIALLY_HEALTHY")]
    public async Task NotHealthy_FiresOnce_ForTwoServersViews_ThenResolves(string health)
    {
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(ForwarderServerId, "forwarder-server", ForwarderView(health: health), Ct);
        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(health: health), Ct);
        await e.ApplyDagLinkHealthAsync(ForwarderServerId, "forwarder-server", ForwarderView(health: health), Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Distributed AG Link Not Healthy", fired.MetricName);
        Assert.Equal(AlertSeverityLevel.Warning, fired.Severity);

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(health: "HEALTHY"), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Distributed AG Link Recovered", resolution.MetricName);
    }

    [Fact]
    public async Task NotHealthy_AnUnreadableHealthValue_NeitherFiresNorResolves()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(health: "NOT_HEALTHY"), Ct);
        Assert.Single(h.Deliverer.Outcomes);

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(health: ""), Ct);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task Lag_FiresForTheWorstDatabaseOverTheAgLagThreshold_OnceForTwoServers_ThenResolves()
    {
        var h = new DarlingSelfAlertTests.Harness { AgLagAlertSeconds = 300 };
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(), Ct);
        await e.ApplyDagLagAsync(PrimaryServerId, "primary-server", Lag(600), Ct);
        await e.ApplyDagLagAsync(ForwarderServerId, "forwarder-server", Lag(600), Ct);
        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Distributed AG Lag", fired.MetricName);
        Assert.Contains("SalesDb", fired.DetailText, StringComparison.Ordinal);
        Assert.Contains("600", fired.DetailText, StringComparison.Ordinal);

        await e.ApplyDagLagAsync(PrimaryServerId, "primary-server", Lag(5), Ct);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Distributed AG Lag Recovered", resolution.MetricName);
    }

    [Fact]
    public async Task Lag_UnderTheThreshold_AndAHealthyLink_StayQuiet()
    {
        var h = new DarlingSelfAlertTests.Harness { AgLagAlertSeconds = 300 };
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView(), Ct);
        await e.ApplyDagLagAsync(PrimaryServerId, "primary-server", Lag(299, other: 10), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AServerWithNoDistributedGroup_RaisesNothing()
    {
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", Array.Empty<DagLinkReading>(), Ct);
        await e.ApplyDagLagAsync(PrimaryServerId, "primary-server", Array.Empty<DagLagReading>(), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task TheAgHealthSwitchOff_SilencesAllThree()
    {
        var h = new DarlingSelfAlertTests.Harness { NotifyAgHealth = false };
        var e = h.Build();

        await e.ApplyDagLinkHealthAsync(PrimaryServerId, "primary-server", PrimaryView("DISCONNECTED", "NOT_HEALTHY"), Ct);
        await e.ApplyDagLagAsync(PrimaryServerId, "primary-server", Lag(900), Ct);

        Assert.Empty(h.Deliverer.Outcomes);
    }
}
