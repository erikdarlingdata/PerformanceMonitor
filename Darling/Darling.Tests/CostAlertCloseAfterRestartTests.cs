/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>A Collector Cost Regression alert sent before a restart is closed once, and is not sent again inside its cooldown.</summary>
public sealed class CostAlertCloseAfterRestartTests
{
    private const string Key = "cost:7:query_store";
    private static readonly DateTime T0 = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DarlingCollectorCostReader.CostRegression[] None = Array.Empty<DarlingCollectorCostReader.CostRegression>();
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static DarlingCollectorCostReader.CostRegression[] Rising() =>
        new[] { new DarlingCollectorCostReader.CostRegression(7, "COST-SRV", "query_store", 32_000, 8_000, T0, 400, 80, 20, 20) };

    /// <summary>A read in which the pair ran <paramref name="runs"/> times and is no longer rising.</summary>
    private static DarlingSelfAlertEvaluator.CostClearEvidence Fine(long runs) =>
        new(new Dictionary<string, DarlingCollectorCostReader.CostPair>
        {
            [Key] = new(7, "COST-SRV", "query_store", runs, Scorable: true, Risen: false),
        });

    /// <summary>A service that starts with the alert of <see cref="Rising"/> open in the history, sent at <see cref="T0"/>.</summary>
    private static (DarlingSelfAlertTests.Harness Harness, DarlingSelfAlertEvaluator Restarted) Restart(int minutesAfterTheAlert, string? contextJson = null)
    {
        var h = new DarlingSelfAlertTests.Harness { Now = T0.AddMinutes(minutesAfterTheAlert) };
        h.History.OpenKeys.Add(Key);
        h.History.OpenFireFor = (key, metric) =>
            key == Key && metric == DarlingSelfAlertEvaluator.CostRegressionMetric ? new AlertHistoryFire(T0, 80, contextJson) : null;
        return (h, h.Build());
    }

    [Fact]
    public async Task ACostThatIsFineAgain_IsClearedOnce_AlsoAfterAFailedHistoryRead()
    {
        var (h, restarted) = Restart(1);
        h.History.OpenFireThrows = true;
        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(1_000));
        Assert.Empty(h.History.Records);

        h.History.OpenFireThrows = false;
        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(1_000));
        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(1_000));

        var cleared = Assert.Single(h.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.CostRegressionClearedTitle, cleared.MetricName);
        Assert.Equal("COST-SRV", cleared.ServerName);
        Assert.Contains("COST-SRV", cleared.DetailText, StringComparison.Ordinal);
        Assert.Contains("query_store", cleared.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("majority", cleared.DetailText, StringComparison.Ordinal);
        Assert.Equal(Key, cleared.AlertKey);
        Assert.Empty(h.Deliverer.Outcomes);
    }

    [Fact]
    public async Task ACostStillRisingInsideTheCooldown_IsNotSentAgain()
    {
        var (h, restarted) = Restart(0);
        h.Now = T0.AddMinutes(h.Settings.CooldownMinutes - 1);

        await restarted.ApplyCostRegressionsAsync(Rising(), Ct, Fine(0));

        Assert.Empty(h.Deliverer.Outcomes);
        Assert.Empty(h.History.Records);
    }

    /// <summary>The alert read the hour at <see cref="T0"/> and was sent a minute later. A row without that hour counts up to its send.</summary>
    [Theory]
    [InlineData(true, 0.5)]
    [InlineData(false, 2)]
    public async Task ACostStillRisingAfterTheCooldown_IsSentAgain_OnlyOnANewerReading(bool rowHoldsTheReading, double newerReadingMinutes)
    {
        var before = new DarlingSelfAlertTests.Harness { Now = T0.AddMinutes(1) };
        await before.Build().ApplyCostRegressionsAsync(Rising(), Ct, Fine(0));
        var sent = AlertContextSerializer.Serialize(Assert.Single(before.Deliverer.Outcomes).Context!);

        var (h, _) = Restart(0);
        h.History.OpenFireFor = (key, metric) => key == Key && metric == DarlingSelfAlertEvaluator.CostRegressionMetric
            ? new AlertHistoryFire(T0.AddMinutes(1), 80, rowHoldsTheReading ? sent : null)
            : null;
        var restarted = h.Build();
        h.Now = T0.AddMinutes(h.Settings.CooldownMinutes + 2);

        await restarted.ApplyCostRegressionsAsync(Rising(), Ct, Fine(0));
        Assert.Empty(h.Deliverer.Outcomes);

        await restarted.ApplyCostRegressionsAsync(
            [Rising()[0] with { LatestMetricTime = T0.AddMinutes(newerReadingMinutes) }], Ct, Fine(0));
        Assert.Equal(DarlingSelfAlertEvaluator.CostRegressionMetric, Assert.Single(h.Deliverer.Outcomes).MetricName);
        Assert.Empty(h.History.Records);
    }

    /// <summary>80 ms per run over a baseline of 10 is 70 added, so the 15 s floor needs 215 runs. A row without the added cost
    /// counts half of the 80, which needs 375.</summary>
    [Theory]
    [InlineData(true, 215)]
    [InlineData(false, 375)]
    public async Task TooFewRuns_LeaveTheAlertOpen(bool rowHoldsTheAddedCost, long runsNeeded)
    {
        var before = new DarlingSelfAlertTests.Harness { Now = T0 };
        await before.Build().ApplyCostRegressionsAsync(
            new[] { new DarlingCollectorCostReader.CostRegression(7, "COST-SRV", "query_store", 23_040, 2_880, T0, 288, 80, 10, 10) }, Ct, Fine(0));
        var sent = Assert.Single(before.Deliverer.Outcomes).Context!;
        var (h, restarted) = Restart(1, rowHoldsTheAddedCost ? AlertContextSerializer.Serialize(sent) : null);

        await restarted.ApplyCostRegressionsAsync(None, Ct);
        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(runsNeeded - 1));
        Assert.Empty(h.History.Records);

        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(runsNeeded));
        await restarted.ApplyCostRegressionsAsync(None, Ct, Fine(runsNeeded));
        Assert.Single(h.History.Records);
    }

    [Fact]
    public async Task APairWithNoRowsLeft_IsClearedOnce()
    {
        var (h, restarted) = Restart(1);
        var gone = new DarlingSelfAlertEvaluator.CostClearEvidence(new Dictionary<string, DarlingCollectorCostReader.CostPair>());

        await restarted.ApplyCostRegressionsAsync(None, Ct, gone);
        await restarted.ApplyCostRegressionsAsync(None, Ct, gone);

        var cleared = Assert.Single(h.History.Records);
        Assert.Equal("server 7", cleared.ServerName);
        Assert.Contains("server 7", cleared.DetailText, StringComparison.Ordinal);
        Assert.Contains("query_store", cleared.DetailText, StringComparison.Ordinal);
        Assert.DoesNotContain("majority", cleared.DetailText, StringComparison.Ordinal);
        Assert.Equal(Key, cleared.AlertKey);
    }

    /// <summary>A mute rule written from a cost alert's history row holds the server's id. It mutes that server's clear and next page.</summary>
    [Theory]
    [InlineData(7, null, true)]
    [InlineData(8, null, false)]
    [InlineData(null, "COST-SRV", true)]
    public async Task AMuteRuleForTheServer_MutesTheClearAndTheNextPage(int? ruleServerId, string? ruleServerName, bool muted)
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var settings = new DarlingAlertSettings(config);
        var rule = new MuteRule { ServerId = ruleServerId, ServerName = ruleServerName };
        var ruleOn = false;
        bool IsMuted(AlertMuteContext context) => ruleOn && rule.Matches(context);

        var h = new DarlingSelfAlertTests.Harness { Now = T0.AddMinutes(1) };
        var rows = new CapturingHistoryStore();
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, rows);
        var deliverer = new DarlingAlertDeliverer(
            settings, rows, webhooks, NullLogger.Instance, isAlertMuted: IsMuted, utcNow: () => h.Now);
        var evaluator = new DarlingSelfAlertEvaluator(h.Settings, deliverer, h.History, IsMuted, utcNow: () => h.Now);

        await evaluator.ApplyCostRegressionsAsync(Rising(), Ct, Fine(0));
        Assert.Single(slack.Bodies);

        ruleOn = true;
        h.Now = h.Now.AddMinutes(1);
        await evaluator.ApplyCostRegressionsAsync(None, Ct, Fine(1_000));
        var postsAfterTheClear = slack.Bodies.Count;

        h.Now = h.Now.AddHours(2);
        await evaluator.ApplyCostRegressionsAsync([Rising()[0] with { LatestMetricTime = T0.AddHours(2) }], Ct, Fine(0));

        Assert.Equal(3, rows.Records.Count);
        Assert.Equal(DarlingSelfAlertEvaluator.CostRegressionClearedTitle, rows.Records[1].MetricName);
        Assert.Equal(DarlingSelfAlertEvaluator.CostRegressionMetric, rows.Records[2].MetricName);
        Assert.Equal((muted, muted), (rows.Records[1].Muted, rows.Records[2].Muted));
        Assert.Equal(muted ? 1 : 2, postsAfterTheClear);
    }
}
