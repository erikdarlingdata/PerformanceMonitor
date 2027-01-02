/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5825: an alert's clear goes to the channels its delivered fire reached, when the store sends resolutions. Driven
/// through <see cref="DarlingAlertDeliverer"/> against loopback endpoints (and PagerDuty's capture seam), reading the
/// posts the endpoints received and the history rows the deliverer wrote. One test per acceptance test in the issue.
/// </summary>
public sealed class AlertResolutionDeliveryTests
{
    private const string ServerKey = "7";
    private const string Server = "SQL01";
    private const string Metric = "High CPU";

    private static readonly DateTime FiredAt = new(2026, 10, 15, 12, 0, 0, DateTimeKind.Utc);

    private static AlertResolution CpuResolution() =>
        new(ServerKey, Server, Metric, "CPU Resolved", $"{Server}: Total CPU back to 12%");

    /// <summary>With the setting off, a delivered fire's clear sends nothing and its row keeps <c>none</c>.</summary>
    [Fact]
    public async Task WithTheSettingOff_NoChannelReceivesAResolution_AndTheRowStaysNone()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        var rig = Rig.Build(config);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(slack.Bodies);
        var row = rig.History.Records[^1];
        Assert.Equal(AlertDelivery.ChannelNotApplicable, row.NotificationType);
        Assert.Null(row.ResolutionOutcome);
        Assert.Null(row.ResolutionChannels);
        Assert.Null(row.ResolutionSentAtUtc);
    }

    /// <summary>With the setting on, a fire and its clear one minute apart both send: one fire post and one resolution
    /// post, the resolution in the resolution's own words with when it fired, cleared and how long it lasted. Its row
    /// records the channel and the outcome.</summary>
    [Fact]
    public async Task AFireAndItsClearOneMinuteApart_BothSend_AndTheRowRecordsTheChannelAndOutcome()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.FireAsync();
        rig.Now = FiredAt.AddMinutes(1);
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        var clear = slack.Bodies[1];
        Assert.Contains("CPU Resolved", clear, StringComparison.Ordinal);
        Assert.Contains("Total CPU back to 12%", clear, StringComparison.Ordinal);
        Assert.Contains("Fired: 2026-10-15 12:00:00 UTC", clear, StringComparison.Ordinal);
        Assert.Contains("Cleared: 2026-10-15 12:01:00 UTC", clear, StringComparison.Ordinal);
        Assert.Contains("Lasted: 1m 0s", clear, StringComparison.Ordinal);
        Assert.Contains("Last value: 97%", clear, StringComparison.Ordinal);

        var row = rig.History.Records[^1];
        Assert.Equal("CPU Resolved", row.MetricName);
        Assert.Equal(AlertDelivery.ChannelWebhook, row.NotificationType);
        Assert.True(row.AlertSent);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.Equal("sent", row.ResolutionOutcome);
        Assert.Equal(FiredAt.AddMinutes(1), row.ResolutionSentAtUtc);
    }

    /// <summary>The clear goes only where the fire went: Teams is set to send resolutions but the fire never reached it
    /// (it had no Teams destination then), so Teams gets nothing. The clear's email goes to the fire's recipients.</summary>
    [Fact]
    public async Task TheClearGoesOnlyToTheDestinationsTheFireReached()
    {
        using var slack = new CapturingWebhookEndpoint();
        using var teams = new CapturingWebhookEndpoint();
        using var smtp = new CapturingSmtpEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        config.Webhooks.TeamsSendResolutions = true;
        config.Smtp.SendResolutions = true;
        ConfigureSmtp(config, smtp);
        var rig = Rig.Build(config);

        await rig.FireAsync();
        /* Teams is set up only now, after the fire: the settings read the config live. */
        config.Webhooks.TeamsUrl = teams.Url;
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Empty(teams.Bodies);
        Assert.Equal(2, slack.Bodies.Count);
        Assert.Equal(2, smtp.Messages.Count);
        Assert.Contains("CPU Resolved", smtp.Messages[1], StringComparison.Ordinal);
        var row = rig.History.Records[^1];
        Assert.Equal(AlertDelivery.ChannelEmailAndWebhook, row.NotificationType);
        Assert.Equal("Slack,Email", row.ResolutionChannels);
        Assert.Equal("sent", row.ResolutionOutcome);
    }

    /// <summary>#13826: every channel that sends text shows the headline of an alert that ended without a re-check, PagerDuty closes its incident,
    /// and the history row keeps the title that it is matched by.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnAlertThatEndedWithoutARecheck_SaysSoOnEveryChannel_AndTheRowKeepsItsTitle(bool notRechecked)
    {
        using var slack = new CapturingWebhookEndpoint();
        using var teams = new CapturingWebhookEndpoint();
        using var generic = new CapturingWebhookEndpoint();
        using var smtp = new CapturingSmtpEndpoint();
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        config.Webhooks.TeamsUrl = teams.Url;
        config.Webhooks.TeamsSendResolutions = true;
        config.Webhooks.GenericUrl = generic.Url;
        config.Webhooks.GenericSendResolutions = true;
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        config.Smtp.SendResolutions = true;
        ConfigureSmtp(config, smtp);
        var rig = Rig.Build(config, pagerDuty);
        var resolution = CpuResolution() with { NotRechecked = notRechecked };

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(resolution, cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(notRechecked, resolution.Headline != resolution.Title);
        foreach (var sent in new[] { slack.Bodies[1], teams.Bodies[1], generic.Bodies[1], smtp.Messages[1] })
        {
            Assert.Contains(resolution.Headline, sent, StringComparison.Ordinal);
            Assert.Equal(!notRechecked, sent.Contains(resolution.Title, StringComparison.Ordinal));
        }

        /* A value of "resolved" is a claim that a run looked again. */
        foreach (var sent in new[] { slack.Bodies[1], teams.Bodies[1] })
        {
            Assert.Equal(!notRechecked, sent.Contains("resolved", StringComparison.Ordinal));
        }

        /* The documented value that receivers match on. The title and the detail say that no run looked again. */
        Assert.Equal("resolved", JsonDocument.Parse(generic.Bodies[1]).RootElement.GetProperty("value").GetString());

        Assert.Equal(!notRechecked, smtp.Messages[1].Contains("Alert Resolved", StringComparison.Ordinal));

        Assert.Equal("resolve", JsonDocument.Parse(pagerDuty[1]).RootElement.GetProperty("event_action").GetString());
        Assert.Equal(resolution.Title, rig.History.Records[^1].MetricName);
    }

    /// <summary>A clear that is marked as only recorded writes its row and sends nothing, also when its fire was delivered.</summary>
    [Fact]
    public async Task AClearThatIsOnlyRecorded_SendsNothing_AfterADeliveredFire()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(
            CpuResolution() with { ReachedNobody = true }, cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(slack.Bodies);
        Assert.Equal("CPU Resolved", rig.History.Records[^1].MetricName);
        Assert.Null(rig.History.Records[^1].ResolutionOutcome);
    }

    /// <summary>A clear whose alert had no delivered fire sends nothing: here the fire was muted, so nothing went out,
    /// and the clear stays a <c>none</c> row. A clear with no fire at all is the same.</summary>
    [Fact]
    public async Task AClearWhoseAlertHadNoDeliveredFire_SendsNothing()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.Deliverer.DeliverAsync(Fire() with { Muted = true }, TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, "Blocking Detected", "Blocking Cleared", $"{Server}: no blocking"),
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.Empty(slack.Bodies);
        Assert.All(rig.History.Records.Skip(1), row =>
        {
            Assert.Equal(AlertDelivery.ChannelNotApplicable, row.NotificationType);
            Assert.Null(row.ResolutionOutcome);
        });
    }

    /// <summary>A mute rule that matches the alert stops its resolution, and the row records it as muted with the
    /// channels it would have gone to.</summary>
    [Fact]
    public async Task AMuteRuleThatMatchesTheAlert_StopsItsResolution_AndTheRowSaysMuted()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var muteOn = false;
        var rig = Rig.Build(config, isMuted: context => muteOn && context.MetricName == Metric && context.ServerId == 7);

        await rig.FireAsync();
        muteOn = true;
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(slack.Bodies);
        var row = rig.History.Records[^1];
        Assert.Equal(AlertDelivery.ChannelMuted, row.NotificationType);
        Assert.True(row.Muted);
        Assert.Equal("muted", row.ResolutionOutcome);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.Null(row.ResolutionSentAtUtc);
    }

    /// <summary>A route that turns resolutions off for its destinations overrides the channel setting; one that turns
    /// them on overrides a channel that is off.</summary>
    [Theory]
    [InlineData(true, false, 1)]
    [InlineData(false, true, 2)]
    public async Task ARouteOverride_BeatsTheChannelSetting(bool channelFlag, bool routeOverride, int slackPosts)
    {
        using var routed = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = channelFlag;
        config.NotificationRoutes = new[]
        {
            new NotificationRoute(1, Metric, "", routed.Url, "", "", "", true) { SendResolutions = routeOverride },
        };
        var rig = Rig.Build(config);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(slackPosts, routed.Bodies.Count);
    }

    /// <summary>The deliverer that delivered the fire still remembers it at the clear (no restart between). A route
    /// disabled or deleted since the fire gets nothing, exactly as after a restart: no post to the destination the fire
    /// reached, and the row says why (#5855 review: this path used to post the clear and record it sent).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AClearWhoseRouteWasDisabledOrDeletedSinceTheFire_SendsNothing_AndTheRowSaysWhy_WithoutARestart(bool deleted)
    {
        using var routed = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = true;
        var route = new NotificationRoute(1, Metric, "", routed.Url, "", "", "", true);
        config.NotificationRoutes = new[] { route };
        var rig = Rig.Build(config);

        await rig.FireAsync();
        Assert.Single(routed.Bodies);
        config.NotificationRoutes = deleted ? Array.Empty<NotificationRoute>() : new[] { route with { Enabled = false } };
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(routed.Bodies);
        var row = rig.History.Records[^1];
        Assert.Equal("route deleted or disabled: Slack", row.ResolutionOutcome);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.Null(row.ResolutionSentAtUtc);
        Assert.False(row.AlertSent);
    }

    /// <summary>A resolution whose post fails says so on its row, naming the channel and not the error (which can carry
    /// the URL), and records no sent time.</summary>
    [Fact]
    public async Task AResolutionWhosePostFails_IsRecordedAsFailed()
    {
        using var slack = new CapturingWebhookEndpoint(statusSequence: new[] { 200, 500 });
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        var row = rig.History.Records[^1];
        Assert.Equal(AlertDelivery.ChannelFailed, row.NotificationType);
        Assert.Equal("failed: Slack", row.ResolutionOutcome);
        Assert.Null(row.ResolutionSentAtUtc);
    }

    /// <summary>"Server Restored" and "AG Replica Reconnected" are each sent once, as today: the recovery alert is the
    /// clear, and a resolution of the firing side sends nothing more.</summary>
    [Theory]
    [InlineData("Server Unreachable", "Server Restored")]
    [InlineData("AG Replica Disconnected", "AG Replica Reconnected")]
    public async Task TheTwoRecoveryPairs_AreEachSentOnce(string firing, string recovery)
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.Deliverer.DeliverAsync(Fire() with { MetricName = firing }, TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverAsync(Fire() with { MetricName = recovery }, TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, firing, recovery, $"{Server}: {recovery}"),
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        Assert.Single(slack.Bodies, body => body.Contains(recovery, StringComparison.Ordinal));
        Assert.Equal(AlertDelivery.ChannelNotApplicable, rig.History.Records[^1].NotificationType);
    }

    /// <summary>A clear from another service (#5654) follows the same setting: the drain hands it over with its source
    /// (so a source-scoped mute rule can match it) and without the PagerDuty close, which the drain already sent.</summary>
    [Fact]
    public async Task AClearFromAnotherService_FollowsTheSameSetting()
    {
        const string external = "External:backup:nightly";
        using var slack = new CapturingWebhookEndpoint();
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        string? mutedSource = null;
        var rig = Rig.Build(config, pagerDuty, context =>
        {
            mutedSource = context.ExternalSource;
            return false;
        });

        await rig.Deliverer.DeliverAsync(Fire() with { MetricName = external }, TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, external, "External resolved: backup nightly", $"{Server}: nightly"),
            new AlertResolutionSendOptions("backup", ClosePagerDuty: false, ContextJson: "{}"),
            TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        Assert.Single(pagerDuty);
        Assert.Equal("backup", mutedSource);
        var row = rig.History.Records[^1];
        /* #6003, D7: the clear's row names the metric it resolves, and the caller's empty context adds nothing else. */
        Assert.Equal("{\"Resolves\":\"External:backup:nightly\"}", row.ContextJson);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.Equal("sent", row.ResolutionOutcome);
    }

    /// <summary>With <c>pagerduty_auto_resolve</c> on, the clear of an engine alert closes the PagerDuty incident its fire
    /// opened: a <c>resolve</c> on the trigger's dedup key, to the fire's service.</summary>
    [Fact]
    public async Task WithAutoResolveOn_AnEngineAlertsClear_ClosesItsPagerDutyIncident()
    {
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        var rig = Rig.Build(config, pagerDuty);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, pagerDuty.Count);
        var trigger = JsonDocument.Parse(pagerDuty[0]).RootElement;
        var resolve = JsonDocument.Parse(pagerDuty[1]).RootElement;
        Assert.Equal("trigger", trigger.GetProperty("event_action").GetString());
        Assert.Equal("resolve", resolve.GetProperty("event_action").GetString());
        Assert.Equal(trigger.GetProperty("dedup_key").GetString(), resolve.GetProperty("dedup_key").GetString());
        Assert.Equal("rk-test", resolve.GetProperty("routing_key").GetString());
        var row = rig.History.Records[^1];
        Assert.Equal(NotificationRouter.PagerDutyChannel, row.ResolutionChannels);
        Assert.Equal("sent", row.ResolutionOutcome);
    }

    /// <summary>#13440: two subjects of one metric each open an incident. The clear of one resolves only its own, under every key
    /// it was sent with (a rename changes the key), and a clear with no subject resolves every incident still open.</summary>
    [Fact]
    public async Task TheClearOfOneSubject_LeavesTheOtherSubjectsIncidentOpen()
    {
        var ct = TestContext.Current.CancellationToken;
        const string metric = "PgBouncer Clients Waiting";
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        var rig = Rig.Build(config, pagerDuty);
        AlertOutcome Fire(string subject, string server = "old-name") => new(
            ServerKey, Server, metric, "5", "1",
            Context: new AlertContext { Incidents = new List<AlertIncident> { new($"{server}/{subject}", new[] { subject }) } },
            DetailText: null, NumericCurrentValue: 5, NumericThresholdValue: 1, Muted: false, Severity: null)
        {
            Subject = subject,
        };
        AlertResolution Clear(string? subject) => new(ServerKey, Server, metric, "PgBouncer Clear", "no client is waiting", subject);
        List<string> Resolved() => pagerDuty.Select(p => JsonDocument.Parse(p).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == "resolve")
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToList();

        foreach (var subject in new[] { "pool-a", "pool-b", "pool-c" })
        {
            await rig.Deliverer.DeliverAsync(Fire(subject), ct);
        }

        await rig.Deliverer.DeliverAsync(Fire("pool-a", "new-name"), ct);
        await rig.Deliverer.DeliverResolutionAsync(Clear("pool-a"), cancellationToken: ct);
        Assert.Equal(new[] { "new-name/pool-a", "old-name/pool-a" }, Resolved().Order());

        await rig.Deliverer.DeliverResolutionAsync(Clear(null), cancellationToken: ct);
        Assert.Equal(new[] { "new-name/pool-a", "old-name/pool-a", "old-name/pool-b", "old-name/pool-c" }, Resolved().Order());
    }

    /// <summary>#13544: two databases (their names differ by case only) or two plans fail in one check. The engine's fires open an
    /// incident each, Per-event mode keeps each alert whole, and the recovery of one resolves only its own.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TwoSubjectsInOneCheck_OpenTwoIncidents_AndOneRecoveryClosesOne(bool plans)
    {
        var pagerDuty = new List<string>();
        var rig = Rig.Build(PagerDutyConfig(), pagerDuty);
        var h = SubjectHarness();
        if (plans)
        {
            h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 22, FailureReason = "NO_INDEX", FailureDelta = 4, TotalFailures = 9 });
            h.Adapter.ForcePlanFailures.Add(new ForcePlanFailureInfo { DatabaseName = "Sales", QueryId = 11, PlanId = 44, FailureReason = "NO_PLAN", FailureDelta = 1, TotalFailures = 1 });
        }
        else
        {
            h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Sales", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "" });
            h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "sales", StateDesc = "SUSPECT", ExpectedState = "ONLINE", LastAlertedState = "" });
        }

        var engine = h.Build();
        await CheckAndDeliverAsync(engine, h, rig);
        var opened = DedupKeys(pagerDuty, "trigger");
        Assert.Equal(2, opened.Distinct().Count());
        Assert.All(h.Deliverer.Outcomes, o => Assert.False(PerEventNotification.Splits(AlertNotificationMode.PerEvent, o.Context)));

        if (plans)
        {
            h.Adapter.ForcePlanFailures.RemoveAt(1);
        }
        else
        {
            h.Adapter.DatabaseStates.RemoveAt(1);
        }

        await CheckAndDeliverAsync(engine, h, rig);
        Assert.Equal(new[] { opened[1] }, DedupKeys(pagerDuty, "resolve"));
    }

    /// <summary>#13544: SUSPECT then EMERGENCY inside one notification cooldown is two sends on one incident.</summary>
    [Fact]
    public async Task ASecondStateOfOneDatabase_IsSentInsideTheCooldown_OnTheSameIncident()
    {
        var pagerDuty = new List<string>();
        var rig = Rig.Build(PagerDutyConfig(), pagerDuty);
        var h = SubjectHarness();
        var engine = h.Build();
        foreach (var state in new[] { "SUSPECT", "EMERGENCY" })
        {
            h.Adapter.DatabaseStates.Clear();
            h.Adapter.DatabaseStates.Add(new DatabaseStateInfo { DatabaseName = "Sales", StateDesc = state, ExpectedState = "ONLINE", LastAlertedState = "" });
            await CheckAndDeliverAsync(engine, h, rig);
        }

        var opened = DedupKeys(pagerDuty, "trigger");
        Assert.Equal(2, opened.Count);
        Assert.Single(opened.Distinct());
    }

    /// <summary>#14102: two databases of one group, two distributed links or two groups go bad in one check. Each opens an incident,
    /// and the recovery of the first resolves only its own. A failover has no recovery, and the replicas that swap roles in it are one
    /// incident.</summary>
    [Theory]
    [InlineData("suspended")]
    [InlineData("behind")]
    [InlineData("disconnected")]
    [InlineData("unhealthy")]
    [InlineData("lag")]
    [InlineData("failover")]
    public async Task TwoAvailabilityGroupSubjectsInOneCheck_OpenTwoIncidents_AndOneRecoveryClosesOne(string alert)
    {
        var ct = TestContext.Current.CancellationToken;
        var pagerDuty = new List<string>();
        var rig = Rig.Build(PagerDutyConfig(), pagerDuty);
        var evaluator = new DarlingSelfAlertEvaluator(
            new DarlingSelfAlertTests.Harness().Settings, rig.Deliverer, rig.History, _ => false,
            utcNow: () => rig.Now, notifyAgHealth: () => true, agLagAlertSeconds: () => 300);

        AgDatabaseReading Database(string name, bool bad) => new(
            "AG1", name, "NODE2", alert == "behind" && bad ? 900 : 0, 0, alert == "suspended" && bad,
            alert == "suspended" && bad ? "SUSPEND_FROM_USER" : null);
        DagLinkReading Link(string member, bool bad) => new(
            "dag-one", member, "SECONDARY", alert == "disconnected" && bad ? "DISCONNECTED" : "CONNECTED",
            alert == "unhealthy" && bad ? "NOT_HEALTHY" : "HEALTHY", false);
        Task Sweep(bool firstBad, bool secondBad) => alert switch
        {
            "suspended" or "behind" => evaluator.ApplyAgDatabaseHealthAsync(
                7, Server, new[] { Database("Sales", firstBad), Database("Orders", secondBad) }, ct),
            "lag" => evaluator.ApplyDagLagAsync(
                7, Server,
                new[]
                {
                    new DagLagReading("dag-one", "ag-two", "Sales", firstBad ? 900 : 0, false),
                    new DagLagReading("dag-one", "ag-three", "Sales", secondBad ? 900 : 0, false),
                }, ct),
            "failover" => evaluator.ApplyAgReplicaHealthAsync(
                7, Server,
                new[]
                {
                    new AgReplicaReading("AG1", "NODE1", firstBad ? "SECONDARY" : "PRIMARY", "CONNECTED"),
                    new AgReplicaReading("AG1", "NODE2", firstBad ? "PRIMARY" : "SECONDARY", "CONNECTED"),
                    new AgReplicaReading("AG2", "NODE2", secondBad ? "PRIMARY" : "SECONDARY", "CONNECTED"),
                }, ct),
            _ => evaluator.ApplyDagLinkHealthAsync(
                7, Server,
                new[]
                {
                    new DagLinkReading("dag-one", "ag-primary", "PRIMARY", "CONNECTED", "HEALTHY", true),
                    Link("ag-two", firstBad), Link("ag-three", secondBad),
                }, ct),
        };

        await Sweep(false, false);
        await Sweep(true, true);
        var opened = DedupKeys(pagerDuty, "trigger");
        Assert.Equal(2, opened.Distinct().Count());
        Assert.Empty(DedupKeys(pagerDuty, "resolve"));

        if (alert != "failover")
        {
            await Sweep(false, true);
            Assert.Equal(new[] { opened[0] }, DedupKeys(pagerDuty, "resolve"));
        }
    }

    /// <summary>#14114: one server sends the alert and another judges the group or link when it recovers. The recovery closes the incident
    /// of the server that sent it. The two servers have one display name, so only their ids tell the incidents apart.</summary>
    [Theory]
    [InlineData("suspended")]
    [InlineData("behind")]
    [InlineData("disconnected")]
    [InlineData("unhealthy")]
    [InlineData("lag")]
    public async Task ARecoverySeenByAnotherServer_ClosesTheAlertOfTheServerThatSentIt(string alert)
    {
        var ct = TestContext.Current.CancellationToken;
        var pagerDuty = new List<string>();
        var rig = Rig.Build(PagerDutyConfig(), pagerDuty);
        var evaluator = new DarlingSelfAlertEvaluator(
            new DarlingSelfAlertTests.Harness().Settings, rig.Deliverer, rig.History, _ => false,
            utcNow: () => rig.Now, notifyAgHealth: () => true, agLagAlertSeconds: () => 300);

        Task Sweep(int serverId, bool bad) => alert switch
        {
            "suspended" or "behind" => evaluator.ApplyAgDatabaseHealthAsync(
                serverId, Server,
                new[]
                {
                    new AgDatabaseReading(
                        "AG1", "Sales", "NODE2", alert == "behind" && bad ? 900 : 0, 0, alert == "suspended" && bad,
                        alert == "suspended" && bad ? "SUSPEND_FROM_USER" : null),
                }, ct),
            "lag" => evaluator.ApplyDagLagAsync(
                serverId, Server, new[] { new DagLagReading("dag-one", "ag-two", "Sales", bad ? 900 : 0, false) }, ct),
            _ => evaluator.ApplyDagLinkHealthAsync(
                serverId, Server,
                new[]
                {
                    new DagLinkReading(
                        "dag-one", "ag-two", "SECONDARY", alert == "disconnected" && bad ? "DISCONNECTED" : "CONNECTED",
                        alert == "unhealthy" && bad ? "NOT_HEALTHY" : "HEALTHY", true),
                }, ct),
        };

        await Sweep(7, false);
        await Sweep(7, true);
        var opened = Assert.Single(DedupKeys(pagerDuty, "trigger"));

        rig.Now = rig.Now.AddHours(2);
        await Sweep(8, false);
        Assert.Equal(new[] { opened }, DedupKeys(pagerDuty, "resolve"));

        /* The next alert of the same group or link is the new judge's own. */
        await Sweep(8, true);
        Assert.NotEqual(opened, DedupKeys(pagerDuty, "trigger")[^1]);
    }

    private static DarlingConfig PagerDutyConfig()
    {
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        return config;
    }

    private static AlertEngineTests.Harness SubjectHarness()
    {
        var h = new AlertEngineTests.Harness();
        h.Settings.DatabaseStateEnabled = true;
        h.Settings.ForcePlanFailureEnabled = true;
        return h;
    }

    /// <summary>One engine check, its fires and then its clears passed on to the real deliverer.</summary>
    private static async Task CheckAndDeliverAsync(AlertEngine engine, AlertEngineTests.Harness h, Rig rig)
    {
        var ct = TestContext.Current.CancellationToken;
        var (fires, clears) = (h.Deliverer.Outcomes.Count, h.Resolutions.Count);
        await engine.EvaluateServerAsync(AlertEngineTests.Harness.Snapshot(), ct);
        foreach (var fire in h.Deliverer.Outcomes.Skip(fires).ToList())
        {
            await rig.Deliverer.DeliverAsync(fire, ct);
        }

        foreach (var clear in h.Resolutions.Skip(clears).ToList())
        {
            await rig.Deliverer.DeliverResolutionAsync(clear, cancellationToken: ct);
        }
    }

    private static List<string> DedupKeys(List<string> pagerDuty, string action) =>
        pagerDuty.Select(p => JsonDocument.Parse(p).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == action)
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToList();

    /// <summary>With <c>pagerduty_auto_resolve</c> off, PagerDuty behaves as today: the fire triggers, the clear posts
    /// nothing, whatever the other channels' settings say, and the row stays <c>none</c>.</summary>
    [Fact]
    public async Task WithAutoResolveOff_PagerDutyBehavesAsToday()
    {
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.SlackSendResolutions = true;
        config.Webhooks.TeamsSendResolutions = true;
        config.Webhooks.GenericSendResolutions = true;
        var rig = Rig.Build(config, pagerDuty);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(pagerDuty);
        Assert.Equal("trigger", JsonDocument.Parse(pagerDuty[0]).RootElement.GetProperty("event_action").GetString());
        Assert.Equal(AlertDelivery.ChannelNotApplicable, rig.History.Records[^1].NotificationType);
    }

    /// <summary>The clear reaches each destination once per episode: a second clear with no fire between sends nothing.</summary>
    [Fact]
    public async Task ASecondClearWithNoFireBetween_SendsNothing()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var rig = Rig.Build(config);

        await rig.FireAsync();
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        Assert.Equal(AlertDelivery.ChannelNotApplicable, rig.History.Records[^1].NotificationType);
    }

    /// <summary>#6928: a clear goes to the channels the fire reached, not to wherever the severity filter would send it now. The fire
    /// was Critical and went to the Critical-only route's endpoint. The routes' filters are then swapped (the other endpoint's route has the lower id, so a re-match at the clear would pick it), and the clear still goes to
    /// that endpoint and never to the other.</summary>
    [Fact]
    public async Task AClear_GoesToTheChannelTheFireReached_WhateverTheSeverityFiltersSayAtTheClear()
    {
        using var criticalEndpoint = new CapturingWebhookEndpoint();
        using var warningEndpoint = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = true;
        NotificationRoute[] RoutesWith(string first, string second) => new[]
        {
            new NotificationRoute(2, Metric, "", criticalEndpoint.Url, "", "", "", true) { Severities = first },
            new NotificationRoute(1, Metric, "", warningEndpoint.Url, "", "", "", true) { Severities = second },
        };
        config.NotificationRoutes = RoutesWith("critical", "warning");
        var rig = Rig.Build(config);

        await rig.Deliverer.DeliverAsync(Fire() with { Severity = AlertSeverityLevel.Critical }, TestContext.Current.CancellationToken);
        Assert.Single(criticalEndpoint.Bodies);
        Assert.Empty(warningEndpoint.Bodies);

        config.NotificationRoutes = RoutesWith("warning", "critical");
        await rig.Deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, criticalEndpoint.Bodies.Count);
        Assert.Empty(warningEndpoint.Bodies);
    }

    /// <summary>#14641: with one alert per event, a rule for one database mutes that event only. The clear follows the event
    /// that went out, and the rule does not stop it.</summary>
    [Fact]
    public async Task PerEvent_ARuleForOneDatabase_MutesThatEventOnly_AndTheClearFollowsTheOther()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { DatabasePattern = "SalesA" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches);

        await rig.Deliverer.DeliverAsync(TwoDatabases(), TestContext.Current.CancellationToken);

        Assert.Equal(2, rig.History.Records.Count);
        var muted = Assert.Single(rig.History.Records, r => r.Muted);
        Assert.Equal(AlertDelivery.ChannelMuted, muted.NotificationType);
        Assert.Contains("SalesA", muted.DetailText, StringComparison.Ordinal);
        var page = Assert.Single(slack.Bodies);
        Assert.Contains("SalesB", page, StringComparison.Ordinal);
        Assert.DoesNotContain("SalesA", page, StringComparison.Ordinal);

        await rig.Deliverer.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, QueryMetric, "Long-Running Queries Cleared", $"{Server}: no long-running queries"),
            cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        Assert.False(rig.History.Records[^1].Muted);
    }

    [Fact]
    public async Task PerEvent_ARuleForEachDatabase_SendsNothing_AndRecordsTwoMutedRows()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rules = new[] { new MuteRule { DatabasePattern = "SalesA" }, new MuteRule { DatabasePattern = "SalesB" } };
        var rig = Rig.Build(
            TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: context => rules.Any(r => r.Matches(context)));

        var report = await rig.Deliverer.DeliverAndReportAsync(TwoDatabases(), TestContext.Current.CancellationToken);

        Assert.Empty(slack.Bodies);
        Assert.Equal(2, rig.History.Records.Count);
        Assert.All(rig.History.Records, r => Assert.True(r.Muted));
        AssertReachedNobody(report);
    }

    [Fact]
    public async Task PerEvent_ADigestRuleForOneDatabase_HoldsThatEventOnly()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { Action = MuteRuleActions.Digest, DatabasePattern = "SalesA" };
        var rig = Rig.Build(
            TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches,
            digestReason: context => rule.MatchesDigestAt(context, FiredAt) ? rule.DigestHoldReason() : null);

        await rig.Deliverer.DeliverAsync(TwoDatabases(), TestContext.Current.CancellationToken);

        Assert.Equal(2, rig.History.Records.Count);
        var held = Assert.Single(rig.History.Records, r => r.NotificationType == AlertDelivery.ChannelDigest);
        Assert.Contains("SalesA", held.DetailText, StringComparison.Ordinal);
        Assert.False(held.Muted);
        Assert.Contains("SalesB", Assert.Single(slack.Bodies), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Summary_ARuleForOneDatabase_StillSendsOneMessageWithBoth()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { DatabasePattern = "SalesA" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.Summary), isMuted: rule.Matches);

        await rig.Deliverer.DeliverAsync(TwoDatabases(), TestContext.Current.CancellationToken);

        var page = Assert.Single(slack.Bodies);
        Assert.Contains("SalesA", page, StringComparison.Ordinal);
        Assert.Contains("SalesB", page, StringComparison.Ordinal);
        Assert.False(Assert.Single(rig.History.Records).Muted);
    }

    /// <summary>#14641: blocked sessions on one object share a message, and it is judged on all of them.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PerEvent_BlockedSessionsOnOneObject_AreMutedOnlyWhenTheRuleCoversEachOne(bool bothCovered)
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { QueryTextPattern = "purge" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches);

        await rig.Deliverer.DeliverAsync(
            BlockedByPurge(bothCovered ? "DELETE dbo.Orders /* purge 2 */" : "UPDATE dbo.Orders SET Paid = 1"), TestContext.Current.CancellationToken);

        var record = Assert.Single(rig.History.Records);
        Assert.Equal(bothCovered, record.Muted);
        Assert.Equal(bothCovered ? 0 : 1, slack.Bodies.Count);
        /* The statement of the second session decides the page and is on no surface. */
        Assert.DoesNotContain("SET Paid", record.DetailText + record.ContextJson + string.Concat(slack.Bodies), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PerEvent_ARuleForAWaitOrForTheEndOfALongStatement_MutesItsQueryOnly(bool byWait)
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = byWait ? new MuteRule { WaitTypePattern = "BACKUPIO" } : new MuteRule { QueryTextPattern = "nightly_report" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches);

        await rig.Deliverer.DeliverAsync(LongQueries(
            LongQuery(71, "SalesA", "SELECT " + new string('x', 400) + " /* nightly_report */", "BACKUPIO"),
            LongQuery(72, "SalesB", wait: "LCK_M_X")), TestContext.Current.CancellationToken);

        Assert.Contains("SalesA", Assert.Single(rig.History.Records, r => r.Muted).DetailText, StringComparison.Ordinal);
        Assert.Contains("SalesB", Assert.Single(slack.Bodies), StringComparison.Ordinal);
    }

    /// <summary>#14641: the card shows three sessions. A fourth that no rule covers is sent by itself, without the muted ones.</summary>
    [Fact]
    public async Task PerEvent_AnUncoveredSessionThatNoMessageShows_IsSentByItself()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { DatabasePattern = "SalesA" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches);

        await rig.Deliverer.DeliverAsync(
            LongQueries(LongQuery(71, "SalesA"), LongQuery(72, "SalesA"), LongQuery(73, "SalesA"), LongQuery(74, "SalesB")), TestContext.Current.CancellationToken);

        var page = Assert.Single(slack.Bodies);
        Assert.Contains("SalesB", page, StringComparison.Ordinal);
        Assert.DoesNotContain("SalesA", page, StringComparison.Ordinal);
        Assert.Equal(new[] { true, true, true, false }, rig.History.Records.Select(r => r.Muted));
        Assert.Contains("Database: SalesB", rig.History.Records[^1].DetailText, StringComparison.Ordinal);
    }

    /// <summary>#14641: deadlocks on the same objects share a message. Each PostgreSQL deadlock report has its own.</summary>
    [Fact]
    public async Task PerEvent_Deadlocks_AreJudgedOnEveryVictim()
    {
        using var slack = new CapturingWebhookEndpoint();
        var rule = new MuteRule { QueryTextPattern = "purge" };
        var rig = Rig.Build(TwoEventConfig(slack, AlertNotificationMode.PerEvent), isMuted: rule.Matches);
        const string graph = "<deadlock><victim-list><victimProcess id=\"p1\"/></victim-list><process-list>"
            + "<process id=\"p1\" spid=\"61\" currentdbname=\"SalesA\"/></process-list><resource-list>"
            + "<keylock objectname=\"SalesA.dbo.Orders\" indexname=\"IX\"/></resource-list></deadlock>";
        var deadlocks = new[] { "DELETE dbo.Orders /* purge */", "UPDATE dbo.Orders SET Paid = 1" }
            .Select(s => new DeadlockAlertRow { VictimProcessId = "p1", VictimSqlText = s, DeadlockGraphXml = graph }).ToList();

        await rig.Deliverer.DeliverAsync(
            EventOutcome("Deadlocks Detected", AlertContextBuilders.BuildDeadlockContext(Server, deadlocks, Array.Empty<string>())!),
            TestContext.Current.CancellationToken);

        Assert.False(Assert.Single(rig.History.Records).Muted);

        await rig.Deliverer.DeliverAsync(
            EventOutcome("PostgreSQL Deadlock", new AlertContext
            {
                Incidents = new[] { "DELETE FROM orders /* purge */", "UPDATE orders SET paid = true" }
                    .Select((s, i) => DarlingWorker.BuildPgDeadlockIncident(new DarlingPgDeadlockReader.PgDeadlockRow(
                        FiredAt, 3301 + i, 2, $"hash{i}", null, null, s, 1))).ToList(),
            }),
            TestContext.Current.CancellationToken);

        Assert.Equal(new[] { false, true, false }, rig.History.Records.Select(r => r.Muted));
        Assert.Equal(2, slack.Bodies.Count);
    }

    private static void AssertReachedNobody(AlertDelivery? report)
    {
        Assert.NotNull(report);
        Assert.False(report.ReachedSomebody);
        Assert.False(FailedSendBackoff.EveryChannelFailed(report));
        Assert.False(FailedSendBackoff.HeldByCooldown(report));
    }

    private static AlertOutcome BlockedByPurge(string secondStatement) => EventOutcome("Blocking Detected",
        AlertContextBuilders.BuildBlockingContext(Server, new List<BlockedProcessAlertRow>
        {
            BlockedRow(61, "DELETE dbo.Orders /* purge */"), BlockedRow(62, secondStatement),
        }, Array.Empty<string>())!);

    private static BlockedProcessAlertRow BlockedRow(int spid, string statement) => new()
    {
        EventTime = new DateTime(2026, 7, 1, 11, 55, 0), DatabaseName = "SalesA", BlockedSpid = spid, BlockingSpid = 90, WaitTimeMs = 20000,
        LockMode = "X", BlockedSqlText = statement, BlockingSqlText = "BEGIN TRAN", ContentiousObject = "SalesA.dbo.Orders",
        Source = BlockedProcessAlertRow.XeReportSource,
    };

    private static AlertOutcome LongQueries(params LongRunningQueryInfo[] queries) =>
        EventOutcome("Long-Running Query", AlertContextBuilders.BuildLongRunningQueryContext(Server, queries.ToList())!);

    private static LongRunningQueryInfo LongQuery(int session, string database, string text = "SELECT 1", string? wait = null) => new()
    {
        SessionId = session, DatabaseName = database, QueryText = text, WaitType = wait, ElapsedSeconds = 2700, QueryHash = $"0x{session:X16}",
    };

    private static AlertOutcome EventOutcome(string metric, AlertContext context) =>
        new(ServerKey, Server, metric, "2", "1", context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: 2, NumericThresholdValue: 1, Muted: false, Severity: null);

    private const string QueryMetric = "Long-Running Query";

    private static DarlingConfig TwoEventConfig(CapturingWebhookEndpoint slack, AlertNotificationMode mode)
    {
        var config = new DarlingConfig();
        config.Alerts.DeliveryMode = mode;
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        return config;
    }

    private static AlertOutcome TwoDatabases()
    {
        var context = AlertContextBuilders.BuildLongRunningQueryContext(Server, new List<LongRunningQueryInfo>
        {
            new() { SessionId = 71, DatabaseName = "SalesA", QueryText = "SELECT 1", ElapsedSeconds = 2700, QueryHash = "0x1111111111111111" },
            new() { SessionId = 72, DatabaseName = "SalesB", QueryText = "SELECT 2", ElapsedSeconds = 2400, QueryHash = "0x2222222222222222" },
        })!;
        return new(ServerKey, Server, QueryMetric, "2 queries, longest 45m", "30m", context, AlertContextBuilders.ContextToDetailText(context),
            NumericCurrentValue: 45, NumericThresholdValue: 30, Muted: false, Severity: null);
    }

    private static AlertOutcome Fire() =>
        new(ServerKey, Server, Metric, "97%", "90%", Context: null, DetailText: null,
            NumericCurrentValue: 97, NumericThresholdValue: 90, Muted: false, Severity: null);

    private static void ConfigureSmtp(DarlingConfig config, CapturingSmtpEndpoint smtp)
    {
        config.Smtp.Host = "127.0.0.1";
        config.Smtp.Port = smtp.Port;
        config.Smtp.UseSsl = false;
        config.Smtp.From = "monitor@example.invalid";
        config.Smtp.To = "operator@example.invalid";
    }

    private sealed class Rig
    {
        public required DarlingAlertDeliverer Deliverer { get; init; }

        public required CapturingHistoryStore History { get; init; }

        public DateTime Now { get; set; } = FiredAt;

        public Task FireAsync() => Deliverer.DeliverAsync(Fire(), TestContext.Current.CancellationToken);

        public static Rig Build(DarlingConfig config, List<string>? pagerDuty = null, Func<AlertMuteContext, bool>? isMuted = null,
            Func<AlertMuteContext, string?>? digestReason = null)
        {
            var settings = new DarlingAlertSettings(config);
            var history = new CapturingHistoryStore();
            var webhooks = new WebhookAlertService(
                settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, history);
            webhooks.PostPagerDutyAsyncOverride = (_, payload) =>
            {
                pagerDuty?.Add(payload);
                return Task.FromResult<string?>(null);
            };
            Rig? rig = null;
            var deliverer = new DarlingAlertDeliverer(
                settings, history, webhooks, NullLogger.Instance, isAlertMuted: isMuted, utcNow: () => rig?.Now ?? FiredAt,
                digestWindowReason: digestReason);
            rig = new Rig { Deliverer = deliverer, History = history };
            return rig;
        }
    }
}
