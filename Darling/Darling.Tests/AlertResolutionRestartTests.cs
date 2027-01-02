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
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5825 L3: a clear handled after a service restart (a NEW deliverer over the same history) still goes where its fire
/// went, a route deleted since the fire sends nothing and says why, a mute rule scoped to the fire's database stops the
/// clear, and every channel's resolution carries the facts. Driven through <see cref="DarlingAlertDeliverer"/> against
/// loopback endpoints, over a history store that answers <see cref="IDeliveredFireReader"/> from the rows it was given.
/// </summary>
public sealed class AlertResolutionRestartTests
{
    private const string ServerKey = "7";
    private const string Server = "SQL01";
    private const string Metric = "High CPU";

    private static readonly DateTime FiredAt = new(2026, 10, 15, 12, 0, 0, DateTimeKind.Utc);

    private static AlertResolution CpuResolution() =>
        new(ServerKey, Server, Metric, "CPU Resolved", $"{Server}: Total CPU back to 12%");

    private static AlertOutcome Fire(string? detailText = null) =>
        new(ServerKey, Server, Metric, "97%", "90%", Context: null, DetailText: detailText,
            NumericCurrentValue: 97, NumericThresholdValue: 90, Muted: false, Severity: null);

    /// <summary>The fire goes out on one deliverer; the clear is handled by a new one (a restart) that never saw it. The
    /// clear still reaches Slack, with the fire's time and value, and a second clear sends nothing.</summary>
    [Fact]
    public async Task AClearAfterARestart_GoesToTheDestinationTheFireReached()
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var store = new HistoryBackedStore();

        await Build(config, store).DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddMinutes(1);
        var restarted = Build(config, store);
        await restarted.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, slack.Bodies.Count);
        Assert.Contains("CPU Resolved", slack.Bodies[1], StringComparison.Ordinal);
        Assert.Contains("Fired: 2026-10-15 12:00:00 UTC", slack.Bodies[1], StringComparison.Ordinal);
        Assert.Contains("Lasted: 1m 0s", slack.Bodies[1], StringComparison.Ordinal);
        Assert.Contains("Last value: 97", slack.Bodies[1], StringComparison.Ordinal);
        var row = store.Records[^1];
        Assert.Equal("sent", row.ResolutionOutcome);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.NotNull(row.ResolutionSentAtUtc);

        /* The resolution row closes the episode: a second clear after another restart finds no open fire. */
        await Build(config, store).DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(2, slack.Bodies.Count);
        Assert.Null(store.Records[^1].ResolutionOutcome);
    }

    /// <summary>#13544: a fire stored by a version with no subject opened a server-wide incident. The first clear after the upgrade
    /// resolves it, also when the alert fired again under its own key in between.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AClearAfterAnUpgrade_ResolvesTheServerWideIncident(bool firedAgain)
    {
        var ct = TestContext.Current.CancellationToken;
        const string metric = "Database State";
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        var store = new HistoryBackedStore();
        var pagerDuty = new List<string>();
        AlertOutcome StateFire(AlertContext? context, string? subject) => new(
            ServerKey, Server, metric, "Sales: SUSPECT", "ONLINE", context, DetailText: null,
            NumericCurrentValue: 0, NumericThresholdValue: 0, Muted: false, Severity: AlertSeverityLevel.Critical)
        {
            Subject = subject,
        };
        List<string> Keys(string action) => pagerDuty.Select(p => JsonDocument.Parse(p).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == action)
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToList();

        await Build(config, store, pagerDuty: pagerDuty).DeliverAsync(StateFire(null, null), ct);
        store.Now = FiredAt.AddMinutes(1);
        var upgraded = Build(config, store, pagerDuty: pagerDuty);
        store.Now = FiredAt.AddMinutes(2);
        if (firedAgain)
        {
            await upgraded.DeliverAsync(
                StateFire(new AlertContext { Incidents = new List<AlertIncident> { new("own-key", Array.Empty<string>()) } }, "Sales"), ct);
        }

        await upgraded.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, metric, "Database State Resolved", "Sales is back", "Sales"), cancellationToken: ct);

        var opened = Keys("trigger");
        Assert.Equal(firedAgain ? 2 : 1, opened.Count);
        Assert.Equal(opened.Order(), Keys("resolve").Order());
    }

    /// <summary>The fire went out through a route that is deleted before the clear: nothing is sent, and the row says
    /// which channel lost its route.</summary>
    [Fact]
    public async Task AClearAfterARestart_WhoseRouteWasDeleted_SendsNothing_AndTheRowSaysWhy()
    {
        using var routed = new CapturingWebhookEndpoint();
        var before = new DarlingConfig();
        before.Webhooks.SlackSendResolutions = true;
        before.NotificationRoutes = new[] { new NotificationRoute(1, Metric, "", routed.Url, "", "", "", true) };
        var after = new DarlingConfig();
        after.Webhooks.SlackSendResolutions = true;
        var store = new HistoryBackedStore();

        await Build(before, store).DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddMinutes(5);
        await Build(after, store).DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(routed.Bodies);
        var row = store.Records[^1];
        Assert.Equal("route deleted or disabled: Slack", row.ResolutionOutcome);
        Assert.Equal(NotificationRouter.SlackChannel, row.ResolutionChannels);
        Assert.Null(row.ResolutionSentAtUtc);
        Assert.False(row.AlertSent);
    }

    /// <summary>A mute rule scoped to the fire's database stops the clear, from memory and after a restart alike; a rule on
    /// another database does not.</summary>
    [Theory]
    [InlineData(false, "Sales", 1)]
    [InlineData(true, "Sales", 1)]
    [InlineData(false, "Other", 2)]
    [InlineData(true, "Other", 2)]
    public async Task ADatabaseScopedMuteRule_MatchesTheClear_AsItMatchesTheFire(bool restart, string mutedDatabase, int slackPosts)
    {
        using var slack = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackUrl = slack.Url;
        config.Webhooks.SlackSendResolutions = true;
        var store = new HistoryBackedStore();
        var muteOn = false;
        bool IsMuted(AlertMuteContext context) =>
            muteOn && context.MetricName == Metric && string.Equals(context.DatabaseName, mutedDatabase, StringComparison.Ordinal);

        var first = Build(config, store, IsMuted);
        await first.DeliverAsync(Fire("CPU is high.\n  Database: Sales"), TestContext.Current.CancellationToken);
        muteOn = true;
        var clearing = restart ? Build(config, store, IsMuted) : first;
        await clearing.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(slackPosts, slack.Bodies.Count);
        Assert.Equal(slackPosts == 1 ? "muted" : "sent", store.Records[^1].ResolutionOutcome);
    }

    /// <summary>Each channel's resolution says which alert cleared, when it fired and cleared, how long it lasted, its last
    /// value and the fire's triage link, and carries no empty threshold row.</summary>
    [Theory]
    [InlineData(NotificationRouter.SlackChannel)]
    [InlineData(NotificationRouter.TeamsChannel)]
    [InlineData(NotificationRouter.GenericChannel)]
    [InlineData(NotificationRouter.EmailChannel)]
    public async Task EachChannelsResolution_CarriesTheFacts(string channel)
    {
        using var webhook = new CapturingWebhookEndpoint();
        using var smtp = new CapturingSmtpEndpoint();
        var config = new DarlingConfig();
        config.Web.Enabled = true;
        config.Web.PublicBaseUrl = "https://monitor.example.invalid";
        switch (channel)
        {
            case NotificationRouter.SlackChannel:
                config.Webhooks.SlackUrl = webhook.Url;
                config.Webhooks.SlackSendResolutions = true;
                break;
            case NotificationRouter.TeamsChannel:
                config.Webhooks.TeamsUrl = webhook.Url;
                config.Webhooks.TeamsSendResolutions = true;
                break;
            case NotificationRouter.GenericChannel:
                config.Webhooks.GenericUrl = webhook.Url;
                config.Webhooks.GenericSendResolutions = true;
                break;
            default:
                config.Smtp.Host = "127.0.0.1";
                config.Smtp.Port = smtp.Port;
                config.Smtp.UseSsl = false;
                config.Smtp.From = "monitor@example.invalid";
                config.Smtp.To = "operator@example.invalid";
                config.Smtp.SendResolutions = true;
                break;
        }

        var store = new HistoryBackedStore();
        var deliverer = Build(config, store);
        await deliverer.DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddMinutes(61);
        await deliverer.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        var sent = channel == NotificationRouter.EmailChannel ? smtp.Messages : webhook.Bodies;
        Assert.Equal(2, sent.Count);
        var clear = sent[1];
        Assert.Equal("sent", store.Records[^1].ResolutionOutcome);
        Assert.Contains("CPU Resolved", clear, StringComparison.Ordinal);
        Assert.Contains(Server, clear, StringComparison.Ordinal);
        Assert.Contains(Metric, clear, StringComparison.Ordinal);
        Assert.Contains("2026-10-15 12:00:00", clear, StringComparison.Ordinal);
        Assert.Contains("2026-10-15 13:01:00", clear, StringComparison.Ordinal);
        Assert.Contains("1h 1m", clear, StringComparison.Ordinal);
        Assert.Contains("97%", clear, StringComparison.Ordinal);
        /* The generic webhook's default template carries no triage link for a fire either; {{triage_url}} is there for a
           template that wants it. */
        if (channel != NotificationRouter.GenericChannel)
        {
            Assert.Contains("monitor.example.invalid", clear, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("Threshold", clear, StringComparison.Ordinal);
        if (channel == NotificationRouter.EmailChannel)
        {
            Assert.DoesNotContain("Current Value", clear, StringComparison.Ordinal);
            Assert.DoesNotContain("cooldown", clear, StringComparison.Ordinal);
        }
    }

    private static AlertOutcome KeyedFire(string key) => Fire() with
    {
        Context = new AlertContext { Incidents = new List<AlertIncident> { new(key, new[] { key }) } },
    };

    /// <summary>#13586: the alert fires before and after a restart under two incident keys. The clear closes both, and closes
    /// the one memory holds when the store cannot be read. A close that fails does not stop the next key's close.</summary>
    [Theory]
    [InlineData(false, 200, new[] { "before", "after" })]
    [InlineData(true, 200, new[] { "after" })]
    [InlineData(false, 400, new[] { "before", "after" })]
    public async Task AClear_ClosesTheKeysFiredOnBothSidesOfARestart(bool failRead, int firstCloseStatus, string[] expected)
    {
        using var generic = new CapturingWebhookEndpoint(statusSequence: new[] { 200, 200, firstCloseStatus, 200 });
        var config = new DarlingConfig();
        config.Webhooks.GenericUrl = generic.Url;
        config.Webhooks.GenericSendResolutions = true;
        config.Webhooks.GenericBodyTemplate = "{\"status\":\"{{status}}\",\"key\":\"{{dedup_key}}\"}";
        var store = new HistoryBackedStore();

        await Build(config, store).DeliverAsync(KeyedFire("before"), TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddMinutes(1);
        var restarted = Build(config, store);
        store.Now = FiredAt.AddMinutes(2);
        await restarted.DeliverAsync(KeyedFire("after"), TestContext.Current.CancellationToken);
        Assert.Equal(2, generic.Bodies.Count);
        store.FailReads = failRead;
        await restarted.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        var closed = generic.Bodies.Select(b => System.Text.Json.JsonDocument.Parse(b).RootElement)
            .Where(e => e.GetProperty("status").GetString() == "resolved")
            .Select(e => e.GetProperty("key").GetString()!);
        Assert.Equal(expected.Order(), closed.Order());
        Assert.Equal(
            firstCloseStatus == 200 ? "sent" : $"failed: {NotificationRouter.GenericChannel}", store.Records[^1].ResolutionOutcome);
    }

    /// <summary>One query running in two databases has one dedup key. Both databases were paged, so a rule for the second one
    /// leaves the clear, also when the service restarted in between.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARuleForTheSecondDatabaseOfOneQuery_LeavesTheClearOfTheFirst(bool restart)
    {
        var ct = TestContext.Current.CancellationToken;
        const string metric = "Long-Running Query";
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        config.Alerts.DeliveryMode = AlertNotificationMode.PerEvent;
        MuteRule? rule = null;
        int Sent(string action) => pagerDuty.Count(p => JsonDocument.Parse(p).RootElement.GetProperty("event_action").GetString() == action);
        bool Muted(AlertMuteContext context) => rule?.MatchesAt(context, FiredAt) == true;
        var store = new HistoryBackedStore();
        var deliverer = Build(config, store, Muted, pagerDuty);
        foreach (var database in new[] { "Sales", "Payroll" })
        {
            /* The channel's cooldown runs on the real clock, so the second page goes out past it. */
            var context = new AlertContext
            {
                EscalationBypassesCooldown = true,
                Incidents = AlertContextBuilders.LongRunningQueryIncidents(Server, new[]
                {
                    new LongRunningQueryInfo { DatabaseName = database, QueryHash = "0x00000000000000AB", QueryText = "SELECT 1" },
                }).ToList(),
            };
            await deliverer.DeliverAsync(new AlertOutcome(
                ServerKey, Server, metric, "60m", "30m", context, DetailText: null,
                NumericCurrentValue: 60, NumericThresholdValue: 30, Muted: false, Severity: null), ct);
            store.Now = store.Now.AddHours(1);
        }

        Assert.Equal(2, Sent("trigger"));
        rule = new MuteRule { ServerName = Server, MetricName = metric, DatabasePattern = "Payroll" };
        var clearing = restart ? Build(config, store, Muted, pagerDuty) : deliverer;
        await clearing.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, metric, "Long-Running Queries Cleared", "below the threshold"), cancellationToken: ct);

        Assert.Equal(1, Sent("resolve"));
        Assert.Equal("sent", store.Records[^1].ResolutionOutcome);
    }

    /// <summary>#14637: two deadlock reports were paged on their own. A rule for the statement of the last one leaves the clear of
    /// the first, also when the service restarted in between.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARuleForTheLastDeadlocksVictim_LeavesTheClearOfTheFirst(bool restart)
    {
        var ct = TestContext.Current.CancellationToken;
        const string metric = "Deadlocks Detected";
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        config.Alerts.DeliveryMode = AlertNotificationMode.PerEvent;
        MuteRule? rule = null;
        List<string> Keys(string action) => pagerDuty.Select(p => JsonDocument.Parse(p).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == action)
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToList();
        bool Muted(AlertMuteContext context) => rule?.MatchesAt(context, FiredAt) == true;
        var store = new HistoryBackedStore();
        var deliverer = Build(config, store, Muted, pagerDuty);
        var context = new AlertContext
        {
            Incidents = new[] { ("H1", "UPDATE stock SET qty = ?"), ("H2", "UPDATE orders SET qty = ?") }
                .Select(r => DarlingWorker.BuildPgDeadlockIncident(new(FiredAt, 3101, 2, r.Item1, null, null, r.Item2, 1))).ToList(),
        };
        await deliverer.DeliverAsync(new AlertOutcome(
            ServerKey, Server, metric, "2", "1", context, DetailText: null,
            NumericCurrentValue: 2, NumericThresholdValue: 1, Muted: false, Severity: null), ct);
        store.Now = store.Now.AddHours(1);

        Assert.Equal(2, Keys("trigger").Count);
        rule = new MuteRule { ServerName = Server, MetricName = metric, QueryTextPattern = "UPDATE orders SET qty = ?" };
        var clearing = restart ? Build(config, store, Muted, pagerDuty) : deliverer;
        await clearing.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, metric, "Deadlocks Cleared", "no new deadlocks"), cancellationToken: ct);

        Assert.Equal(Keys("trigger").Order(), Keys("resolve").Order());
        Assert.Equal("sent", store.Records[^1].ResolutionOutcome);
    }

    /// <summary>Per-event mode pages each database on its own and one clear closes them all. A rule switched on after the fire stops
    /// that clear only when it covers every database that was paged, also when the service restarted in between.</summary>
    [Theory]
    [InlineData("Payroll", false, false)]
    [InlineData("Payroll", true, false)]
    [InlineData(null, false, true)]
    [InlineData(null, true, true)]
    public async Task ARuleForOnePagedDatabase_LeavesTheClearOfTheOthers(string? ruleDatabase, bool restart, bool muted)
    {
        var ct = TestContext.Current.CancellationToken;
        const string metric = "Version Store (PVS)";
        var pagerDuty = new List<string>();
        var config = new DarlingConfig();
        config.Webhooks.PagerDutyRoutingKey = "rk-test";
        config.Webhooks.PagerDutyAutoResolve = true;
        config.Alerts.DeliveryMode = AlertNotificationMode.PerEvent;
        MuteRule? rule = null;
        List<string> Keys(string action) => pagerDuty.Select(p => JsonDocument.Parse(p).RootElement)
            .Where(e => e.GetProperty("event_action").GetString() == action)
            .Select(e => e.GetProperty("dedup_key").GetString()!).ToList();
        bool Muted(AlertMuteContext context) => rule?.MatchesAt(context, FiredAt) == true;
        var store = new HistoryBackedStore();
        var deliverer = Build(config, store, Muted, pagerDuty);
        var context = new AlertContext
        {
            Incidents = AlertContextBuilders.PvsPressureIncidents(Server, new[]
            {
                new PvsPressureInfo { DatabaseName = "Sales" }, new PvsPressureInfo { DatabaseName = "Payroll" },
            }).ToList(),
        };
        await deliverer.DeliverAsync(new AlertOutcome(
            ServerKey, Server, metric, "60%", "40%", context, DetailText: null,
            NumericCurrentValue: 60, NumericThresholdValue: 40, Muted: false, Severity: null), ct);
        Assert.Equal(2, Keys("trigger").Distinct().Count());

        rule = new MuteRule { ServerName = Server, MetricName = metric, DatabasePattern = ruleDatabase };
        store.Now = FiredAt.AddMinutes(1);
        var clearing = restart ? Build(config, store, Muted, pagerDuty) : deliverer;
        await clearing.DeliverResolutionAsync(
            new AlertResolution(ServerKey, Server, metric, "Version Store (PVS) Cleared", "below the threshold"), cancellationToken: ct);

        Assert.Equal(muted ? 0 : 2, Keys("resolve").Count);
        Assert.Equal(muted ? "muted" : "sent", store.Records[^1].ResolutionOutcome);
    }

    /// <summary>#13586: the fires before and after a restart went to two routes. Each gets one clear. Its time and duration come
    /// from the fire since the restart, because the earlier one can belong to an episode that ended while the service was down.</summary>
    [Fact]
    public async Task AClear_GoesToTheDestinationsFiredOnBothSidesOfARestart()
    {
        using var first = new CapturingWebhookEndpoint();
        using var second = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = true;
        config.NotificationRoutes = new[] { new NotificationRoute(1, Metric, "", first.Url, "", "", "", true) };
        var store = new HistoryBackedStore();

        await Build(config, store).DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        config.NotificationRoutes = new[]
        {
            new NotificationRoute(1, "Blocking Detected", "", first.Url, "", "", "", true),
            new NotificationRoute(2, Metric, "", second.Url, "", "", "", true),
        };
        store.Now = FiredAt.AddMinutes(1);
        var restarted = Build(config, store);
        store.Now = FiredAt.AddDays(3);
        await restarted.DeliverAsync(Fire() with { CurrentValue = "91%" }, TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddDays(3).AddMinutes(10);
        await restarted.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(2, first.Bodies.Count);
        Assert.Equal(2, second.Bodies.Count);
        foreach (var clear in new[] { first.Bodies[1], second.Bodies[1] })
        {
            Assert.Contains("Fired: 2026-10-18 12:00:00 UTC", clear, StringComparison.Ordinal);
            Assert.Contains("Lasted: 10m 0s", clear, StringComparison.Ordinal);
            Assert.Contains("91%", clear, StringComparison.Ordinal);
        }
    }

    /// <summary>#13586: the route's address changes after the fire that followed the restart. The clear goes once, to the address
    /// that fire reached, and never to the new one, which no fire reached.</summary>
    [Fact]
    public async Task AClear_KeepsTheAddressTheFireReached_WhenTheRouteChangedAfterIt()
    {
        using var reached = new CapturingWebhookEndpoint();
        using var changed = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = true;
        config.NotificationRoutes = new[] { new NotificationRoute(1, Metric, "", reached.Url, "", "", "", true) };
        var store = new HistoryBackedStore();

        await Build(config, store).DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        store.Now = FiredAt.AddMinutes(1);
        var restarted = Build(config, store);
        store.Now = FiredAt.AddMinutes(2);
        await restarted.DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        config.NotificationRoutes = new[] { new NotificationRoute(1, Metric, "", changed.Url, "", "", "", true) };
        await restarted.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(3, reached.Bodies.Count);
        Assert.Empty(changed.Bodies);
    }

    /// <summary>#13586: the fire before the restart went through a Slack route that is gone, the one after it to the generic
    /// webhook. The clear reaches the webhook, and its row still names Slack as owed.</summary>
    [Fact]
    public async Task AClear_StillReportsTheDeletedRoute_WhenALaterFireWentElsewhere()
    {
        using var slack = new CapturingWebhookEndpoint();
        using var generic = new CapturingWebhookEndpoint();
        var config = new DarlingConfig();
        config.Webhooks.SlackSendResolutions = true;
        config.Webhooks.GenericSendResolutions = true;
        config.NotificationRoutes = new[] { new NotificationRoute(1, Metric, "", slack.Url, "", "", "", true) };
        var store = new HistoryBackedStore();

        await Build(config, store).DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        config.NotificationRoutes = new[] { new NotificationRoute(2, Metric, "", "", generic.Url, "", "", true) };
        store.Now = FiredAt.AddMinutes(1);
        var restarted = Build(config, store);
        store.Now = FiredAt.AddMinutes(2);
        await restarted.DeliverAsync(Fire(), TestContext.Current.CancellationToken);
        await restarted.DeliverResolutionAsync(CpuResolution(), cancellationToken: TestContext.Current.CancellationToken);

        Assert.Single(slack.Bodies);
        Assert.Equal(2, generic.Bodies.Count);
        Assert.Equal(
            $"{NotificationRouter.SlackChannel},{NotificationRouter.GenericChannel}", store.Records[^1].ResolutionChannels);
    }

    private static BlockedProcessAlertRow Wait(int blocked, int blocker, string blockingSql, string database = "Sales") => new()
    {
        EventTime = FiredAt.AddMinutes(-5),
        DatabaseName = database,
        BlockedSpid = blocked,
        BlockingSpid = blocker,
        WaitTimeMs = 20000,
        LockMode = "X",
        BlockedSqlText = "SELECT 1",
        BlockingSqlText = blockingSql,
        ContentiousObject = database + ".dbo.Orders",
        Source = BlockedProcessAlertRow.XeReportSource,
    };

    private static DeadlockAlertRow Deadlock(string victimSql, bool withObjects = true)
    {
        var row = AlertEngineTests.DeadlockRow("Sales");
        row.VictimSqlText = victimSql;
        if (!withObjects)
        {
            row.DeadlockGraphXml = "";
        }

        return row;
    }

    /// <summary>#14663: a query rule added after the page stops the clear only when it covers every wait or deadlock that the
    /// alert was judged on. A card that shows one sample of several does not prove that, so the clear is sent.</summary>
    [Theory]
    [InlineData("one wait", true)]
    [InlineData("two waits", false)]
    [InlineData("two waits, rule on the metric", true)]
    [InlineData("two waits, rule on the database", true)]
    [InlineData("two incidents, rule on one database", false)]
    [InlineData("two incidents, one with two waits", false)]
    [InlineData("one wait, two blockers", false)]
    [InlineData("one deadlock", true)]
    [InlineData("two deadlocks", false)]
    [InlineData("four deadlocks without objects", false)]
    public async Task AQueryRuleAddedAfterThePage_StopsTheClearOnlyWhenItCoversEveryEvent(string alert, bool muted)
    {
        const string shown = "ALTER INDEX ALL REBUILD";
        const string other = "DELETE Orders";
        BlockedProcessAlertRow[] waits = alert switch
        {
            "one wait" => [Wait(50, 60, shown)],
            "two waits" or "two waits, rule on the metric" => [Wait(50, 60, shown), Wait(51, 61, other)],
            "two waits, rule on the database" => [Wait(50, 60, shown), Wait(51, 61, other)],
            "two incidents, one with two waits" or "two incidents, rule on one database" => [Wait(50, 60, shown), Wait(51, 61, other), Wait(52, 62, shown, "Payroll")],
            "one wait, two blockers" => [Wait(50, 60, shown), Wait(50, 61, other)],
            _ => [],
        };
        DeadlockAlertRow[] deadlocks = alert switch
        {
            "one deadlock" => [Deadlock(shown)],
            "two deadlocks" => [Deadlock(shown), Deadlock(other)],
            "four deadlocks without objects" => [Deadlock(shown, false), Deadlock(shown, false), Deadlock(shown, false), Deadlock(other, false)],
            _ => [],
        };
        var metric = waits.Length > 0 ? "Blocking Detected" : "Deadlocks Detected";
        var rule = new MuteRule
        {
            ServerName = Server,
            MetricName = metric,
            QueryTextPattern = alert.Contains("rule on", StringComparison.Ordinal) ? null : shown,
            DatabasePattern = alert.EndsWith("database", StringComparison.Ordinal) ? "Sales" : null,
        };
        var judged = new AlertMuteContext
        {
            ServerName = Server,
            MetricName = metric,
            Events = waits.Length > 0
                ? AlertContextBuilders.BlockingMuteEvents(waits, [])
                : AlertContextBuilders.DeadlockMuteEvents(deadlocks, []),
        };
        Assert.Equal(muted, rule.MatchesAt(judged, FiredAt));

        foreach (var mode in new[] { AlertNotificationMode.Summary, AlertNotificationMode.PerEvent })
        foreach (var restart in new[] { false, true })
        {
            var ct = TestContext.Current.CancellationToken;
            var pagerDuty = new List<string>();
            var config = new DarlingConfig();
            config.Webhooks.PagerDutyRoutingKey = "rk-test";
            config.Webhooks.PagerDutyAutoResolve = true;
            config.Alerts.DeliveryMode = mode;
            var ruleOn = false;
            bool Muted(AlertMuteContext c) => ruleOn && rule.MatchesAt(c, FiredAt);
            var store = new HistoryBackedStore();
            var deliverer = Build(config, store, Muted, pagerDuty);
            var context = waits.Length > 0
                ? AlertContextBuilders.BuildBlockingContext(Server, waits, [])
                : AlertContextBuilders.BuildDeadlockContext(Server, deadlocks, []);
            var detailText = AlertContextBuilders.ContextToDetailText(context);
            Assert.Contains(shown, detailText, StringComparison.Ordinal);
            Assert.DoesNotContain(other, detailText, StringComparison.Ordinal);
            await deliverer.DeliverAsync(new AlertOutcome(
                ServerKey, Server, metric, "2", "1", context, detailText,
                NumericCurrentValue: 2, NumericThresholdValue: 1, Muted: false, Severity: null), ct);
            Assert.NotEmpty(pagerDuty);

            ruleOn = true;
            pagerDuty.Clear();
            store.Now = FiredAt.AddMinutes(1);
            await (restart ? Build(config, store, Muted, pagerDuty) : deliverer).DeliverResolutionAsync(
                new AlertResolution(ServerKey, Server, metric, metric + " Cleared", "below the threshold"), cancellationToken: ct);

            Assert.Equal(muted, pagerDuty.Count == 0);
            Assert.Equal(muted ? "muted" : "sent", store.Records[^1].ResolutionOutcome);
        }
    }

    private static DarlingAlertDeliverer Build(
        DarlingConfig config, HistoryBackedStore store, Func<AlertMuteContext, bool>? isMuted = null, List<string>? pagerDuty = null)
    {
        var settings = new DarlingAlertSettings(config);
        var webhooks = new WebhookAlertService(
            settings, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance, store);
        if (pagerDuty is not null)
        {
            webhooks.PostPagerDutyAsyncOverride = (_, payload) =>
            {
                pagerDuty.Add(payload);
                return Task.FromResult<string?>(null);
            };
        }

        return new DarlingAlertDeliverer(settings, store, webhooks, NullLogger.Instance, isAlertMuted: isMuted, utcNow: () => store.Now);
    }

    /// <summary>A history that outlives the deliverer, as the store does across a restart: it keeps every row with the
    /// time it was written and answers <see cref="IDeliveredFireReader"/> the way the store's query does (delivered,
    /// unmuted fire rows of the alert after its last resolution row, newest first).</summary>
    private sealed class HistoryBackedStore : IAlertHistoryStore, IDeliveredFireReader
    {
        private readonly List<(DateTime At, AlertHistoryRecord Record)> _rows = new();

        public DateTime Now { get; set; } = FiredAt;

        public bool FailReads { get; set; }

        public IReadOnlyList<AlertHistoryRecord> Records => _rows.Select(r => r.Record).ToList();

        public Task RecordAlertAsync(AlertHistoryRecord record)
        {
            _rows.Add((Now, record));
            return Task.CompletedTask;
        }

        public Task<DeliveredFireHistory?> GetOpenDeliveredFiresAsync(
            string serverKey, string metricName, string resolutionTitle, string? subject = null,
            DateTime? firedBeforeUtc = null, CancellationToken cancellationToken = default)
        {
            if (FailReads)
            {
                return Task.FromException<DeliveredFireHistory?>(new TimeoutException("the store did not answer"));
            }

            var lastClear = _rows.FindLastIndex(r => r.Record.ServerId == serverKey && r.Record.MetricName == resolutionTitle);
            var open = _rows.Skip(lastClear + 1)
                .Where(r => r.Record.ServerId == serverKey && r.Record.MetricName == metricName && r.Record.AlertSent && !r.Record.Muted
                    && (firedBeforeUtc is null || r.At < firedBeforeUtc))
                .Reverse()
                .ToList();
            return Task.FromResult(open.Count == 0
                ? null
                : new DeliveredFireHistory(
                    open[^1].At,
                    open.Select(r => new DeliveredFireRow(r.At, r.Record.NumericCurrentValue, r.Record.DetailText, r.Record.ContextJson)).ToList()));
        }

        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) => Task.FromResult<DateTime?>(null);
    }
}
