/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A "Notification Channel Failing" alert sent before a restart: the restarted service closes it once, when the channel
/// delivers or is gone, and does not send it again while the channel still fails.
/// </summary>
public sealed class NotificationChannelCloseAfterRestartTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private static int s_server;

    /// <summary>One history over services that start one after the other. Each start has a new webhook service and evaluator.</summary>
    private sealed class Restarts : IDisposable
    {
        private readonly CapturingWebhookEndpoint _broken = new(statusCode: 500);
        private readonly CapturingWebhookEndpoint _working = new(statusCode: 200);
        private readonly bool _viaRoute;

        public Restarts(bool viaRoute)
        {
            _viaRoute = viaRoute;
            PointAt(_broken.Url);
            Start();
        }

        public DarlingSelfAlertTests.FakeSettings Settings { get; } = new();
        public DarlingSelfAlertTests.RecordingDeliverer Deliverer { get; } = new();
        public DarlingSelfAlertTests.FakeHistoryStore History { get; } = new();
        public NotificationChannelFailingTests.FakeSlackSettings Slack { get; } = new();
        public DateTime Now { get; set; } = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
        private WebhookAlertService Webhooks { get; set; } = null!;
        private DarlingSelfAlertEvaluator Evaluator { get; set; } = null!;

        public void Start()
        {
            Webhooks = new WebhookAlertService(Slack, DarlingAlertDeliverer.Branding, NullLogger<WebhookAlertService>.Instance);
            Evaluator = new DarlingSelfAlertEvaluator(
                Settings, Deliverer, History, _ => false, utcNow: () => Now, webhookChannelFailures: Webhooks.GetChannelFailureCounts);
        }

        /// <summary>Sends the alert, stores its row the way the history does (found again only by its key), and starts again.</summary>
        public async Task AnnounceAndRestartAsync()
        {
            await SendAsync(3, AlertChannelOutcome.Failed);
            await LookAsync();
            var sent = Assert.Single(Deliverer.Outcomes);
            if (DarlingSelfAlertEvaluator.StoredAlertKey(sent.ServerKey, sent.MetricName) is { } key)
            {
                History.OpenKeys.Add(key);
            }

            Start();
        }

        public Task LookAsync() => Evaluator.ApplyNotificationChannelsAsync(Ct);

        public async Task SendAsync(int times, AlertChannelOutcome expected)
        {
            for (var i = 0; i < times; i++)
            {
                var server = "RESTART" + Interlocked.Increment(ref s_server);
                Assert.Equal(expected, (await Webhooks.TrySendWebhookAlertsAsync("High CPU", server, "97%", "90%")).Outcome);
            }
        }

        public async Task DeliverAsync()
        {
            PointAt(_working.Url);
            await SendAsync(1, AlertChannelOutcome.Delivered);
        }

        public void TurnOff()
        {
            Slack.SlackWebhookEnabled = false;
            Slack.NotificationRoutes = Array.Empty<NotificationRoute>();
        }

        private void PointAt(string url)
        {
            Slack.SlackWebhookEnabled = !_viaRoute;
            Slack.SlackWebhookUrl = _viaRoute ? "" : url;
            Slack.NotificationRoutes = _viaRoute
                ? new[]
                {
                    new NotificationRoute(RouteId: 1, MetricMatch: "High CPU", TeamsUrl: "", SlackUrl: url, GenericUrl: "",
                        PagerDutyRoutingKey: "", SmtpRecipients: "", Enabled: true),
                }
                : Array.Empty<NotificationRoute>();
        }

        public void Dispose()
        {
            _broken.Dispose();
            _working.Dispose();
        }
    }

    private static AlertHistoryRecord AssertClosedOnce(Restarts service)
    {
        var closed = Assert.Single(service.History.Records);
        Assert.Equal(DarlingSelfAlertEvaluator.NotificationChannelRecoveredMetric, closed.MetricName);
        Assert.Equal(Assert.Single(service.Deliverer.Outcomes).ServerKey, closed.ServerId);
        return closed;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChannelNotUsedSinceTheRestart_StaysOpen_AndClosesOnceItDelivers(bool viaRoute)
    {
        using var service = new Restarts(viaRoute);
        await service.AnnounceAndRestartAsync();

        await service.LookAsync();
        await service.LookAsync();
        Assert.Empty(service.History.Records);

        await service.DeliverAsync();
        await service.LookAsync();
        await service.LookAsync();
        Assert.Contains("delivering", AssertClosedOnce(service).DetailText, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChannelStillFailingAfterTheRestart_IsNotAnnouncedAgain(bool viaRoute)
    {
        using var service = new Restarts(viaRoute);
        await service.AnnounceAndRestartAsync();

        await service.SendAsync(4, AlertChannelOutcome.Failed);
        await service.LookAsync();

        Assert.Single(service.Deliverer.Outcomes);
        Assert.Empty(service.History.Records);
    }

    [Theory]
    [InlineData(false, "Slack")]
    [InlineData(true, "route 1")]
    public async Task AChannelTurnedOffOrRemovedWhileTheServiceWasDown_IsClosedOnce(bool viaRoute, string named)
    {
        using var service = new Restarts(viaRoute);
        await service.AnnounceAndRestartAsync();
        service.TurnOff();

        await service.LookAsync();
        await service.LookAsync();

        var closed = AssertClosedOnce(service);
        Assert.Contains(named, closed.DetailText, StringComparison.Ordinal);
        Assert.Contains("turned off", closed.DetailText, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedHistoryRead_IsReadAgainAfterAMinute()
    {
        using var service = new Restarts(viaRoute: false);
        await service.AnnounceAndRestartAsync();
        await service.DeliverAsync();

        service.History.OpenFireThrows = true;
        await service.LookAsync();
        Assert.Empty(service.History.Records);

        service.History.OpenFireThrows = false;
        service.Now = service.Now.AddSeconds(59);
        await service.LookAsync();
        Assert.Empty(service.History.Records);

        service.Now = service.Now.AddSeconds(1);
        await service.LookAsync();
        await service.LookAsync();
        AssertClosedOnce(service);
    }

    [Fact]
    public async Task AnAlertThisProcessClosedWhileTheHistoryWasDown_IsNotClosedAgain()
    {
        using var service = new Restarts(viaRoute: false);
        await service.AnnounceAndRestartAsync();

        service.History.OpenFireThrows = true;
        await service.SendAsync(3, AlertChannelOutcome.Failed);
        await service.LookAsync();
        await service.DeliverAsync();
        await service.LookAsync();
        Assert.Single(service.History.Records);

        service.History.OpenFireThrows = false;
        service.Now = service.Now.AddMinutes(1);
        await service.LookAsync();
        Assert.Single(service.History.Records);
    }
}
