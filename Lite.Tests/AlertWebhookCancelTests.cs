/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Threading;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4752, Lite's half: a caller's cancel ends a webhook post in flight. <c>LiteAlertDeliverer</c> hands the token
/// its caller gave it to <c>EmailAlertService.TrySendAlertEmailAsync</c>, which hands it to the webhook sender,
/// which hands it to the HTTP send, so one endpoint that accepts the connection and never answers cannot hold a
/// delivery for the whole post timeout against a caller that has stopped. Driven through the real deliverer, email
/// service and webhook sender, with the endpoint's side of the post held by a handler the test controls.
/// </summary>
public sealed class AlertWebhookCancelTests
{
    /* A hang guard, never an assertion. The sender's own post timeout is switched off (PostTimeout), so the only
       clock left on the post is the override client's 30 second outer bound, and this guard is twice that: a
       post whose token was dropped ends at the outer bound as a failed delivery, well inside the guard, and fails
       the assertion on the missing cancellation, not on the guard. Every wait below is on an event the test has
       already caused or is about to cause, so a passing run, however slow, never reaches either clock. */
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(60);

    /// <summary>
    /// The deliverer's shutdown path, reached through a real post. A caller's cancel is a stop request, not a
    /// failed delivery: it comes out of <see cref="LiteAlertDeliverer"/> as the
    /// <see cref="OperationCanceledException"/> it is, no history row is written for a delivery the engine
    /// abandoned, and the channel's failure count does not move, because the endpoint was never at fault.
    /// The post is held inside the handler until the request's token ends it, and the sender's post timeout is
    /// off, so the cancel is issued with the send in flight however long the runner took to get there, and the
    /// post can end only through the caller's token: a deliverer that drops it leaves the post to the HTTP
    /// client's 30 second outer bound, which comes back as a failed delivery and a history row, not as a
    /// cancellation.
    /// </summary>
    [Fact]
    public async Task ACancelInTheMiddleOfAPost_LeavesTheDelivererWithTheCancellation_AndWritesNoHistoryRow()
    {
        var configDir = Path.Combine(Path.GetTempPath(), "pmlite-webhookcancel-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(configDir);

        try
        {
            using var endpoint = new HoldingHandler();
            var settings = new GenericWebhookSettings(EndpointUrl);
            var history = new CapturingHistoryStore();
            var webhooks = new WebhookAlertService(
                settings, EmailAlertService.Branding, new AppLoggerAdapter<WebhookAlertService>())
            {
                HttpHandlerOverride = endpoint,
                PostTimeout = Timeout.InfiniteTimeSpan,
            };
            var emailAlerts = new EmailAlertService(
                settings, history, webhooks, new AppLoggerAdapter<EmailAlertService>());
            var deliverer = new LiteAlertDeliverer(
                emailAlerts,
                new MuteRuleService(new NoMuteRules(), new AppLoggerAdapter<MuteRuleService>()),
                new ServerManager(configDir),
                () => null,
                Dispatcher.CurrentDispatcher);
            using var cts = new CancellationTokenSource();

            var delivery = deliverer.DeliverAndReportAsync(Outcome("High CPU"), cts.Token);

            await endpoint.Started.WaitAsync(HangGuard);
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => delivery.WaitAsync(HangGuard));

            Assert.Empty(history.Records);
            Assert.Equal((0, (string?)null), webhooks.GetGenericHealth());
        }
        finally
        {
            Directory.Delete(configDir, recursive: true);
        }
    }

    /// <summary>
    /// The case above takes the direct-send road. The two blocked-process metrics have two more (one summary
    /// send, or one send per incident), each with its own call into the send seam, and each has to hand the
    /// caller's token on the same way: a token dropped on one of them would leave that alert's posts unable to
    /// hear a cancel. Read at the seam, where the token is visible.
    /// </summary>
    [Fact]
    public async Task EverySendRoad_HandsTheCallersTokenToTheSend()
    {
        var seen = new List<CancellationToken>();
        LiteAlertDeliverer Build(AlertNotificationMode mode) => new(
            (_, _, _, _, _) => { },
            (_, _, _, _, _, _, _, _, _, _, _, token) =>
            {
                seen.Add(token);
                return Task.FromResult<AlertDelivery?>(null);
            },
            _ => mode);
        var blocked = new AlertContext
        {
            Incidents = new List<AlertIncident> { new("a", new[] { "dbo.Users" }), new("b", new[] { "dbo.Posts" }) }
        };
        using var cts = new CancellationTokenSource();

        await Build(AlertNotificationMode.Summary).DeliverAsync(Outcome("High CPU"), cts.Token);
        var afterDirect = seen.Count;
        await Build(AlertNotificationMode.Summary).DeliverAsync(Outcome("Blocking Detected", blocked), cts.Token);
        var afterSummary = seen.Count;
        await Build(AlertNotificationMode.PerEvent).DeliverAsync(Outcome("Blocking Detected", blocked), cts.Token);

        Assert.Equal(1, afterDirect);
        Assert.Equal(1, afterSummary - afterDirect);
        Assert.True(seen.Count - afterSummary >= 2, "the per-event road sends once per incident");
        Assert.All(seen, token => Assert.Equal(cts.Token, token));
    }

    private static AlertOutcome Outcome(string metric, AlertContext? context = null) =>
        new("1", "SQL01", metric, "97%", "90%", context, "detail", 97, 90, false, null,
            "Total CPU at 97% (threshold: 90%)");

    /* The URL is only a name: the handler answers every post, so nothing connects to it. */
    private const string EndpointUrl = "https://hooks.example.invalid/hook";

    /* The endpoint's side of the post, for an endpoint that accepts the request and never answers, which is what a
       firewalled or wedged endpoint looks like from the client's side. The sender's HTTP send reaches it through
       WebhookAlertService.HttpHandlerOverride, so the real sender still builds the request and still hands its own
       token to the send. Started completes when the send arrives, and the send then ends only when the token it was
       given is cancelled. The registration is made before Started completes, so a cancel issued once Started has
       completed always reaches it. */
    private sealed class HoldingHandler : HttpMessageHandler
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Started => _started.Task;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var answer = new TaskCompletionSource<HttpResponseMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = cancellationToken.Register(() => answer.TrySetCanceled(cancellationToken));
            _started.TrySetResult();
            return await answer.Task;
        }
    }

    internal sealed class CapturingHistoryStore : IAlertHistoryStore
    {
        public List<AlertHistoryRecord> Records { get; } = new();

        public Task RecordAlertAsync(AlertHistoryRecord record)
        {
            lock (Records)
            {
                Records.Add(record);
            }

            return Task.CompletedTask;
        }

        public Task<DateTime?> GetLastEmailSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastWebhookSentUtcAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastAlertTimeAsync(string serverId, string metricName, string? dedupKey = null) =>
            Task.FromResult<DateTime?>(null);

        public Task<DateTime?> GetLastDeliveredPageUtcAsync(string serverId, string metricName) =>
            Task.FromResult<DateTime?>(null);
    }

    /// <summary>The deliverer's constructor wants a mute-rule service; this one holds no rules, and the tray is
    /// absent, so nothing here is ever consulted.</summary>
    internal sealed class NoMuteRules : IMuteRuleStore
    {
        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<MuteRule>>(new List<MuteRule>());

        public Task InsertAsync(MuteRule rule) => Task.CompletedTask;
        public Task UpdateAsync(MuteRule rule) => Task.CompletedTask;
        public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => Task.CompletedTask;
        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) => Task.CompletedTask;
    }

    /// <summary>Settings with the generic webhook configured, and optionally a Teams one beside it (the second
    /// channel the failed-send tests need). Deliberately NOT <c>AppAlertSettings</c>, which reads
    /// process-global <c>App</c> statics.</summary>
    internal sealed class GenericWebhookSettings : IAlertSettings
    {
        private readonly string _genericUrl;
        private readonly string _teamsUrl;

        public GenericWebhookSettings(string genericUrl, string teamsUrl = "")
        {
            _genericUrl = genericUrl;
            _teamsUrl = teamsUrl;
        }

        public IReadOnlyList<NotificationRoute> NotificationRoutes { get; set; } = [];

        public bool SmtpEnabled => false;
        public string SmtpServer => "";
        public int SmtpPort => 25;
        public bool SmtpUseSsl => false;
        public string SmtpUsername => "";
        public string SmtpFromAddress => "";
        public string SmtpRecipients => "";
        public string? GetSmtpPassword() => null;
        public int EmailCooldownMinutes => 15;

        public bool TeamsWebhookEnabled => _teamsUrl.Length > 0;
        public string TeamsWebhookUrl => _teamsUrl;
        public string TeamsProxyAddress => "";

        public bool SlackWebhookEnabled => false;
        public string SlackWebhookUrl => "";
        public string SlackProxyAddress => "";

        public bool GenericWebhookEnabled => _genericUrl.Length > 0;
        public string GenericWebhookUrl => _genericUrl;
        public string GenericWebhookHeadersJson => "";
        public string GenericWebhookBodyTemplate => "";
        public string GenericWebhookProxyAddress => "";

        public bool PagerDutyEnabled => false;
        public string PagerDutyRoutingKey => "";
        public bool PagerDutyUseEuRegion => false;
        public string PagerDutyProxyAddress => "";

        public double AnalysisNotifySeverity => 0.5;
        public int AnalysisNotifyCooldownMinutes => 360;
        public int AnalysisPageCap => 10;
        public string TriageBaseUrl => "";
    }
}
