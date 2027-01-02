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
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14646: a self-alert about a lasting condition that starts inside a digest rule's window is one digest row, pages on the
/// first look after the window while the condition stands, and ends without a word when it ends before that.
/// </summary>
public sealed class SelfAlertDigestWindowTests
{
    private const int ServerId = 14646;
    private const string Name = "DIGEST-WINDOW-SRV";

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public enum Condition
    {
        Connection,
        CollectionStopped,
        CaptureDown,
        ReplicaDisconnected,
        DataMovementSuspended,
        StoreSettings,
        ListenerCertificate,
        PlanContentDefaultRows,
        PlanContentExpiryHeld,
        PlanContentDanglingStamps,
    }

    /// <summary>Answers a held alert as the service's own deliverer does, and every other one as sent or failed.</summary>
    private sealed class DigestAwareDeliverer : IAlertDeliverer
    {
        public List<AlertOutcome> Outcomes { get; } = new();

        public bool ChannelsWork { get; set; } = true;

        public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
            DeliverAndReportAsync(outcome, cancellationToken);

        public Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
        {
            Outcomes.Add(outcome);
            return Task.FromResult<AlertDelivery?>(outcome.Hold is not null
                ? AlertDelivery.RoutedToDigest()
                : AlertDelivery.FromFanout(
                    new EmailFanoutResult(
                        EmailOutcome: AlertChannelOutcome.NotAttempted, SendError: null,
                        WebhookOutcome: ChannelsWork ? AlertChannelOutcome.Delivered : AlertChannelOutcome.Failed,
                        WebhookSendError: ChannelsWork ? null : "Slack: 429 Too Many Requests", AnyChannelConfigured: true),
                    muted: false, trayChannelPresent: false));
        }
    }

    private sealed class Host
    {
        private readonly Condition _condition;
        private readonly DarlingSelfAlertEvaluator _evaluator;
        private int? _danglingCount;
        private bool _troubled;

        public Host(
            Condition condition, int refireMinutes = 0, bool notifyDownAtStartup = false,
            DarlingSelfAlertTests.FakeHistoryStore? history = null)
        {
            _condition = condition;
            _evaluator = new DarlingSelfAlertEvaluator(
                new DarlingSelfAlertTests.FakeSettings { CooldownMinutes = 5 },
                Deliverer, history ?? new DarlingSelfAlertTests.FakeHistoryStore(), _ => false,
                utcNow: () => Now,
                notifyConnectionChanges: () => true,
                notifyConnectionDownAtStartup: () => notifyDownAtStartup,
                connectionRefireMinutes: () => refireMinutes,
                notifyAgHealth: () => true,
                agDisconnectRefireMinutes: () => refireMinutes,
                digestWindowReason: context => WindowOpen && (RuleServer is null || RuleServer == context.ServerName) ? "nightly batch" : null);
        }

        public DigestAwareDeliverer Deliverer { get; } = new();

        public bool WindowOpen { get; set; }

        /// <summary>The only server name the digest rule matches, or null for a rule that matches every alert.</summary>
        public string? RuleServer { get; init; }

        /// <summary>The name the server is registered under at the next look.</summary>
        public string ServerName { get; set; } = Name;

        public DateTime Now { get; private set; } = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

        public int Rows => Deliverer.Outcomes.Count(o => o.Hold is not null);

        public List<AlertOutcome> Pages => Deliverer.Outcomes.Where(o => o.Hold is null).ToList();

        /// <summary>One look, <paramref name="minutes"/> after the one before.</summary>
        public Task LookAsync(bool trouble, int minutes = 1)
        {
            Now = Now.AddMinutes(minutes);
            return _condition switch
            {
                Condition.Connection => _evaluator.ApplyConnectionOutcomeAsync(ServerId, ServerName, !trouble, trouble ? "no route" : null, Ct),
                Condition.CollectionStopped => _evaluator.ApplyCollectionStoppedAsync(ServerId, ServerName, trouble, "no recent collection", Ct),
                Condition.CaptureDown => _evaluator.ApplyCaptureDownAsync(
                    ServerId, ServerName, trouble ? new[] { "Blocking" } : Array.Empty<string>(), Array.Empty<string>(), Ct),
                Condition.ReplicaDisconnected => _evaluator.ApplyAgReplicaHealthAsync(
                    ServerId, ServerName,
                    new[] { new AgReplicaReading("AG1", "NODE2", "SECONDARY", trouble ? "DISCONNECTED" : "CONNECTED", null) }, Ct),
                Condition.StoreSettings => _evaluator.ApplyStoreSettingsAsync(new(true, false, trouble, Array.Empty<string>(), null), Ct),
                Condition.ListenerCertificate => _evaluator.ApplyWebTlsCertificateAsync(
                    new(true, new DateTimeOffset(Now.AddDays(-30)), new DateTimeOffset(Now.AddDays(trouble ? 5 : 300)), "CN=test", "AB12", false), Ct),
                Condition.PlanContentDefaultRows => _evaluator.ApplyPlanContentDefaultRowsAsync(trouble, Ct),
                Condition.PlanContentExpiryHeld => _evaluator.ApplyPlanContentExpiryHeldAsync(trouble ? 1 : 0, Ct),
                Condition.PlanContentDanglingStamps => DanglingLookAsync(trouble),
                _ => _evaluator.ApplyAgDatabaseHealthAsync(
                    ServerId, ServerName,
                    new[] { new AgDatabaseReading("AG1", "Sales", "NODE2", 0, 0, trouble, trouble ? "SUSPEND_FROM_USER" : null) }, Ct),
            };
        }

        /// <summary>The sweep's count is reported until the evaluator says it was announced, as the hourly pass does.</summary>
        private async Task DanglingLookAsync(bool trouble)
        {
            if (!trouble)
            {
                _danglingCount = 0;
            }
            else if (!_troubled)
            {
                _danglingCount = 3;
            }

            _troubled = trouble;
            if (await _evaluator.ApplyPlanContentDanglingStampsAsync(_danglingCount, Ct))
            {
                _danglingCount = null;
            }
        }
    }

    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    [InlineData(Condition.DataMovementSuspended)]
    [InlineData(Condition.StoreSettings)]
    [InlineData(Condition.ListenerCertificate)]
    [InlineData(Condition.PlanContentDefaultRows)]
    [InlineData(Condition.PlanContentExpiryHeld)]
    [InlineData(Condition.PlanContentDanglingStamps)]
    public async Task AConditionThatOutlastsTheWindow_IsOneDigestRow_ThenOnePage(Condition condition)
    {
        var h = new Host(condition) { WindowOpen = true };
        await h.LookAsync(trouble: false);
        for (var look = 0; look < 4; look++)
        {
            await h.LookAsync(trouble: true, minutes: 30);
        }

        Assert.Equal(1, h.Rows);
        Assert.Empty(h.Pages);

        h.WindowOpen = false;
        h.Deliverer.ChannelsWork = false;
        await h.LookAsync(trouble: true);
        Assert.Single(h.Pages);

        /* The page reached no channel, so it is tried again, and once delivered it is not repeated. */
        h.Deliverer.ChannelsWork = true;
        await h.LookAsync(trouble: true, minutes: 5);
        await h.LookAsync(trouble: true, minutes: 60);
        Assert.Equal(2, h.Pages.Count);
        Assert.Equal(1, h.Rows);
        Assert.Equal(h.Deliverer.Outcomes[0].MetricName, h.Pages[1].MetricName);
    }

    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    [InlineData(Condition.DataMovementSuspended)]
    public async Task AConditionThatEndsInsideTheWindow_SendsNoRecovery_AndTheNextOnePages(Condition condition)
    {
        var h = new Host(condition) { WindowOpen = true };
        await h.LookAsync(trouble: false);
        await h.LookAsync(trouble: true);
        await h.LookAsync(trouble: true);
        h.WindowOpen = false;
        await h.LookAsync(trouble: false);

        Assert.Equal(1, h.Rows);
        Assert.Empty(h.Pages);

        await h.LookAsync(trouble: true);
        Assert.Equal(h.Deliverer.Outcomes[0].MetricName, Assert.Single(h.Pages).MetricName);
    }

    /// <summary>The re-fire clock counts from the page, so the repeat that the window held goes out on the first look after it.</summary>
    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    public async Task AConditionPagedBeforeTheWindow_RepeatsRightAfterIt_AndItsRecoveryIsSent(Condition condition)
    {
        var h = new Host(condition, refireMinutes: 30);
        await h.LookAsync(trouble: false);
        await h.LookAsync(trouble: true);
        Assert.Single(h.Pages);

        h.WindowOpen = true;
        await h.LookAsync(trouble: true, minutes: 31);
        /* One minute, so that a clock counted from the held row is not due when the window ends. */
        await h.LookAsync(trouble: true, minutes: 1);
        Assert.Equal(1, h.Rows);

        h.WindowOpen = false;
        await h.LookAsync(trouble: true);
        Assert.Equal(2, h.Pages.Count);
        await h.LookAsync(trouble: true);
        Assert.Equal(2, h.Pages.Count);

        h.WindowOpen = true;
        await h.LookAsync(trouble: true, minutes: 31);
        Assert.Equal(2, h.Rows);
        h.WindowOpen = false;
        await h.LookAsync(trouble: false);
        var recoveryIsAnAlert = condition is Condition.Connection or Condition.ReplicaDisconnected;
        Assert.Equal(recoveryIsAnAlert ? 3 : 2, h.Pages.Count);
    }

    /// <summary>The alert failed on every channel before the window opened, so it is still owed when the window ends. When the condition
    /// ends first, nobody heard of it and its end is no news.</summary>
    [Theory]
    [InlineData(Condition.Connection, false)]
    [InlineData(Condition.Connection, true)]
    [InlineData(Condition.CollectionStopped, false)]
    [InlineData(Condition.CollectionStopped, true)]
    [InlineData(Condition.CaptureDown, false)]
    [InlineData(Condition.CaptureDown, true)]
    [InlineData(Condition.ReplicaDisconnected, false)]
    [InlineData(Condition.ReplicaDisconnected, true)]
    [InlineData(Condition.DataMovementSuspended, false)]
    [InlineData(Condition.DataMovementSuspended, true)]
    public async Task AFailedAlertWhoseRetryTheWindowHeld_PagesAfterTheWindow(Condition condition, bool endsFirst)
    {
        var h = new Host(condition);
        await h.LookAsync(trouble: false);
        h.Deliverer.ChannelsWork = false;
        await h.LookAsync(trouble: true);
        h.Deliverer.ChannelsWork = true;
        h.WindowOpen = true;
        await h.LookAsync(trouble: true, minutes: 5);
        await h.LookAsync(trouble: true, minutes: 5);
        Assert.Equal(1, h.Rows);

        h.WindowOpen = false;
        await h.LookAsync(trouble: !endsFirst);
        Assert.Equal(endsFirst ? 1 : 2, h.Pages.Count);
    }

    /// <summary>A rule by server name stops holding an alert once the server is registered under another name.</summary>
    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    [InlineData(Condition.DataMovementSuspended)]
    public async Task AHeldAlertOfARenamedServer_PagesWhenTheRuleNoLongerMatches(Condition condition)
    {
        var h = new Host(condition) { WindowOpen = true, RuleServer = Name };
        await h.LookAsync(trouble: false);
        await h.LookAsync(trouble: true);
        await h.LookAsync(trouble: true);
        Assert.Equal(1, h.Rows);
        Assert.Empty(h.Pages);

        h.ServerName = "RENAMED-SRV";
        await h.LookAsync(trouble: true);
        Assert.Equal("RENAMED-SRV", Assert.Single(h.Pages).ServerName);
    }

    /// <summary>An outage that the process before the restart paged gets its recovery, although this process only ever held it. The
    /// same history row says nothing about a later outage.</summary>
    [Theory]
    [InlineData(30, false, false)]
    [InlineData(0, true, false)]
    [InlineData(30, false, true)]
    public async Task AnOutagePagedBeforeARestart_AndHeldAfterIt_SendsOneRecovery(
        int refireMinutes, bool notifyDownAtStartup, bool historyFails)
    {
        var history = new DarlingSelfAlertTests.FakeHistoryStore
        {
            OpenFire = new AlertHistoryFire(new DateTime(2026, 7, 1, 11, 30, 0, DateTimeKind.Utc), 0, null),
            OpenFireThrows = historyFails,
        };
        var h = new Host(Condition.Connection, refireMinutes, notifyDownAtStartup, history) { WindowOpen = true };
        await h.LookAsync(trouble: true);
        await h.LookAsync(trouble: true);
        Assert.Equal(1, h.Rows);
        await h.LookAsync(trouble: false);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Server Restored");

        history.OpenFireThrows = false;
        await h.LookAsync(trouble: false);
        await h.LookAsync(trouble: true);
        await h.LookAsync(trouble: false);
        Assert.Single(h.Deliverer.Outcomes, o => o.MetricName == "Server Restored");
        Assert.Empty(h.Pages);
    }
}
