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

        public Host(Condition condition, int refireMinutes = 0)
        {
            _condition = condition;
            _evaluator = new DarlingSelfAlertEvaluator(
                new DarlingSelfAlertTests.FakeSettings { CooldownMinutes = 5 },
                Deliverer, new DarlingSelfAlertTests.FakeHistoryStore(), _ => false,
                utcNow: () => Now,
                notifyConnectionChanges: () => true,
                notifyConnectionDownAtStartup: () => false,
                connectionRefireMinutes: () => refireMinutes,
                notifyAgHealth: () => true,
                agDisconnectRefireMinutes: () => refireMinutes,
                digestWindowReason: _ => WindowOpen ? "nightly batch" : null);
        }

        public DigestAwareDeliverer Deliverer { get; } = new();

        public bool WindowOpen { get; set; }

        public DateTime Now { get; private set; } = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);

        public int Rows => Deliverer.Outcomes.Count(o => o.Hold is not null);

        public List<AlertOutcome> Pages => Deliverer.Outcomes.Where(o => o.Hold is null).ToList();

        /// <summary>One look, <paramref name="minutes"/> after the one before.</summary>
        public Task LookAsync(bool trouble, int minutes = 1)
        {
            Now = Now.AddMinutes(minutes);
            return _condition switch
            {
                Condition.Connection => _evaluator.ApplyConnectionOutcomeAsync(ServerId, Name, !trouble, trouble ? "no route" : null, Ct),
                Condition.CollectionStopped => _evaluator.ApplyCollectionStoppedAsync(ServerId, Name, trouble, "no recent collection", Ct),
                Condition.CaptureDown => _evaluator.ApplyCaptureDownAsync(
                    ServerId, Name, trouble ? new[] { "Blocking" } : Array.Empty<string>(), Array.Empty<string>(), Ct),
                Condition.ReplicaDisconnected => _evaluator.ApplyAgReplicaHealthAsync(
                    ServerId, Name,
                    new[] { new AgReplicaReading("AG1", "NODE2", "SECONDARY", trouble ? "DISCONNECTED" : "CONNECTED", null) }, Ct),
                _ => _evaluator.ApplyAgDatabaseHealthAsync(
                    ServerId, Name,
                    new[] { new AgDatabaseReading("AG1", "Sales", "NODE2", 0, 0, trouble, trouble ? "SUSPEND_FROM_USER" : null) }, Ct),
            };
        }
    }

    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    [InlineData(Condition.DataMovementSuspended)]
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
        await h.LookAsync(trouble: true, minutes: 31);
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

    /// <summary>The alert failed on every channel before the window opened, so it is still owed when the window ends.</summary>
    [Theory]
    [InlineData(Condition.Connection)]
    [InlineData(Condition.CollectionStopped)]
    [InlineData(Condition.CaptureDown)]
    [InlineData(Condition.ReplicaDisconnected)]
    [InlineData(Condition.DataMovementSuspended)]
    public async Task AFailedAlertWhoseRetryTheWindowHeld_PagesAfterTheWindow(Condition condition)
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
        await h.LookAsync(trouble: true);
        Assert.Equal(2, h.Pages.Count);
    }
}
