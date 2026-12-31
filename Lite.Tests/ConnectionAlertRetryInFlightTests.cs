/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #4795: Lite's connection loop does not wait for a "Server Unreachable" send, and the retry's due time only moves
/// when the send's answer has been recorded, which can be a whole SMTP timeout later. Without a guard the next 30
/// second tick still saw the retry due and sent the alert (and the tray balloon) a second time, and if the slow
/// send then got through, both did. <see cref="ConnectionAlertSendsInFlight"/> holds the retry back for a server
/// while its send is running.
/// <para>
/// The rig below drives the real <see cref="ConnectionAlertEvaluator"/> the way the window does, with each send left
/// pending on a <see cref="TaskCompletionSource{TResult}"/> until the test completes it.
/// </para>
/// </summary>
public sealed class ConnectionAlertRetryInFlightTests
{
    private const string ServerId = "6f1c2d3e-0000-4000-8000-00000000000a";
    private const string OtherServerId = "6f1c2d3e-0000-4000-8000-00000000000b";
    private static readonly DateTime Start = new(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc);
    private static readonly TimeSpan Cooldown = TimeSpan.FromMinutes(30);

    private static AlertDelivery Failed() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Failed, SendError: "SMTP: timed out",
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    private static AlertDelivery Delivered() => AlertDelivery.FromFanout(
        new EmailFanoutResult(
            EmailOutcome: AlertChannelOutcome.Delivered, SendError: null,
            WebhookOutcome: AlertChannelOutcome.NotAttempted, WebhookSendError: null, AnyChannelConfigured: true),
        muted: false, trayChannelPresent: false);

    /// <summary>The window's part of one check: judge the reading, start the send, store the reading.</summary>
    private sealed class Rig
    {
        private readonly List<Task> _notes = new();

        public Rig() => Alerts = new ConnectionAlertEvaluator(history: null, () => Cooldown, () => Now);

        public ConnectionAlertEvaluator Alerts { get; }

        public DateTime Now { get; set; } = Start;

        /// <summary>Every send the loop started, left pending until the test completes it.</summary>
        public List<TaskCompletionSource<AlertDelivery?>> Pending { get; } = new();

        public int SendCount => Pending.Count;

        public ConnectionAlertDecision Tick(string serverId, bool online)
        {
            var check = Alerts.Judge(
                serverId, historyServerId: 7, online, "down", new ConnectionAlertSettings(true, false, 0));
            if (check.Notice is { IsRestored: false })
            {
                var send = new TaskCompletionSource<AlertDelivery?>(TaskCreationOptions.RunContinuationsAsynchronously);
                Pending.Add(send);
                _notes.Add(Alerts.NoteUnreachableSentAsync(serverId, send.Task));
            }

            Alerts.Store(serverId, online);
            return check.Decision;
        }

        /// <summary>Fails one pending send with an exception and waits for the note of it.</summary>
        public async Task ThrowAsync(int sendIndex)
        {
            Pending[sendIndex].SetException(new InvalidOperationException("send broke"));
            await _notes[sendIndex];
        }

        /// <summary>Answers one pending send and waits for the loop's note of that answer, and only that one.</summary>
        public async Task CompleteAsync(int sendIndex, AlertDelivery? answer)
        {
            Pending[sendIndex].SetResult(answer);
            await _notes[sendIndex];
        }

        public void At(TimeSpan afterStart) => Now = Start + afterStart;
    }

    /// <summary>A server that was seen online, then goes down: the first "Server Unreachable" is send 0.</summary>
    private static async Task<Rig> RigWithAFirstSendThatFailedAsync()
    {
        var rig = new Rig();
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: true));

        rig.At(TimeSpan.FromSeconds(30));
        Assert.Equal(ConnectionAlertDecision.Lost, rig.Tick(ServerId, online: false));
        await rig.CompleteAsync(0, Failed());
        Assert.Equal(Start.AddSeconds(90), rig.Alerts.RetryStampUtc(ServerId));
        return rig;
    }

    [Fact]
    public async Task TwoTicksWhileARetrySendIsPending_GiveOneSend()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        /* Not due yet: a tick 30 seconds after the failure stays quiet, guard or no guard. */
        rig.At(TimeSpan.FromSeconds(60));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        Assert.Equal(1, rig.SendCount);

        /* Due: the retry goes out, and its answer does not come back. */
        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
        Assert.Equal(2, rig.SendCount);

        /* The next two ticks fall inside the send. The retry is still "due" on the tracker's books, but it is
           already on its way. */
        rig.At(TimeSpan.FromSeconds(120));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        rig.At(TimeSpan.FromSeconds(150));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));

        Assert.Equal(2, rig.SendCount);
    }

    [Fact]
    public async Task WhenThePendingSendFails_TheNextDueTickSendsAgain_AndTheBackoffStreakIsKept()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
        rig.At(TimeSpan.FromSeconds(120));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));

        /* The retry's answer arrives, and again no channel got it: the second failure in a row waits two minutes
           from now. Clearing the tracker when the retry was sent would have started the streak over at a minute. */
        rig.At(TimeSpan.FromSeconds(160));
        await rig.CompleteAsync(1, Failed());
        Assert.Equal(Start.AddSeconds(160).AddMinutes(2), rig.Alerts.RetryStampUtc(ServerId));

        rig.At(TimeSpan.FromSeconds(220));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        rig.At(TimeSpan.FromSeconds(279));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        Assert.Equal(2, rig.SendCount);

        rig.At(TimeSpan.FromSeconds(280));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
        Assert.Equal(3, rig.SendCount);
    }

    [Fact]
    public async Task WhenThePendingSendDelivers_NothingIsSentAgainWhileTheServerStaysDown()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
        rig.At(TimeSpan.FromSeconds(120));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));

        await rig.CompleteAsync(1, Delivered());
        Assert.Null(rig.Alerts.RetryStampUtc(ServerId));

        rig.At(TimeSpan.FromHours(3));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        Assert.Equal(2, rig.SendCount);
    }

    [Fact]
    public async Task ARestoreWhileTheRetrySendIsPending_DropsItsAnswer_AndTheNextOutageStartsClean()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));

        rig.At(TimeSpan.FromSeconds(120));
        Assert.Equal(ConnectionAlertDecision.Restored, rig.Tick(ServerId, online: true));

        /* The retry send finally reports that no channel got it. The outage it would retry is over. */
        await rig.CompleteAsync(1, Failed());
        Assert.Null(rig.Alerts.RetryStampUtc(ServerId));

        rig.At(TimeSpan.FromSeconds(150));
        Assert.Equal(ConnectionAlertDecision.Lost, rig.Tick(ServerId, online: false));
        Assert.Equal(3, rig.SendCount);
    }

    [Fact]
    public async Task ARetryHeldBackForOneServer_DoesNotHoldBackAnother()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));

        /* A second server goes down and its first send fails while the first server's retry is still running. */
        rig.Tick(OtherServerId, online: true);
        rig.At(TimeSpan.FromSeconds(100));
        Assert.Equal(ConnectionAlertDecision.Lost, rig.Tick(OtherServerId, online: false));
        await rig.CompleteAsync(2, Failed());

        rig.At(TimeSpan.FromSeconds(160));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(OtherServerId, online: false));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
    }

    [Fact]
    public void AnOverlappingSend_KeepsTheHold_UntilTheLastOneEnds()
    {
        var sends = new ConnectionAlertSendsInFlight();
        var retries = new FailedSendRetryTracker();
        retries.Record(ServerId, Failed(), Start, Cooldown);
        var due = retries.StampedDueUtc(ServerId);
        Assert.NotNull(due);
        Assert.Equal(due, sends.RetryDueUtc(ServerId, retries, Start));

        sends.Begin(ServerId);
        sends.Begin(ServerId);
        Assert.Null(sends.RetryDueUtc(ServerId, retries, Start));

        sends.End(ServerId);
        Assert.Null(sends.RetryDueUtc(ServerId, retries, Start));

        sends.End(ServerId);
        Assert.Equal(due, sends.RetryDueUtc(ServerId, retries, Start));

        /* An End nobody began is nothing, and does not go negative. */
        sends.End(ServerId);
        sends.Begin(ServerId);
        Assert.Null(sends.RetryDueUtc(ServerId, retries, Start));
        sends.End(ServerId);
        Assert.Equal(due, sends.RetryDueUtc(ServerId, retries, Start));
    }

    /* ---------------- #4732: a wall clock that stepped backwards ---------------- */

    [Fact]
    public async Task ARetryStampedBeforeAnHourLongBackwardClockStep_IsSentAtTheNextTick_NotAnHourLater()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        /* The retry was stamped for 90 seconds after the start, under the 30 minute cap. The clock steps back an hour,
           so the stamp is more than an hour ahead of it, which no wait can be: the retry is due now. */
        rig.At(TimeSpan.FromSeconds(30) - TimeSpan.FromHours(1));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
        Assert.Equal(2, rig.SendCount);
    }

    [Fact]
    public async Task ARetryStampedInsideTheCapAheadOfTheClock_StillWaits_AfterASmallBackwardStep()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();

        /* Five minutes back: the stamp is a little over six minutes ahead, inside the 30 minute cap, so it is a wait
           and not a step. */
        rig.At(TimeSpan.FromSeconds(30) - TimeSpan.FromMinutes(5));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
        Assert.Equal(1, rig.SendCount);
    }

    [Fact]
    public void TheGuard_HandsThePolicyTheDueTimeAsOfTheClockItWasGiven_AndNothingWhileASendRuns()
    {
        var sends = new ConnectionAlertSendsInFlight();
        var retries = new FailedSendRetryTracker();
        retries.Record(ServerId, Failed(), Start, Cooldown);
        var stamp = retries.StampedDueUtc(ServerId);
        Assert.Equal(Start.AddMinutes(1), stamp);

        var steppedBack = Start.AddHours(-1);
        Assert.Equal(steppedBack, sends.RetryDueUtc(ServerId, retries, steppedBack));
        Assert.Equal(stamp, sends.RetryDueUtc(ServerId, retries, Start.AddMinutes(-5)));
        Assert.Null(sends.RetryDueUtc("nothing recorded", retries, steppedBack));

        sends.Begin(ServerId);
        Assert.Null(sends.RetryDueUtc(ServerId, retries, steppedBack));
    }

    [Fact]
    public async Task ASendThatThrows_ReleasesTheHold_SoALaterFailureIsStillRetried()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();
        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));

        await rig.ThrowAsync(1);

        rig.At(TimeSpan.FromSeconds(120));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));
    }

    [Fact]
    public async Task ARemovedServer_DropsItsRetry_AndTheAnswerOfASendStillRunning()
    {
        var rig = await RigWithAFirstSendThatFailedAsync();
        rig.At(TimeSpan.FromSeconds(90));
        Assert.Equal(ConnectionAlertDecision.StillDown, rig.Tick(ServerId, online: false));

        rig.Alerts.Forget(ServerId);
        Assert.Null(rig.Alerts.RetryStampUtc(ServerId));
        await rig.CompleteAsync(1, Failed());

        Assert.Null(rig.Alerts.RetryStampUtc(ServerId));
        Assert.Equal(ConnectionAlertDecision.None, rig.Tick(ServerId, online: false));
    }
}
