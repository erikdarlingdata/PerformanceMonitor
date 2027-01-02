/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using System.Windows.Threading;
using Hardcodet.Wpf.TaskbarNotification;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Lite's <see cref="IAlertDeliverer"/>:
/// <list type="number">
/// <item>the tray toast first (skipped when nothing is left to send after the mute rules), marshaled to the WPF dispatcher,</item>
/// <item>then the email/webhook/history send, the per-server delivery mode (#1236) over <c>App.AlertDeliveryMode</c>. In
/// Per-event mode an incident alert splits into one send per incident (<see cref="PerEventNotification.Splits"/>,
/// capped at <c>App.AlertPerEventMaxPerCycle</c>), and the mute rules judge each one (#14641).</item>
/// </list>
/// <see cref="EmailAlertService.TrySendAlertEmailAsync"/> writes one <c>config_alert_log</c> row per send, even when muted.
/// Throws only the caller's cancellation (#4752): a broken send must not abort the sweep, and a stopping engine must not be
/// told delivery failed. Resolution toasts use the engine's resolution callback, as Lite records no history row for them.
/// </summary>
public sealed class LiteAlertDeliverer : IAlertDeliverer
{
    /* Test seams — the production ctor wires the real tray/email/servers.json paths. */
    internal delegate void ShowToast(string title, string message, BalloonIcon icon, string serverName, string metricName);
    /* #4752: the send answers the delivery the email service recorded its history row with (a failed one when it
       threw, #8246), so the deliverer can pass on whether any channel received the alert. */
    internal delegate Task<AlertDelivery?> SendAlert(
        string metricName, string serverName, string currentValue, string thresholdValue,
        int serverId, AlertContext? context, double? numericCurrentValue, double? numericThresholdValue,
        bool muted, string? detailText, AlertNotificationMode deliveryMode, CancellationToken cancellationToken);

    /* #9142: the same send, told whether the tray toast was shown, so the history row names the tray only when a balloon
       really appeared. A headless start, an unavailable tray and a toast that threw are not a tray delivery. */
    internal delegate Task<AlertDelivery?> SendAlertWithTray(
        string metricName, string serverName, string currentValue, string thresholdValue,
        int serverId, AlertContext? context, double? numericCurrentValue, double? numericThresholdValue,
        bool muted, string? detailText, AlertNotificationMode deliveryMode, bool trayShown, string? subject, CancellationToken cancellationToken);

    private readonly Func<string, string, BalloonIcon, string, string, int, bool> _showToast;
    private readonly SendAlertWithTray _sendAlert;

    /* #9142: the tray is one channel among several. A toast that throws must not stop the send that follows it, and a tray
       that has no taskbar is logged once and skipped, not logged as an error for every alert. */
    private readonly TrayChannelGate _trayGate;
    private readonly Func<int, AlertNotificationMode?> _resolveServerDeliveryOverride;
    private readonly RecordHeld? _recordHeld;
    private readonly Func<AlertMuteContext, bool>? _isAlertMuted;

    /* #7086: writes the digest row of a held fire. A seam of its own so the existing test constructor keeps its shape. */
    internal delegate Task<AlertDelivery?> RecordHeld(
        string metricName, string serverName, string currentValue, string thresholdValue,
        int serverId, AlertContext? context, double? numericCurrentValue, double? numericThresholdValue,
        string? detailText, AlertHold hold, string? subject, CancellationToken cancellationToken);

    public LiteAlertDeliverer(
        EmailAlertService emailAlertService,
        MuteRuleService muteRuleService,
        ServerManager serverManager,
        Func<SystemTrayService?> trayService,
        Dispatcher dispatcher)
    {
        ArgumentNullException.ThrowIfNull(emailAlertService);
        ArgumentNullException.ThrowIfNull(muteRuleService);
        ArgumentNullException.ThrowIfNull(serverManager);
        ArgumentNullException.ThrowIfNull(trayService);
        ArgumentNullException.ThrowIfNull(dispatcher);

        _trayGate = new TrayChannelGate(message => AppLogger.Warn("Alerts", message));
        _isAlertMuted = muteRuleService.IsAlertMuted;

        _showToast = (title, message, icon, serverName, metricName, serverId) =>
        {
            var tray = trayService();
            if (tray == null)
            {
                /* #9142: no tray (a headless start, or an icon that could not be created) is not a delivery. */
                return false;
            }

            /* The tray icon is a WPF element; the engine's continuations normally resume on the
               dispatcher already (no ConfigureAwait(false) anywhere in the chain), but marshal
               defensively so a pool-thread caller can't crash the balloon. */
            if (dispatcher.CheckAccess())
            {
                return tray.ShowSnoozableNotification(title, message, icon, serverName, metricName, serverId, muteRuleService);
            }

            return dispatcher.Invoke(() =>
                tray.ShowSnoozableNotification(title, message, icon, serverName, metricName, serverId, muteRuleService));
        };

        _sendAlert = (metricName, serverName, currentValue, thresholdValue, serverId, context,
                numericCurrentValue, numericThresholdValue, muted, detailText, deliveryMode, trayShown, subject, cancellationToken) =>
            emailAlertService.TrySendAlertEmailAsync(
                metricName, serverName, currentValue, thresholdValue, serverId, context,
                numericCurrentValue: numericCurrentValue, numericThresholdValue: numericThresholdValue,
                muted: muted, detailText: detailText, deliveryMode: deliveryMode, trayShown: trayShown,
                subject: subject, cancellationToken: cancellationToken);

        /* #1236: the per-server delivery-mode override for serverId, or null to inherit the global
           App.AlertDeliveryMode. serverId is the deterministic hash of the storage name (the same mapping
           the alert engine keys on), so the lookup back to the ServerConnection is a scan — and it lives on
           ServerManager rather than here because the connection-edge and AG alerts, which bypass this
           deliverer entirely, have to reach the same answer. */
        _resolveServerDeliveryOverride = serverManager.ResolveAlertDeliveryModeOverride;

        _recordHeld = (metricName, serverName, currentValue, thresholdValue, serverId, context,
                numericCurrentValue, numericThresholdValue, detailText, hold, subject, cancellationToken) =>
            emailAlertService.RecordHeldAlertAsync(
                metricName, serverName, currentValue, thresholdValue, serverId, context,
                numericCurrentValue, numericThresholdValue, detailText, hold, subject, cancellationToken);
    }

    /// <summary>Test ctor: injected toast/send/override seams, no WPF or SMTP dependencies. The toast counts as shown unless it throws.</summary>
    internal LiteAlertDeliverer(
        ShowToast showToast,
        SendAlert sendAlert,
        Func<int, AlertNotificationMode?> resolveServerDeliveryOverride,
        RecordHeld? recordHeld = null,
        Func<AlertMuteContext, bool>? isAlertMuted = null)
        : this(
            (title, message, icon, serverName, metricName) =>
            {
                showToast(title, message, icon, serverName, metricName);
                return true;
            },
            (metricName, serverName, currentValue, thresholdValue, serverId, context, numericCurrentValue, numericThresholdValue,
                muted, detailText, deliveryMode, _, _, cancellationToken) =>
                sendAlert(metricName, serverName, currentValue, thresholdValue, serverId, context, numericCurrentValue,
                    numericThresholdValue, muted, detailText, deliveryMode, cancellationToken),
            resolveServerDeliveryOverride,
            recordHeld,
            trayGate: null,
            isAlertMuted)
    {
    }

    /// <summary>
    /// Test ctor for the tray as a channel (#9142): the toast says whether it was shown, the send is told, and the gate's
    /// log is the caller's.
    /// </summary>
    internal LiteAlertDeliverer(
        Func<string, string, BalloonIcon, string, string, bool> showToast,
        SendAlertWithTray sendAlert,
        Func<int, AlertNotificationMode?> resolveServerDeliveryOverride,
        RecordHeld? recordHeld,
        TrayChannelGate? trayGate,
        Func<AlertMuteContext, bool>? isAlertMuted = null)
    {
        _isAlertMuted = isAlertMuted;
        _showToast = (title, message, icon, serverName, metricName, _) => showToast(title, message, icon, serverName, metricName);
        _sendAlert = sendAlert;
        _resolveServerDeliveryOverride = resolveServerDeliveryOverride;
        _recordHeld = recordHeld;
        _trayGate = trayGate ?? new TrayChannelGate(message => AppLogger.Warn("Alerts", message));
    }

    /// <summary>
    /// <see cref="DeliverAndReportAsync"/> with the answer discarded, so there is one delivery path and not a
    /// reporting one beside a silent one.
    /// </summary>
    public Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default) =>
        DeliverAndReportAsync(outcome, cancellationToken);

    /// <summary>
    /// The delivery, with what the channels did (#4752). Hand-written: the interface declares it REQUIRED (CONTRIBUTING,
    /// Two-Store Parity).
    ///
    /// <para>A combined send returns the delivery its history row was written with, so the engine sees "every channel failed"
    /// (<see cref="FailedSendBackoff.EveryChannelFailed"/>). With no email or webhook it is the toast's, a muted alert
    /// attempts nothing, and neither is a failure. A Per-event split uses <see cref="FailedSendBackoff.ReportForSplit"/>
    /// (#4822). <c>null</c> is "unreported", read as delivered. A throw other than the caller's cancel returns
    /// <see cref="AlertDelivery.DelivererFailed"/> (#8246) so the engine retries.</para>
    ///
    /// <para>The caller's cancel throws before any history row is written.</para>
    /// </summary>
    public async Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default)
    {
        if (outcome is null)
        {
            throw new ArgumentNullException(nameof(outcome));
        }

        /* #5320 (part of #4348): the statement filter runs at this choke point, so a caller that hands an outcome
           straight here (any direct caller) is filtered like an
           engine alert. An outcome AlertEngine.FireAsync already filtered is remembered by the filter and passes
           through untouched, so nothing is judged twice. Never throws. */
        outcome = AlertStatementFilter.Apply(outcome);

        var trayShown = false;
        try
        {
            var serverId = int.Parse(outcome.ServerKey, CultureInfo.InvariantCulture);

            /* #7086: the evaluator held this fire back from paging. No toast, no send, no per-event split: one digest row,
               with the reason on its routing record. A mute rule wins: a muted and held fire takes the muted road below. */
            if (outcome.Hold is { } hold && !outcome.Muted)
            {
                if (_recordHeld is null)
                {
                    return AlertDelivery.RoutedToDigest();
                }

                return await _recordHeld(
                    outcome.MetricName, outcome.ServerName, outcome.CurrentValue, outcome.ThresholdValue,
                    serverId, outcome.Context, outcome.NumericCurrentValue, outcome.NumericThresholdValue,
                    AlertDetailText.WithSampleAge(outcome.DetailText, outcome.Context), hold, outcome.Subject, cancellationToken);
            }

            /* #1236: a per-server override (Manage Servers -> Edit) wins over the global delivery mode;
               null inherits App.AlertDeliveryMode. Resolved HERE, for every metric, because #3430's
               per-metric repeat ceiling in the shared send core turns on it — and the fan-out that ceiling
               bounds is at its worst on the metrics that never had an incident to split (one CPU threshold
               breached on fifteen servers is fifteen metric-level cooldown keys). The #1141 split below
               still only applies to the three metrics that carry incidents. */
            var deliveryMode = AlertDeliveryModeResolver.Resolve(
                _resolveServerDeliveryOverride(serverId), App.AlertDeliveryMode);

            /* #8246: the Per-event split is decided by the shared rule Darling's deliverer reads (Per-event mode, and a
               context that carries incidents), so a family that gains incidents pages per incident in both apps or in
               neither. Every other delivery is one send with the outcome's numerics. Judged before the toast (#14641). */
            var messages = PerEventNotification.Splits(deliveryMode, outcome.Context) ? JudgeMessages(outcome, outcome.Context) : null;
            var nothingToSend = outcome.Muted || (messages is not null && messages.TrueForAll(m => m.Muted));

            /* Toast BEFORE the send, matching the old loop's order in every branch. #9142: the toast is one channel, not the
               gate to the others. A tray that throws (no taskbar in a session no one is signed in to) used to land in the catch
               below, so the email and webhook sends and the history row never happened and the engine retried the whole alert
               on its failed-send backoff. The gate contains the throw, and the send is told whether a balloon really appeared. */
            if (!nothingToSend)
            {
                trayShown = _trayGate.Run(() => _showToast(
                    outcome.MetricName,
                    $"{outcome.ServerName}: {outcome.ShortMessage}",
                    ToastIconFor(outcome.MetricName, outcome.Context),
                    outcome.ServerName,
                    outcome.MetricName,
                    serverId));
            }

            /* #5642: the sample-age line rides the history row's detail_text and every channel's prose exactly once,
               whichever way the engine built the text. The age is the one the engine computed when the alert fired
               (outcome.Context.NewestSample), never recomputed here; no line when the context carries none. */
            var detailText = AlertDetailText.WithSampleAge(outcome.DetailText, outcome.Context);

            if (messages is not null)
            {
                return WithToast(await SendPerEventAsync(outcome, messages, serverId, deliveryMode, trayShown, cancellationToken), trayShown);
            }

            return WithToast(await _sendAlert(
                outcome.MetricName, outcome.ServerName, outcome.CurrentValue, outcome.ThresholdValue,
                serverId, outcome.Context, outcome.NumericCurrentValue, outcome.NumericThresholdValue,
                outcome.Muted, detailText, deliveryMode, trayShown, outcome.Subject, cancellationToken), trayShown);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            /* #4752: the token now reaches the webhook posts, so a cancel can land in the middle of one, and
               EmailAlertService lets it through before it writes a history row. It leaves as the cancellation
               it is: the engine that asked to stop is not told its abandoned delivery failed. */
            throw;
        }
        catch (Exception ex)
        {
            AppLogger.Error("Alerts", $"Alert delivery failed for {outcome.MetricName} on {outcome.ServerName}: {ex.Message}", ex);
            return WithToast(AlertDelivery.DelivererFailed(ex.Message), trayShown);
        }
    }

    private static AlertDelivery? WithToast(AlertDelivery? delivery, bool trayShown) =>
        trayShown && delivery is { ReachedSomebody: false } ? delivery with { ReachedSomebody = true } : delivery;

    /// <summary>
    /// The toast icon: Error when the alert fired Critical, Warning when it fired Warning. An alert with no graded tier
    /// is Error for deadlocks and poison waits, Warning otherwise. #10092: the icon's word must match the grid row, so
    /// the decision is <see cref="AlertHistoryRowSeverity.DescribeFired"/> over the context's severity override.
    /// </summary>
    internal static BalloonIcon ToastIconFor(string metricName, AlertContext? context) =>
        AlertHistoryRowSeverity.DescribeFired(metricName, context?.SeverityOverride).Severity == "critical"
            ? BalloonIcon.Error
            : BalloonIcon.Warning;

    /// <summary>One message of a Per-event split, with its own detail text and whether a mute rule silences it.</summary>
    private sealed record JudgedMessage(PerEventNotification.Message Message, string? DetailText, bool Muted);

    /* #14641: the engine judged the whole alert, where a scoped rule must match every incident. Each message of the split is
       judged on its own text. A whole that is muted stays muted for every message. */
    private List<JudgedMessage> JudgeMessages(AlertOutcome outcome, AlertContext context)
    {
        var judged = new List<JudgedMessage>();
        foreach (var message in PerEventNotification.Split(context, App.AlertPerEventMaxPerCycle))
        {
            var text = PerEventNotification.DetailText(context, outcome.DetailText, message);
            judged.Add(new JudgedMessage(message, text, outcome.Muted || IsMuted(outcome, text)));
        }

        return judged;
    }

    private bool IsMuted(AlertOutcome outcome, string? messageText)
    {
        if (_isAlertMuted is null)
        {
            return false;
        }

        try
        {
            /* Lite has no digest rules, so nothing is held here. */
            return MuteJudgment.Judge(_isAlertMuted, digestWindowReason: null, MuteJudgment.ContextFor(
                outcome.ServerName, outcome.ServerKey, outcome.MetricName, messageText, externalSource: null)).Muted;
        }
        catch (Exception ex)
        {
            /* A mute check that throws mutes nothing. */
            AppLogger.Warn("Alerts", $"Mute check for one event of {outcome.MetricName} on {outcome.ServerName} failed: {ex.Message}");
            return false;
        }
    }

    /* #1141: in Per-event mode, deliver one notification per distinct incident (capped at
       AlertPerEventMaxPerCycle, with a trailing "+N more" that still carries the remaining
       fingerprints) instead of one batched summary card. The engine's edge-triggered gating already
       decided whether to fire; this only shapes delivery. A muted message is still sent on, flagged, so its row is written. */
    private async Task<AlertDelivery?> SendPerEventAsync(
        AlertOutcome outcome, List<JudgedMessage> messages, int serverId,
        AlertNotificationMode deliveryMode, bool trayShown, CancellationToken cancellationToken)
    {
        var deliveries = new List<AlertDelivery?>();
        foreach (var (msg, detailText, muted) in messages)
        {
            /* Each per-event row keeps the alert's measurement (#8246): the engine reads the newest open row's value back
               as the level it last announced (Volume Free Space's free percent, PVS's percent), and the history shows the
               value the threshold was judged against. The incident's count is the card's current-value text, and the row's
               numeric only for an alert that has no measurement of its own (#1830: the overflow message's "+N more
               incident(s)" text is unparseable, and the store's text fallback silently recorded 0 for it). The threshold is
               the outcome's, unchanged. */
            deliveries.Add(await _sendAlert(
                outcome.MetricName, outcome.ServerName, msg.CurrentValue, outcome.ThresholdValue, serverId,
                msg.Context, outcome.NumericCurrentValue ?? msg.NumericValue, outcome.NumericThresholdValue, muted,
                AlertDetailText.WithSampleAge(detailText, msg.Context),
                deliveryMode, trayShown && !muted, outcome.Subject, cancellationToken));
        }

        /* N sends, N rows: the split reports the one delivery the engine acts on (#4822). */
        var report = FailedSendBackoff.ReportForSplit(deliveries);

        /* Null: nothing was attempted or held by the cooldown. The engine reads null as delivered, which is right when every
           message is muted. */
        return report is null && messages.Exists(m => !m.Muted) && !trayShown && deliveries.TrueForAll(d => d is not null)
            ? AlertDelivery.NoChannelApplies()
            : report;
    }
}
