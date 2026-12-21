/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One fired alert as the shared engine emits it: everything a host needs to record it to alert history and send it
/// out. The members mirror the arguments both apps pass to <c>EmailAlertService.TrySendAlertEmailAsync</c> and
/// <c>RecordAlert</c>.
/// </summary>
/// <param name="ServerKey">The engine's stable identity for the server (see <see cref="IAlertStateStore"/>).</param>
/// <param name="ServerName">Display name rendered in notifications.</param>
/// <param name="MetricName">The alert metric name (e.g. "High CPU"), the key mute rules, severity, and history filtering match on.</param>
/// <param name="CurrentValue">Human-readable current value (e.g. "3 deadlocks in the last hour").</param>
/// <param name="ThresholdValue">Human-readable threshold it breached (e.g. "1", "80%").</param>
/// <param name="Context">Structured detail context (built by <see cref="AlertContextBuilders"/>), or null when no detail was resolvable.</param>
/// <param name="DetailText">
/// The alert's flat plain-text detail, or null. For an engine alert it renders <paramref name="Context"/>
/// (<see cref="AlertContextBuilders.ContextToDetailText"/>). A self-alert fires with <c>Context: null</c> and carries
/// its own prose here, the only place that text exists. Every delivery channel renders it (#3297), suppressed on the
/// engine case so the same content is not printed twice.
/// </param>
/// <param name="NumericCurrentValue">Numeric current value for history charting/thresholding, when the metric has one.</param>
/// <param name="NumericThresholdValue">Numeric threshold twin of <paramref name="NumericCurrentValue"/>.</param>
/// <param name="Muted">True when a mute rule matched: the host records the alert but must not toast or send it.</param>
/// <param name="Severity">Runtime severity override (e.g. low-disk WARNING vs CRITICAL, #1136), or null to use the per-metric severity map.</param>
/// <param name="ShortMessage">
/// One-line summary of the fired condition without the server-name prefix (e.g. "Total CPU at 92% (threshold: 80%)").
/// Composed by the engine because some bodies need per-row data the other fields don't carry. Interactive hosts
/// render it as <c>$"{ServerName}: {ShortMessage}"</c>, headless hosts may log or ignore it.
/// </param>
/// <param name="DisplayName">
/// Name rendered in notification titles and subjects instead of <paramref name="MetricName"/>, or null/empty for
/// built-in alerts. Custom alert rules key history, mute and cooldown on the immutable <paramref name="MetricName"/>
/// (<c>"Custom:&lt;id&gt;"</c>, rename-safe) and set this to the rule's name (newline-stripped, length-capped).
/// </param>
/// <param name="Hold">
/// #7086: the evaluator held this fire back from paging. The deliverer records it as a digest row
/// (<see cref="AlertDelivery.RoutedToDigest"/>, <see cref="AlertContext.Routing"/> set to <c>("digest", Reason)</c>)
/// and sends nothing: no email, no webhook, no investigation request, no tray toast. Null is an ordinary fire.
/// <paramref name="Muted"/> wins: a muted and held fire is recorded as muted.
/// </param>
public sealed record AlertOutcome(
    string ServerKey,
    string ServerName,
    string MetricName,
    string CurrentValue,
    string ThresholdValue,
    AlertContext? Context,
    string? DetailText,
    double? NumericCurrentValue,
    double? NumericThresholdValue,
    bool Muted,
    AlertSeverityLevel? Severity,
    string? ShortMessage = null,
    string? DisplayName = null,
    AlertHold? Hold = null);

/// <summary>
/// The record-and-send seam of the shared alert engine: the engine evaluates conditions and calls this once per fired
/// alert, and everything channel- and store-specific happens behind it. One of the three engine seams (with
/// <see cref="IAlertEngineSettings"/> and <see cref="IAlertStateStore"/>).
/// <para>
/// History-row semantics live behind this seam, per app. Lite writes one combined history row per fired alert
/// (muted ones flagged) as a side effect of its send path. The Dashboard records explicitly (<c>RecordAlert</c>), can
/// write several rows per condition, and records "Cleared/Resolved" rows on recovery. Delivery-mode fan-out (#1141
/// Summary vs Per-event) is also the deliverer's concern.
/// </para>
/// </summary>
public interface IAlertDeliverer
{
    /// <summary>
    /// Records and (unless <see cref="AlertOutcome.Muted"/>) sends one fired alert. Implementations
    /// must not throw for channel failures — a dead SMTP server must not abort the engine's sweep.
    /// </summary>
    Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default);

    /// <summary>
    /// <see cref="DeliverAsync"/>, then reports what the channels did (#3580): the <see cref="AlertDelivery"/> the
    /// deliverer recorded on the alert's history row, or <c>null</c> when it has no single answer.
    ///
    /// <para>This is a separate method because <see cref="DeliverAsync"/> must not throw for channel failures, a channel
    /// fault being the deliverer's to record. The two document-class self-alerts (the collector-cost digest and the
    /// fleet-sweep rollup) need the answer, because their once-a-day gate asks "was one delivered today", not "did this
    /// process fire one today". Since #4752 <c>AlertEngine.FireAsync</c> asks on every fire too, so a fire whose
    /// every channel failed (<see cref="AlertDelivery.Sent"/> false with a <see cref="AlertDelivery.SendError"/> set)
    /// is retried after 1, 2, 4 ... minutes, never later than the family's cooldown.</para>
    ///
    /// <para>Required, not defaulted (CONTRIBUTING's Two-Store Parity rule, which names this interface): a default
    /// body would leave Lite's deliverer and the test fakes inheriting an answer nobody wrote down. <c>null</c> means
    /// "unreported", never "failed", and every asker treats it as delivered. A deliverer that knows a send failed
    /// reports <see cref="AlertDelivery.ChannelFailed"/>, the one disposition the two document askers withhold their
    /// delivered-today stamp on.</para>
    /// </summary>
    Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default);
}
