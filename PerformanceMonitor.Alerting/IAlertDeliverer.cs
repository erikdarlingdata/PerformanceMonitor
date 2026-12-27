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
/// One fired alert as the shared engine emits it: everything a host needs to record and send it.
/// </summary>
/// <param name="ServerKey">The engine's stable identity for the server (see <see cref="IAlertStateStore"/>).</param>
/// <param name="ServerName">Display name rendered in notifications.</param>
/// <param name="MetricName">Metric name, the key for mute rules, severity and history filtering.</param>
/// <param name="CurrentValue">Human-readable current value.</param>
/// <param name="ThresholdValue">Human-readable threshold it breached.</param>
/// <param name="Context">Structured detail (<see cref="AlertContextBuilders"/>), or null.</param>
/// <param name="DetailText">
/// Flat plain-text detail, or null. A self-alert has no <paramref name="Context"/>, so this is its only text, and
/// every channel renders it (#3297), suppressed for an engine alert so content is not printed twice.
/// </param>
/// <param name="NumericCurrentValue">Numeric current value for history charting, when the metric has one.</param>
/// <param name="NumericThresholdValue">Numeric threshold twin of <paramref name="NumericCurrentValue"/>.</param>
/// <param name="Muted">A mute rule matched: the host records the alert but must not toast or send it.</param>
/// <param name="Severity">Severity override (#1136), or null for the per-metric map.</param>
/// <param name="ShortMessage">One-line summary without the server-name prefix, composed by the engine.</param>
/// <param name="DisplayName">
/// Name shown in titles instead of <paramref name="MetricName"/>, or null. Custom rules key history, mute and
/// cooldown on the immutable <paramref name="MetricName"/> (<c>"Custom:&lt;id&gt;"</c>).
/// </param>
/// <param name="Hold">
/// #7086: held back from paging. Recorded as a digest row (<see cref="AlertDelivery.RoutedToDigest"/>,
/// <see cref="AlertContext.Routing"/>) and nothing is sent. <paramref name="Muted"/> wins.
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
    AlertHold? Hold = null)
{
    /// <summary>The subject (a pool, a member, a database) this fire is about, for a metric whose subjects clear one at a time (#13440).
    /// Not its dedup key, which changes when the server is renamed. Null when one clear closes the whole metric.</summary>
    public string? Subject { get; init; }
}

/// <summary>
/// The record-and-send seam of the shared alert engine, called once per fired alert (with
/// <see cref="IAlertEngineSettings"/> and <see cref="IAlertStateStore"/>). History rows and delivery-mode fan-out
/// (#1141) are each app's deliverer's concern.
/// </summary>
public interface IAlertDeliverer
{
    /// <summary>
    /// Records and (unless <see cref="AlertOutcome.Muted"/>) sends one fired alert. Implementations
    /// must not throw for channel failures — a dead SMTP server must not abort the engine's sweep.
    /// </summary>
    Task DeliverAsync(AlertOutcome outcome, CancellationToken cancellationToken = default);

    /// <summary>
    /// <see cref="DeliverAsync"/>, then what the channels did (#3580), or <c>null</c> for no single answer.
    /// <para>Separate because <see cref="DeliverAsync"/> must not throw on channel failures. The two document-class
    /// self-alerts gate once a day on "was one delivered", and <c>AlertEngine.FireAsync</c> retries a fire whose every
    /// channel failed (#4752).</para>
    /// <para>Required, not defaulted (CONTRIBUTING's Two-Store Parity rule). <c>null</c> means unreported, treated as
    /// delivered. A known failure is <see cref="AlertDelivery.ChannelFailed"/>.</para>
    /// </summary>
    Task<AlertDelivery?> DeliverAndReportAsync(AlertOutcome outcome, CancellationToken cancellationToken = default);
}
