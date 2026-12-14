/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One alert firing as the log writes it: the line, and whether it is a recovery (#10047).
/// </summary>
/// <param name="Line">The text to log.</param>
/// <param name="IsRecovery">
/// True when the firing is a recovery notice ("Server Restored", "Capture Restored"). The caller logs it at
/// Information. Every other firing is a condition that went wrong and is logged at Warning.
/// </param>
public readonly record struct AlertFiringLogEntry(string Line, bool IsRecovery);

/// <summary>
/// The one place that decides how a FIRING reads in the log (#10047). A recovery delivered as an alert of its own
/// ("Server Restored" is fired with no severity, and the shared map renders it as RESOLVED) used to be logged as
/// <c>ALERT TRIGGERED [Warning]</c> at Warning level like a real fault. That put a clear in the Windows event log
/// and in the start's warning count, which <see cref="AlertFiringLog"/> (#1681, #6215) keeps for a condition that
/// went wrong. The log lines stay in <see cref="AlertFiringLog"/>. This picks which one, and returns the answer
/// as data because the callers log through two stacks (<c>ILogger</c> in the engine and Darling, Lite's
/// <c>AppLogger</c>). Delivery is not touched.
/// </summary>
public static class AlertFiringLine
{
    /// <summary>
    /// The log entry for an alert that just fired. A metric name <see cref="AlertMetricClassifier.IsResolution"/>
    /// accepts is a recovery: its line is <see cref="AlertFiringLog.Resolved"/>, with <paramref name="recoveryMessage"/>
    /// when the caller has a better one than <paramref name="shortMessage"/>. Any other name gets
    /// <see cref="AlertFiringLog.Fired"/> exactly as before.
    /// </summary>
    public static AlertFiringLogEntry For(
        string serverName, string metricName, string severity, string? shortMessage, bool muted, bool held = false,
        string? recoveryMessage = null) =>
        AlertMetricClassifier.IsResolution(metricName)
            ? new AlertFiringLogEntry(
                AlertFiringLog.Resolved(serverName, metricName, recoveryMessage ?? shortMessage ?? string.Empty), true)
            : new AlertFiringLogEntry(AlertFiringLog.Fired(serverName, metricName, severity, shortMessage, muted, held), false);
}
