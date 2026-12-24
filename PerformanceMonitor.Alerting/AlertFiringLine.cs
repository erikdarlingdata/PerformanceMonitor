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

/// <summary>One alert firing as the log writes it (#10047).</summary>
/// <param name="Line">The text to log.</param>
/// <param name="IsRecovery">True for a recovery notice ("Server Restored", "Capture Restored"), logged at Information. Any other firing is logged at Warning.</param>
public readonly record struct AlertFiringLogEntry(string Line, bool IsRecovery);

/// <summary>
/// Decides how a firing reads in the log (#10047). A recovery ("Server Restored" fires with no severity) must not log as
/// <c>ALERT TRIGGERED [Warning]</c>, which would count in the Windows event log and the start's warning count
/// (<see cref="AlertFiringLog"/>, #1681, #6215). Returns data because the callers log through two stacks
/// (<c>ILogger</c> in the engine and Darling, Lite's <c>AppLogger</c>).
/// </summary>
public static class AlertFiringLine
{
    /// <summary>
    /// The log entry for an alert that just fired. A metric name <see cref="AlertMetricClassifier.IsResolution"/>
    /// accepts is a recovery: its line is <see cref="AlertFiringLog.Resolved"/>, using <paramref name="recoveryMessage"/>
    /// when given. Any other name gets <see cref="AlertFiringLog.Fired"/>.
    /// </summary>
    public static AlertFiringLogEntry For(
        string serverName, string metricName, string severity, string? shortMessage, bool muted, bool held = false,
        string? recoveryMessage = null) =>
        AlertMetricClassifier.IsResolution(metricName)
            ? new AlertFiringLogEntry(
                AlertFiringLog.Resolved(serverName, metricName, recoveryMessage ?? shortMessage ?? string.Empty), true)
            : new AlertFiringLogEntry(AlertFiringLog.Fired(serverName, metricName, severity, shortMessage, muted, held), false);
}
