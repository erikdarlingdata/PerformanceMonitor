/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Notifications;

/// <summary>
/// The one definition of how an alert reads in an operator's log (#1681). Firings and resolutions share one
/// shape and field order with an explicit TRIGGERED / RESOLVED marker, so a log never shows "Recovered" with no
/// firing before it. It returns the message and leaves logging to the caller, because the callers use three
/// logging stacks (<c>ILogger</c> in the engine and Darling, Lite's <c>AppLogger</c>).
/// </summary>
public static class AlertFiringLog
{
    /// <summary>
    /// The line for an alert that just FIRED. Severity is spelled out rather than left to the log level, so a
    /// reader filtering on text need not know how each app maps severity to level. A muted alert is still
    /// logged, flagged: muting suppresses the notification channels, not the operator's ability to find the
    /// event afterwards.
    /// </summary>
    /// <param name="shortMessage">
    /// Optional, because <c>AlertOutcome.ShortMessage</c> is nullable and most conditions never set one. When
    /// absent the line stops after the server name instead of ending in a dangling colon.
    /// </param>
    public static string Fired(
        string serverName, string metricName, string severity, string? shortMessage, bool muted, bool held = false) =>
        $"ALERT TRIGGERED [{severity}] {metricName} on {serverName}"
        + (string.IsNullOrWhiteSpace(shortMessage) ? string.Empty : $": {shortMessage}")
        + (muted ? " [muted]" : held ? " [held for digest]" : "");

    /// <summary>
    /// The line for a SCHEDULED REPORT that was produced and handed to the channels (#6215): the collector-cost
    /// digest, the fleet-sweep rollup and the analysis singles digest. A report is not a condition that went
    /// wrong, so it must not read as <c>ALERT TRIGGERED</c> or be logged at Warning, the level the Windows event
    /// log keeps. Same shape as <see cref="Fired"/> after the marker, with the same muted flag.
    /// </summary>
    public static string Report(string serverName, string metricName, string? shortMessage, bool muted) =>
        $"SCHEDULED REPORT {metricName} on {serverName}"
        + (string.IsNullOrWhiteSpace(shortMessage) ? string.Empty : $": {shortMessage}")
        + (muted ? " [muted]" : "");

    /// <summary>
    /// The line for an alert that CLEARED — the other half of the pair, in the same shape so the two grep
    /// together and read as one story.
    /// </summary>
    public static string Resolved(string serverName, string metricName, string message) =>
        $"ALERT RESOLVED {metricName} on {serverName}: {message}";
}
