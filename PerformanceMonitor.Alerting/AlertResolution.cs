/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// A condition-recovered notification on an active to inactive transition. It carries Lite's tray toast strings,
/// and does not flow through <see cref="IAlertDeliverer"/>: the engine hands it to an optional host callback.
/// Darling also posts it to the channels the fired alert reached (#5825, <c>DarlingAlertDeliverer.DeliverResolutionAsync</c>).
/// </summary>
/// <param name="ServerKey">The engine's stable identity for the server.</param>
/// <param name="ServerName">Display name (already embedded in <see cref="Message"/>).</param>
/// <param name="MetricName">The alert metric that recovered (e.g. "High CPU"), for host filtering.</param>
/// <param name="Title">Lite's toast title, verbatim (e.g. "CPU Resolved", "Blocking Cleared").</param>
/// <param name="Message">Lite's toast message, verbatim (e.g. "SERVER: Total CPU back to 12%").</param>
public sealed record AlertResolution(
    string ServerKey,
    string ServerName,
    string MetricName,
    string Title,
    string Message);
