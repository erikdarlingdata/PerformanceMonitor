/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Alerting;

/// <summary>
/// A condition-recovered notification on an active to inactive transition, with Lite's tray toast strings. It bypasses
/// <see cref="IAlertDeliverer"/> (optional host callback). Darling also posts it to the fired alert's channels (#5825,
/// <c>DarlingAlertDeliverer.DeliverResolutionAsync</c>).
/// </summary>
/// <param name="ServerKey">The engine's stable identity for the server.</param>
/// <param name="ServerName">Display name (already embedded in <see cref="Message"/>).</param>
/// <param name="MetricName">The alert metric that recovered (e.g. "High CPU"), for host filtering.</param>
/// <param name="Title">Lite's toast title, verbatim (e.g. "CPU Resolved", "Blocking Cleared").</param>
/// <param name="Message">Lite's toast message, verbatim (e.g. "SERVER: Total CPU back to 12%").</param>
/// <param name="SubjectDedupKey">The dedup key of the one subject (a pool, a member, a database) that recovered, or null when
/// the whole metric did. It equals the <see cref="AlertOutcome.SubjectDedupKey"/> of that subject's fires (#13440).</param>
public sealed record AlertResolution(
    string ServerKey,
    string ServerName,
    string MetricName,
    string Title,
    string Message,
    string? SubjectDedupKey = null);
