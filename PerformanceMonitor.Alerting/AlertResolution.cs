/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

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
/// <param name="Subject">The one subject (a pool, a member, a database) that recovered, or null when the whole metric did.
/// It equals the <see cref="AlertOutcome.Subject"/> of that subject's fires (#13440).</param>
/// <param name="NotRechecked">The alert ended at its time limit and no run looked again (#13826).</param>
public sealed record AlertResolution(
    string ServerKey,
    string ServerName,
    string MetricName,
    string Title,
    string Message,
    string? Subject = null,
    bool NotRechecked = false)
{
    /// <summary>The clear is recorded and shown to nobody: no alert of this incident reached anyone, or it ended long ago, before this start.</summary>
    public bool ReachedNobody { get; init; }

    /// <summary>The alert ended long ago, before this start, or its server left while its alerts are off. Its row is stored as muted, because an open Viewer shows a toast for
    /// every new row that is not.</summary>
    public bool EndedLongAgo { get; init; }

    /// <summary>The alert is closed because its server left monitoring. No check found the condition over.</summary>
    public bool ServerRemoved { get; init; }

    /// <summary>When the alert ended, for a clear that was held while the server was silenced.</summary>
    public DateTime? EndedUtc { get; init; }

    /// <summary>All the held clears that go out in the same pass, in order and with their plain messages. Null for a single one.</summary>
    public IReadOnlyList<AlertResolution>? SentTogether { get; init; }

    /// <summary>What a channel or a toast shows. <see cref="Title"/> stays the name that the history row is matched by.</summary>
    public string Headline =>
        ServerRemoved ? $"{MetricName} Closed, Server No Longer Monitored"
        : NotRechecked ? $"{MetricName} Ended, Not Re-checked"
        : Title;
}
