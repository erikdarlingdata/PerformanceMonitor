/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Alerting;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Which servers have a "Server Unreachable" send still running (#4795), so the loop does not send the same retry
/// twice. The loop never waits on SMTP or a webhook, and the retry's due time moves only when the send's answer is
/// recorded.
/// <para><see cref="Begin"/> runs before the hand-off and <see cref="End"/> in a <c>finally</c>. <see cref="RetryDueUtc"/>
/// is none while a send runs. The tracker is not cleared at dispatch: that would end the failed-send streak, and the
/// next failure would wait a minute instead of doubling.</para>
/// <para>Counted, so overlapping sends for one server hold the retry until the last ends. UI thread only, like the
/// connection dictionaries in <c>MainWindow</c>.</para>
/// </summary>
public sealed class ConnectionAlertSendsInFlight
{
    private readonly Dictionary<string, int> _running = new(StringComparer.Ordinal);

    /// <summary>A send for the server has been handed off and has not answered yet.</summary>
    public void Begin(string serverId) =>
        _running[serverId] = _running.TryGetValue(serverId, out var count) ? count + 1 : 1;

    /// <summary>One send for the server has answered, failed or been given up on. An <see cref="End"/> nobody
    /// began is nothing.</summary>
    public void End(string serverId)
    {
        if (!_running.TryGetValue(serverId, out var count))
        {
            return;
        }

        if (count <= 1)
        {
            _running.Remove(serverId);
        }
        else
        {
            _running[serverId] = count - 1;
        }
    }

    /// <summary>When the server's retry is due, for <see cref="PerformanceMonitor.Common.ConnectionAlertPolicy.Decide"/>:
    /// null while a send runs, otherwise what <paramref name="retries"/> holds at <paramref name="nowUtc"/> (#4732: a due
    /// time a backward clock step left too far ahead comes back as <paramref name="nowUtc"/>).</summary>
    public DateTime? RetryDueUtc(string serverId, FailedSendRetryTracker retries, DateTime nowUtc) =>
        _running.ContainsKey(serverId) ? null : retries.DueUtc(serverId, nowUtc);
}
