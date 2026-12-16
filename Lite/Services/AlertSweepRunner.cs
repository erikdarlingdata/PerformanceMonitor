/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Runs the post-round alert checks with one sweep in flight at a time (#11847).
///
/// <para><b>Why.</b> The Overview refresh used to start a sweep of every server's check on every round, and a round that ended
/// while the last sweep was still running started a second sweep on top of it. The checks' collected-store reads (forced-plan
/// failures, poison waits) then queued behind each other and behind the tabs' reads for the shared archive-read slots. The alert
/// reads now take their own one-slot <see cref="ArchiveReadLimiter.Alerts"/>, so they serialize there and no longer compete with the
/// tabs. This runner's part is that a sweep never overlaps the next one.</para>
///
/// <para><b>Servers run concurrently.</b> Within a sweep every server's check starts at once. A check also waits on network I/O,
/// the live msdb reads and the alert delivery, which take up to their connect and command timeouts on an unresponsive server. Run
/// in a fixed order, one such server would delay every later server's alerts by that long. Run together, the store reads still
/// serialize on the alert limiter and the network waits overlap.</para>
///
/// <para><b>One sweep at a time.</b> A request that arrives while a sweep runs does not start a second one. It keeps the
/// newest list of summaries as the one pending sweep, which runs when the current one ends. A second request in the
/// meantime replaces the first pending list: it covers every server the older list did, with fresher numbers, so no
/// server's check is skipped, it only runs once with newer data. A sweep ends when its slowest check ends, so a check that waits
/// out a timeout holds the next sweep until then. Called on the UI thread, so the checks continue on it, exactly as the
/// fire-and-forget calls did.</para>
///
/// <para><b>Errors.</b> A check that throws is logged and the other servers' checks go on: one server's failure never costs
/// another its alert check. The check itself keeps its own handling (the engine's failure streak log).</para>
/// </summary>
internal sealed class AlertSweepRunner
{
    private readonly Func<ServerSummaryItem, Task> _check;
    private readonly object _gate = new();
    private bool _running;
    private IReadOnlyList<ServerSummaryItem>? _pending;

    /// <param name="check">One server's whole alert check.</param>
    internal AlertSweepRunner(Func<ServerSummaryItem, Task> check)
    {
        _check = check;
    }

    /// <summary>
    /// Asks for a sweep over <paramref name="summaries"/>. When none is running, starts one and returns its task, which ends
    /// when that sweep and any sweep queued behind it have run. When one is running, marks this list pending and returns a
    /// completed task.
    /// </summary>
    internal Task RequestAsync(IReadOnlyList<ServerSummaryItem> summaries)
    {
        lock (_gate)
        {
            if (_running)
            {
                _pending = summaries;
                return Task.CompletedTask;
            }

            _running = true;
        }

        return RunAsync(summaries);
    }

    /// <summary>One server's check with its own catch, so a throw (even before the check's first await) reaches only the log.</summary>
    private async Task CheckOneAsync(ServerSummaryItem summary)
    {
        try
        {
            await _check(summary);
        }
        catch (Exception ex)
        {
            AppLogger.Warn("Alerts", $"Alert check failed for {summary.DisplayName}: {ex.Message}");
        }
    }

    private async Task RunAsync(IReadOnlyList<ServerSummaryItem> batch)
    {
        /* #11847: a sweep asked for from inside a refresh pass's async flow would inherit the pass's scope, and the pass being
           superseded would then interrupt every server's check. A sweep belongs to no pass: it runs with no scope. */
        ReadScope.Clear();
        while (true)
        {
            await Task.WhenAll(batch.Select(CheckOneAsync));

            lock (_gate)
            {
                if (_pending == null)
                {
                    _running = false;
                    return;
                }

                batch = _pending;
                _pending = null;
            }
        }
    }
}
