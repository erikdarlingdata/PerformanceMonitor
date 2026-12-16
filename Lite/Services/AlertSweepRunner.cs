/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// Runs the post-round alert checks one server after another, with one sweep in flight at a time (#11847).
///
/// <para><b>Why.</b> The Overview refresh used to start every server's check at the same instant. Each check's
/// collected-store reads (forced-plan failures, poison waits) then began in the same millisecond, queued behind each other
/// for the archive-read slots and shared DuckDB's threads with the tab the user was looking at. One server at a time keeps
/// each read near its solo time, and an alert fires a few seconds later at most.</para>
///
/// <para><b>One sweep at a time.</b> A request that arrives while a sweep runs does not start a second one. It keeps the
/// newest list of summaries as the one pending sweep, which runs when the current one ends. A second request in the
/// meantime replaces the first pending list: it covers every server the older list did, with fresher numbers, so no
/// server's check is skipped, it only runs once with newer data. Called on the UI thread, so the checks continue on it,
/// exactly as the fire-and-forget calls did.</para>
///
/// <para><b>Errors.</b> A check that throws is logged and the sweep goes on to the next server: one server's failure
/// never costs another its alert check. The check itself keeps its own handling (the engine's failure streak log).</para>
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

    private async Task RunAsync(IReadOnlyList<ServerSummaryItem> batch)
    {
        while (true)
        {
            foreach (var summary in batch)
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
