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
/// Runs the post-round alert checks with one sweep in flight at a time (#11847), so sweeps do not queue their store reads
/// behind each other and the tabs'. Alert reads take their own slot, <see cref="ArchiveReadLimiter.Alerts"/>.
/// <para>All servers' checks start at once: a check waits on network I/O and timeouts, so a fixed order would delay later
/// servers' alerts. A request during a sweep becomes the one pending sweep, replacing an older one. A sweep ends with its
/// slowest check. Called on the UI thread, so checks continue there. A check that throws is logged and the others go on.</para>
/// </summary>
internal sealed class AlertSweepRunner
{
    private readonly Func<ServerSummaryItem, Task> _check;
    private readonly Action? _beginSweep;
    private readonly Func<Task>? _prepareSweep;
    private readonly object _gate = new();
    private bool _running;
    private IReadOnlyList<ServerSummaryItem>? _pending;

    /// <param name="check">One server's whole alert check.</param>
    /// <param name="beginSweep">Runs before the checks of each sweep start. It must not throw.</param>
    /// <param name="prepareSweep">Awaited before the checks of each sweep start. It must not throw.</param>
    internal AlertSweepRunner(Func<ServerSummaryItem, Task> check, Action? beginSweep = null, Func<Task>? prepareSweep = null)
    {
        _check = check;
        _beginSweep = beginSweep;
        _prepareSweep = prepareSweep;
    }

    /// <summary>
    /// Asks for a sweep over <paramref name="summaries"/>. When none is running, starts one and returns its task, which ends when that
    /// sweep and any queued behind it have run. When one is running, marks this list pending and returns a completed task.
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
            if (_prepareSweep != null)
            {
                await _prepareSweep();
            }

            _beginSweep?.Invoke();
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
