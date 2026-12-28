/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The loads one tab runs for its picked server (FinOps #13676, Recommendations #13688). Each has a cancel of its own, handed to its reads by <see cref="ViewerReadScope"/>, so
/// leaving the server cannot reach a load that starts afterwards. UI thread only.
/// </summary>
internal sealed class PickedServerLoads
{
    private readonly List<(CancellationTokenSource Cancel, Task Ended)> _running = [];

    /// <summary>Runs <paramref name="load"/> in a scope that <see cref="Leave"/> cancels, and hands it the token.</summary>
    internal async Task RunAsync(Func<CancellationToken, Task> load)
    {
        using var cancel = new CancellationTokenSource();
        var ended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entry = (cancel, ended.Task);
        _running.Add(entry);
        ViewerReadScope.Enter(cancel.Token);
        try
        {
            await load(cancel.Token);
        }
        finally
        {
            _running.Remove(entry);
            ended.SetResult();
        }
    }

    /// <summary>Cancels every load that runs now. The driver opens a connection for each cancel request, so CancelAsync keeps that off the UI thread.</summary>
    /// <returns>True when a load ran.</returns>
    internal bool Leave()
    {
        foreach (var (cancel, _) in _running)
        {
            _ = cancel.CancelAsync();
        }

        return _running.Count > 0;
    }

    /// <summary>Ends when every cancelled load has ended, so the next server's reads do not run beside them. Null when there is none.</summary>
    internal Task? Leaving
    {
        get
        {
            var left = _running.Where(l => l.Cancel.IsCancellationRequested).Select(l => l.Ended).ToList();
            return left.Count == 0 ? null : Task.WhenAll(left);
        }
    }
}
