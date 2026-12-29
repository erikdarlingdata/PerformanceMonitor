/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading;
using PerformanceMonitor.Ui;

namespace PerformanceMonitorLite.Helpers;

/// <summary>
/// Owns the cancellation of a server tab's "Get Actual Plan" re-run. The re-run has no command timeout (#7181), so its token is the only thing that stops it on the monitored server.
/// <see cref="CancelForClose"/> (tab closed or server removed) also lets the late completion see <see cref="IsClosed"/> and skip the message box or plan tab.
/// <see cref="Cancel"/> is the Cancel button: the tab stays open.
/// </summary>
internal sealed class ActualPlanRunScope
{
    private BackgroundCancelSource? _cts;

    /// <summary>True once the owning tab was closed; a run that ends after this must not touch the UI.</summary>
    public bool IsClosed { get; private set; }

    /// <summary>Starts a run and returns its token. After the tab closed, the token is already cancelled.</summary>
    public CancellationToken Begin()
    {
        _cts?.Dispose();
        _cts = new BackgroundCancelSource();
        if (IsClosed) _cts.Cancel();
        return _cts.Token;
    }

    /// <summary>The Cancel button: stops the run in flight, if any.</summary>
    public void Cancel() => _cts?.Cancel();

    /// <summary>The tab was closed: stops the run in flight and marks the scope closed.</summary>
    public void CancelForClose()
    {
        IsClosed = true;
        _cts?.Cancel();
    }
}
