/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitorLite.Services;

/// <summary>
/// #11847: the cancellation a refresh pass hands to every store read it starts, without a token parameter on each of the reads
/// (the Viewer's <c>ViewerReadScope</c>, #9194, in Lite). A pass runs inside a scope (<see cref="Enter"/>), and a store read that
/// was given no token of its own takes the scope's: the read-lock wait and the open take it (<c>LocalDataService.OpenConnectionAsync</c>)
/// and a running statement is interrupted by it (<c>LockedConnection.CreateCommand</c>). A newer request that supersedes the pass
/// cancels the token, so the read the pass was waiting on stops and the replay starts at once instead of queueing behind it.
///
/// <para>Work that serves more than one caller (the Collection Health memo, the archive watermark and span single-flights, the
/// alert sweep) clears the scope first (<see cref="Clear"/>) so one pass being superseded never cancels a read another caller
/// still needs.</para>
/// </summary>
internal static class ReadScope
{
    private static readonly AsyncLocal<CancellationToken> Ambient = new();

    /// <summary>The scope the calling flow runs in, or a token that never cancels when there is none.</summary>
    internal static CancellationToken Current => Ambient.Value;

    /// <summary>True when the calling flow's scope was cancelled: a failure it sees then is the residue of the stop, not a fault to log.</summary>
    internal static bool IsCancelled => Ambient.Value.IsCancellationRequested;

    /// <summary>Runs the rest of the calling async flow (and what it starts) in <paramref name="token"/>'s scope. The change stays
    /// inside the calling async method and does not reach its caller.</summary>
    internal static void Enter(CancellationToken token) => Ambient.Value = token;

    /// <summary>Takes the calling flow out of any scope.</summary>
    internal static void Clear() => Ambient.Value = default;

    /// <summary>The token a read uses: its own when it has one, otherwise the scope's.</summary>
    internal static CancellationToken Effective(CancellationToken own) => own.CanBeCanceled ? own : Ambient.Value;

    /// <summary>
    /// The body of an <c>async void</c> event handler that can run inside a pass's scope. A handler a pass raises synchronously (the
    /// slicer strip's carried selection) starts in the pass's scope, so when the pass is superseded its read is cancelled. A cancel
    /// that leaves an <c>async void</c> method is rethrown on the dispatcher and shows the app's error dialog, so here it ends the
    /// handler quietly (the replay reloads what it was reading). Any other failure is logged unless the scope was cancelled: then it
    /// is the residue of the stop (#11847).
    /// </summary>
    internal static async Task RunHandlerAsync(Func<Task> body, Action<Exception> logFailure)
    {
        try
        {
            await body();
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            if (!IsCancelled)
            {
                logFailure(ex);
            }
        }
    }
}
