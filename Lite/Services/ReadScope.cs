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
/// #11847: the cancellation a refresh pass hands to every store read it starts, without a token parameter on each read
/// (the Viewer's <c>ViewerReadScope</c>, #9194). A read given no token takes the scope's (<see cref="Enter"/>): the lock wait and
/// open (<c>LocalDataService.OpenConnectionAsync</c>) and the running statement (<c>LockedConnection.CreateCommand</c>).
/// A superseding request cancels the token so the replay does not queue behind the read.
///
/// <para>Work shared by several callers (the Collection Health memo, the archive single-flights, the alert sweep) calls
/// <see cref="Clear"/> first, so one pass being superseded never cancels a read another caller needs.</para>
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
    /// The body of an <c>async void</c> handler that can run inside a pass's scope. A cancel that leaves an <c>async void</c>
    /// method is rethrown on the dispatcher and shows the error dialog, so here it ends the handler quietly. Any other failure
    /// is logged unless the scope was cancelled (#11847).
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
