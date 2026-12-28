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
/// #11847: the ambient cancellation a refresh pass hands to every store read (the Viewer's <c>ViewerReadScope</c>, #9194). A
/// read given no token takes the scope's (<see cref="Enter"/>), covering lock wait, open and running statement. A superseding
/// request cancels it so the replay does not queue behind the read.
/// <para>Work shared by several callers (health memo, archive single-flights, alert sweep) calls <see cref="Clear"/> first, so
/// one superseded pass never cancels a read another needs.</para>
/// </summary>
internal static class ReadScope
{
    private static readonly AsyncLocal<CancellationToken> Ambient = new();
    private static readonly AsyncLocal<CancellationToken> PassToken = new();

    /// <summary>The scope the calling flow runs in, or a token that never cancels when there is none.</summary>
    internal static CancellationToken Current => Ambient.Value;

    /// <summary>
    /// #13886: the token of the refresh pass the calling flow belongs to. It lives until the pass ends, where <see cref="Current"/> can be
    /// the shorter one of a read inside it. A read that outlives the one that started it links to this.
    /// </summary>
    internal static CancellationToken Pass => PassToken.Value;

    /// <summary>True when the calling flow's scope was cancelled: a failure it sees then is the residue of the stop, not a fault to log.</summary>
    internal static bool IsCancelled => Ambient.Value.IsCancellationRequested;

    /// <summary>Runs the rest of the calling async flow (and what it starts) in <paramref name="token"/>'s scope. The change stays
    /// inside the calling async method and does not reach its caller.</summary>
    internal static void Enter(CancellationToken token) => Ambient.Value = token;

    /// <summary><see cref="Enter(CancellationToken)"/>, and names the pass the flow belongs to (<see cref="Pass"/>).</summary>
    internal static void Enter(CancellationToken token, CancellationToken pass)
    {
        Ambient.Value = token;
        PassToken.Value = pass;
    }

    /// <summary>Takes the calling flow out of any scope.</summary>
    internal static void Clear() => Enter(default, default);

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
