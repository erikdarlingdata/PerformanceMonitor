/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;

namespace PerformanceMonitor.Ui;

/// <summary>
/// <para>Orders the loads that paint one surface, so the paint that lands is the one from the load that started LAST. A
/// loader claims a generation for its surface on entry and asks after each await whether a newer load for that surface has
/// begun, returning without painting if so.</para>
///
/// <para><b>Why a generation and not a scope re-verify.</b> A scope re-verify (#2924) only drops a paint, so it is safe only
/// where something is certain to repaint (the Viewer's coalescing replay in <c>RefreshVisibleAsync</c> and its siblings). Lite
/// had no replay (#2933), so a re-verify there suppresses a paint nothing redoes. A generation drops only when a newer load
/// for the same surface has started, so the surface always has a live writer and the highest generation paints.</para>
///
/// <para><b>It orders reads that carry the SAME scope.</b> After A to B and back to A, the third read's scope equals the
/// first's, so a scope compare cannot tell a stale answer. A generation compares identity, not value.</para>
///
/// <para><b>Keyed per surface, not per control.</b> One shared counter would let a single-grid refresh discard a whole-tab
/// load's other paints. Callers key by <c>nameof</c> the loader, so the claim and the check cannot be spelled two ways.</para>
///
/// <para><b>Not thread-safe, deliberately.</b> Every caller is a WPF event handler or dispatcher continuation, so claims and
/// checks are serialised on the UI thread.</para>
/// </summary>
internal sealed class ScopedLoadGenerations
{
    private readonly Dictionary<string, int> _generations = new(StringComparer.Ordinal);

    /// <summary>
    /// Claims the next generation for <paramref name="surface"/> and returns it. Call this at the top of a loader, BELOW any
    /// early return that means no load happens: a claim that does not go on to load discards its predecessor's paint without
    /// replacing it.
    /// </summary>
    /// <param name="surface">The painted surface, spelled the same at the claim and at every check
    /// (<c>nameof</c> the loader).</param>
    internal int Claim(string surface)
    {
        ArgumentException.ThrowIfNullOrEmpty(surface);

        var next = (_generations.TryGetValue(surface, out var current) ? current : 0) + 1;
        _generations[surface] = next;
        return next;
    }

    private readonly Dictionary<string, CancellationTokenSource> _sources = new(StringComparer.Ordinal);

    /// <summary>
    /// <see cref="Claim"/>, and a token cancelled when the next load claims the same surface (#8549). A superseded load's
    /// store reads take it, so they stop at once and free their pool slot and store IO for the newest load. The newest load's
    /// token is cancelled only by a later claim.
    /// </summary>
    internal (int Generation, CancellationToken Token) ClaimCancelling(string surface)
    {
        var generation = Claim(surface);
        if (_sources.Remove(surface, out var previous))
        {
            previous.Cancel();
            previous.Dispose();
        }

        var source = new CancellationTokenSource();
        _sources[surface] = source;
        return (generation, source.Token);
    }

    /// <summary>
    /// True when a load newer than <paramref name="generation"/> has claimed <paramref name="surface"/>, so the caller must
    /// return without painting because that newer load will.
    /// </summary>
    /// <remarks>
    /// An unknown surface reads as superseded: a check against a never-claimed surface is a caller whose claim and check are
    /// spelled differently, and "still newest" would guard nothing.
    /// </remarks>
    internal bool Superseded(string surface, int generation)
    {
        ArgumentException.ThrowIfNullOrEmpty(surface);

        return !_generations.TryGetValue(surface, out var current) || current != generation;
    }
}
