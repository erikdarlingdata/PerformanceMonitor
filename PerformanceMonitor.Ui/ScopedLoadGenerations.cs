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
/// <para>Orders the loads that paint one surface so the load that started LAST paints: a loader claims a generation on entry and,
/// after each await, returns without painting if a newer one has begun.</para>
/// <para>A scope re-verify (#2924) only drops a paint, so it is unsafe where nothing is certain to repaint (#2933, Lite). A
/// generation drops only for a newer load, so a live writer remains. It also orders reads with the SAME scope (A, B, A), which a
/// scope compare cannot.</para>
/// <para>Keyed per surface (<c>nameof</c> the loader), so a single-grid refresh cannot discard a whole-tab load's other paints.
/// Not thread-safe: every caller runs on the UI thread.</para>
/// </summary>
internal sealed class ScopedLoadGenerations
{
    private readonly Dictionary<string, int> _generations = new(StringComparer.Ordinal);

    /// <summary>
    /// Claims the next generation for <paramref name="surface"/>. Call it at the moment of the choice, before a check
    /// that can refuse the read: a refused choice is still the newest one (#13502). A loader that then leaves without loading ends the
    /// loading text of the load it replaced. A call that is no new choice returns before it claims.
    /// </summary>
    /// <param name="surface">The painted surface, spelled the same at claim and check (<c>nameof</c> the loader).</param>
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

    /// <summary>True when a newer load has claimed <paramref name="surface"/>, so the caller must return without painting.</summary>
    /// <remarks>An unknown surface reads as superseded, so a misspelled check cannot pass as "still newest".</remarks>
    internal bool Superseded(string surface, int generation)
    {
        ArgumentException.ThrowIfNullOrEmpty(surface);

        return !_generations.TryGetValue(surface, out var current) || current != generation;
    }
}
