/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The watch-item lifecycle for the fleet sweep (#3466): pure transition arithmetic over the hysteresis
/// counters <c>collect.fleet_sweep_watch_items</c> stores.
/// <para>Hysteresis is the contract (#3466): a single elevated read cannot open an item and a single quiet
/// read cannot close one. States: <c>pending</c> (below the entry bar, not reported as open), <c>open</c>
/// (entry bar met this sweep), <c>carried</c> (open earlier, not yet closed), <c>closed</c> (exit bar met;
/// a later sighting starts a fresh entry count).</para>
/// <para>The two bars are constants, two consecutive sweeps each, so they scale with the sweep cadence.</para>
/// </summary>
public static class FleetSweepWatchStateMachine
{
    /// <summary>Sighted, below the entry bar. Not rendered as open — a pending item is the memory
    /// that makes the SECOND consecutive read confirmable, nothing more.</summary>
    public const string Pending = "pending";

    /// <summary>The entry bar was met this sweep — the report's "opened" transition.</summary>
    public const string Open = "open";

    /// <summary>Open in a prior sweep and not yet closed. A lapse below the exit bar stays carried,
    /// with the standing miss count as the trend.</summary>
    public const string Carried = "carried";

    /// <summary>The exit bar was met. The row remains as the episode's record; a re-sighting starts
    /// a fresh entry count.</summary>
    public const string Closed = "closed";

    /// <summary>Consecutive sweeps the condition must hold before an item opens — the spec's
    /// "escalate on two consecutive elevated reads". One elevated read is a blip until a second
    /// sweep confirms it.</summary>
    public const int EntryConsecutiveSweeps = 2;

    /// <summary>Consecutive quiet sweeps before an open item closes — the spec's "closed after two
    /// quiet hours", stated in sweeps so the bar rides the configured cadence.</summary>
    public const int ExitConsecutiveSweeps = 2;

    /// <summary>One transition's outcome: the state to store, the counters, and the per-sweep opened/closed edge flags.</summary>
    public readonly record struct WatchAdvance(
        string State,
        int ConsecutiveHits,
        int ConsecutiveMisses,
        bool JustOpened,
        bool JustClosed);

    /// <summary>
    /// The first sighting of an item with no row yet. One hit — which opens immediately only if the
    /// entry bar is ever lowered to one, so the bar has exactly one home rather than a copy here.
    /// </summary>
    public static WatchAdvance FirstSighting()
    {
        return 1 >= EntryConsecutiveSweeps
            ? new WatchAdvance(Open, 1, 0, JustOpened: true, JustClosed: false)
            : new WatchAdvance(Pending, 1, 0, JustOpened: false, JustClosed: false);
    }

    /// <summary>
    /// Advances one item by one sweep. <paramref name="conditionHeld"/> is the engine's reading this sweep.
    /// Pure, so <c>FleetSweepStateRungTests</c> pins the hysteresis boundaries without a store.
    /// </summary>
    public static WatchAdvance Advance(
        string state, bool conditionHeld, int consecutiveHits, int consecutiveMisses)
    {
        if (conditionHeld)
        {
            /* A hit after a confirmed close is a NEW episode's first read, never the old episode's
               continuation — resuming the old count would let two blips a week apart open an item
               that no two consecutive sweeps ever confirmed. */
            var hits = state == Closed ? 1 : consecutiveHits + 1;

            if (state == Open || state == Carried)
            {
                /* Already open: the hit extends the episode and clears any standing misses, so a
                   lapse-and-recover cannot creep toward the exit bar across recoveries. */
                return new WatchAdvance(Carried, hits, 0, JustOpened: false, JustClosed: false);
            }

            return hits >= EntryConsecutiveSweeps
                ? new WatchAdvance(Open, hits, 0, JustOpened: true, JustClosed: false)
                : new WatchAdvance(Pending, hits, 0, JustOpened: false, JustClosed: false);
        }

        var misses = consecutiveMisses + 1;

        if (state == Open || state == Carried)
        {
            return misses >= ExitConsecutiveSweeps
                ? new WatchAdvance(Closed, 0, misses, JustOpened: false, JustClosed: true)
                : new WatchAdvance(Carried, 0, misses, JustOpened: false, JustClosed: false);
        }

        /* Pending + miss: the entry count starts over — a single sample cannot open, so an
           interrupted run is no run at all. Closed + miss: closed stays closed; the misses
           accumulate harmlessly on a row nothing reads them from. */
        return new WatchAdvance(
            state == Closed ? Closed : Pending, 0, misses, JustOpened: false, JustClosed: false);
    }
}
