/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// One fingerprint's occurrence accounting as persisted between observations (#2216).
/// </summary>
/// <param name="TotalOccurrences">
/// Occurrences accumulated over the life of the incident. Monotonic until the incident ends.
/// </param>
/// <param name="ObservedWindowCount">
/// The window count already counted. Separate from <c>RollingCountAlertGate</c>'s watermark: that one advances only
/// when an alert fires, this one on every observation so no event is counted twice.
/// </param>
/// <param name="IncidentStartedUtc">
/// When this fingerprint's incident was first observed. Constant for the incident, so a change marks a new incident.
/// </param>
/// <param name="LastObservedUtc">
/// When this row was last touched. It makes staleness decidable (see <see cref="IncidentOccurrenceAccumulator.Accumulate"/>),
/// so a row abandoned by a crash cannot suppress the next incident on the same fingerprint.
/// </param>
public readonly record struct IncidentOccurrenceState(
    long TotalOccurrences,
    int ObservedWindowCount,
    DateTime IncidentStartedUtc,
    DateTime LastObservedUtc);

/// <summary>
/// Turns the per-fingerprint window gauge on <see cref="AlertIncident.OccurrenceCount"/> into the monotonic total on
/// <see cref="AlertIncident.TotalOccurrences"/> (#2216).
/// <para>
/// <c>OccurrenceCount</c> counts events inside the groupers' rolling window, so it falls as events age out. A consumer
/// that sees one delivery per cooldown (#1154) cannot tell a reading of 3 then 3 from nothing-happened or
/// three-happened-while-three-aged-out.
/// </para>
/// <para>
/// The total grows by the gauge's rise above what is already counted: <c>total += window - min(observedWindow, window)</c>.
/// The inner <c>min</c> is the decay: as events age out the counted mark falls with the gauge, or a later rise to the
/// same level would read as no new events. <c>RollingCountAlertGate</c> applies the same decay to its own watermark.
/// </para>
/// <para>
/// Exactness: a lower bound, exact whenever the window outlives the gap between observations. One occurrence is lost per
/// event that ages out between two observations (a retirement and an arrival cancel in the gauge). The caller must
/// therefore observe on every sweep, not only on delivery: events retired during a cooldown would mask arrivals and a
/// long incident would undercount. Counting an event that arrives and ages out between observations would take an
/// event-identity watermark at the collector.
/// </para>
/// <para>
/// First contact counts the whole window: with no usable persisted state the total starts at the window count and
/// <c>IncidentStartedUtc</c> is stamped at <c>nowUtc</c>, so a consumer seeing the total restart can check the incident
/// timestamp.
/// </para>
/// <para>
/// Staleness is a correctness rule. A host that dies mid-incident leaves a row behind. Trusted when the same fingerprint
/// recurs weeks later, its high observed mark would decay to the new window count, the recurrence would read as nothing
/// new, and the total and timestamp would describe an incident that ended long ago. A row untouched for longer than
/// <c>staleAfter</c> is treated as absent. The caller owns the horizon because it knows its read window: any value at or
/// above the window works.
/// </para>
/// <para>
/// Pure function: the caller supplies <c>nowUtc</c> and persists <see cref="Result.States"/>, as with
/// <see cref="RollingCountAlertGate"/>.
/// </para>
/// </summary>
public static class IncidentOccurrenceAccumulator
{
    /// <param name="Incidents">
    /// The input incidents with <see cref="AlertIncident.TotalOccurrences"/> and
    /// <see cref="AlertIncident.IncidentStartedUtc"/> filled in. Same order, same count.
    /// </param>
    /// <param name="States">
    /// The state to persist for this (server, metric), keyed by dedup fingerprint. The complete set: a persisted fingerprint
    /// absent here has no events left in the window, so its incident ended and its row is removed. The store contract is
    /// replace-the-set, not upsert-each-row.
    /// </param>
    /// <param name="Changed">
    /// True when the caller should write. The accumulator observes every sweep, so writing always would put a store round
    /// trip on every metric of every server on every sweep.
    /// <para>True when something substantive moved (a total, a mark, a fingerprint appearing or disappearing), and on a
    /// heartbeat when the oldest surviving row has not been touched for half the staleness horizon. Staleness is judged from
    /// <see cref="IncidentOccurrenceState.LastObservedUtc"/>, so an incident with a perfectly flat gauge would otherwise
    /// be judged stale after the horizon and reset itself. Half the horizon refreshes a live incident at least once before
    /// it can expire.</para>
    /// </param>
    public readonly record struct Result(
        IReadOnlyList<AlertIncident> Incidents,
        IReadOnlyDictionary<string, IncidentOccurrenceState> States,
        bool Changed);

    /// <summary>
    /// Accumulates one observation of a metric's incidents. Returns the incidents carrying their totals plus the full
    /// state set to persist.
    /// </summary>
    /// <param name="incidents">
    /// This observation's incidents for one (server, metric), each carrying its window count in
    /// <see cref="AlertIncident.OccurrenceCount"/>. Null or empty means the window is empty and the result clears the
    /// metric's state.
    /// </param>
    /// <param name="persisted">
    /// State loaded for the same (server, metric), or null when the host does not persist. A null or empty map makes
    /// every delivery a fresh incident, so the total equals the window count, never a false zero.
    /// </param>
    /// <param name="nowUtc">
    /// Observation time. Stamped as <c>IncidentStartedUtc</c> for new incidents, as <c>LastObservedUtc</c> for all, and
    /// used as the staleness reference.
    /// </param>
    /// <param name="staleAfter">
    /// How long a persisted row may go untouched before it is treated as absent (see class remarks). Pass the groupers'
    /// read window or longer. <see cref="TimeSpan.Zero"/> or negative disables the rule, for tests only.
    /// </param>
    public static Result Accumulate(
        IReadOnlyList<AlertIncident>? incidents,
        IReadOnlyDictionary<string, IncidentOccurrenceState>? persisted,
        DateTime nowUtc,
        TimeSpan staleAfter)
    {
        int persistedCount = persisted?.Count ?? 0;

        if (incidents is not { Count: > 0 })
        {
            /* Nothing in the window. Any persisted row is a finished incident, so the caller has a
               write to do (a delete) exactly when it had state. */
            return new Result(
                Array.Empty<AlertIncident>(),
                new Dictionary<string, IncidentOccurrenceState>(StringComparer.Ordinal),
                Changed: persistedCount > 0);
        }

        var states = new Dictionary<string, IncidentOccurrenceState>(incidents.Count, StringComparer.Ordinal);
        var accumulated = new List<AlertIncident>(incidents.Count);
        bool substantive = false;
        bool heartbeatDue = false;

        foreach (var incident in incidents)
        {
            /* A blank fingerprint cannot be keyed (AlertFingerprint returns null rather than an
               empty key, and IncidentCooldown filters blanks defensively for the same reason). Pass
               it through untouched instead of inventing a key that would pool unrelated incidents
               under one total. */
            if (incident is null || string.IsNullOrEmpty(incident.DedupKey))
            {
                accumulated.Add(incident!);
                continue;
            }

            /* Negative cannot arrive from the groupers, but clamping here means a bad count can only
               fail to advance the total, never walk it backwards — the one property a monotonic
               counter has to keep. */
            int window = incident.OccurrenceCount > 0 ? incident.OccurrenceCount : 0;

            /* The working set is consulted BEFORE the persisted one: a fingerprint repeated within a
               single observation then accumulates against the mark its first appearance just set,
               instead of counting the same window twice against a stale mark. */
            bool usable = states.TryGetValue(incident.DedupKey, out var prior);
            if (!usable && persisted is not null && persisted.TryGetValue(incident.DedupKey, out prior))
            {
                usable = !IsStale(prior, nowUtc, staleAfter);
            }

            long total;
            int observed;
            DateTime started;

            if (usable)
            {
                /* Decay first (see class remarks), then count only the rise above the decayed mark. */
                observed = prior.ObservedWindowCount < window ? prior.ObservedWindowCount : window;
                total = prior.TotalOccurrences + (window - observed);
                observed = window;
                started = prior.IncidentStartedUtc;
            }
            else
            {
                total = window;
                observed = window;
                started = nowUtc;
            }

            accumulated.Add(incident with
            {
                TotalOccurrences = total,
                IncidentStartedUtc = started,
            });

            if (!substantive)
            {
                /* A fingerprint the store has never seen, or one whose numbers moved. The touch timestamp is
                   deliberately NOT part of this comparison — it moves on every sweep, and treating that as a
                   change is exactly the always-write behavior the heartbeat exists to avoid. */
                substantive = !usable
                    || total != prior.TotalOccurrences
                    || observed != prior.ObservedWindowCount
                    || started != prior.IncidentStartedUtc;
            }

            if (!heartbeatDue && usable && staleAfter > TimeSpan.Zero
                && nowUtc - prior.LastObservedUtc >= HeartbeatFraction(staleAfter))
            {
                heartbeatDue = true;
            }

            states[incident.DedupKey] = new IncidentOccurrenceState(total, observed, started, nowUtc);
        }

        /* A fingerprint that was persisted and is no longer in the window is a finished incident — its
           removal is substantive even when every surviving fingerprint held steady. */
        if (!substantive && persistedCount != states.Count)
        {
            substantive = true;
        }

        /* No keyable incidents at all: a write only if there is persisted state to clear. */
        if (states.Count == 0)
        {
            return new Result(accumulated, states, Changed: persistedCount > 0);
        }

        return new Result(accumulated, states, Changed: substantive || heartbeatDue);
    }

    /* Half the staleness horizon. A live incident is refreshed at least once before it could expire, and a
       flat gauge costs two writes per horizon instead of one per sweep. Anything closer to the horizon risks
       a sweep landing after expiry; anything much shorter gives the writes back. */
    private static TimeSpan HeartbeatFraction(TimeSpan staleAfter) =>
        TimeSpan.FromTicks(staleAfter.Ticks / 2);

    /* A row untouched for longer than the horizon is describing events that have left the window, so
       it cannot inform this observation. Rows stamped in the FUTURE are trusted rather than
       discarded: that is a clock going backwards (NTP correction, host migration), and treating a
       live incident as stale would reset a total and its start time on a machine whose clock simply
       stepped. A zero or negative horizon disables the rule. */
    private static bool IsStale(IncidentOccurrenceState state, DateTime nowUtc, TimeSpan staleAfter)
    {
        if (staleAfter <= TimeSpan.Zero)
        {
            return false;
        }

        return nowUtc - state.LastObservedUtc > staleAfter;
    }
}
