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
/// Occurrences over the life of the incident, monotonic until it ends.
/// </param>
/// <param name="ObservedWindowCount">
/// The window count already counted. Separate from <c>RollingCountAlertGate</c>'s watermark, which advances only on
/// an alert. This advances on every observation, so no event counts twice.
/// </param>
/// <param name="IncidentStartedUtc">
/// When the incident was first observed. A change marks a new incident.
/// </param>
/// <param name="LastObservedUtc">
/// Last touched. Decides staleness (<see cref="IncidentOccurrenceAccumulator.Accumulate"/>), so a row abandoned by a
/// crash cannot suppress the next incident.
/// </param>
public readonly record struct IncidentOccurrenceState(
    long TotalOccurrences,
    int ObservedWindowCount,
    DateTime IncidentStartedUtc,
    DateTime LastObservedUtc);

/// <summary>
/// Turns the window gauge <see cref="AlertIncident.OccurrenceCount"/> into the monotonic total
/// <see cref="AlertIncident.TotalOccurrences"/> (#2216). The gauge falls as events age out (#1154).
/// <para><c>total += window - min(observedWindow, window)</c>. The <c>min</c> decays the mark with the gauge, so a
/// later rise counts, as <c>RollingCountAlertGate</c> does.</para>
/// <para>A lower bound, exact when the window outlives the gap between observations, so the caller must observe every
/// sweep, not only on delivery.</para>
/// <para>With no usable state the total starts at the window count. A row untouched longer than <c>staleAfter</c> is
/// treated as absent, or a dead host's old mark hides a recurrence. Any horizon at or above the window works.</para>
/// <para>Pure: the caller supplies <c>nowUtc</c> and persists <see cref="Result.States"/>.</para>
/// </summary>
public static class IncidentOccurrenceAccumulator
{
    /// <param name="Incidents">
    /// The inputs with <see cref="AlertIncident.TotalOccurrences"/> and
    /// <see cref="AlertIncident.IncidentStartedUtc"/> filled in. Same order and count.
    /// </param>
    /// <param name="States">
    /// The complete state for this (server, metric) by dedup fingerprint: replace the set, never upsert row by row, so an
    /// ended incident's row is removed.
    /// </param>
    /// <param name="Changed">
    /// True when the caller should write: something substantive moved, or the oldest row is older than half the
    /// staleness horizon (or a flat incident would expire and reset).
    /// </param>
    public readonly record struct Result(
        IReadOnlyList<AlertIncident> Incidents,
        IReadOnlyDictionary<string, IncidentOccurrenceState> States,
        bool Changed);

    /// <summary>
    /// Accumulates one observation of a metric's incidents, returning them with totals plus the state to persist.
    /// </summary>
    /// <param name="incidents">
    /// This observation's incidents for one (server, metric), window counts in <see cref="AlertIncident.OccurrenceCount"/>.
    /// Null or empty clears the metric's state.
    /// </param>
    /// <param name="persisted">
    /// State loaded for the same key, or null when the host does not persist. Null or empty makes each delivery a fresh
    /// incident: the total equals the window count, never a false zero.
    /// </param>
    /// <param name="nowUtc">
    /// Observation time and staleness reference.
    /// </param>
    /// <param name="staleAfter">
    /// How long a row may go untouched before it is absent. Pass the read window or longer. Zero or negative disables the
    /// rule, for tests only.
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
