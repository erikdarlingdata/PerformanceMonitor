/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The shared persistence/hysteresis primitive (#3282): how long a condition must hold before it counts.
/// Pure: no I/O, no clock, no store. Given the prior <see cref="PersistenceState"/>, the observation, and
/// <c>{breachSamples, clearSamples}</c>, it returns the next state and whether this is a rising edge
/// (<see cref="PersistenceOutcome.Fire"/>), a falling edge (<see cref="PersistenceOutcome.Resolve"/>), or neither.
/// The caller owns the state store and the delivery.
///
/// <para>One primitive because duration is a user-authored knob on custom-alert rules, and a debounce hardcoded
/// into the built-ins would drift from it. A cooldown cannot fix flapping: it suppresses an alert that is still
/// true, while a flapping alert stops being true before the cooldown bites (#3282).</para>
///
/// <para>The rising edge fires once, when a not-yet-firing subject reaches <c>breachSamples</c> consecutive breaches.
/// The falling edge resolves once, when a firing subject reaches <c>clearSamples</c> consecutive clears. Values below 1
/// clamp to 1, so <c>breachSamples = 1</c> fires on the first breach.</para>
///
/// <para>Severity banding is the caller's, decided each observation while firing. A Warning to Critical move is a
/// severity change on an open incident, not a new rising edge.</para>
/// </summary>
public static class AlertPersistenceGate
{
    /// <summary>
    /// Advances one subject's persistence state by a single observation. Pure.
    /// </summary>
    /// <param name="prior">The subject's state from the last observation (<see cref="PersistenceState.Initial"/> if none).</param>
    /// <param name="breaching">Whether this observation's value breaches the rule's predicate.</param>
    /// <param name="breachSamples">Consecutive breaches required to fire (clamped to at least 1).</param>
    /// <param name="clearSamples">Consecutive clears required to resolve (clamped to at least 1).</param>
    public static PersistenceEvaluation Evaluate(PersistenceState prior, bool breaching, int breachSamples, int clearSamples)
    {
        breachSamples = Math.Max(1, breachSamples);
        clearSamples = Math.Max(1, clearSamples);

        if (breaching)
        {
            // Cap the running count at the threshold once firing so a long-lived incident cannot overflow;
            // below the threshold the true count still climbs toward it.
            var breaches = Math.Min(prior.ConsecutiveBreaches + 1, breachSamples);
            var next = prior with { ConsecutiveBreaches = breaches, ConsecutiveClears = 0 };

            if (!prior.Firing && breaches >= breachSamples)
            {
                return new PersistenceEvaluation(next with { Firing = true }, PersistenceOutcome.Fire);
            }

            return new PersistenceEvaluation(next, PersistenceOutcome.None);
        }

        var clears = Math.Min(prior.ConsecutiveClears + 1, clearSamples);
        var cleared = prior with { ConsecutiveClears = clears, ConsecutiveBreaches = 0 };

        if (prior.Firing && clears >= clearSamples)
        {
            return new PersistenceEvaluation(cleared with { Firing = false }, PersistenceOutcome.Resolve);
        }

        return new PersistenceEvaluation(cleared, PersistenceOutcome.None);
    }
}

/// <summary>
/// One subject's hysteresis state: the persisted counters plus whether an incident is open. A value struct, so
/// equality lets a caller skip a write when nothing changed.
/// </summary>
public readonly record struct PersistenceState(int ConsecutiveBreaches, int ConsecutiveClears, bool Firing)
{
    /// <summary>The state of a subject never seen before: no streak, not firing.</summary>
    public static PersistenceState Initial => new(0, 0, false);
}

/// <summary>The edge this observation produced.</summary>
public enum PersistenceOutcome
{
    /// <summary>No edge: still building toward a fire, or holding an existing firing/cleared state.</summary>
    None,

    /// <summary>Rising edge — the subject just reached <c>breachSamples</c>; deliver the alert.</summary>
    Fire,

    /// <summary>Falling edge — a firing subject just reached <c>clearSamples</c>; deliver the resolve.</summary>
    Resolve,
}

/// <summary>The result of <see cref="AlertPersistenceGate.Evaluate"/>: the new state to persist and the edge.</summary>
public readonly record struct PersistenceEvaluation(PersistenceState State, PersistenceOutcome Outcome);
