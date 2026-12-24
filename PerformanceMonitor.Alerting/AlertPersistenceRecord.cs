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
/// One subject's persisted <see cref="AlertPersistenceGate"/> state, stored through <see cref="IAlertStateStore"/> (#3282).
///
/// <para>The gate counts collected samples, not alert sweeps, which run more often than samples land.
/// <see cref="LastObservedSampleUtc"/> is the sample's identity, compared by equality, not order (#3744).</para>
///
/// <para>A record struct so a caller cannot advance the counters and forget the sample instant.</para>
/// </summary>
/// <param name="State">The gate's counters plus whether an incident is currently open.</param>
/// <param name="LastObservedSampleUtc">
/// The newest sample instant already counted into <paramref name="State"/>, or null when none is
/// (see <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/> for hosts that supply none).
/// <para>Naive UTC, except the CPU arm: <c>sample_time_utc</c> where the store has it (Darling V134, Lite v63), else the
/// target's local <c>sample_time</c>. It is only compared for equality, so a frame change reads as one new sample.</para>
/// </param>
public readonly record struct AlertPersistenceRecord(PersistenceState State, DateTime? LastObservedSampleUtc)
{
    /// <summary>The record of a subject never observed: no streak, not firing, nothing counted.</summary>
    public static AlertPersistenceRecord Initial => new(PersistenceState.Initial, null);
}
