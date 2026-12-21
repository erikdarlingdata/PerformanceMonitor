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
/// One subject's persisted <see cref="AlertPersistenceGate"/> state, as the built-in alert catalog stores it
/// through <see cref="IAlertStateStore"/> (#3282).
///
/// <para>The gate counts collected samples, not alert sweeps. The sweep runs every 30 seconds while a CPU sample lands
/// about once a minute, so re-reading the same row must not count twice. <see cref="LastObservedSampleUtc"/> is that
/// sample's identity: an observation whose instant equals it is the same sample and is not counted. Sameness is
/// equality, not order (#3744), see <c>AlertEngine.ObservePersistenceAsync</c>.</para>
///
/// <para>A record struct so a caller cannot advance the counters and forget the sample instant.</para>
/// </summary>
/// <param name="State">The gate's counters plus whether an incident is currently open.</param>
/// <param name="LastObservedSampleUtc">
/// The sample instant of the newest observation already counted into <paramref name="State"/>, or null when none
/// is counted yet (see <see cref="AlertServerSnapshot.CpuSampleTimeUtc"/> for hosts that supply none).
/// <para>Naive UTC, except the CPU arm: its identity is the row's <c>sample_time_utc</c> only where the store has one
/// (Darling V134, Lite v63), else the target's local <c>sample_time</c>. The store cannot say which, and it does not
/// need to: the value is only compared for equality, so a frame change reads as one new sample, once.</para>
/// </param>
public readonly record struct AlertPersistenceRecord(PersistenceState State, DateTime? LastObservedSampleUtc)
{
    /// <summary>The record of a subject never observed: no streak, not firing, nothing counted.</summary>
    public static AlertPersistenceRecord Initial => new(PersistenceState.Initial, null);
}
