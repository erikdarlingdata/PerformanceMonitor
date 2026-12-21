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
/// The per-server input to one <see cref="AlertEngine.EvaluateServerAsync"/> sweep. The host builds one per
/// server per sweep.
/// </summary>
/// <param name="ServerKey">
/// The engine's stable identity for the server, the same key as <see cref="IAlertStateStore"/> and
/// <see cref="IAlertReadAdapter"/>. All engine state dictionaries key on it.
/// </param>
/// <param name="ServerName">Display name rendered in notifications and matched by mute rules.</param>
/// <param name="IsOnline">
/// Whether the monitored server is currently reachable. Gates ONLY the live failed-jobs check.
/// </param>
/// <param name="SqlCpuPercent">
/// Latest collected SQL Server scheduler ProcessUtilization %, or null when no sample exists.
/// </param>
/// <param name="TotalCpuPercent">
/// Latest total non-idle CPU % (SQL process + other processes), or null when the SQL sample is null.
/// </param>
/// <param name="IsAzureSqlDb">
/// True for Azure SQL DB, which skips the failed-jobs check (no SQL Agent).
/// </param>
/// <param name="CpuSampleTimeUtc">
/// The instant of the CPU sample, or null when the host has none. It is the CPU persistence gate's observation
/// identity (#3282): the gate counts consecutive breaching SAMPLES, and the sweep runs faster than samples
/// arrive, so a re-read of one sample must not count twice.
/// <para>It is <c>sample_time_utc ?? sample_time</c> (#3744). The fallback <c>sample_time</c> on the ring-buffer arm is
/// the monitored server's LOCAL clock (<c>CollectorTimestampFrameTests</c> pins that). The gate compares identities
/// for EQUALITY (<c>AlertEngine.ObservePersistenceAsync</c>), so the clock frame is not an input to any decision
/// and there is no frame field.</para>
/// <para>No default, so every host states it. A null degrades the gate to counting SWEEPS, which is weaker
/// persistence but still fires. The opposite default would silence the alert on a host that forgot to wire this.</para>
/// </param>
/// <param name="Suppressed">
/// True = evaluate but don't deliver, like Lite's <c>suppressPopups</c>: edge-trigger watermarks don't advance.
/// Darling always passes false.
/// </param>
/// <param name="SeparatelyMonitoredDatabases">
/// The databases monitored as their own targets on this target's server. Non-empty only for an Azure SQL
/// Database <c>master</c> target: those databases' blocking and deadlock events alert on their own targets,
/// so this target skips them. Null or empty changes nothing.
/// </param>
public sealed record AlertServerSnapshot(
    string ServerKey,
    string ServerName,
    bool IsOnline,
    double? SqlCpuPercent,
    double? TotalCpuPercent,
    bool IsAzureSqlDb,
    bool Suppressed,
    DateTime? CpuSampleTimeUtc,
    IReadOnlyList<string>? SeparatelyMonitoredDatabases = null)
{
    /// <summary>The server's store id, when the host has one. Darling sets it so a mute rule keyed on the id
    /// can tell two servers apart that share a display name (a blank name falls back to the host, so two
    /// databases on one Azure SQL Database logical server read identically). Lite and Dashboard leave it
    /// null: their rules never carry an id, so their name-keyed match is the only one that applies.</summary>
    public int? ServerId { get; init; }

    /// <summary>The CPU sample's instant when it came from a TRUE <c>sample_time_utc</c> (#5642), and null
    /// otherwise. <see cref="CpuSampleTimeUtc"/> falls back to the row's local-clock stamp on a pre-V134 row
    /// (it is only an identity), so it cannot give an age; this twin is set only from a real UTC instant, and
    /// null means "no newest-sample age line", never "age unknown".</summary>
    public DateTime? CpuSampleUtcOnly { get; init; }

    /// <summary>Recent CPU samples, OLDEST FIRST, UTC (#5642): the PostgreSQL check's window (15 minutes, at most
    /// 32 samples). The engine feeds each through the persistence gate in order. Null or empty = the engine uses
    /// the single latest sample. A sample later than the engine's clock is ignored.</summary>
    public IReadOnlyList<AlertCpuSample>? RecentCpuSamples { get; init; }

    /// <summary>The instant (naive UTC) the CURRENT connection/runtime for this server began collecting (#5642).
    /// The engine feeds individually only samples at or after it. Older (backfilled) samples collapse to the
    /// newest, so a spike that ended while nobody was watching never alerts. Null = unknown, and the list
    /// collapses to the newest sample.</summary>
    public DateTime? WatchingSinceUtc { get; init; }

    /// <summary>True when another registration carries the same display name (ordinal), blank-on-host, host-equal
    /// or typed alike. Darling sets it from the registry snapshot; Lite and the Dashboard never do, so their
    /// dedup keys do not change.</summary>
    public bool ServerNameIsShared { get; init; }

    /// <summary>The server string the dedup fingerprint hashes: the display name, plus the store id when the
    /// name is shared with another registration (see <see cref="AlertFingerprint.ServerIdentity"/>). Mute contexts and
    /// everything shown keep <see cref="ServerName"/>; only fingerprint inputs use this.</summary>
    public string FingerprintServerName => AlertFingerprint.ServerIdentity(ServerName, ServerId, ServerNameIsShared);
}

/// <summary>One CPU sample for the engine's persistence gate (#5642): the sample's UTC instant and the two CPU
/// values the gate uses (<see cref="AlertServerSnapshot.SqlCpuPercent"/> and
/// <see cref="AlertServerSnapshot.TotalCpuPercent"/> for that sample).</summary>
public sealed record AlertCpuSample(DateTime SampleTimeUtc, double? SqlCpuPercent, double? TotalCpuPercent);
