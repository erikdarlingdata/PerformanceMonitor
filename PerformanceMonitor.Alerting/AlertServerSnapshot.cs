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
/// The per-server input to one <see cref="AlertEngine.EvaluateServerAsync"/> sweep, built by the host per server per sweep.
/// </summary>
/// <param name="ServerKey">
/// The engine's stable identity for the server, the same key as <see cref="IAlertStateStore"/> and
/// <see cref="IAlertReadAdapter"/>.
/// </param>
/// <param name="ServerName">Display name rendered in notifications and matched by mute rules.</param>
/// <param name="IsOnline">Whether the server is reachable. Gates ONLY the live failed-jobs check.</param>
/// <param name="SqlCpuPercent">Latest scheduler ProcessUtilization %, or null when no sample exists.</param>
/// <param name="TotalCpuPercent">Latest total non-idle CPU % (SQL plus other processes), null when the SQL sample is.</param>
/// <param name="IsAzureSqlDb">True for Azure SQL DB, which skips the failed-jobs check (no SQL Agent).</param>
/// <param name="CpuSampleTimeUtc">
/// The CPU sample's instant, or null. It is the persistence gate's observation identity (#3282): the sweep runs faster
/// than samples arrive, so a re-read sample must not count twice. It is <c>sample_time_utc ?? sample_time</c> (#3744). The
/// ring-buffer fallback is the server's LOCAL clock, which is safe because identities are only compared for equality.
/// <para>No default, so every host states it. A null makes the gate count SWEEPS, which is weaker but still fires.</para>
/// </param>
/// <param name="Suppressed">
/// Evaluate but don't deliver, like Lite's <c>suppressPopups</c>: edge-trigger watermarks don't advance. The clear
/// of an alert that was sent earlier waits until this is false. Darling passes false.
/// </param>
/// <param name="SeparatelyMonitoredDatabases">
/// Databases monitored as their own targets, non-empty only for an Azure SQL Database <c>master</c> target, which skips
/// their blocking and deadlock events because they alert on their own targets.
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
    /// <summary>The server's store id, when the host has one. Darling and Lite set it so a mute rule keyed on the id
    /// can tell two servers apart that share a display name (a blank name falls back to the host, so two
    /// databases on one Azure SQL Database logical server read identically). A rule with an id
    /// never matches a snapshot without one.</summary>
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

    /// <summary>True for a PostgreSQL server (#13784). Its blocking and deadlock checks run outside the engine and keep their
    /// watermarks in the rows the engine uses for a SQL Server, so the engine leaves both alerts to them.</summary>
    public bool IsPostgreSql { get; init; }

    /// <summary>The server string the dedup fingerprint hashes: the display name, plus the store id when the
    /// name is shared with another registration (see <see cref="AlertFingerprint.ServerIdentity"/>). Mute contexts and
    /// everything shown keep <see cref="ServerName"/>; only fingerprint inputs use this.</summary>
    public string FingerprintServerName => AlertFingerprint.ServerIdentity(ServerName, ServerId, ServerNameIsShared);
}

/// <summary>One CPU sample for the engine's persistence gate (#5642): the sample's UTC instant and the two CPU
/// values the gate uses (<see cref="AlertServerSnapshot.SqlCpuPercent"/> and
/// <see cref="AlertServerSnapshot.TotalCpuPercent"/> for that sample).</summary>
public sealed record AlertCpuSample(DateTime SampleTimeUtc, double? SqlCpuPercent, double? TotalCpuPercent);
