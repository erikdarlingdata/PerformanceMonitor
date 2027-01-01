/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The CURRENT total blocked wait time for a server (#1839): the sum of each blocked session's longest real wait in the
/// LATEST <c>dmv_blocking_snapshots</c> snapshot.
/// <para>A snapshot sum, not a window sum, which would count ended blocking and never clear a level-triggered alert.</para>
/// <para><paramref name="SnapshotIsFresh"/> is FALSE past <see cref="MaxSnapshotAge"/> (#1812): frozen rows would otherwise re-fire
/// forever. Unlike <see cref="AnomalousJobsResult"/>, a stale snapshot RESOLVES an active alert. The numbers stay so a host can log
/// them.</para>
/// <para>The fire sits behind <c>AlertPersistenceGate</c> (#3653), keyed on <paramref name="SnapshotTime"/> so re-reading one snapshot is
/// not a second observation. Rows are written only while something is blocked, so two breaches farther apart than the cadence allows are
/// two episodes (<c>AlertEngine.BlockingWaitEpisodeGapFactor</c>). With no cadence the gate counts breaching snapshots inside the
/// freshness window.</para>
/// </summary>
/// <param name="SnapshotTime">The latest snapshot's collection time (naive UTC, as stored).</param>
/// <param name="TotalWaitMs">Sum of each blocked session's longest real wait in that snapshot.</param>
/// <param name="BlockedSessionCount">Distinct blocked sessions in that snapshot (per database on Azure SQL Database), the alert text's "across N blocked sessions".</param>
/// <param name="SnapshotIsFresh">False when the snapshot is older than <see cref="MaxSnapshotAge"/>.</param>
/// <param name="CadenceMinutes">The effective <c>dmv_blocking_snapshot</c> cadence behind the freshness verdict, or null (#3653).</param>
public sealed record CurrentBlockingWaitResult(
    DateTime SnapshotTime,
    long TotalWaitMs,
    int BlockedSessionCount,
    bool SnapshotIsFresh,
    int? CadenceMinutes = null)
{
    /// <summary>
    /// The databases with a blocked session in that snapshot on Azure SQL Database, where one run can miss some of them (#13667). Empty on
    /// every other engine: there one run reads the whole server.
    /// </summary>
    public IReadOnlyList<string> BlockedDatabases { get; init; } = [];

    /// <summary>
    /// How old the newest blocking snapshot may be and still count as CURRENT: the
    /// <see cref="AnomalousJobsResult.MaxSnapshotAge"/> rule, so the two freshness bounds cannot drift apart.
    /// </summary>
    public static TimeSpan MaxSnapshotAge(int cadenceMinutes) =>
        AnomalousJobsResult.MaxSnapshotAge(cadenceMinutes);

    /// <summary>Total blocked wait expressed in SECONDS — what the alert compares and reports.</summary>
    public double TotalWaitSeconds => TotalWaitMs / 1000.0;
}
