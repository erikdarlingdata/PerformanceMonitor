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
/// The CURRENT total blocked wait time for a server (#1839): the sum of <c>wait_time_ms</c> across every row of the LATEST
/// <c>dmv_blocking_snapshots</c> snapshot, with its identity and evidence quality attached.
/// <para>
/// A SNAPSHOT sum, not a rolling window: the alert is level-triggered on one snapshot's total and clears when the next
/// snapshot drops below the threshold. A window sum would accumulate blocking that has already ended and never clear.
/// </para>
/// <para>
/// <paramref name="SnapshotIsFresh"/> is FALSE when the newest snapshot is older than <see cref="MaxSnapshotAge"/> (the #1812
/// rule): a stopped collector or lost DMV access leaves a "latest" snapshot that would read as NOW, and a level-triggered
/// alert on frozen rows would re-fire every cooldown forever. Unlike <see cref="AnomalousJobsResult"/>, a stale snapshot
/// RESOLVES an active alert, because latching a level-triggered condition on data of unknown age is worse. The numbers stay
/// on a stale result so a host can log what it declined to act on.
/// </para>
/// <para>
/// The alert's FIRE sits behind the shared <c>AlertPersistenceGate</c> (#3653), and <paramref name="SnapshotTime"/> is the
/// gate's observation identity, so a 30 s sweep re-reading one snapshot is not a second observation.
/// <paramref name="CadenceMinutes"/> is the other input: <c>dmv_blocking_snapshot</c> writes rows ONLY while something is
/// blocked, so after a quiet cycle "the latest snapshot" is the last time blocking was seen. Two breaching snapshots with a
/// quiet cycle between are two episodes, and the engine tells them apart by the distance between collection times against
/// the cadence (<c>AlertEngine.BlockingWaitEpisodeGapFactor</c>). Null when a host has none, which degrades the gate to
/// counting breaching snapshots inside the freshness window: weaker persistence, never silence.
/// </para>
/// </summary>
/// <param name="SnapshotTime">The latest snapshot's collection time (naive UTC, as stored).</param>
/// <param name="TotalWaitMs">Sum of <c>wait_time_ms</c> over that snapshot's rows.</param>
/// <param name="BlockedSessionCount">Distinct blocked SPIDs in that snapshot, the alert text's "across N blocked sessions".</param>
/// <param name="SnapshotIsFresh">False when the snapshot is older than <see cref="MaxSnapshotAge"/>.</param>
/// <param name="CadenceMinutes">The server's effective <c>dmv_blocking_snapshot</c> cadence the freshness verdict was
/// taken at, or null for a host that has none (#3653).</param>
public sealed record CurrentBlockingWaitResult(
    DateTime SnapshotTime,
    long TotalWaitMs,
    int BlockedSessionCount,
    bool SnapshotIsFresh,
    int? CadenceMinutes = null)
{
    /// <summary>
    /// How old the newest blocking snapshot may be and still count as CURRENT: the
    /// <see cref="AnomalousJobsResult.MaxSnapshotAge"/> rule, so the two freshness bounds cannot drift apart.
    /// </summary>
    public static TimeSpan MaxSnapshotAge(int cadenceMinutes) =>
        AnomalousJobsResult.MaxSnapshotAge(cadenceMinutes);

    /// <summary>Total blocked wait expressed in SECONDS — what the alert compares and reports.</summary>
    public double TotalWaitSeconds => TotalWaitMs / 1000.0;
}
