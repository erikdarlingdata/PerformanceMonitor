/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The PostgreSQL-only alert reads, kept off <see cref="IAlertReadAdapter"/> so Lite, which has no PostgreSQL target, does not implement
/// methods that can only return empty. <c>CollectorCatalog.AppliesTo</c> gates collection by engine the same way.
/// <para>Each method returns the current state of one Tier 0 outage predictor, reduced to the worst row per subject in the store query,
/// so the evaluator decides severity and does not shape data.</para>
/// </summary>
public interface IPostgresAlertReadAdapter
{
    /// <summary>
    /// Freeze headroom per database: the worst (oldest) of XID and MultiXact age.
    /// <para>Exhausted transaction IDs stop all writes and the remedy is hours of vacuuming, so the alert fires while
    /// there is still time to act.</para>
    /// </summary>
    Task<List<PostgresWraparoundAlertInfo>> GetWraparoundRiskAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// What is holding back the xmin horizon, and for how long.
    /// <para>Persistence is part of the read: it separates a chronic holder from a query that ran long.</para>
    /// </summary>
    Task<PostgresXminHorizonAlertInfo?> GetXminHorizonAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replication slots that are retaining WAL, with whether the pile is still growing.
    /// <para>Growth separates a consumer that is behind from a volume filling up. Per-instance: slots live on the writer.</para>
    /// </summary>
    Task<List<PostgresSlotAlertInfo>> GetReplicationSlotRiskAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12052: the sequences (and the key columns they feed) that reach the warning band or worse, graded by the store's
    /// headroom bands. A cycling sequence, an unreadable one and one with no bounded range have no band and are not
    /// returned. The collector runs daily, so this reads the last week of captures, not the Tier 0 two hours.
    /// </summary>
    Task<List<PostgresSequenceAlertInfo>> GetSequenceHeadroomAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12103: the pg_cron jobs that had a failed run ending in the last <paramref name="lookbackMinutes"/> minutes, from the stored <c>pg_cron_job_runs</c> run rows,
    /// newest failure first. Empty when the server has no pg_cron, no run failed, or the collector has stored nothing.
    /// </summary>
    Task<List<PostgresCronFailureAlertInfo>> GetCronFailuresAsync(
        int serverId, int lookbackMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12096: the WAL archiver judged on the two newest <c>pg_disk_usage</c> snapshots inside the Tier 0 freshness window, or null when the server does
    /// not archive (<c>archive_mode</c> off), has no fresh snapshot, or reads the counters as unreadable.
    /// </summary>
    Task<PostgresArchiverAlertInfo?> GetWalArchiverAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12274: the connection count at the newest <c>pg_database_stats</c> instant over the usable ceiling (max_connections
    /// less the reserved slots, as <c>PG_CONNECTION_SATURATION</c> uses), as <c>{Status, NewestSampleUtc, values}</c>.
    /// <see cref="PostgresReadStatus.NoSample"/> when no instant is inside the freshness window or no config snapshot gives
    /// the ceiling.
    /// </summary>
    Task<PostgresConnectionSaturationRead> GetConnectionSaturationAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12274: the sessions of the newest <c>pg_session_states</c> capture that are idle in a transaction past the alert's line and hold back the vacuum horizon, one row per database.
    /// <see cref="PostgresReadStatus.NoSample"/> when no capture lies inside the freshness window.
    /// </summary>
    Task<PostgresIdleInTransactionRead> GetIdleInTransactionAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12274: each standby's lag, from the primary's <c>pg_replication_stats</c>, the standby's own <c>pg_standby_stats</c>
    /// and the CloudWatch replica lag signals. <paramref name="collectorMinutes"/> is the effective cadence of
    /// <c>pg_replication_stats</c>, which the missing-standby rule measures against.
    /// <see cref="PostgresReadStatus.NoSample"/> when no <c>pg_database_stats</c> instant is inside the freshness window.
    /// </summary>
    Task<PostgresReplicationLagRead> GetReplicationLagAsync(
        int serverId, int collectorMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12875: the newest <c>pg_patroni_cluster</c> snapshot and the members gone from it within 24 hours. <paramref name="collectorMinutesOf"/>
    /// gives that collector's effective cadence on a server id, which the staleness rules measure against. Of the servers watching one cluster, only the
    /// lowest enabled server id with a fresh snapshot gets <see cref="PostgresReadStatus.Ok"/>.
    /// </summary>
    Task<PostgresPatroniRead> GetPatroniAsync(int serverId, Func<int, int> collectorMinutesOf, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12844: the pools with clients waiting, per address from its newest <c>pg_pgbouncer_pools</c> run that answered inside the freshness
    /// floor. <paramref name="manyAddresses"/> says the server has more than one address set.
    /// </summary>
    Task<PostgresPgBouncerRead> GetPgBouncerPoolsAsync(int serverId, int collectorMinutes, bool manyAddresses, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12274: free space of each volume the server has a source for. Self-hosted: the data directory's volume and other real mounts from
    /// the newest <c>pg_host_stats</c> row (<c>system_stats</c>). RDS: <c>FreeStorageSpace</c> and stored allocated
    /// size. Aurora: <c>FreeLocalStorage</c>. Azure and Cloud SQL: <c>storage_free</c> and <c>storage_used</c>.
    /// <see cref="PostgresReadStatus.Precondition"/> when a self-hosted server lacks <c>system_stats</c> (or its grant),
    /// <see cref="PostgresReadStatus.NoSample"/> when the source is set up and stored nothing fresh.
    /// </summary>
    Task<PostgresStorageRead> GetStorageAsync(int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Accumulated wait time per poison wait event over the alert's window (#2711), the one departure from this interface's current-state
    /// convention (see <see cref="PostgresAlertEvaluator.PoisonWaitWindowMinutes"/>).
    /// <para>An empty <see cref="PostgresPoisonWaitWindow.Waits"/> is the healthy case and the only possible answer where the engine does
    /// not populate the source (cumulative wait counters are Aurora-only), and both are silence. An unobserved window
    /// is not (#3653): a standing alert clears only when <see cref="PostgresPoisonWaitWindow.Observed"/> says the
    /// window was looked at.</para>
    /// </summary>
    Task<PostgresPoisonWaitWindow> GetPoisonWaitPressureAsync(
        int serverId, CancellationToken cancellationToken = default);
}
