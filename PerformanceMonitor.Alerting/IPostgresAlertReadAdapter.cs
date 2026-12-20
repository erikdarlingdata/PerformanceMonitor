/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// The PostgreSQL-only alert reads, kept OFF <see cref="IAlertReadAdapter"/> on purpose.
/// <para>Extending the shared adapter would have forced Lite — which has no PostgreSQL target and no
/// PostgreSQL collectors — to implement three methods that can only ever return empty, leaving permanent
/// dead code in a shipping SKU to satisfy a contract it has no stake in. A separate adapter consulted only
/// for PostgreSQL targets mirrors what collection already does: <c>CollectorCatalog.AppliesTo</c> gates by
/// engine rather than having every definition claim every target.</para>
/// <para>Each method returns the CURRENT state of one Tier 0 outage predictor, already reduced to the
/// worst row per subject. Reduction belongs on the read side because the store queries can do it in one
/// pass, and because the evaluator should decide severity, not shape data.</para>
/// </summary>
public interface IPostgresAlertReadAdapter
{
    /// <summary>
    /// Freeze headroom per database — the worst (oldest) of XID and MultiXact age.
    /// <para>The most consequential condition PostgreSQL has: exhaust transaction IDs and the server stops
    /// accepting writes entirely, and the remedy is hours of vacuuming, so the alert has to fire while
    /// there is still time to act rather than at the cliff.</para>
    /// </summary>
    Task<List<PostgresWraparoundAlertInfo>> GetWraparoundRiskAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// What is currently holding back the xmin horizon, and for how long it has been doing so.
    /// <para>Persistence is part of the read rather than the threshold because it is what separates a
    /// chronic holder from a query that ran long, and only the first is worth waking someone for.</para>
    /// </summary>
    Task<PostgresXminHorizonAlertInfo?> GetXminHorizonAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Replication slots that are retaining WAL, with whether the pile is still growing.
    /// <para>Growth is the difference between a consumer that is behind and a volume filling in front of
    /// you. Per-instance by nature — slots live on the writer.</para>
    /// </summary>
    Task<List<PostgresSlotAlertInfo>> GetReplicationSlotRiskAsync(
        int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12052: the sequences (and the key columns they feed) that reach the warning band or worse, already graded by the
    /// store's own headroom bands. A cycling sequence, an unreadable one and one with no bounded range are not returned: they
    /// have no band. The sequence collector runs daily, so this reads the last week of captures and not the Tier 0 two hours.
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
    /// #12274: the connection count at the newest <c>pg_database_stats</c> instant over the usable ceiling (max_connections less the reserved slots, the ceiling
    /// <c>PG_CONNECTION_SATURATION</c> uses), as <c>{Status, NewestSampleUtc, values}</c>. <see cref="PostgresReadStatus.NoSample"/> when the collector stored no instant inside the
    /// freshness window or no config snapshot gives the ceiling.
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
    /// #12274: each standby's lag, from the primary's <c>pg_replication_stats</c>, the monitored standby's own <c>pg_standby_stats</c> and the CloudWatch replica lag signals.
    /// <paramref name="collectorMinutes"/> is the effective cadence of <c>pg_replication_stats</c>, which the missing-standby rule measures against.
    /// <see cref="PostgresReadStatus.NoSample"/> when the collector stored no <c>pg_database_stats</c> instant inside the freshness window to read the standbys against.
    /// </summary>
    Task<PostgresReplicationLagRead> GetReplicationLagAsync(
        int serverId, int collectorMinutes, CancellationToken cancellationToken = default);

    /// <summary>
    /// #12274: the free space of each volume the server has a source for. A self-hosted server reads the data directory's volume and the other real mounts of the newest <c>pg_host_stats</c> row
    /// (the <c>system_stats</c> extension). An RDS instance reads <c>FreeStorageSpace</c> and its stored allocated size, an Aurora instance <c>FreeLocalStorage</c>.
    /// <see cref="PostgresReadStatus.Precondition"/> when a self-hosted server has no <c>system_stats</c> (or its grant), <see cref="PostgresReadStatus.NoSample"/> when the source is set up and stored nothing fresh.
    /// </summary>
    Task<PostgresStorageRead> GetStorageAsync(int serverId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Accumulated wait time per poison wait event over the alert's window (#2711) — an ACCUMULATION, the
    /// one departure from this interface's "current state" convention, because the poison condition is
    /// defined by recent accrual rather than a level (see
    /// <see cref="PostgresAlertEvaluator.PoisonWaitWindowMinutes"/>'s doc comment).
    /// <para>An empty <see cref="PostgresPoisonWaitWindow.Waits"/> is the healthy case AND the only possible
    /// answer on a target whose engine does not populate the source (the cumulative wait counters are
    /// Aurora-only); the evaluator treats both as silence, never as failure. What the host may NOT treat
    /// as silence is an UNOBSERVED window (#3653): the read also carries how many times the collector
    /// logged a run inside the window, and the host clears a standing alert only when that witness says
    /// the window was looked at — see <see cref="PostgresPoisonWaitWindow.Observed"/> for why the rows
    /// alone cannot answer that on PostgreSQL.</para>
    /// </summary>
    Task<PostgresPoisonWaitWindow> GetPoisonWaitPressureAsync(
        int serverId, CancellationToken cancellationToken = default);
}
