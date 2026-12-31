/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Common;

/// <summary>
/// Where one server's CPU reading came from, or why there is none (#3267). Serialized by name, so reordering never moves an
/// ordinal.
/// <para>The arm decides which percentage <see cref="ServerHealthClassifier.CpuSeverity"/> may band, since the readings are
/// fractions of different things (#3281, <see cref="FleetCpuProvenance.CpuBandInputPercent"/>). Performance Insights reports
/// only the total, so <c>cpu_percent</c> / <c>other_process_cpu_percent</c> can be null beside <c>total_cpu_percent</c>.</para>
/// <para>The two unread arms take opposite actions, as in <see cref="FleetDeadlockSource"/>: a collector to check, or an engine
/// fact nothing changes.</para>
/// </summary>
public enum FleetCpuSource
{
    /// <summary>No CPU reading from a source that does apply: a SQL Server whose <c>cpu_utilization</c> collector has not landed a
    /// sample (or has stopped), or an Aurora or plain RDS target whose Performance Insights ingest produces no points. Go and look
    /// (<c>get_collection_health</c>). It is the default arm so a card that sets neither reading never reads as a measurement. A
    /// target whose Performance Insights is off reads <see cref="PerformanceInsightsOff"/> instead (#12431).</summary>
    NotCollected,

    /// <summary>SQL Server's <c>SCHEDULER_MONITOR</c> ring buffer — <c>100 - SystemIdle</c>, published as
    /// SQL Server's own utilization plus the rest of the host separately. See
    /// <c>CpuUtilizationCollector</c>.</summary>
    RingBuffer,

    /// <summary>AWS Performance Insights' <c>os.cpuUtilization.total.avg</c> (#2719), with no per-process split. It is percent of
    /// the currently allocated capacity, so this arm bands on <c>acu_utilization_percent</c>
    /// (<see cref="FleetCpuProvenance.CpuBandInputPercent"/>).
    /// <para>Aurora and plain RDS PostgreSQL both produce one (#12274). Plain RDS and provisioned Aurora have no ACU figure and band on the reading
    /// (<see cref="FleetCpuProvenance.CapacityInputPercent"/>).</para></summary>
    PerformanceInsights,

    /// <summary>No instance CPU reading for this PostgreSQL target: not known to be Aurora and no Performance Insights row. Core
    /// PostgreSQL has no instance-CPU counter, so sources are the AWS API (Aurora, and plain RDS since #12274) and
    /// <c>system_stats</c>.
    /// <para>Plain RDS and self-hosted are both <c>postgres</c>, so a plain RDS target with no collector run reads here. With a
    /// collector band a gap reads <see cref="NotCollected"/>.</para></summary>
    NoSourceForEngine,

    /// <summary>A self-hosted PostgreSQL target's host CPU from the optional <c>system_stats</c> extension, stored in
    /// <c>pg_host_stats</c> (#12100): busy percent of a fixed capacity, so the ladder reads it straight like the ring buffer's
    /// total. Each reading is a short two-sample read, not an average. A target lands here instead of
    /// <see cref="NoSourceForEngine"/> once the extension is installed and granted, and <c>get_pg_host_stats</c> tells one that can
    /// still be given the extension.</summary>
    HostStats,

    /// <summary>An Azure Database for PostgreSQL flexible server's <c>cpu_percent</c> from Azure Monitor (#12299), stored in
    /// <c>pg_cpu_utilization</c> one row per minute. It is a share of the server's FIXED compute, so the ladder reads it straight like the ring
    /// buffer's total and a plain RDS target's reading, and it has no capacity figure to band on.</summary>
    AzureMonitor,

    /// <summary>An Azure flexible server with NO Azure resource id stored (#12299): the Azure Monitor read cannot run until the id is set
    /// (<c>edit_server</c> <c>azure_resource_id</c>, or the Azure resource id in the add-server dialog). Unlike <see cref="NoSourceForEngine"/>
    /// this is something an operator can change, so a consumer says to set the resource id and does not send anyone to collection health.</summary>
    PreconditionAzureResourceId,

    /// <summary>An Aurora or RDS PostgreSQL target whose Performance Insights is off (#12431): its <c>pg_cpu_utilization</c> collector bands
    /// <c>EXTENSION_MISSING</c>, the named skip it records when Performance Insights is not enabled on the instance. It is a setting on the
    /// target, not a collection gap, so a consumer says to turn Performance Insights on and does not send anyone to collection health.</summary>
    PerformanceInsightsOff,

    /// <summary>A Cloud SQL or AlloyDB instance's CPU from Google Cloud Monitoring (#13213), stored in <c>pg_cpu_utilization</c> one row per
    /// minute. Like <see cref="AzureMonitor"/> it is a share of fixed compute with no capacity figure to band on.</summary>
    GoogleMonitoring,

    /// <summary>A Cloud SQL or AlloyDB instance with NO Google resource name stored (#13213): the twin of
    /// <see cref="PreconditionAzureResourceId"/>. The Google Cloud Monitoring read cannot run until the name is set.</summary>
    PreconditionGoogleResourceName,
}

/// <summary>
/// The one place a CPU reading's provenance is decided, so the service's fleet card and the viewer's Overview card cannot
/// disagree about whether there is a number to band (#2473's rule applied to the CPU row).
/// </summary>
public static class FleetCpuProvenance
{
    /// <summary>
    /// Which source a card's CPU number came from. The ring buffer wins when it has a reading.
    /// <para>Presence is tested on the SQL Server half, not the total: <c>other_process_cpu_utilization</c> is NULL on SQL Server on
    /// Linux before 2025 CU1, which still has a ring-buffer reading.</para>
    /// <para>An absent engine token means SQL Server (<c>MonitoredEngineKind.IsPostgres</c>), and an unstamped row falls to
    /// <see cref="NotCollected"/>, a gap someone can act on.</para>
    /// </summary>
    /// <param name="ringBufferCpuPercent">SQL Server's own utilization from the ring buffer, or null.</param>
    /// <param name="instanceCpuPercent">The Performance Insights instance total, or null.</param>
    /// <param name="isPostgres">Whether the store says this target is PostgreSQL.</param>
    /// <param name="isAurora">Whether the store says it is Aurora PostgreSQL.</param>
    /// <param name="hostCpuPercent">A self-hosted target's host CPU from <c>pg_host_stats</c> (#12100), or null.</param>
    /// <param name="isAzurePostgres">Whether the store says the target is an Azure flexible server (#12299).</param>
    /// <param name="hasAzureResourceId">Whether an Azure resource id is stored. The Azure Monitor read needs one.</param>
    /// <param name="isGooglePostgres">Whether the store says the target is a Cloud SQL or AlloyDB instance (#13213).</param>
    /// <param name="hasGoogleResourceName">Whether a Google resource name is stored. The Google Cloud Monitoring read needs one.</param>
    /// <param name="cpuCollectorBand">The <c>pg_cpu_utilization</c> collector band, or null where the engine does not run it
    /// (#12431). <c>EXTENSION_MISSING</c> with no reading means Performance Insights is off; any other band keeps
    /// <see cref="FleetCpuSource.NotCollected"/>.</param>
    public static FleetCpuSource ClassifyCpuSource(
        double? ringBufferCpuPercent,
        double? instanceCpuPercent,
        bool isPostgres,
        bool isAurora,
        double? hostCpuPercent = null,
        bool isAzurePostgres = false,
        bool hasAzureResourceId = false,
        string? cpuCollectorBand = null,
        bool isGooglePostgres = false,
        bool hasGoogleResourceName = false)
    {
        if (ringBufferCpuPercent.HasValue)
        {
            return FleetCpuSource.RingBuffer;
        }

        /* #12299: an Azure server's pg_cpu_utilization rows come from Azure Monitor, never from Performance Insights, so a reading there is
           named for its own source. An Azure server with no resource id has no read to wait on: the setting is what is missing. */
        if (isPostgres && isAzurePostgres)
        {
            if (instanceCpuPercent.HasValue)
            {
                return FleetCpuSource.AzureMonitor;
            }

            if (!hostCpuPercent.HasValue)
            {
                /* With an id the source exists and gave nothing yet (a collector to look at), which is not "no source for this engine". */
                return hasAzureResourceId ? FleetCpuSource.NotCollected : FleetCpuSource.PreconditionAzureResourceId;
            }
        }

        if (instanceCpuPercent.HasValue)
        {
            return isPostgres && isGooglePostgres ? FleetCpuSource.GoogleMonitoring : FleetCpuSource.PerformanceInsights;
        }

        /* #12100: the self-hosted source, after the two that existed, so no target that had one of them changes arm. */
        if (hostCpuPercent.HasValue && isPostgres)
        {
            return FleetCpuSource.HostStats;
        }

        if (isPostgres && isGooglePostgres && !hasGoogleResourceName)
        {
            return FleetCpuSource.PreconditionGoogleResourceName;
        }

        /* #12431: no reading and the collector's own band says Performance Insights is off, a setting on the target and not a collection gap. */
        if (isPostgres && !isAzurePostgres
            && string.Equals(cpuCollectorBand, CollectorHealthClassifier.ExtensionMissing, StringComparison.Ordinal))
        {
            return FleetCpuSource.PerformanceInsightsOff;
        }

        /* #12431: a band here means the CPU collector applies to the target, which a non-Aurora PostgreSQL target has only on plain RDS, so its gap is a collector to look at. */
        return isPostgres && !isAurora && cpuCollectorBand is null
            ? FleetCpuSource.NoSourceForEngine
            : FleetCpuSource.NotCollected;
    }

    /// <summary>
    /// The total non-idle host CPU a card bands on: ring buffer <c>SQL Server + other-process</c>, else the Performance Insights
    /// total. Shared so the surfaces cannot drift (#3267). Null when other-process is unknown (Linux before 2025 CU1, #7682). A
    /// caller that bands falls back to <c>total ?? sql</c>, and a card printing it labels it SQL CPU.
    /// </summary>
    public static double? TotalNonIdleCpuPercent(
        double? ringBufferCpuPercent,
        double? otherProcessCpuPercent,
        double? instanceCpuPercent) =>
        ringBufferCpuPercent.HasValue
            ? (otherProcessCpuPercent.HasValue ? ringBufferCpuPercent.Value + otherProcessCpuPercent.Value : null)
            : instanceCpuPercent;

    /// <summary>
    /// The percentage a CPU band is computed from, or null (#3281).
    /// <para>The ring buffer total is a fraction of a fixed host. Performance Insights' total is a fraction of the capacity
    /// currently allocated, which re-sizes on <c>db.serverless</c>, so that arm bands on <c>os.general.acuUtilization.avg</c>.</para>
    /// <para>No capacity reading means "not measured": null, and the band reads Unknown (#3271). The cutoffs live only in
    /// <c>ServerHealthClassifier.CpuSeverity</c>.</para>
    /// </summary>
    /// <param name="totalNonIdleCpuPercent"><see cref="TotalNonIdleCpuPercent"/>'s result.</param>
    /// <param name="capacityUtilizationPercent">Percent of the capacity ceiling in use
    /// (<c>collect.pg_cpu_utilization.acu_utilization_percent</c>), or null.</param>
    /// <param name="source">Which collector produced the reading (<see cref="ClassifyCpuSource"/>).</param>
    public static double? CpuBandInputPercent(
        double? totalNonIdleCpuPercent,
        double? capacityUtilizationPercent,
        FleetCpuSource source) =>
        source == FleetCpuSource.PerformanceInsights
            ? capacityUtilizationPercent
            : totalNonIdleCpuPercent;

    /// <summary>
    /// The one rule for "known to be provisioned" that the High CPU alert, both fleet cards and the analysis share (#13481): no stored
    /// capacity figure in the last 7 days. An Aurora target also needs an hour of history, since a Serverless one just added has no
    /// capacity figure yet.
    /// </summary>
    /// <param name="isAurora">Whether the store says the target is Aurora PostgreSQL.</param>
    /// <param name="hasCapacityHistory">Whether a stored row of the last 7 days carries a capacity figure.</param>
    /// <param name="hasHourOfHistory">Whether the stored rows go back at least an hour.</param>
    public static bool IsKnownProvisioned(bool isAurora, bool hasCapacityHistory, bool hasHourOfHistory) =>
        !hasCapacityHistory && (!isAurora || hasHourOfHistory);

    /// <summary>
    /// The capacity percentage a Performance Insights reading bands on (#12274). Aurora Serverless keeps its ACU figure. Plain RDS and
    /// provisioned Aurora have none and fixed capacity, so their CPU is the saturation figure.
    /// </summary>
    /// <param name="acuUtilizationPercent">The stored ACU percent, or null.</param>
    /// <param name="instanceCpuPercent">The reading's instance CPU percent.</param>
    /// <param name="source">The card's CPU source.</param>
    /// <param name="knownProvisioned"><see cref="IsKnownProvisioned"/>'s answer for the target.</param>
    public static double? CapacityInputPercent(
        double? acuUtilizationPercent,
        double? instanceCpuPercent,
        FleetCpuSource source,
        bool knownProvisioned) =>
        source is FleetCpuSource.PerformanceInsights or FleetCpuSource.AzureMonitor or FleetCpuSource.GoogleMonitoring && knownProvisioned && !acuUtilizationPercent.HasValue
            ? instanceCpuPercent
            : acuUtilizationPercent;

    /// <summary>
    /// The reason-line clause when the band came from capacity headroom (#3281), else null so the caller names its CPU figure.
    /// One spelling so prose does not drift, and it names what the percentage is a fraction of.
    /// </summary>
    public static string? CapacityBandClause(double? capacityUtilizationPercent, FleetCpuSource source) =>
        source == FleetCpuSource.PerformanceInsights && capacityUtilizationPercent.HasValue
            ? $"Capacity {capacityUtilizationPercent.Value:F0}% {CapacityDenominator}"
            : null;

    /// <summary>
    /// What a capacity percentage is a fraction OF, in the words every surface says it in (#3281). A constant because a percentage
    /// with no denominator named is one more number a reader has to attribute. The surrounding sentences differ, the denominator
    /// must not.
    /// </summary>
    public const string CapacityDenominator = "of configured ACU";
}
