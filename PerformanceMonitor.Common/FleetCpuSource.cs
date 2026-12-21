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
/// Where one server's CPU reading came from, and when there is none, which of the two reasons it is (#3267). Serialized as its
/// string name (the fleet DTOs' <c>JsonStringEnumConverter</c>), so a reordering never moves an ordinal under a consumer.
///
/// <para>The arm decides which percentage <see cref="ServerHealthClassifier.CpuSeverity"/> may band at all, because the two
/// arms' readings are fractions of different things (#3281, <see cref="FleetCpuProvenance.CpuBandInputPercent"/>). They also
/// differ in detail: the ring buffer splits SQL Server's own CPU from the rest of the host and Performance Insights reports
/// only the total, so <c>cpu_percent</c> / <c>other_process_cpu_percent</c> are legitimately null beside a real
/// <c>total_cpu_percent</c>.</para>
///
/// <para>The two unread arms take opposite actions, as in <see cref="FleetDeadlockSource"/>: one is a collector to go and look
/// at, the other is a fact about the engine that no collector, grant or upgrade changes.</para>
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

    /// <summary>AWS Performance Insights' <c>os.cpuUtilization.total.avg</c> (#2719), an OS counter with no per-process split.
    /// It is percent of the capacity currently allocated, which moves continuously on serverless (#3281), so this arm bands on
    /// <c>acu_utilization_percent</c> instead, see <see cref="FleetCpuProvenance.CpuBandInputPercent"/>.
    ///
    /// <para>A Performance Insights reading is present. An Aurora PostgreSQL target and a plain RDS-for-PostgreSQL target both
    /// produce one (#12274: <c>PgCpuUtilizationCollector.AppliesTo</c> gates on <c>IsAurora || IsAwsRds</c>). A plain RDS target has
    /// no ACU figure and bands on the reading itself, see <see cref="FleetCpuProvenance.CapacityInputPercent"/>.</para></summary>
    PerformanceInsights,

    /// <summary>This build has no instance CPU reading for this target: a PostgreSQL target not known to be Aurora with no
    /// Performance Insights row. Core PostgreSQL has no instance-CPU-percent counter (<c>pg_stat_kcache</c> measures per-query
    /// kernel time), so the sources are the AWS API (Aurora, and plain RDS since #12274) and the <c>system_stats</c> extension.
    ///
    /// <para>It names what this build has read. The registry token for RDS for PostgreSQL is <c>postgres</c>, the same as
    /// self-hosted, so a plain RDS target whose CPU collector has recorded no run yet reads here. Once the collector has a band, a
    /// gap reads <see cref="NotCollected"/>, and a target with readings reads <see cref="PerformanceInsights"/>.</para></summary>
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
}

/// <summary>
/// The one place a CPU reading's provenance is decided, so the service's fleet card and the viewer's Overview card cannot
/// disagree about whether there is a number to band (#2473's rule applied to the CPU row).
/// </summary>
public static class FleetCpuProvenance
{
    /// <summary>
    /// Which source a card's CPU number came from, from the two readings and the target's engine.
    ///
    /// <para>The ring buffer wins when it has a reading, so the SQL Server path is unaffected by the PostgreSQL arms.</para>
    ///
    /// <para>The presence test is the SQL Server half specifically, not the derived total: <c>other_process_cpu_utilization</c>
    /// is legitimately NULL on SQL Server on Linux before 2025 CU1 (<c>SystemIdle</c> reports 0), and such a server still has a
    /// ring-buffer reading.</para>
    ///
    /// <para>An absent engine token means SQL Server here, matching <c>MonitoredEngineKind.IsPostgres</c> and
    /// <c>ClassifyPlatform</c>'s null edition. A row no connect has stamped falls to <see cref="NotCollected"/>, a gap someone can
    /// act on, rather than <see cref="NoSourceForEngine"/>.</para>
    /// </summary>
    /// <param name="ringBufferCpuPercent">SQL Server's own utilization from the ring buffer, or null.</param>
    /// <param name="instanceCpuPercent">The Performance Insights instance total, or null.</param>
    /// <param name="isPostgres">Whether the store says this target is PostgreSQL.</param>
    /// <param name="isAurora">Whether the store says it is Aurora PostgreSQL specifically.</param>
    /// <param name="hostCpuPercent">A self-hosted target's host CPU from <c>pg_host_stats</c> (#12100), or null.</param>
    /// <param name="isAzurePostgres">Whether the store says the target is an Azure flexible server (#12299).</param>
    /// <param name="hasAzureResourceId">Whether an Azure resource id is stored for it. Without one the Azure Monitor read cannot run.</param>
    /// <param name="cpuCollectorBand">The target's <c>pg_cpu_utilization</c> collector band, or null where the engine does not run it (#12431). <c>EXTENSION_MISSING</c> with no reading names
    /// Performance Insights off, and any other band keeps <see cref="FleetCpuSource.NotCollected"/>, a real gap, on Aurora and on plain RDS alike.</param>
    public static FleetCpuSource ClassifyCpuSource(
        double? ringBufferCpuPercent,
        double? instanceCpuPercent,
        bool isPostgres,
        bool isAurora,
        double? hostCpuPercent = null,
        bool isAzurePostgres = false,
        bool hasAzureResourceId = false,
        string? cpuCollectorBand = null)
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
            return FleetCpuSource.PerformanceInsights;
        }

        /* #12100: the self-hosted source, after the two that existed, so no target that had one of them changes arm. */
        if (hostCpuPercent.HasValue && isPostgres)
        {
            return FleetCpuSource.HostStats;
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
    /// The total non-idle host CPU a card bands on, from whichever source has a reading: the ring buffer's
    /// <c>SQL Server + other-process</c> sum, else the Performance Insights instance total. Shared so the two surfaces cannot
    /// drift on the fallback (#3267). With a ring-buffer reading but no other-process figure (SQL Server on Linux before 2025
    /// CU1, #7682) the total is unknown and this returns null. A caller that bands falls back to the SQL figure (<c>total ?? sql</c>)
    /// and a card that prints it labels it SQL CPU.
    /// </summary>
    public static double? TotalNonIdleCpuPercent(
        double? ringBufferCpuPercent,
        double? otherProcessCpuPercent,
        double? instanceCpuPercent) =>
        ringBufferCpuPercent.HasValue
            ? (otherProcessCpuPercent.HasValue ? ringBufferCpuPercent.Value + otherProcessCpuPercent.Value : null)
            : instanceCpuPercent;

    /// <summary>
    /// The percentage a CPU band is computed from, and null where this target has none (#3281).
    ///
    /// <para>A CPU figure has to be banded against the capacity it is a fraction of. The ring buffer's total is a fraction of a
    /// fixed host, so the ladder reads it straight. Performance Insights' <c>os.cpuUtilization.total</c> is a fraction of the
    /// capacity currently allocated, which re-sizes continuously on <c>db.serverless</c>: a one-vCPU instance reads 100.0 whenever
    /// one core stays busy for a minute, the routine trigger for scaling up. <c>os.general.acuUtilization.avg</c> is the
    /// fraction-of-the-ceiling gauge, so that arm bands on it.</para>
    ///
    /// <para>No capacity reading means "not measured", not "fine". Falling back to the raw CPU would band percent-of-allocated as
    /// saturation, so this returns null and the band reads Unknown (#3271).</para>
    ///
    /// <para>Shared because both cards band on it and each reports which figure put a server in its band. See
    /// <c>ServerHealthClassifier.CpuSeverity</c>, the only place the cutoffs live.</para>
    /// </summary>
    /// <param name="totalNonIdleCpuPercent"><see cref="TotalNonIdleCpuPercent"/>'s result for this card.</param>
    /// <param name="capacityUtilizationPercent">Percent of the configured capacity ceiling in use
    /// (<c>collect.pg_cpu_utilization.acu_utilization_percent</c>), or null where none was recorded.</param>
    /// <param name="source">Which collector produced the CPU reading, which says whether its denominator moves. Derived through
    /// <see cref="ClassifyCpuSource"/>.</param>
    public static double? CpuBandInputPercent(
        double? totalNonIdleCpuPercent,
        double? capacityUtilizationPercent,
        FleetCpuSource source) =>
        source == FleetCpuSource.PerformanceInsights
            ? capacityUtilizationPercent
            : totalNonIdleCpuPercent;

    /// <summary>
    /// The capacity percentage a Performance Insights reading is banded on (#12274). Aurora keeps its ACU figure. A plain RDS for
    /// PostgreSQL instance has no ACU figure and no serverless allocation, so its <c>os.cpuUtilization.total</c> is a fraction of
    /// fixed capacity and is itself the saturation figure. The store cannot tell plain RDS from self-hosted (both <c>postgres</c>),
    /// but a self-hosted target never has a Performance Insights reading, so one on a non-Aurora target is plain RDS.
    /// </summary>
    /// <param name="acuUtilizationPercent">The stored ACU percent, or null.</param>
    /// <param name="instanceCpuPercent">The reading's instance CPU percent (the card's total non-idle CPU).</param>
    /// <param name="source">The card's CPU source.</param>
    /// <param name="isAurora">Whether the store says the target is Aurora PostgreSQL.</param>
    public static double? CapacityInputPercent(
        double? acuUtilizationPercent,
        double? instanceCpuPercent,
        FleetCpuSource source,
        bool isAurora) =>
        (source == FleetCpuSource.PerformanceInsights || source == FleetCpuSource.AzureMonitor) && !isAurora && !acuUtilizationPercent.HasValue
            ? instanceCpuPercent
            : acuUtilizationPercent;

    /// <summary>
    /// The clause a "why is this server in its band" line uses when the band came from capacity headroom (#3281), and null when it
    /// did not, in which case the caller names its own CPU figure.
    ///
    /// <para>One spelling because a reason line is prose and drifts silently: the viewer's read <c>"CPU 100% (ACU 87%)"</c>, leading
    /// with the percent-of-allocated figure that #3281 exists to stop a reader trusting. Bands are enforced by #2473's rule and
    /// this is text. It names what the percentage is a fraction of.</para>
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
