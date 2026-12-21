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
/// Where one server's CPU reading came from, and when there is none, which of the two reasons it is
/// (#3267). Serialized as its STRING name (the fleet DTOs' <c>JsonStringEnumConverter</c>), so a consumer
/// switches on a word rather than on an ordinal a reordering would move underneath it.
///
/// <para><b>Why a number needs this beside it.</b> It is not cosmetic provenance: the arm decides which
/// percentage <see cref="ServerHealthClassifier.CpuSeverity"/> may band at all, because the two arms'
/// readings are fractions of different things (#3281 — see
/// <see cref="FleetCpuProvenance.CpuBandInputPercent"/>). The two read arms also
/// carry different DETAIL: the ring buffer splits SQL Server's own CPU from the rest of the host, and
/// Performance Insights reports only the total, so <c>cpu_percent</c> / <c>other_process_cpu_percent</c>
/// are legitimately null on a card whose <c>total_cpu_percent</c> is a real measurement. Without this a
/// consumer has to infer provenance from which fields happen to be null, which is exactly the kind of
/// derived-from-absence reading that gets read wrong.</para>
///
/// <para><b>And the two unread arms take opposite actions</b>, which is the same reasoning
/// <see cref="FleetDeadlockSource"/> splits its uncovered arms on: one is a collector to go and look at,
/// the other is a fact about the engine that no collector, grant or upgrade changes.</para>
/// </summary>
public enum FleetCpuSource
{
    /// <summary>No CPU reading for this server, from a source that DOES apply to it — a SQL Server whose
    /// <c>cpu_utilization</c> collector has not landed a sample yet (or has stopped), or an Aurora or plain RDS
    /// target whose Performance Insights ingest is not producing points. Something to go and look at
    /// (<c>get_collection_health</c>). It is the default arm on purpose: a card assembled by a path that
    /// sets neither reading reads as "nothing was read", never as a measurement. A target whose Performance
    /// Insights is off reads <see cref="PerformanceInsightsOff"/> instead (#12431).</summary>
    NotCollected,

    /// <summary>SQL Server's <c>SCHEDULER_MONITOR</c> ring buffer — <c>100 - SystemIdle</c>, published as
    /// SQL Server's own utilization plus the rest of the host separately. See
    /// <c>CpuUtilizationCollector</c>.</summary>
    RingBuffer,

    /// <summary>AWS Performance Insights' <c>os.cpuUtilization.total.avg</c> (#2719) — an OS counter with
    /// no per-process split to publish beside it, and <b>not</b> the same quantity the ring-buffer arm's
    /// total is: it is percent of the capacity CURRENTLY ALLOCATED, which on the serverless instance class
    /// this whole fleet runs moves continuously (#3281). That is why this arm bands on
    /// <c>acu_utilization_percent</c> instead — see <see cref="FleetCpuProvenance.CpuBandInputPercent"/>.
    ///
    /// <para>This arm means a Performance Insights reading is PRESENT. An Aurora PostgreSQL target and a plain
    /// RDS-for-PostgreSQL target both produce one (#12274: <c>PgCpuUtilizationCollector.AppliesTo</c> gates the ingest on
    /// <c>IsAurora || IsAwsRds</c>). A plain RDS target has no ACU figure and bands on the reading itself, see
    /// <see cref="FleetCpuProvenance.CapacityInputPercent"/>.</para></summary>
    PerformanceInsights,

    /// <summary>This build has no instance CPU reading for this target: a PostgreSQL target the store
    /// does not know to be Aurora and that has no Performance Insights row. Core PostgreSQL exposes no
    /// instance-CPU-percent counter in any version — <c>pg_stat_kcache</c> measures per-QUERY kernel time, not
    /// whether the instance is saturated — so the sources are the AWS API (Aurora, and since #12274 plain RDS)
    /// and the <c>system_stats</c> extension.
    ///
    /// <para><b>This names what THIS BUILD has read, not what AWS offers.</b> The registry token for RDS
    /// for PostgreSQL is <c>postgres</c>, the same as a self-hosted instance, so the store cannot tell them
    /// apart: a plain RDS target whose CPU collector has recorded no run yet reads here. Once the collector has a band, a gap
    /// reads <see cref="NotCollected"/>, and a target with readings reads <see cref="PerformanceInsights"/>.</para></summary>
    NoSourceForEngine,

    /// <summary>A self-hosted PostgreSQL target's host CPU from the optional <c>system_stats</c> extension, stored in
    /// <c>pg_host_stats</c> (#12100): busy percent of every processor the host has, a share of a FIXED capacity, so the
    /// ladder reads it straight, as it does the ring buffer's total. Each reading is a short two-sample read at the
    /// collection, not an average. It is what a target lands on instead of <see cref="NoSourceForEngine"/> once the extension
    /// is installed and granted, so that arm now names a target with no such reading, and a target that can still be given
    /// one (the extension) is told so by <c>get_pg_host_stats</c>.</summary>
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
/// The one place a CPU reading's provenance is decided, so the service's fleet card and the viewer's
/// Overview card cannot disagree about the same server (#2473's rule applied to the CPU row: the two are
/// the only surfaces that band CPU, and the band is worthless if they disagree about whether there is a
/// number to band).
/// </summary>
public static class FleetCpuProvenance
{
    /// <summary>
    /// Which source a card's CPU number came from, from the two readings and the target's engine.
    ///
    /// <para><b>The ring buffer wins when it has a reading</b>, so the SQL Server path is untouched by the
    /// PostgreSQL one existing: a server with a ring-buffer sample classifies and bands exactly as it did
    /// before <see cref="PerformanceInsights"/> was an arm. The precedence is not a tie-break for a real
    /// state — one registry row is one engine — it is the statement that this is additive.</para>
    ///
    /// <para><b>The presence test is the SQL Server half specifically</b>, not the derived total.
    /// <c>other_process_cpu_utilization</c> is legitimately NULL on SQL Server on Linux before 2025 CU1
    /// (<c>SystemIdle</c> reports 0 there, so host CPU is not derivable), and such a server still has a
    /// ring-buffer reading.</para>
    ///
    /// <para><b>Absence of an engine token means SQL Server for this decision</b>, matching
    /// <c>MonitoredEngineKind.IsPostgres</c>'s own asymmetry and <c>ClassifyPlatform</c>'s null edition: a
    /// row no connect has stamped falls to <see cref="NotCollected"/>, which claims a gap someone can act
    /// on, rather than to <see cref="NoSourceForEngine"/>, which would tell them not to bother.</para>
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
    /// The total non-idle host CPU a card bands on, from whichever source has a reading — the ring buffer's
    /// <c>SQL Server + other-process</c> sum, else the Performance Insights instance total.
    ///
    /// <para>Here rather than written out on each card so the two surfaces cannot drift on the fallback
    /// (which is the whole defect #3267 is: one surface reading a source the other does not). With a
    /// ring-buffer reading but no other-process figure (SQL Server on Linux before 2025 CU1, #7682) the
    /// total is UNKNOWN and this returns null: it used to add 0, which printed the SQL figure as the host
    /// total. A caller that bands or alerts on "the CPU figure" falls back to the SQL figure itself
    /// (<c>total ?? sql</c>), and a card that prints it labels it SQL CPU.</para>
    /// </summary>
    public static double? TotalNonIdleCpuPercent(
        double? ringBufferCpuPercent,
        double? otherProcessCpuPercent,
        double? instanceCpuPercent) =>
        ringBufferCpuPercent.HasValue
            ? (otherProcessCpuPercent.HasValue ? ringBufferCpuPercent.Value + otherProcessCpuPercent.Value : null)
            : instanceCpuPercent;

    /// <summary>
    /// The percentage a CPU band may actually be computed FROM, and null where this target has none
    /// (#3281).
    ///
    /// <para><b>A CPU figure has to be banded against the capacity it is a fraction OF.</b> The ring
    /// buffer's total is a fraction of a fixed host, so it is already the saturation figure and the ladder
    /// reads it straight. Performance Insights' <c>os.cpuUtilization.total</c> is a fraction of the
    /// capacity CURRENTLY ALLOCATED to the instance — and every Aurora PostgreSQL instance in the measured
    /// fleet is <c>db.serverless</c>, where that allocation is re-sized continuously. A one-vCPU instance
    /// there reads exactly <c>100.0</c> with <c>idle</c> exactly <c>0.0</c> whenever one core stays busy
    /// for a minute, which is the routine trigger for scaling UP. Measured at such a minute: 4 of 12
    /// configured ACUs in use. <c>os.general.acuUtilization.avg</c> is the fraction-of-the-CEILING gauge,
    /// so that arm bands on it — and 100% of THAT is a real incident.</para>
    ///
    /// <para><b>No capacity reading means "not measured", not "fine".</b> Falling back to the raw CPU here
    /// is the tempting shape and it is precisely the defect: it silently bands percent-of-allocated as
    /// saturation, on every target and every minute Performance Insights had no capacity sample for.
    /// Returning null is
    /// what makes the band read Unknown — and a card must not claim health for something it never
    /// measured, which is the rule #3271 established for this same card.</para>
    ///
    /// <para><b>Shared because three surfaces need the same answer.</b> Both cards band on it, and each
    /// also has to report WHICH figure put a server in its band: a reason line naming the raw CPU beside a
    /// band computed from the ceiling is how a reader concludes the band is broken. See
    /// <c>ServerHealthClassifier.CpuSeverity</c>, which is the only place the cutoffs live.</para>
    /// </summary>
    /// <param name="totalNonIdleCpuPercent"><see cref="TotalNonIdleCpuPercent"/>'s result for this card.</param>
    /// <param name="capacityUtilizationPercent">Percent of the configured capacity ceiling in use
    /// (<c>collect.pg_cpu_utilization.acu_utilization_percent</c>), or null where none was recorded.</param>
    /// <param name="source">Which collector produced the CPU reading — the fact that says whether its
    /// denominator moves. Derived through <see cref="ClassifyCpuSource"/>, so no caller holds a second
    /// spelling of "is this one capacity-relative".</param>
    public static double? CpuBandInputPercent(
        double? totalNonIdleCpuPercent,
        double? capacityUtilizationPercent,
        FleetCpuSource source) =>
        source == FleetCpuSource.PerformanceInsights
            ? capacityUtilizationPercent
            : totalNonIdleCpuPercent;

    /// <summary>
    /// The capacity percentage a Performance Insights reading is banded on, for a target whose store row says whether it
    /// is Aurora (#12274). Aurora keeps its ACU figure, so nothing changes there. A plain RDS for PostgreSQL instance
    /// publishes no ACU figure at all and has no serverless allocation, so its <c>os.cpuUtilization.total</c> is a
    /// fraction of fixed capacity and is itself the saturation figure, the same reading the ring buffer's total is. The store
    /// cannot tell plain RDS from self-hosted by its engine kind (both <c>postgres</c>), but a self-hosted target never has a
    /// Performance Insights reading, so a Performance Insights source on a non-Aurora PostgreSQL target is plain RDS.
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
    /// The clause a "why is this server in its band" line uses when the band was computed from capacity
    /// headroom (#3281), and null when it was not — in which case the caller names its own CPU figure, which
    /// the two surfaces legitimately render differently.
    ///
    /// <para><b>One spelling, because a reason line is PROSE and prose drifts silently.</b> Both surfaces
    /// build a reason from their own card, and the viewer's is built from display STRINGS — so its CPU
    /// clause read <c>"CPU 100% (ACU 87%)"</c>: true, and leading with the percent-of-allocated figure
    /// under the one label #3281 exists to stop a reader trusting. Nothing failed, because #2473's rule is
    /// enforced on BANDS and this is text. The sentence lives here so a third reason line cannot write its
    /// own.</para>
    ///
    /// <para>It names what the percentage is a fraction OF, which is the whole content: "Capacity 87%"
    /// alone would be one more number a reader has to attribute.</para>
    /// </summary>
    public static string? CapacityBandClause(double? capacityUtilizationPercent, FleetCpuSource source) =>
        source == FleetCpuSource.PerformanceInsights && capacityUtilizationPercent.HasValue
            ? $"Capacity {capacityUtilizationPercent.Value:F0}% {CapacityDenominator}"
            : null;

    /// <summary>
    /// What a capacity percentage is a fraction OF, in the words every surface says it in (#3281).
    ///
    /// <para>A constant rather than a literal per surface because it is the load-bearing half of each of
    /// those sentences — a percentage with no denominator named is one more number a reader has to
    /// attribute, and attributing it wrongly is the entire defect. The three sentences differ (a ranking
    /// clause, an alert detail line, an alert summary) and should; the denominator must not.</para>
    /// </summary>
    public const string CapacityDenominator = "of configured ACU";
}
