/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_kernel</c>: <c>PG_CPU_BURN_CORES</c> is kernel CPU seconds per wall second from <c>pg_kernel_stats</c>
/// (<c>pg_stat_kcache</c>), the self-hosted stand-in for Aurora's capacity percent. <c>PG_CPU_DECOMPOSITION</c> compares it with
/// the wait profile. Availability comes from <c>pg_extension_availability</c>, never from rows.
///
/// <para>No core count is collected, so cores busy has no absolute bar: it scores 0 and is graded by
/// <c>ANOMALY_PG_CPU_BURN</c> against this server's own baseline.</para>
///
/// <para><c>PG_CPU_DECOMPOSITION</c> roots at the informational base. It crosses the incident line only when one side dominates
/// (<see cref="CpuDecompositionDominantShare"/>) AND that side fired: the CPU-burn anomaly, or a <c>PG_WAIT_*</c> finding.
/// All numbers are unmeasured (Aurora has no <c>pg_stat_kcache</c>). Gates are shares and rates, never absolute-ms totals.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* filled by lane 28 of #3691 — the marker stays, as v1's did. */

    /* ── Metadata keys the kernel collector stamps and the advice / amplifiers / edges read (one spelling). ── */

    /// <summary>Cores busy over the window: Σ CPU ms ÷ the kernel source's own rated ms (the fact's Value).</summary>
    public const string KernelCoresBusyKey = "cores_busy";
    /// <summary>The largest per-collection cores-busy figure in the window — the anomaly's window statistic.</summary>
    public const string KernelCoresBusyPeakKey = "cores_busy_peak";
    /// <summary>The per-collection mean — the #3653 pair gate's second statistic.</summary>
    public const string KernelCoresBusyMeanKey = "cores_busy_mean";
    /// <summary>user ÷ (user + system) execution CPU.</summary>
    public const string KernelUserShareKey = "user_share";
    /// <summary>Plan CPU (<c>plan_user_time + plan_system_time</c>) as a share of all CPU counted.</summary>
    public const string KernelPlanCpuShareKey = "plan_cpu_share";
    /// <summary>The share of the window's CPU burned by the statement <see cref="Fact.QueryId"/> names — the CPU bad
    /// actor, a different ordering from lane 7's exec-time one.</summary>
    public const string KernelTopQueryShareKey = "top_query_share";
    /// <summary>The kernel source's own rated time in ms — the cores-busy denominator.</summary>
    public const string KernelObservedMsKey = "kernel_observed_ms";
    /// <summary>Decomposition: cores busy ÷ (cores busy + backends waiting).</summary>
    public const string KernelBurnShareKey = "burn_share";
    /// <summary>Decomposition: backends waiting ÷ (cores busy + backends waiting).</summary>
    public const string KernelWaitShareKey = "wait_share";
    /// <summary>Decomposition: the IO wait type's backends waiting over the same denominator.</summary>
    public const string KernelIoWaitShareKey = "io_wait_share";
    /// <summary>Decomposition: all waiting (CPU excluded) over the wait source's own observed time — backend-
    /// equivalents parked.</summary>
    public const string KernelBackendsWaitingKey = "backends_waiting";
    /// <summary>Decomposition: 1 when the wait side is stock's sampled estimate (<c>pg_wait_sampling</c>), 0 when
    /// it is Aurora's measured deltas — the advice says which grade the split rests on.</summary>
    public const string KernelWaitIsSampledKey = "wait_is_sampled";

    /* unmeasured: chosen, not measured — calibrate against the per-server burn_share distribution over
       pg_kernel_stats × the wait source (four-hour windows) on a stock population before the next release that
       monitors one; the measured fleet is Aurora and has no pg_stat_kcache. 0.4 is the shared advisory base
       (D5 — the line a convention reading roots at), below the 0.5 incident line: a decomposition is context. */
    public const double CpuDecompositionInformational = 0.4;

    /* unmeasured: chosen, not measured — same calibrating read as above. Four fifths of backend time on one
       side is "the box is out of CPU" or "the backends are parked"; below it the two are mixed and neither
       instrument's advice is the whole story. */
    public const double CpuDecompositionDominantShare = 0.8;

    /* unmeasured: chosen, not measured — the boost that lifts the 0.4 informational base to 0.6 (0.4 × 1.5),
       past the 0.5 incident line and well short of the 1.5 notify line: a dominant side whose own instrument
       fired is a finding to read, not a page — the page, when one is due, is the instrument's. */
    public const double CpuDecompositionCoFireBoost = 0.5;

    /// <summary>Metadata key: the certificate's <c>NotAfter</c> as Unix seconds (#12189).</summary>
    public const string TlsCertNotAfterUnixKey = "not_after_unix";

    /// <summary>Metadata key: hours between the certificate being seen and the end of the window (#12189).</summary>
    public const string TlsCertSeenAgeHoursKey = "seen_age_hours";

    /// <summary>Metadata key: 1 when the certificate was last seen more than <see cref="TlsCertStaleHours"/> before the end of the window (#12189).</summary>
    public const string TlsCertStaleKey = "stale";

    /// <summary>Metadata key: 1 when the certificate's <c>NotBefore</c> is after the end of the window, so connections that verify it fail until then (#12189).</summary>
    public const string TlsCertNotYetValidKey = "not_yet_valid";

    /// <summary>Metadata key: the certificate's <c>NotBefore</c> as Unix seconds (#12189).</summary>
    public const string TlsCertNotBeforeUnixKey = "not_before_unix";

    /* unmeasured: chosen, not measured. The bars the listener certificate alert uses (DarlingWebTls.ExpiryWarningDays), so a target's certificate
       and Darling's own read the same: a warning at 30 days or fewer, critical at 7 or fewer and once expired. */
    public const double TlsCertWarnDays = 30.0;

    /* unmeasured: chosen, not measured (see TlsCertWarnDays). */
    public const double TlsCertCriticalDays = 7.0;

    /* unmeasured: chosen, not measured. A certificate last seen more than two days before the window ends is a reading the collector has not
       repeated (every collection cycle that opens a connection renews it), so it grades 0 and the fact says it is stale. */
    public const double TlsCertStaleHours = 48.0;

    /* unmeasured: chosen, not measured. The score of the three states that fail client connections (expired, not yet valid, within TlsCertCriticalDays):
       the shipped notify bar (analysis.notify_severity 1.5), so they page at default settings. The 30-day warning scores 0.6 and stays in the digest.
       FindingRouting reads this to let only these states past the lone-fact gate (#12189). */
    public const double TlsCertCriticalScore = 1.5;

    /// <summary>
    /// <c>PG_TLS_CERT_EXPIRY</c> (#12189): 0 beyond <see cref="TlsCertWarnDays"/> or when the reading is stale, <see cref="TlsCertCriticalScore"/> when <c>NotBefore</c> is still ahead,
    /// 0.6 from the warning bar, <see cref="TlsCertCriticalScore"/> from <see cref="TlsCertCriticalDays"/> and once expired. Stamps <c>threshold_lineage = 0</c>, both bars are chosen.
    /// </summary>
    private static double ScoreTlsCertificateExpiry(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 0;
        if (double.IsNaN(fact.Value) || (fact.Metadata.TryGetValue(TlsCertStaleKey, out var stale) && stale > 0)) return 0.0;
        /* A certificate that starts in the future is refused by every client that verifies it until then: critical, whatever its NotAfter says. */
        if (fact.Metadata.TryGetValue(TlsCertNotYetValidKey, out var notYetValid) && notYetValid > 0) return TlsCertCriticalScore;
        if (fact.Value <= TlsCertCriticalDays) return TlsCertCriticalScore;
        return fact.Value <= TlsCertWarnDays ? 0.6 : 0.0;
    }

    /* #12770: chosen bars, not measured. */
    public const double DiskForecastWarningDays = 30;
    public const double DiskForecastCriticalDays = 7;

    /// <summary>The forecast fact's value when the volume is low but has no date.</summary>
    public const double DiskForecastNoDate = -1;

    /// <summary>The bytes left before the limit, stamped only on a low volume that no other finding covers (#13469).</summary>
    public const string DiskForecastLowFreeBytesKey = "low_free_bytes";

    private static double ScoreDiskFullForecast(Fact fact)
    {
        fact.Metadata["threshold_lineage"] = 0;
        /* unmeasured: DiskForecastWarningDays / DiskForecastCriticalDays. */
        var dated = fact.Value < 0 ? 0.0
            : fact.Value <= DiskForecastCriticalDays ? 1.0
            : fact.Value <= DiskForecastWarningDays ? 0.6 : 0.0;
        if (!fact.Metadata.TryGetValue(DiskForecastLowFreeBytesKey, out var free)) return dated;

        var level = new Fact { Value = free };
        if (fact.Metadata.TryGetValue(LocalStorageTotalBytesKey, out var total)) level.Metadata[LocalStorageTotalBytesKey] = total;
        return Math.Max(dated, ScoreLocalStorageLow(level));
    }

    /// <summary>
    /// <c>PG_CPU_BURN_CORES</c>: 0 always (context, graded by its anomaly). <c>PG_CPU_DECOMPOSITION</c>: the informational
    /// base whenever the collector emitted it (only when both sides are known), with <c>threshold_lineage = 0</c> because the
    /// share line its amplifiers read is unmeasured. Any other <c>pg_kernel</c> key is 0.
    /// </summary>
    private static partial double ScoreKernelFact(Fact fact)
    {
        /* #12100: the data-directory mount's free space, graded on the same chosen bars as PG_LOCAL_STORAGE_LOW. */
        /* #12186: the tightest other real mount of the host, graded on the same bars. */
        if (fact.Key is PgTargetFactKeys.HostDiskLow or PgTargetFactKeys.HostMountLow) return ScoreLocalStorageLow(fact);
        if (fact.Key == PgTargetFactKeys.TlsCertificateExpiry) return ScoreTlsCertificateExpiry(fact);
        if (fact.Key == PgTargetFactKeys.DiskFullForecast) return ScoreDiskFullForecast(fact);
        if (fact.Key != PgTargetFactKeys.CpuDecomposition) return 0.0;

        /* unmeasured: CpuDecompositionInformational and the dominant-share line the amplifiers below read (see the
           constants); the fact says so for get_analysis_facts. */
        fact.Metadata["threshold_lineage"] = 0;
        return CpuDecompositionInformational;
    }

    /// <summary>
    /// <c>PG_CPU_DECOMPOSITION</c>'s co-fires: compute-bound (<c>burn_share</c> dominant and <c>ANOMALY_PG_CPU_BURN</c> fired, which
    /// <c>FactScorer.ScoreAll</c>'s lookup includes) or wait-bound (<c>wait_share</c> dominant and a <c>PG_WAIT_*</c> finding). The
    /// shares sum to one and the line is above half, so the two are exclusive. <c>PG_CPU_BURN_CORES</c> has none: base 0.
    /// </summary>
    private static partial List<AmplifierDefinition> KernelAmplifiers(string key)
    {
        if (key != PgTargetFactKeys.CpuDecomposition) return [];

        return
        [
            new AmplifierDefinition
            {
                Description = "Compute-bound: at least four fifths of backend time was burning CPU, and ANOMALY_PG_CPU_BURN fired, cores busy ran above this server's own hour-of-week routine",
                /* unmeasured: CpuDecompositionCoFireBoost (see the constant) — 0.4 × 1.5 = 0.6. */
                Boost = CpuDecompositionCoFireBoost,
                Predicate = facts => IsDominant(facts, KernelBurnShareKey)
                    && facts.TryGetValue(PgTargetFactKeys.AnomalyCpuBurn, out var burn) && burn.BaseSeverity > 0,
            },
            new AmplifierDefinition
            {
                Description = "Wait-bound: at least four fifths of backend time was waiting, and a named PostgreSQL wait crossed its own threshold in the same window",
                /* unmeasured: CpuDecompositionCoFireBoost (see the constant). */
                Boost = CpuDecompositionCoFireBoost,
                Predicate = facts => IsDominant(facts, KernelWaitShareKey) && AnyWaitFired(facts),
            },
        ];
    }

    /// <summary>Whether the pass's <c>PG_CPU_DECOMPOSITION</c> carries <paramref name="shareKey"/> at or past
    /// <see cref="CpuDecompositionDominantShare"/> — read off the fact in the lookup, so the edge predicates in
    /// <c>PgTargetRelationshipGraph.Kernel.cs</c> and the amplifiers above apply one line.</summary>
    internal static bool IsDominant(IReadOnlyDictionary<string, Fact> facts, string shareKey) =>
        facts.TryGetValue(PgTargetFactKeys.CpuDecomposition, out var split)
        /* unmeasured: CpuDecompositionDominantShare (see the constant). */
        && split.Metadata.GetValueOrDefault(shareKey) >= CpuDecompositionDominantShare;

    /// <summary>Whether any <c>PG_WAIT_*</c> fact in the lookup is a finding (<c>BaseSeverity &gt; 0</c>) — the wait
    /// profile anomaly's named-standout arm, applied to the decomposition.</summary>
    internal static bool AnyWaitFired(IReadOnlyDictionary<string, Fact> facts)
    {
        foreach (var (factKey, fact) in facts)
        {
            if (factKey.StartsWith(PgTargetFactKeys.WaitKeyPrefix, StringComparison.Ordinal) && fact.BaseSeverity > 0)
                return true;
        }
        return false;
    }
}
