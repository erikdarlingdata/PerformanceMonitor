/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// <c>pg_cpu</c>: instance CPU (Aurora / Performance Insights only). <c>PG_CPU_PERCENT</c> is the measured confirmer the
/// load-family anomaly arm reads and the saturation arm asks "did it fire". On stock there is no CPU series, the fact is
/// absent, both arms are inert, and the advice must not imply CPU was checked (D6).
///
/// <para>Only a capacity reading is graded (#3281): percent of the CONFIGURED ceiling (<c>acu_utilization_percent</c>),
/// which the collector puts in <see cref="Fact.Value"/> and marks with <see cref="CpuCapacityMeasuredKey"/> = 1. A fact
/// without a capacity sample holds the RAW <c>cpu_percent</c>, percent of the capacity currently allocated, which on the
/// serverless class reads 100 whenever one core is busy for a minute. It scores 0 here ("Unknown, never Healthy", #3271).
/// The advice still states it as "was a core pinned".</para>
///
/// <para>Self-gating below the warning line, as the session family does: <see cref="FactScorer.ApplyThresholdFormula"/>
/// grades any positive value below the concerning bar as a fraction of it, and the saturation amplifier and the load
/// confirmer both ask <c>BaseSeverity &gt; 0</c>. So the fact is zero below the warning bar, 0.5 at it and 1.0 at the
/// critical bar.</para>
///
/// <para>Lineage: the two bars repeat the fleet card's CPU ladder on the same quantity
/// (<c>ServerHealthThresholds.CpuWarningPercent</c> / <c>CpuCriticalPercent</c>, repeated because this assembly
/// references nothing), and <c>PgTargetAnomalyTests</c> pins each pair equal, so the card, the High CPU alert and this
/// pass agree. They are also MEASURED (#3691 fleet calibration on Aurora Serverless v2, the only engine that emits this
/// fact), and every graded fact carries <c>threshold_lineage = 1</c>.</para>
/// </summary>
public static partial class PgTargetScorer
{
    /* ── the PG_CPU_PERCENT metadata vocabulary; the collector stamps, the scorer, amplifiers and advice read ── */

    /// <summary>1 when <see cref="Fact.Value"/> is percent of the configured ceiling; 0 when it is the raw reading.</summary>
    public const string CpuCapacityMeasuredKey = "capacity_measured";
    public const string CpuPeakPercentKey = "peak_cpu_percent";
    public const string CpuAvgPercentKey = "avg_cpu_percent";
    public const string CpuPeakCapacityPctKey = "peak_capacity_pct";
    public const string CpuAvgCapacityPctKey = "avg_capacity_pct";
    public const string CpuPeakCapacityAcuKey = "peak_capacity_acu";
    public const string CpuMaxConfiguredAcuKey = "max_configured_acu";
    public const string CpuSampleCountKey = "sample_count";
    public const string CpuCapacitySamplesKey = "capacity_samples";
    public const string CpuObservedMsKey = "observed_ms";
    public const string CpuPeakAgeSecondsKey = "peak_age_s";
    public const string CpuLatestAgeSecondsKey = "latest_age_s";

    /// <summary>1 when the fact was read from <c>pg_host_stats</c> (a self-hosted target's <c>system_stats</c> extension, #12100) and not from
    /// <c>pg_cpu_utilization</c>. A host reading is busy percent of every processor the host has, so it is stamped
    /// <see cref="CpuCapacityMeasuredKey"/> = 1 and graded on the same two bars.</summary>
    public const string HostSourceKey = "host_source";

    /// <summary>1 when the fact is a plain Amazon RDS for PostgreSQL instance's Performance Insights reading (#12274): not Aurora, and no capacity
    /// figure in the target's last 7 days. It publishes no ACU figure and has no serverless allocation, so its raw instance CPU is a share of
    /// fixed capacity, is stamped <see cref="CpuCapacityMeasuredKey"/> = 1 and is graded on the same two bars as the fleet card.</summary>
    public const string PlainRdsKey = "plain_rds";

    /// <summary>1 on a <c>PG_CPU_PERCENT</c> fact read from Azure Monitor (#12299): an Azure flexible server with a resource id stored. Its
    /// <c>cpu_percent</c> is a share of fixed compute, so the fact is graded as a plain RDS reading is, but it names Azure Monitor and not
    /// Performance Insights. With <see cref="UnavailableKey"/> it marks an Azure server whose resource id is stored and whose window holds no row.</summary>
    public const string AzureMonitorKey = "azure_monitor";

    /// <summary>1 on an Azure Monitor fact whose window carries no <c>pg_cpu_utilization</c> row: the source exists and gave nothing, which is
    /// different from a target that has no source at all.</summary>
    public const string UnavailableKey = "unavailable";

    /// <summary>
    /// Percent of the configured capacity ceiling at which the instance is CONCERNING (0.5) and CRITICAL (1.0). The warning
    /// bar is also the line the load-family anomaly confirmer reads (<c>PgTargetScorer.Anomaly.cs</c>). measured: the #3691
    /// fleet calibration of 5-minute acu_utilization_percent samples (pg_cpu_utilization). The bars repeat the fleet card's
    /// CPU ladder (see the class summary). The fact carries threshold_lineage = 1.
    /// </summary>
    public const double CpuCapacityWarningPercent = 80.0;
    public const double CpuCapacityCriticalPercent = 95.0;

    /// <summary>
    /// Layer-1 base severity for the <c>pg_cpu</c> source: the capacity percent graded between the two bars above and ZERO
    /// below the warning bar. A fact without a capacity reading is context (0) whatever its raw percent says. Stamps
    /// <c>threshold_lineage = 1</c> on every fact it sees, so a reader never infers it from absence.
    /// </summary>
    private static partial double ScoreCpuFact(Fact fact)
    {
        if (fact.Key != PgTargetFactKeys.CpuPercent) return 0.0;

        fact.Metadata["threshold_lineage"] = 1;
        if (fact.Metadata.GetValueOrDefault(CpuCapacityMeasuredKey) < 1 || fact.Value <= 0)
            return 0.0;

        /* measured: CpuCapacityWarningPercent / CpuCapacityCriticalPercent (see the constants, 2026-09-19); below the warning
           bar the fact is context, never a fraction of the bar — see the class summary on self-gating. */
        if (fact.Value < CpuCapacityWarningPercent)
            return 0.0;

        return FactScorer.ApplyThresholdFormula(fact.Value, CpuCapacityWarningPercent, CpuCapacityCriticalPercent);
    }
}
