/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;

namespace PerformanceMonitor.Analysis;

/// <summary>Advice for instance CPU (Aurora / Performance Insights only), not process CPU.</summary>
/// <remarks>
/// Graded is percent of the CONFIGURED ceiling (#3281). Raw <c>cpu_percent</c> is of allocated capacity (serverless reads
/// 100 with one busy core), so it says "a core was pinned". No capacity sample: "Unknown, never Healthy" (#3271).
/// Both levers carry their counter-objective. No DDL.
/// </remarks>
public static partial class PgTargetAdvice
{
    private static readonly AdviceBlock s_cpuFactStatic = new(
        Headline: "Instance CPU is near its configured capacity ceiling (Aurora)",
        Investigation:
            "Percent of the CONFIGURED capacity ceiling in use (acu_utilization_percent from pg_cpu_utilization, " +
            "AWS Performance Insights, collected for Aurora and Amazon RDS targets), the window's peak of the collector's " +
            "five-minute averages. This is the figure the fleet card and the High CPU alert band on; the raw " +
            "cpu_percent is percent of the capacity currently allocated and is reported beside it, never graded, " +
            "because on a serverless instance it reads 100 whenever one core stays busy for a minute. The 80% / 95% " +
            "bands are the fleet ladder repeated on the same quantity and are fleet-measured: 80% is about the 99.8th " +
            "and 95% about the 99.9th percentile of the measured fleet's five-minute samples (threshold_lineage = 1).",
        Remediation:
            "Find what is consuming the capacity before buying more of it: get_pg_top_queries over this window " +
            "ranks statements by total execution time, and the top few are where the CPU went. Raising the maximum " +
            "ACU (or the instance class) is the fast lever and costs money for every hour it is provisioned while " +
            "leaving the query that needs it in place; fixing that query is durable and takes finding it. If the " +
            "connection-saturation finding fired in the same window, arrivals are queueing on CPU and a pooler will " +
            "not buy the CPU back.");

    /// <summary>The composed block for the <c>PG_CPU_PERCENT</c> root, or the static block when the fact set does
    /// not carry it (the <see cref="Static"/> path). Null for any other key.</summary>
    private static partial AdviceBlock? ComposeCpu(string key, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        if (key != PgTargetFactKeys.CpuPercent) return null;
        if (!factsByKey.TryGetValue(key, out var fact)) return s_cpuFactStatic;

        var measured = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuCapacityMeasuredKey) >= 1.0;
        var samples = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuSampleCountKey);
        var samplesClause = samples > 0 ? $" across {samples.ToString("N0", CultureInfo.InvariantCulture)} five-minute samples" : string.Empty;
        var rawPeak = fact.Metadata.TryGetValue(PgTargetScorer.CpuPeakPercentKey, out var rp) ? rp : (double?)null;
        var rawClause = rawPeak is { } raw
            ? $" The raw cpu_percent peaked at {Pct(raw)} of the capacity currently allocated (a core was pinned), which is reported, not graded."
            : string.Empty;

        /* #12299: an Azure server with a stored resource id whose window holds no Azure Monitor row. The source exists and gave nothing. */
        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.UnavailableKey) >= 1.0 && fact.Metadata.GetValueOrDefault(PgTargetScorer.AzureMonitorKey) >= 1.0)
        {
            return s_cpuFactStatic with
            {
                Headline = "Instance CPU is unavailable for this window: Azure Monitor gave no rows",
                Investigation =
                    "This Azure flexible server has an Azure resource id stored, so its CPU is read from Azure Monitor into pg_cpu_utilization, " +
                    "and the window holds no row. Nothing is graded: a missing reading is unknown, never healthy. The read may not have run yet, " +
                    "or Azure Monitor returned no points (the service identity may lack the Monitoring Reader role on the server).",
                Remediation =
                    "get_collection_health shows whether the pg_cpu_utilization collector ran for this server and what it recorded, " +
                    "and get_collection_log has the precondition text if the role or the resource id is wrong.",
            };
        }

        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.UnavailableKey) >= 1.0 && fact.Metadata.GetValueOrDefault(PgTargetScorer.GoogleMonitorKey) >= 1.0)
        {
            return s_cpuFactStatic with
            {
                Headline = "Instance CPU is unavailable for this window: Google Cloud Monitoring gave no rows",
                Investigation =
                    "This server has a Google resource name stored, so its CPU is read from Google Cloud Monitoring into pg_cpu_utilization, " +
                    "and the window holds no row. Nothing is graded: a missing reading is unknown, never healthy. The read may not have run yet, " +
                    "or Google returned no points (it answers a wrong instance name with none).",
                Remediation =
                    "get_collection_health shows whether the pg_cpu_utilization collector ran for this server and what it recorded, " +
                    "and get_collection_log has the precondition text if the role or the resource name is wrong.",
            };
        }

        if (!measured)
        {
            return s_cpuFactStatic with
            {
                Headline = rawPeak is { } r
                    ? $"Instance CPU peaked at {Pct(r)} of allocated capacity, not graded, no capacity reading in the window"
                    : "Instance CPU was collected but carried no capacity reading in the window, not graded",
                Investigation =
                    $"pg_cpu_utilization holds rows for this instance{samplesClause}, but none in the window carried " +
                    "acu_utilization_percent, so there is no percent-of-configured-ceiling to grade and this pass assigns the " +
                    "CPU family no severity: a percentage of an unknown denominator is Unknown, never Healthy. A " +
                    "provisioned instance class has no ACU concept and lands here by design; a serverless one landing here " +
                    "means Performance Insights returned no capacity points for the window." + rawClause,
            };
        }

        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.HostSourceKey) >= 1.0)
            return ComposeHostCpu(fact, samplesClause);

        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.PlainRdsKey) >= 1.0)
            return ComposePlainRdsCpu(fact, samplesClause,
                "read from AWS Performance Insights: os.cpuUtilization.total, the window's peak of the collector's five-minute averages");

        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.AzureMonitorKey) >= 1.0)
            return ComposePlainRdsCpu(fact, samplesClause, "read from Azure Monitor: the flexible server's cpu_percent metric, one average per minute");

        if (fact.Metadata.GetValueOrDefault(PgTargetScorer.GoogleMonitorKey) >= 1.0)
            return ComposePlainRdsCpu(fact, samplesClause, "read from Google Cloud Monitoring, one value per minute");

        var peak = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuPeakCapacityPctKey, fact.Value);
        var avg = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuAvgCapacityPctKey);
        var acuClause = fact.Metadata.TryGetValue(PgTargetScorer.CpuPeakCapacityAcuKey, out var acu) && fact.Metadata.TryGetValue(PgTargetScorer.CpuMaxConfiguredAcuKey, out var max)
            ? $": {acu.ToString("0.#", CultureInfo.InvariantCulture)} of {max.ToString("0.#", CultureInfo.InvariantCulture)} configured ACUs at the peak"
            : string.Empty;
        var fired = fact.BaseSeverity > 0;

        return s_cpuFactStatic with
        {
            Headline = fired
                ? $"Instance CPU peaked at {Pct(peak)} of its configured capacity ceiling{acuClause}"
                : $"Instance CPU peaked at {Pct(peak)} of its configured capacity ceiling, under the warning bar",
            Investigation =
                $"Percent of the CONFIGURED capacity ceiling peaked at {Pct(peak)} and averaged {Pct(avg)}{samplesClause}{acuClause} " +
                "(acu_utilization_percent from pg_cpu_utilization, AWS Performance Insights, Aurora only; the window's peak of the " +
                "collector's five-minute averages). This is the figure the fleet card and the High CPU alert band on." + rawClause +
                (fired
                    ? " At or past the 80% warning bar the instance has little headroom for a burst; the 80% / 95% bands are the fleet ladder repeated and are fleet-measured, about the 99.8th and 99.9th percentile of the measured fleet's five-minute samples (threshold_lineage = 1)."
                    : " Under the 80% warning bar this fact is context: it is stated so a sibling finding can read it, and it roots nothing."),
        };
    }

    /// <summary>
    /// The block for a plain Amazon RDS for PostgreSQL <c>PG_CPU_PERCENT</c> (#12274): instance CPU from Performance
    /// Insights (<c>os.cpuUtilization.total</c>). It says nothing of ACU, since a plain RDS instance has none. The
    /// 80% and 95% bars are the Aurora fleet's, not measured here.
    /// </summary>
    private static AdviceBlock ComposePlainRdsCpu(Fact fact, string samplesClause, string source)
    {
        var peak = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuPeakCapacityPctKey, fact.Value);
        var avg = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuAvgCapacityPctKey);
        var fired = fact.BaseSeverity > 0;
        return new AdviceBlock(
            Headline: fired
                ? $"Instance CPU peaked at {Pct(peak)} of the instance's capacity"
                : $"Instance CPU peaked at {Pct(peak)} of the instance's capacity, under the warning bar",
            Investigation:
                $"Instance CPU peaked at {Pct(peak)} and averaged {Pct(avg)}{samplesClause} (cpu_percent from pg_cpu_utilization, " +
                source + "). " +
                "On this instance that is a share of its fixed vCPU count, which is the figure the fleet card and the High CPU alert band on. " +
                "The 80% and 95% bars are the fleet ladder measured on Aurora and applied here without a measurement of their own." +
                (fired ? string.Empty : " Under the warning bar this fact is context and roots nothing."),
            Remediation:
                "Find what is consuming the processors before buying more: get_pg_top_queries over this window ranks statements by total " +
                "execution time, and the top few are where the CPU went. Moving to a larger instance class is the fast lever, costs money " +
                "every hour and needs a short outage or a failover to take effect, and leaves the query that needs the CPU in place; " +
                "fixing that query is durable and takes finding it.");
    }

    /// <summary>
    /// The block for a host-sourced <c>PG_CPU_PERCENT</c> (#12100): busy percent of every processor, read through the
    /// system_stats extension. Each reading is a short two-sample read, so the peak is not a five minute average.
    /// The 80% and 95% bars are the Aurora fleet's, not measured here.
    /// </summary>
    private static AdviceBlock ComposeHostCpu(Fact fact, string samplesClause)
    {
        var peak = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuPeakCapacityPctKey, fact.Value);
        var avg = fact.Metadata.GetValueOrDefault(PgTargetScorer.CpuAvgCapacityPctKey);
        var fired = fact.BaseSeverity > 0;
        var samples = samplesClause.Replace("five-minute samples", "host readings", StringComparison.Ordinal);
        return new AdviceBlock(
            Headline: fired
                ? $"Host CPU peaked at {Pct(peak)} of all processors"
                : $"Host CPU peaked at {Pct(peak)} of all processors, under the warning bar",
            Investigation:
                $"Busy percent of every processor on the host peaked at {Pct(peak)} and averaged {Pct(avg)}{samples} " +
                "(cpu_busy_percent from pg_host_stats, read through the system_stats extension). Each reading is a short two-sample " +
                "read taken at the collection, so the peak is the highest of those and not a five minute average. The host runs everything " +
                "on it, not only PostgreSQL: get_pg_host_stats shows iowait and load per capture, and a high iowait share points at storage " +
                "and not at the statements. The 80% and 95% bars are the fleet ladder measured on Aurora and applied to a host without " +
                "a measurement of their own." + (fired ? string.Empty : " Under the warning bar this fact is context and roots nothing."),
            Remediation:
                "Find what is consuming the processors before buying more: get_pg_top_queries over this window ranks statements by total " +
                "execution time. If iowait is the large share, the storage is the limit and more processors will not help. Adding processors " +
                "is the fast lever and costs money every hour while leaving the query that needs them in place.");
    }

    private static string Pct(double value) => value.ToString("0.#", CultureInfo.InvariantCulture) + "%";
}
