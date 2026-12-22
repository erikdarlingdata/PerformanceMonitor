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
using PerformanceMonitor.Analysis.Baselines;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The measured-cost floors a finding must clear to PAGE (#7084). Under its floor it is still persisted and shown, just not paged.
/// <list type="bullet">
///   <item><description><c>ANOMALY_WRITE_LATENCY</c>: the window's <c>avg_latency_ms</c> at or over <see cref="WriteLatencyAvgFloorMs"/>,
///   the engine's write bar (<see cref="AnomalyThresholds.WriteLatencyFloorMs"/>), which the engine applies only to the window
///   peak.</description></item>
///   <item><description>A story with <c>PLAN_REGRESSION</c> on its path: the window's average CPU (<c>CPU_SQL_PERCENT</c>'s
///   <c>avg_total_cpu</c>, 0 with no fact) at or over <see cref="PlanRegressionCpuFloorPercent"/>, or the fact reports queries whose
///   timeouts (Query Store Aborted runs) rose (<c>timeout_offender_count</c> above 0).</description></item>
///   <item><description><c>ANOMALY_PG_WAIT_PROFILE</c> and <c>ANOMALY_PG_SAMPLED_WAIT_PROFILE</c>: <c>mean_ms_per_sec</c> / 1000 (average
///   waiting backends) at or over <see cref="WaitProfileAvgWaitersFloor"/>, at most once per server per story per
///   <see cref="WaitProfileCap"/> (the caller keeps the cap's clock).</description></item>
/// </list>
/// </summary>
public static class FindingPageFloor
{
    /// <summary>Average write latency (ms) a write-latency finding must reach to page. The engine's existing write bar,
    /// not a second number.</summary>
    public const double WriteLatencyAvgFloorMs = AnomalyThresholds.WriteLatencyFloorMs;

    /// <summary>Average server CPU percent a plan-regression chain needs to page when no query timed out.</summary>
    public const double PlanRegressionCpuFloorPercent = 50.0;

    /// <summary>Average waiting backends a PostgreSQL wait-profile finding needs to page. Poison Wait's Warning bar
    /// (<c>PoisonWaitEvaluator.WarningAvgWaiters</c> aliases this constant, so there is one definition).</summary>
    public const double WaitProfileAvgWaitersFloor = 1.0;

    /// <summary>One page per server per story per this long for a PostgreSQL wait-profile finding.</summary>
    public static readonly TimeSpan WaitProfileCap = TimeSpan.FromHours(24);

    /// <summary><see cref="AnalysisFinding.PageEvidence"/> key: the server's average total CPU percent in the window.</summary>
    public const string EvidenceWindowAvgCpu = "window_avg_cpu_percent";

    /// <summary><see cref="AnalysisFinding.PageEvidence"/> key: how many queries' timeouts rose (PLAN_REGRESSION).</summary>
    public const string EvidenceTimeoutOffenders = "timeout_offender_count";

    private const string PlanRegressionKey = "PLAN_REGRESSION";
    private const string CpuKey = "CPU_SQL_PERCENT";
    private const string WriteLatencyKey = "ANOMALY_WRITE_LATENCY";

    /// <summary>
    /// The window figures a chain's page floor needs, read off the pass's facts (a fact that scored 0, like a 15 percent
    /// CPU, is not in the story's working set). Null when the path holds no PLAN_REGRESSION. Called once per story.
    /// </summary>
    public static Dictionary<string, double>? Evidence(IReadOnlyList<string> path, IEnumerable<Fact> facts)
    {
        if (path is null || facts is null || !Contains(path, PlanRegressionKey))
            return null;

        double cpu = 0;
        double timeouts = 0;
        foreach (var fact in facts)
        {
            if (string.Equals(fact.Key, CpuKey, StringComparison.Ordinal))
            {
                cpu = fact.Metadata is { } m && m.TryGetValue("avg_total_cpu", out var total) ? total : fact.Value;
            }
            else if (string.Equals(fact.Key, PlanRegressionKey, StringComparison.Ordinal)
                     && fact.Metadata is { } pm && pm.TryGetValue(EvidenceTimeoutOffenders, out var t))
            {
                timeouts = t;
            }
        }

        return new Dictionary<string, double>(StringComparer.Ordinal)
        {
            [EvidenceWindowAvgCpu] = cpu,
            [EvidenceTimeoutOffenders] = timeouts,
        };
    }

    /// <summary>
    /// Why this finding must not page, or null when it clears its floor (or has no floor). Pure. A figure the finding does not
    /// carry (a finding read back from the store) never holds it: the floor is a write-path rule.
    /// </summary>
    public static string? HoldReason(AnalysisFinding finding)
    {
        if (finding is null)
            throw new ArgumentNullException(nameof(finding));

        if (string.Equals(finding.RootFactKey, WriteLatencyKey, StringComparison.Ordinal)
            && finding.RootFactMetadata is { } wm && wm.TryGetValue("avg_latency_ms", out var avgMs)
            && avgMs < WriteLatencyAvgFloorMs)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"write latency averaged {avgMs:0.#} ms in the window, under the {WriteLatencyAvgFloorMs:0} ms floor to page.");
        }

        if (Contains(finding.PathKeys, PlanRegressionKey) && finding.PageEvidence is { } ev)
        {
            var cpu = ev.TryGetValue(EvidenceWindowAvgCpu, out var c) ? c : 0;
            var timeouts = ev.TryGetValue(EvidenceTimeoutOffenders, out var t) ? t : 0;
            if (cpu < PlanRegressionCpuFloorPercent && timeouts <= 0)
            {
                return string.Create(CultureInfo.InvariantCulture,
                    $"plan regression with server CPU averaging {cpu:0.#}% in the window (floor {PlanRegressionCpuFloorPercent:0}%) and no query timeouts.");
            }
        }

        if (IsCappedWaitProfile(finding)
            && finding.RootFactMetadata is { } pm && pm.TryGetValue("mean_ms_per_sec", out var msPerSec)
            && msPerSec / 1000.0 < WaitProfileAvgWaitersFloor)
        {
            return string.Create(CultureInfo.InvariantCulture,
                $"wait profile averaged {msPerSec / 1000.0:0.##} waiting backends in the window, under the {WaitProfileAvgWaitersFloor:0.0} floor to page.");
        }

        return null;
    }

    /// <summary>True for a PostgreSQL wait-profile finding, the one family that also pages at most once per
    /// <see cref="WaitProfileCap"/> per server per story.</summary>
    public static bool IsCappedWaitProfile(AnalysisFinding finding)
        => finding is not null
           && (string.Equals(finding.RootFactKey, PgTargetFactKeys.AnomalyWaitProfile, StringComparison.Ordinal)
               || string.Equals(finding.RootFactKey, PgTargetFactKeys.AnomalySampledWaitProfile, StringComparison.Ordinal));

    private static bool Contains(IReadOnlyList<string>? keys, string key)
    {
        if (keys is null)
            return false;
        for (var i = 0; i < keys.Count; i++)
        {
            if (string.Equals(keys[i], key, StringComparison.Ordinal))
                return true;
        }

        return false;
    }
}
