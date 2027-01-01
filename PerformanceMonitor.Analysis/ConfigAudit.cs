/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>One setting of the SQL Server configuration audit. <c>SuggestedValue</c> is null when there is no advice for this server.</summary>
public record ConfigRecommendation(
    string Setting,
    int CurrentValue,
    int? SuggestedValue,
    string Status,
    string Recommendation);

/// <summary>The rows of the SQL Server configuration audit: <c>audit_config</c> in both products and both Configuration Audit grids read them.</summary>
public static class ConfigAudit
{
    /// <summary>One row per setting the facts carry. No fact, no row.</summary>
    public static List<ConfigRecommendation> Build(IReadOnlyDictionary<string, Fact> factsByKey, double totalMemoryMb)
    {
        var maxdopBasis = FactRemediation.MaxdopBasisFrom(factsByKey);

        var recommendations = new List<ConfigRecommendation>();

        // CTFP audit
        if (factsByKey.TryGetValue("CONFIG_CTFP", out var ctfpFact))
        {
            var ctfp = (int)ctfpFact.Value;

            if (ctfp <= 5)
            {
                recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "warning",
                    $"CTFP is at the default ({ctfp}). Most OLTP workloads benefit from 50. " +
                    "A low CTFP causes excessive parallelism for trivial queries, wasting worker threads and causing CXPACKET waits."));
            }
            else if (ctfp < 25)
            {
                recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "review",
                    $"CTFP ({ctfp}) is low. Consider raising to 50 unless you have a specific reason for this value."));
            }
            else if (ctfp > 100)
            {
                recommendations.Add(new("cost threshold for parallelism", ctfp, 50, "review",
                    $"CTFP ({ctfp}) is unusually high. This forces serial execution for many queries that would benefit from parallelism. " +
                    "Review whether this was set intentionally. Consider 50 as a starting point."));
            }
            else
            {
                recommendations.Add(new("cost threshold for parallelism", ctfp, ctfp, "ok",
                    $"CTFP ({ctfp}) is in a reasonable range."));
            }
        }

        // MAXDOP audit — by processor count, NOT edition-based.
        if (factsByKey.TryGetValue("CONFIG_MAXDOP", out var maxdopFact))
        {
            var maxdop = (int)maxdopFact.Value;
            var advised = FactRemediation.RecommendedMaxdop(maxdopBasis.Cores);
            var recommended = (int)(advised ?? 0);

            if (advised is null)
            {
                recommendations.Add(new("max degree of parallelism", maxdop, null, "ok", FactRemediation.NoMaxdopAdviceReason(maxdopBasis)));
            }
            else if (maxdop == 0)
            {
                recommendations.Add(new("max degree of parallelism", maxdop, recommended, "warning",
                    ConfigAuditGuidance.MaxdopUnlimitedMessage(recommended, maxdopBasis)));
            }
            else if (maxdop == 1 && recommended > 1)
            {
                recommendations.Add(new("max degree of parallelism", maxdop, recommended, "review",
                    $"MAXDOP 1 forces every query serial. Large analytical queries, index rebuilds, and DBCC operations " +
                    $"will be significantly slower. Consider {recommended} unless this was set to fix a specific parallelism problem."));
            }
            else if (maxdop > recommended)
            {
                recommendations.Add(new("max degree of parallelism", maxdop, recommended, "review",
                    ConfigAuditGuidance.MaxdopAboveMessage(maxdop, recommended, maxdopBasis)));
            }
            else
            {
                recommendations.Add(new("max degree of parallelism", maxdop, maxdop, "ok",
                    $"MAXDOP {maxdop} is within the topology-based guidance (≤ {recommended})."));
            }
        }

        // Max memory audit
        if (factsByKey.TryGetValue("CONFIG_MAX_MEMORY_MB", out var maxMemFact))
        {
            var maxMemory = (int)maxMemFact.Value;

            /* #7400: one shared reserve (never more than half of RAM), so a server under 4 GB no longer gets a negative
               suggestion, and the text states the reserve it used. */
            var memAudit = ConfigAuditGuidance.AuditMaxMemory(maxMemory, totalMemoryMb);
            var lowerMin = memAudit.Suggested == maxMemory ? null : ConfigAuditGuidance.LowerMinMemoryFirst(factsByKey, memAudit.Suggested);
            recommendations.Add(new("max server memory (MB)", maxMemory, memAudit.Suggested, memAudit.Status,
                lowerMin is null ? memAudit.Message : $"{memAudit.Message} {lowerMin}"));
        }

        // Max worker threads audit
        if (factsByKey.TryGetValue("CONFIG_MAX_WORKER_THREADS", out var mwtFact))
        {
            var mwt = (int)mwtFact.Value;

            if (mwt == 0)
            {
                recommendations.Add(new("max worker threads", mwt, 0, "ok",
                    "Max worker threads is 0 (auto-configured by SQL Server). This is the recommended setting " +
                    "for most workloads. SQL Server calculates the optimal value based on the number of processors."));
            }
            else if (mwt < 256)
            {
                recommendations.Add(new("max worker threads", mwt, 0, "review",
                    $"Max worker threads is set to {mwt}, which is low. Unless this was set to diagnose a specific " +
                    "thread exhaustion issue, consider resetting to 0 (auto) and addressing the root cause of thread pressure instead."));
            }
            else
            {
                recommendations.Add(new("max worker threads", mwt, 0, "ok",
                    $"Max worker threads is set to {mwt}. If this was explicitly configured, ensure it was for a documented reason."));
            }
        }

        return recommendations;
    }
}
