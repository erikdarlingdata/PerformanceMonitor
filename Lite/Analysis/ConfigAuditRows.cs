using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Analysis;

/// <summary>One row of the Configuration Audit grid: the web panel's figures and status colors.</summary>
internal sealed record ConfigAuditGridRow(ConfigRecommendation Source)
{
    public string Setting => Source.Setting;
    public string Status => Source.Status;
    public int CurrentValue => Source.CurrentValue;
    public int SuggestedValue => Source.SuggestedValue;
    public string CurrentText => CurrentValue.ToString("N0", CultureInfo.CurrentCulture);
    public string SuggestedText => SuggestedValue.ToString("N0", CultureInfo.CurrentCulture);
    public string Recommendation => Source.Recommendation;

    /* The web's statusToSev: warning and review are warnings, ok is healthy. */
    public HealthSeverity Severity => Status == "ok" ? HealthSeverity.Healthy : HealthSeverity.Warning;
}

/// <summary>The rows of the configuration audit: <c>audit_config</c> and the Configuration Audit grid both read them.</summary>
internal static class ConfigAuditRows
{
    /// <summary>The grid's read: the same facts and server properties audit_config reads.</summary>
    internal static async Task<List<ConfigAuditGridRow>> ReadAsync(
        AnalysisService analysisService, LocalDataService dataService, int serverId, string serverName)
    {
        var facts = await analysisService.CollectConfigAuditFactsAsync(serverId, serverName);
        var factsByKey = facts.ToFactLookup();
        var totalMemoryMb = factsByKey.TryGetValue("MEMORY_TOTAL_PHYSICAL_MB", out var memFact) ? memFact.Value : 0;
        totalMemoryMb = McpAnalysisTools.AuditPhysicalMemoryMb(totalMemoryMb, await dataService.GetLatestServerPropertiesAsync(serverId));
        return Build(factsByKey, totalMemoryMb).Select(r => new ConfigAuditGridRow(r)).ToList();
    }

    /// <summary>One row per setting the facts carry. No fact, no row.</summary>
    internal static List<ConfigRecommendation> Build(IReadOnlyDictionary<string, Fact> factsByKey, double totalMemoryMb)
    {
        /* The recommended MAXDOP follows the cores per socket the SERVER_HARDWARE fact carries. On an Azure SQL Database the fact carries its vCores instead, because the stored
           cores_per_socket is the host's (see FactRemediation.MaxdopBasisFrom). */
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

        // MAXDOP audit — topology-based (min(cores-per-socket, 8); min(vCores, 8) on an Azure SQL Database), NOT edition-based.
        if (factsByKey.TryGetValue("CONFIG_MAXDOP", out var maxdopFact))
        {
            var maxdop = (int)maxdopFact.Value;
            var recommended = (int)FactRemediation.RecommendedMaxdop(maxdopBasis.Cores);

            if (maxdop == 0)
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
            recommendations.Add(new("max server memory (MB)", maxMemory, memAudit.Suggested, memAudit.Status, memAudit.Message));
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
