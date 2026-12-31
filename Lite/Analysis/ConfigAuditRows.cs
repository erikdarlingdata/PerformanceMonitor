/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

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
    public int? SuggestedValue => Source.SuggestedValue;
    public string CurrentText => CurrentValue.ToString("N0", CultureInfo.CurrentCulture);
    public string SuggestedText => SuggestedValue?.ToString("N0", CultureInfo.CurrentCulture) ?? "—";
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
        return ConfigAudit.Build(factsByKey, totalMemoryMb).Select(r => new ConfigAuditGridRow(r)).ToList();
    }
}
