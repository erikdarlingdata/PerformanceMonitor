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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Analysis;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>The configuration audit's reads: the facts and rows <c>audit_config</c> serves.</summary>
public sealed partial class ViewerDataService
{
    private const string ConfigAuditServerPropertiesSql = """
        SELECT engine_edition, physical_memory_mb
        FROM server_properties
        WHERE server_id = $1
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>A SQL Server target's audit rows. A failed fact read is logged by the analysis service and gives no rows.</summary>
    internal async Task<List<ConfigAuditGridRow>> GetConfigAuditAsync(int serverId, string serverName, CancellationToken cancellationToken = default)
    {
        var token = ViewerReadScope.Effective(cancellationToken);
        var facts = await new DarlingAnalysisService(_dataSource).CollectConfigAuditFactsAsync(serverId, serverName, cancellationToken: token);

        int? engineEdition = null;
        long? physicalMemoryMb = null;
        await using var command = _dataSource.CreateCommand(ConfigAuditServerPropertiesSql);
        command.CommandTimeout = ViewerCommandDeadlines.CurrentInteractiveReadSeconds;
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        await using var reader = await command.ExecuteReaderAsync(token);
        if (await reader.ReadAsync(token))
        {
            engineEdition = reader.IsDBNull(0) ? 0 : Convert.ToInt32(reader.GetValue(0), CultureInfo.InvariantCulture);
            physicalMemoryMb = reader.IsDBNull(1) ? 0 : Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture);
        }

        return ConfigAuditRowsFrom(facts, engineEdition, physicalMemoryMb);
    }

    internal static List<ConfigAuditGridRow> ConfigAuditRowsFrom(IReadOnlyList<Fact> facts, int? engineEdition, long? physicalMemoryMb)
    {
        var factsByKey = facts.ToFactLookup();
        var factMb = factsByKey.TryGetValue("MEMORY_TOTAL_PHYSICAL_MB", out var memFact) ? memFact.Value : 0;
        var totalMemoryMb = ServerHardwareScope.AuditPhysicalMemoryMb(factMb, engineEdition, physicalMemoryMb);
        return ConfigAudit.Build(factsByKey, totalMemoryMb).Select(r => new ConfigAuditGridRow(r)).ToList();
    }

    /// <summary>A PostgreSQL target's audit rows.</summary>
    internal async Task<List<PgConfigRecommendation>> GetPgConfigAuditAsync(int serverId, string serverName, bool isAurora, CancellationToken cancellationToken = default)
    {
        var facts = await new DarlingAnalysisService(_dataSource).CollectConfigAuditFactsAsync(
            serverId, serverName, cancellationToken: ViewerReadScope.Effective(cancellationToken));
        return PgConfigAuditRows.Build(facts, isAurora);
    }
}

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
