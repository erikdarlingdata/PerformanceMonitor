/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;

namespace PerformanceMonitorLite.Services;

/// <summary>The servers of the agent identity reads (#14085), for the MCP tools and the window.</summary>
internal static class AgentIdentityServers
{
    private const int AzureSqlDatabaseEdition = 5;

    /// <summary>The enabled servers the collector covers, or the one asked for. It does not run on Azure SQL Database.</summary>
    internal static async Task<List<AgentIdentityServer>> CoveredAsync(ServerManager serverManager, LocalDataService dataService, int? serverId = null)
    {
        var enabled = serverManager.GetEnabledServers();
        var covered = new List<AgentIdentityServer>();
        foreach (var server in enabled.DistinctBy(RemoteCollectorService.GetServerId))
        {
            var id = RemoteCollectorService.GetServerId(server);
            if ((serverId is null || serverId == id) && await McpEngineCapability.EngineEditionAsync(dataService, id) != AzureSqlDatabaseEdition)
            {
                covered.Add(new AgentIdentityServer(id, ServerResolver.AnswerNameOf(enabled, server, RemoteCollectorService.GetServerNameForStorage(server))));
            }
        }

        return covered.OrderBy(static s => s.ServerName, StringComparer.Ordinal).ThenBy(static s => s.ServerId).ToList();
    }

    /// <summary>The name of every registered server, disabled ones too, because their marks and changes are still listed.</summary>
    internal static Dictionary<int, string> Names(ServerManager serverManager)
    {
        var all = serverManager.GetAllServers();
        return all.DistinctBy(RemoteCollectorService.GetServerId).ToDictionary(
            RemoteCollectorService.GetServerId, s => ServerResolver.AnswerNameOf(all, s, RemoteCollectorService.GetServerNameForStorage(s)));
    }
}
