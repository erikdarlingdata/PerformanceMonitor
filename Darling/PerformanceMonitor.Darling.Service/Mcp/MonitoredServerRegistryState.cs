/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// The live monitored-server registry, published by the worker after every privileged config load and observed by
/// <see cref="DarlingMcpHostService"/>'s plan-fetch resolver (#2298). It is the same seam as
/// <see cref="McpRuntimeState"/> (#1560), carrying the server set.
///
/// <para>The MCP host cannot re-read <c>config_monitored_servers</c> over its own <c>mcp</c>-role connection: the read
/// selects <c>encrypted_password</c>, which the secret ACL carves out of <c>mcp</c>, and the 42501 failed the whole view
/// read, so live plan fetch fell back to darling.json, which lacks servers a seeded store holds (#2254). The worker
/// already loads the rows over its privileged connection, so this state sources them from there.</para>
///
/// <para>No MCP tool exposes this state. It feeds only the in-process
/// <see cref="PerformanceMonitor.Darling.Analysis.PgPlanFetcher"/> resolver and the <c>mcp</c> role's grants are
/// unchanged, so a token-holder still cannot obtain a stored credential. The carve keeps credentials off the MCP wire,
/// not out of this process.</para>
///
/// <para>One writer (the worker's startup and reload path), readers on the host's per-fetch resolution. State swaps as one
/// immutable snapshot reference. Null until the worker first publishes, when the reader falls back to darling.json and
/// heals on the next resolve, because resolution reads this state per call.</para>
/// </summary>
public sealed class MonitoredServerRegistryState
{
    /// <summary>A coherent published registry snapshot; null until the worker first publishes.</summary>
    public sealed record Snapshot(IReadOnlyList<MonitoredServer> Servers, IReadOnlyDictionary<int, MonitoredServer> ById)
    {
        /// <summary>The display names more than one registration in this snapshot carries, computed once per
        /// published snapshot. The alert path's dedup key takes the store id for exactly these names.</summary>
        public IReadOnlySet<string> SharedDisplayNames { get; } =
            PerformanceMonitor.Notifications.AlertFingerprint.SharedDisplayNames(Servers.Select(s => s.DisplayName));
    }

    private volatile Snapshot? _current;

    /// <summary>
    /// Publishes the effective monitored-server set (worker only, at startup and on every control-plane reload). The first
    /// entry wins on a duplicate server id, as the worker's FirstOrDefault over runtimes does.
    /// </summary>
    public void Publish(IReadOnlyList<MonitoredServer> servers)
    {
        var byId = new Dictionary<int, MonitoredServer>();
        foreach (var server in servers)
        {
            byId.TryAdd(server.ServerId, server);
        }

        _current = new Snapshot(servers, byId);
    }

    /// <summary>The latest published snapshot, or null when the worker has not published yet.</summary>
    public Snapshot? Read() => _current;
}
