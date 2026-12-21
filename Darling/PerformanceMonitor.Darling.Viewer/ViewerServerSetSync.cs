/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Reloads the viewer's server list when a server was added or removed outside this window (another viewer, the web
/// viewer, the MCP add and remove tools). Only the fleet refresh tick calls <see cref="ApplyAsync"/>.
///
/// <para>Compared by server id, and only the set. The registry side is the config list
/// (<c>GetConfigManagedServersAsync</c>), so a differing id is a real add or remove. Order, favorites and observed facts
/// are not compared, or the sidebar would rebuild after every collection.</para>
///
/// <para>No config list, no change. When the store is not seeded or the seeded check failed this tick (a dead pooled
/// connection after a store restart), the read reports null and the pass does nothing. The observed-list fallback lacks
/// configured servers that never collected, so comparing it would forget them.</para>
///
/// <para>A server removed elsewhere gets what a local remove gives it: the caller's cleanup runs for it before the reload,
/// and its open tab stays, showing the history already collected.</para>
///
/// <para><see cref="PickerSelectionAfterReload"/> picks the Recommendations picker's server after a rebuild. The FinOps
/// picker follows the same rule through <see cref="FinOpsServerChoice.Selection"/>, which also skips PostgreSQL targets
/// when it must choose.</para>
/// </summary>
internal static class ViewerServerSetSync
{
    /// <summary>
    /// Whether the id sets of <paramref name="loaded"/> and <paramref name="registered"/> differ, and the
    /// loaded servers whose ids the registry no longer has.
    /// </summary>
    internal static (bool Changed, IReadOnlyList<DarlingServer> Removed) Compare(
        IReadOnlyList<DarlingServer> loaded,
        IReadOnlyList<DarlingServer> registered)
    {
        ArgumentNullException.ThrowIfNull(loaded);
        ArgumentNullException.ThrowIfNull(registered);

        var loadedIds = new HashSet<int>(loaded.Select(server => server.ServerId));
        var registeredIds = new HashSet<int>(registered.Select(server => server.ServerId));
        var removed = loaded.Where(server => !registeredIds.Contains(server.ServerId)).ToList();

        return (!loadedIds.SetEquals(registeredIds), removed);
    }

    /// <summary>
    /// The loaded servers an open tab shows under an out-of-date display name (#7212): the loaded server for each open tab's
    /// server id, kept when its name differs from the tab's. A tab whose server is not in <paramref name="loaded"/> is
    /// left alone (a removed server's tab stays open). Matched by id, so a rename never makes a second tab.
    /// </summary>
    internal static IReadOnlyList<DarlingServer> RenamedForOpenTabs(
        IEnumerable<DarlingServer> openTabServers,
        IReadOnlyList<DarlingServer> loaded)
    {
        ArgumentNullException.ThrowIfNull(openTabServers);
        ArgumentNullException.ThrowIfNull(loaded);

        var byId = loaded.GroupBy(server => server.ServerId).ToDictionary(group => group.Key, group => group.First());
        return openTabServers
            .Select(open => byId.TryGetValue(open.ServerId, out var fresh) && !string.Equals(fresh.DisplayName, open.DisplayName, StringComparison.Ordinal)
                ? fresh
                : null)
            .OfType<DarlingServer>()
            .ToList();
    }

    /// <summary>
    /// One pass. A null <paramref name="registered"/> (no config list) or matching id sets do nothing and return false.
    /// Otherwise runs <paramref name="forgetRemoved"/> for each loaded server the registry lacks, then
    /// <paramref name="reload"/> once, and returns true.
    /// </summary>
    internal static async Task<bool> ApplyAsync(
        IReadOnlyList<DarlingServer> loaded,
        IReadOnlyList<DarlingServer>? registered,
        Action<DarlingServer> forgetRemoved,
        Func<Task> reload)
    {
        ArgumentNullException.ThrowIfNull(forgetRemoved);
        ArgumentNullException.ThrowIfNull(reload);

        if (registered is null)
        {
            return false;
        }

        var (changed, removed) = Compare(loaded, registered);
        if (!changed)
        {
            return false;
        }

        foreach (var server in removed)
        {
            forgetRemoved(server);
        }

        await reload();

        return true;
    }

    /// <summary>
    /// The server a picker shows after the list is rebuilt: the one it showed before while still in
    /// <paramref name="servers"/>, else the sidebar's, else the first, null for an empty list. A rebuild is not the user
    /// choosing, so only a picker whose server is gone moves. The initial load passes no previous server.
    /// </summary>
    internal static DarlingServer? PickerSelectionAfterReload(
        IReadOnlyList<DarlingServer> servers,
        int? previousServerId,
        int? sidebarServerId)
    {
        ArgumentNullException.ThrowIfNull(servers);

        if (servers.Count == 0)
        {
            return null;
        }

        return servers.FirstOrDefault(server => server.ServerId == previousServerId)
            ?? servers.FirstOrDefault(server => server.ServerId == sidebarServerId)
            ?? servers[0];
    }
}
