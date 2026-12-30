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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Which server the FinOps tab shows, how its picker names it, and whether its reads apply to it. Mirrors the web FinOps page
/// (<c>finops/gate.js</c>), kept out of the window so it can be tested without one.
///
/// <para>Almost every FinOps panel reads SQL Server data, so for a PostgreSQL target each read is empty. Server Inventory lists the
/// whole fleet, so it keeps loading.</para>
/// </summary>
internal static class FinOpsServerChoice
{
    /// <summary>The line a panel shows in place of its data for a PostgreSQL target. Same words as the web page.</summary>
    internal const string PostgresNotCollected = "Not collected for PostgreSQL";

    /// <summary>The picker's text for a server: its name in a picker, and " (PostgreSQL)" after a PostgreSQL target's.</summary>
    internal static string Label(DarlingServer server)
    {
        ArgumentNullException.ThrowIfNull(server);
        return server.IsPostgres ? server.PickerName + " (PostgreSQL)" : server.PickerName;
    }

    /// <summary>
    /// The server the FinOps picker shows after its list is built or rebuilt: the one it showed before while still listed (a rebuild
    /// is not the user choosing a server), else the sidebar's server when that is a SQL Server target, else the first SQL Server
    /// target. A list with no SQL Server target falls back to the sidebar's server, then the first. Null for an empty list.
    /// </summary>
    internal static DarlingServer? Selection(IReadOnlyList<DarlingServer> servers, int? previousServerId, int? sidebarServerId)
    {
        ArgumentNullException.ThrowIfNull(servers);

        if (servers.Count == 0)
        {
            return null;
        }

        var previous = previousServerId is null ? null : servers.FirstOrDefault(s => s.ServerId == previousServerId);
        if (previous is not null)
        {
            return previous;
        }

        var sidebar = sidebarServerId is null ? null : servers.FirstOrDefault(s => s.ServerId == sidebarServerId);
        if (sidebar is { IsPostgres: false })
        {
            return sidebar;
        }

        return servers.FirstOrDefault(s => !s.IsPostgres) ?? sidebar ?? servers[0];
    }

    /// <summary>
    /// The line to show in place of a sub-tab's data, or null when its reads run. A sub-tab that reads the whole fleet
    /// (<paramref name="crossServer"/>, Server Inventory) always runs.
    /// </summary>
    /// <param name="recommendations">The Recommendations sub-tab has AWS cost checks (#12842), so it reads for a PostgreSQL target that can be
    /// on Aurora or RDS. Its own read says <see cref="PostgresNotCollected"/> when the target turns out not to be.</param>
    internal static string? NotCollectedLine(DarlingServer? server, bool crossServer, bool recommendations = false)
    {
        if (recommendations && server is { IsAzurePostgres: false })
        {
            return null;
        }

        return !crossServer && server != null && server.IsPostgres ? PostgresNotCollected : null;
    }

    /// <summary>The words Server Inventory is empty with. A store whose every target is PostgreSQL never collects server properties, so it says
    /// <see cref="PostgresNotCollected"/>, not "yet": nothing is coming. Any other store has a snapshot still to come.</summary>
    internal static string InventoryEmptyText(IReadOnlyCollection<DarlingServer>? configured) =>
        configured is { Count: > 0 } && configured.All(s => s.IsPostgres) ? PostgresNotCollected : "No server property data collected yet";

    /// <summary>The reader's <c>include_removed</c> flag for the Server Inventory "Show removed servers" checkbox: on only when checked, off when unchecked or unset.</summary>
    internal static bool IncludeRemoved(bool? showRemovedChecked) => showRemovedChecked == true;

    /// <summary>The Server Inventory "3 servers" line, with the web page's "(removed servers included)" when the box was ticked for the read that produced the list. Blank for an empty list.
    /// <paramref name="refreshing"/> puts its word after the count, where a narrow window still shows it (#14010).</summary>
    internal static string InventoryCountText(int count, bool removedIncluded, bool refreshing = false) =>
        count > 0
            ? PerformanceMonitor.Common.CountText.WithRefreshing(PerformanceMonitor.Common.CountText.Plural(count, "server"), refreshing)
                + (removedIncluded ? " (removed servers included)" : "")
            : "";
}

/// <summary>
/// Newest request wins (#5492), the Viewer's form of the web FinOps tab's <c>seq</c> guard. A load applies its result only if no
/// later load has begun, so a slow read cannot put removed servers back in the grid.
/// </summary>
internal sealed class FinOpsLoadSequence
{
    private int _latest;

    /// <summary>Starts a load and returns its token. Every earlier token stops being current.</summary>
    internal int Begin() => System.Threading.Interlocked.Increment(ref _latest);

    /// <summary>True while no load newer than <paramref name="token"/> has begun.</summary>
    internal bool IsCurrent(int token) => System.Threading.Volatile.Read(ref _latest) == token;

    /// <summary>Starts a load of one read. See <see cref="ApplyAsync"/>.</summary>
    internal System.Threading.Tasks.Task<bool> RunAsync<T>(
        Func<System.Threading.Tasks.Task<T>> read, Action<T> apply, Func<bool>? stillPicked = null, Action? failed = null) =>
        ApplyAsync(Begin(), read, apply, stillPicked, failed);

    /// <summary>One read of the load <paramref name="token"/>: applies the answer only while no later load began (#13050) and
    /// <paramref name="stillPicked"/> holds (#13605). A failure of a load that still counts runs <paramref name="failed"/> and
    /// reaches the caller, any other is dropped, and so is all of a load whose <see cref="ViewerReadScope"/> was cancelled (#13676). Reads that share a token each keep their own answer and failure.</summary>
    /// <returns>True when the answer was applied, false when it or its failure was dropped.</returns>
    internal async System.Threading.Tasks.Task<bool> ApplyAsync<T>(
        int token, Func<System.Threading.Tasks.Task<T>> read, Action<T> apply, Func<bool>? stillPicked = null, Action? failed = null)
    {
        var scope = ViewerReadScope.Current;
        bool Counts() => !scope.IsCancellationRequested && IsCurrent(token) && stillPicked?.Invoke() != false;

        try
        {
            var answer = await read();
            if (!Counts())
            {
                return false;
            }

            apply(answer);
            return true;
        }
        catch (Exception)
        {
            if (!Counts())
            {
                return false;
            }

            failed?.Invoke();
            throw;
        }
    }
}
