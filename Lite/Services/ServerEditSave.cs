/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitorLite.Models;

namespace PerformanceMonitorLite.Services;

/// <summary>The entry an edit was made on changed or was removed before the save, so nothing was written (#14260).</summary>
public sealed class ServerChangedException()
    : InvalidOperationException("This server changed while it was open. Close this window and open it again.");

/// <summary>
/// #9640: the write the Edit Server window's Save makes once its checks pass, shared with the <c>edit_server</c> MCP tool.
/// The caller has put the new settings on <paramref name="server"/>, a copy of the live list entry (#12972).
/// </summary>
internal static class ServerEditSave
{
    /// <summary>
    /// Saves an edited server. A profile-backed server stores no per-server secret: the Azure and managed identity ids are
    /// cleared and any stored credential is deleted, so a later switch back to inline cannot bring a stale secret back (M-3).
    /// Otherwise the username and password go to <see cref="ServerManager.UpdateServer"/>. The host the server now names is
    /// then confirmed for this user.
    /// </summary>
    /// <param name="opened">A copy of the entry the edit was made on: see <see cref="ServerManager.UpdateServer"/>.</param>
    /// <returns>Runs after the save: false when the server's mute rules could not follow it to a new id. The server is saved all the same.</returns>
    internal static Task<bool> Persist(ServerManager manager, ServerConnection server, ServerConnection opened, bool useProfile, string? username, string? password)
    {
        /* Read first: the update puts the saved settings on opened. */
        var oldId = RemoteCollectorService.GetServerId(opened);
        var oldName = opened.DisplayName;
        var wasEnabled = opened.IsEnabled;

        /* Before the first write: the old host is still the confirmed one, with its own password stored (#14258). */
        var leftHost = manager.KeepConnectionToLeftHost(server);
        try
        {
            Task<bool> muteRulesMove;
            if (useProfile)
            {
                server.AzureClientId = null;
                server.AzureTenantId = null;
                server.ManagedIdentityClientId = null;
                manager.UpdateServer(server, null, null, opened);
                muteRulesMove = MoveMuteRules(manager, oldId, RemoteCollectorService.GetServerId(server));
                if (ServerCredentialIds.Allows(server.Id, server.DisplayName))
                {
                    manager.CredentialService.DeleteCredential(server.Id);
                }
            }
            else
            {
                manager.UpdateServer(server, username, password, opened);
                muteRulesMove = MoveMuteRules(manager, oldId, RemoteCollectorService.GetServerId(server));
            }

            manager.ConfirmHost(server);
            EndAlertsIfLeft(manager, oldId, oldName, wasEnabled, server);

            return muteRulesMove;
        }
        catch
        {
            manager.DiscardConnectionToLeftHost(leftHost);
            throw;
        }
    }

    /// <summary>Ends the open alerts of the id a saved entry had, when the save moved it to another id or turned it off and no other
    /// enabled entry has that id.</summary>
    /// <param name="oldId">Read before the save, like the name and the switch: the save writes the new settings on the listed entry.</param>
    internal static void EndAlertsIfLeft(ServerManager manager, int oldId, string oldName, bool wasEnabled, ServerConnection saved)
    {
        if ((oldId != RemoteCollectorService.GetServerId(saved) || (wasEnabled && !saved.IsEnabled))
            && !DisabledServerGate.HasEnabledEntry(manager.GetAllServers(), oldId))
        {
            manager.EndServerAlerts?.Invoke(oldId, oldName);
        }
    }

    private static bool LeavesId(ServerManager manager, int oldId, int newId) =>
        oldId != newId && !manager.GetAllServers().Any(s => RemoteCollectorService.GetServerId(s) == oldId);

    private static Task<bool> MoveMuteRules(ServerManager manager, int oldId, int newId)
    {
        if (manager.MuteRules is not { } rules || !LeavesId(manager, oldId, newId))
        {
            return Task.FromResult(true);
        }

        return rules.MoveServerRulesAsync(oldId, newId);
    }
}
