/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Services;

public class ServerManager
{
    private static readonly JsonSerializerOptions s_jsonOptions = new() { WriteIndented = true };
    private readonly string _configFilePath;
    private readonly CredentialService _credentialService;
    private readonly ServerHostBindings _hostBindings;
    private readonly LeftHostConnections _leftHosts = new();
    private readonly ILogger<ServerManager>? _logger;
    private List<ServerConnection> _servers;
    private readonly object _serversLock = new();

    /* #6352: the host each server had when it was last loaded or saved, by id. A copy of the string, not the live
       object: the edit dialog changes the live list object before it calls UpdateServer, so the live object's host cannot
       say what the saved one was. Guarded by _serversLock. */
    private readonly Dictionary<string, string> _savedHosts = new();

    /* #6254: the Query Store replica each server had when it was last loaded or saved, as _savedHosts does for the host: an edit that
       keeps its replica is not held to the replica rule, so a server saved before the rule stays editable. */
    private readonly Dictionary<string, string> _savedReplicas = new();

    /* #9787: the display name and database each server had when it was last loaded or saved, as _savedHosts does for the host. The
       edit dialog and edit_server change the live list object before they call UpdateServer, so only a copy says what was saved: a
       field that keeps its saved text is not held to the control-character rule, and a row saved before the rule stays editable. */
    private readonly Dictionary<string, string> _savedDisplayNames = new();
    private readonly Dictionary<string, string> _savedDatabases = new();
    private readonly ConcurrentDictionary<string, ServerConnectionStatus> _connectionStatuses;

    /// <summary>
    /// Timeout in seconds for connectivity checks. Read from App settings each call.
    /// </summary>
    private static int ConnectionCheckTimeoutSeconds => App.ConnectionTimeoutSeconds;

    /// <summary>
    /// The connectivity check's detection query, using only scalar functions needing no special permission.
    /// <para>No <c>FROM sys.dm_os_sys_info</c>: it needs VIEW DATABASE STATE, often missing on Azure SQL DB, and the failure
    /// mis-detected it as on-prem (#1535).</para>
    /// </summary>
    internal const string DetectionQueryText = @"
        SELECT /* PerformanceMonitorLite */
            @@VERSION AS sql_version,
            COALESCE(CONVERT(integer, SERVERPROPERTY('ProductMajorVersion')), CONVERT(integer, PARSENAME(CONVERT(nvarchar(128), SERVERPROPERTY('ProductVersion')), 4))) AS major_version,
            DATEDIFF(MINUTE, GETUTCDATE(), GETDATE()) AS utc_offset_minutes,
            CONVERT(integer, SERVERPROPERTY('EngineEdition')) AS engine_edition,
            CASE WHEN DB_ID('rdsadmin') IS NOT NULL THEN 1 ELSE 0 END AS is_aws_rds,
            HAS_DBACCESS(N'msdb') AS has_msdb_access,
            CONVERT(nvarchar(128), SERVERPROPERTY('Edition')) AS edition_name,
            CASE WHEN DB_ID('" + PerformanceMonitor.Common.VendorControlledDatabase.CloudSqlAdmin + @"') IS NOT NULL THEN 1 ELSE 0 END AS is_cloud_sql";

    /// <summary>
    /// Best-effort start-time read. <c>sqlserver_start_time</c> is the only probe fact that needs <c>sys.dm_os_sys_info</c>
    /// (VIEW SERVER/DATABASE STATE), so it runs in its own try/catch and a permission failure leaves ServerStartTime unset
    /// without flipping IsOnline or failing platform detection.
    /// </summary>
    internal const string ServerStartTimeQueryText =
        "SELECT /* PerformanceMonitorLite */ sqlserver_start_time FROM sys.dm_os_sys_info";

    /// <param name="configDirectory">The folder holding servers.json (the shared one in the app).</param>
    /// <param name="logger">Optional logger.</param>
    /// <param name="hostBindingsPath">This user's record of confirmed hosts (<see cref="ServerHostBindings"/>). Null takes
    /// <see cref="ServerHostBindings.FileName"/> in the app's per-user config folder, or memory only when there is none (tests).</param>
    /// <param name="credentialService">The credential store; null takes Lite's own.</param>
    public ServerManager(string configDirectory, ILogger<ServerManager>? logger = null, string? hostBindingsPath = null, CredentialService? credentialService = null)
    {
        _configFilePath = Path.Combine(configDirectory, "servers.json");
        _credentialService = credentialService ?? new CredentialService();
        _logger = logger;
        _servers = new List<ServerConnection>();
        _connectionStatuses = new ConcurrentDictionary<string, ServerConnectionStatus>();

        LoadServers();

        /* The per-user record of the settings each server was confirmed with. Never beside servers.json: that folder is
           shared by every user of the computer. Nothing is bound here: until BindHostsOnFirstRun runs (the main window, once
           the local store is open) a user with no record has every server unconfirmed, and a changed setting is confirmed
           before Lite connects to it. */
        _hostBindings = new ServerHostBindings(
            hostBindingsPath
                ?? (string.IsNullOrEmpty(App.ConfigDirectory) ? null : Path.Combine(App.ConfigDirectory, ServerHostBindings.FileName)),
            () => ProfileLookup);
        _hostBindings.SaveFailed += message => HostRecordSaveFailed?.Invoke(message);
    }

    /// <summary>Raised with the sentence to show when this user's record of confirmed settings could not be written.</summary>
    public event Action<string>? HostRecordSaveFailed;

    /// <summary>The sentence for the last failed write of this user's record of confirmed settings; null once one succeeds.</summary>
    public string? HostRecordSaveProblem => _hostBindings.SaveProblem;

    /// <summary>
    /// First-run binding for a user with no confirmed settings (<see cref="ServerHostBindings.BindOnFirstRun"/>). Binds nothing
    /// unless <paramref name="hadLiteData"/>, and then only servers whose storage name is in
    /// <paramref name="storedServerNames"/> (case-insensitive). A saved password alone does not count, as it says nothing
    /// about the host. Returns the number bound.
    /// </summary>
    public int BindHostsOnFirstRun(bool hadLiteData, IReadOnlyCollection<string> storedServerNames)
    {
        List<ServerConnection> servers;
        lock (_serversLock)
        {
            servers = _servers.ToList();
        }

        var stored = new HashSet<string>(storedServerNames, StringComparer.OrdinalIgnoreCase);
        return _hostBindings.BindOnFirstRun(servers, hadLiteData,
            server => stored.Contains(RemoteCollectorService.GetServerNameForStorage(server)));
    }

    /// <summary>
    /// Null when this user confirmed the settings the server names now (host, Query Store replica, sign-in, databases,
    /// encryption); otherwise what changed. Lite does not connect to the server until <see cref="ConfirmHost"/> runs for it.
    /// </summary>
    public ServerHostChange? HostChange(ServerConnection server) => _hostBindings.Check(server);

    /// <summary>
    /// <see cref="HostChange"/> for settings not saved yet (the Edit dialog's boxes): a stricter encryption setting there is
    /// not recorded, since the user may still cancel.
    /// </summary>
    public ServerHostChange? HostChangeIfSaved(ServerConnection candidate) => _hostBindings.Check(candidate, recordStricter: false);

    /// <summary>
    /// Records that this user confirmed the host the server names now: the Edit dialog's save, after the password was
    /// entered again where the server has one.
    /// </summary>
    public void ConfirmHost(ServerConnection server)
    {
        _hostBindings.Confirm(server);
        if (_connectionStatuses.TryGetValue(server.Id, out var status) && status.IsOnline == null)
            _connectionStatuses[server.Id] = new ServerConnectionStatus { ServerId = server.Id };
    }

    /// <summary>
    /// Gets the credential service instance.
    /// </summary>
    public CredentialService CredentialService => _credentialService;

    /// <summary>The mute rules that follow a server when an edit gives it a new id. Null where no mute service runs.</summary>
    public PerformanceMonitor.Notifications.MuteRuleService? MuteRules { get; set; }

    /// <summary>
    /// Full path to this manager's servers.json. Used by <see cref="ProfileManager"/> to colocate
    /// profiles.json in the same (shared) config directory.
    /// </summary>
    public string ConfigFilePath => _configFilePath;

    /// <summary>
    /// Late-injected profile lookup. When wired (after <see cref="ProfileManager"/> exists),
    /// <see cref="CheckConnectionAsync"/> resolves profile-backed servers through the same fail-closed logic as the external
    /// consumers instead of flipping them Offline under the wrong identity. Holding only this abstraction keeps coupling acyclic.
    /// </summary>
    public IProfileLookup? ProfileLookup { get; set; }

    /// <summary>
    /// A resolver bound to this manager's credential service and profile lookup, so every connection-string consumer resolves
    /// through the same profile-or-self, fail-closed path.
    /// </summary>
    public CredentialResolver CredentialResolver => new(_credentialService, ProfileLookup, _hostBindings, _leftHosts);

    /// <summary>
    /// Before a save that moves a server to another host: keeps the connection to the host it leaves (#14258), so the next pass can
    /// drop this install's sessions there. Null when the host stays, or when Lite may not connect to the old one.
    /// </summary>
    internal ServerConnection? KeepConnectionToLeftHost(ServerConnection edited)
    {
        if (GetServerById(edited.Id) is not { } listed || LeftHostConnections.IsSameHost(listed.ServerName, edited.ServerName))
            return null;

        try
        {
            return _leftHosts.Keep(listed, CredentialResolver);
        }
        catch (Exception ex)
        {
            AppLogger.Warn("XeSession", $"[{listed.DisplayName}] This install's XE sessions on {listed.ServerName} will not be dropped after the edit: {ex.Message}");
            return null;
        }
    }

    /// <summary>Drops what <see cref="KeepConnectionToLeftHost"/> kept for a save that failed.</summary>
    internal void DiscardConnectionToLeftHost(ServerConnection? kept)
    {
        if (kept is not null)
            _leftHosts.Discard(kept);
    }

    /// <summary>The definition to drop sessions with on the host a pass last saw, for one use, or null (<see cref="LeftHostConnections.Take"/>).</summary>
    internal ServerConnection? TakeLeftHostDefinition(string serverId, string? leftHost, string currentHost) =>
        _leftHosts.Take(serverId, leftHost, currentHost);

    /// <summary>
    /// The hash ids (the ids the alert path and server_tag_map use) of every configured server, enabled or not. What the
    /// notification-route store treats as "this server exists" when it expands a route's scope (#5750).
    /// </summary>
    public IReadOnlyCollection<int> GetKnownServerIds()
    {
        lock (_serversLock)
        {
            return _servers.Select(s => RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s))).ToHashSet();
        }
    }

    /// <summary>
    /// Gets all servers sorted by favorite status and last connected time.
    /// </summary>
    public List<ServerConnection> GetAllServers()
    {
        lock (_serversLock)
        {
            ServerConnection.NameApart(_servers);
            return _servers.OrderByDescending(s => s.IsFavorite)
                          .ThenByDescending(s => s.LastConnected)
                          .ToList();
        }
    }

    /// <summary>
    /// The per-server delivery-mode override (#1236) for the engine's id, or <c>null</c> to inherit
    /// <c>App.AlertDeliveryMode</c>. The id is a hash not stored on <see cref="ServerConnection"/>, hence the scan.
    /// <para>Resolve it here only, as it also decides the per-metric repeat ceiling (#3430). A holder of the
    /// <see cref="ServerConnection"/> reads <see cref="ServerConnection.AlertDeliveryModeOverride"/>.</para>
    /// </summary>
    public AlertNotificationMode? ResolveAlertDeliveryModeOverride(int serverId)
    {
        foreach (var server in GetAllServers())
        {
            if (RemoteCollectorService.GetServerId(server) == serverId)
            {
                return server.AlertDeliveryModeOverride;
            }
        }

        return null;
    }

    /// <summary>
    /// Gets only enabled servers for data collection.
    /// </summary>
    public List<ServerConnection> GetEnabledServers()
    {
        lock (_serversLock)
        {
            return _servers.Where(s => s.IsEnabled)
                          .OrderByDescending(s => s.IsFavorite)
                          .ThenByDescending(s => s.LastConnected)
                          .ToList();
        }
    }

    /// <summary>
    /// Gets a server by its ID.
    /// </summary>
    public ServerConnection? GetServerById(string id)
    {
        lock (_serversLock)
        {
            return _servers.FirstOrDefault(s => s.Id == id);
        }
    }

    /// <summary>
    /// The other server that already holds the id <paramref name="candidate"/> would collect under (#4789), or <c>null</c>.
    /// <para>Rows are keyed by a 32-bit hash of the storage name, so two servers can collide and mix histories, which
    /// <see cref="AddServer"/>'s GUID check cannot see. <see cref="IsSameServer"/> tells a duplicate from a collision.</para>
    /// </summary>
    internal ServerConnection? FindServerIdHolder(ServerConnection candidate)
    {
        lock (_serversLock)
        {
            return FindIdHolderAmong(_servers, candidate);
        }
    }

    /// <summary>
    /// The holder that stops an edit (#4789). <paramref name="stored"/> is the server as saved, <paramref name="edited"/> is
    /// what the edit would make it. Only an edit that changes the derived id can land on another server's id, so an edit that
    /// keeps it is never refused. The caller passes the server as it was before the edit, because the edit dialog changes the
    /// live object in place.
    /// </summary>
    internal ServerConnection? FindServerIdHolderForEdit(ServerConnection stored, ServerConnection edited)
    {
        lock (_serversLock)
        {
            return FindIdHolderForEditAmong(_servers, stored, edited);
        }
    }

    /// <summary>The pure form of <see cref="FindServerIdHolder"/> over any list of servers, so the bulk add can
    /// ask the same question of the servers it has accepted so far without a manager.</summary>
    internal static ServerConnection? FindIdHolderAmong(IEnumerable<ServerConnection> servers, ServerConnection candidate)
    {
        var candidateId = RemoteCollectorService.GetServerId(candidate);
        return servers.FirstOrDefault(s => s.Id != candidate.Id && RemoteCollectorService.GetServerId(s) == candidateId);
    }

    /// <summary>The pure form of <see cref="FindServerIdHolderForEdit"/>.</summary>
    internal static ServerConnection? FindIdHolderForEditAmong(
        IEnumerable<ServerConnection> servers, ServerConnection stored, ServerConnection edited)
    {
        return RemoteCollectorService.GetServerId(stored) == RemoteCollectorService.GetServerId(edited)
            ? null
            : FindIdHolderAmong(servers, edited);
    }

    /// <summary>
    /// True when two servers have the same storage name (address, database, read-only intent, compared
    /// ordinally, which is what the id hashes): the same server, not a different one that happens to hash alike.
    /// </summary>
    internal static bool IsSameServer(ServerConnection a, ServerConnection b)
    {
        return string.Equals(
            RemoteCollectorService.GetServerNameForStorage(a),
            RemoteCollectorService.GetServerNameForStorage(b),
            StringComparison.Ordinal);
    }

    /// <summary>
    /// <see cref="IsSameServer"/> without letter case, so an import of a servers.json that spells a host in capitals does not
    /// add a second copy.
    /// </summary>
    internal static bool IsSameServerIgnoringCase(ServerConnection a, ServerConnection b)
    {
        return string.Equals(
            RemoteCollectorService.GetServerNameForStorage(a),
            RemoteCollectorService.GetServerNameForStorage(b),
            StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>The name a message uses for a server: its display name, else its address.</summary>
    internal static string NameForMessage(ServerConnection server)
    {
        return string.IsNullOrWhiteSpace(server.DisplayName) ? server.ServerName : server.DisplayName;
    }

    /// <summary>
    /// What it means that <paramref name="holder"/> already holds the id <paramref name="candidate"/> would use (#4789): the
    /// same server reads as already monitored, a different one is named as a collision. Shared by the dialogs and the
    /// manager's exception so they cannot drift.
    /// </summary>
    internal static string DescribeIdHolder(ServerConnection candidate, ServerConnection holder, bool isEdit = false)
    {
        var name = NameForMessage(holder);
        if (IsSameServer(candidate, holder))
        {
            return isEdit
                ? $"A server with this address (and database / read-only intent) is already monitored as '{name}'. Nothing was changed."
                : $"A server with this address (and database / read-only intent) is already monitored as '{name}'. Edit it from Manage Servers instead.";
        }

        return $"Not saved: this server's id collides with '{name}', a different server that is already monitored. "
            + "Both would collect into one history, so nothing was changed.";
    }

    /// <summary>
    /// #6352: null when <paramref name="newHost"/> may be saved, otherwise the sentence to refuse with. A host that SqlClient
    /// would read as a named pipe or an admin connection is refused for a new server (<paramref name="existingHost"/> null)
    /// and for an edit that changes the host, so a server saved before the rule stays editable.
    /// </summary>
    public static string? HostRefusal(string? newHost, string? existingHost) =>
        /* Ordinal, no trim: a stored "<U+00A0>np:x" is not a pipe and "np:x" is, so they are not the same host. */
        existingHost is not null && string.Equals(newHost, existingHost, StringComparison.Ordinal)
            ? null
            : ServerHostSetting.Refusal(newHost);

    /// <summary>
    /// #6254: null when <paramref name="newReplica"/> may be saved as a Query Store replica, otherwise the sentence to refuse
    /// with. The replica becomes the Data Source of a connection opened with the server's own credentials, so it is held to
    /// the host rule (<see cref="HostRefusal"/>) when new or changed. A blank replica means none.
    /// </summary>
    public static string? ReplicaRefusal(string? newReplica, string? existingReplica)
    {
        var replica = newReplica?.Trim();
        if (string.IsNullOrEmpty(replica))
        {
            return null;
        }

        if (existingReplica is not null && string.Equals(replica, existingReplica.Trim(), StringComparison.Ordinal))
        {
            return null;
        }

        return ServerHostSetting.Refusal(replica) is { } why ? "Query Store replica: " + why : null;
    }

    /// <summary>
    /// Adds a new server to the list.
    /// </summary>
    public void AddServer(ServerConnection server, string? username = null, string? password = null)
    {
        /* #9787: a new row holds no control character in its display name, host, database or login. */
        if (ServerFieldText.FirstRefusal(server.DisplayName, server.ServerName, server.DatabaseName, username) is { } fieldRefusal)
        {
            throw new InvalidOperationException(fieldRefusal);
        }

        if (HostRefusal(server.ServerName, null) is { } hostRefusal)
        {
            throw new InvalidOperationException(hostRefusal);
        }

        if (ReplicaRefusal(server.QueryStoreReplica, null) is { } replicaRefusal)
        {
            throw new InvalidOperationException(replicaRefusal);
        }

        lock (_serversLock)
        {
            if (_servers.Any(s => s.Id == server.Id))
            {
                throw new InvalidOperationException($"Server with ID {server.Id} already exists");
            }

            /* #4789: refuse before anything is saved, stored or touched. The same server under a new GUID is
               "already monitored"; a different server with the same derived id is a collision. */
            var idHolder = FindIdHolderAmong(_servers, server);
            if (idHolder != null)
            {
                throw new InvalidOperationException(DescribeIdHolder(server, idHolder));
            }

            var undoCredential = CredentialUndo(server);
            var fileWritten = false;
            _servers.Add(server);
            try
            {
                SaveServers();
                fileWritten = true;
                StoreNewCredential(server, username, password);
            }
            catch
            {
                /* A failed add leaves nothing behind, so a second Save is not refused as already monitored (#12972). */
                _servers.Remove(server);
                if (fileWritten)
                    PutBack(undoCredential);
                throw;
            }

            _savedHosts[server.Id] = server.ServerName;
            RememberSavedText(server);
            _savedReplicas[server.Id] = server.QueryStoreReplica ?? "";
            NotificationRouteCache.Invalidate();
        }

        /* The user adding the server names its host, so it is confirmed for them. */
        _hostBindings.Confirm(server);

        // Initialize status as unknown for new server
        _connectionStatuses[server.Id] = new ServerConnectionStatus { ServerId = server.Id };

        _logger?.LogInformation("Added server '{DisplayName}' ({ServerName})", server.DisplayName, server.ServerName);
    }

    /// <summary>The action that puts the server's stored credential back. It does nothing for a server that may not have one.</summary>
    private Action CredentialUndo(ServerConnection server) =>
        ServerCredentialIds.Allows(server.Id, server.DisplayName) ? _credentialService.UndoFor(server.Id) : () => { };

    /// <summary>Writes the earlier list and credential again after a save that failed once the file was written.</summary>
    private void PutBack(Action undoCredential)
    {
        undoCredential();
        try { SaveServers(); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { /* SaveServers logged it; the save's own error is shown */ }
    }

    private void StoreNewCredential(ServerConnection server, string? username, string? password)
    {
        // Save credentials based on authentication type
        if (!ServerCredentialIds.Allows(server.Id, server.DisplayName))
        {
            // A saved password is written only for a server whose Id is a GUID (ServerCredentialIds).
        }
        else if (server.AuthenticationType == AuthenticationTypes.SqlServer && !string.IsNullOrEmpty(username) && password != null)
        {
            // For SQL Server auth, save both username and password
            if (!_credentialService.SaveCredential(server.Id, username, password))
            {
                throw new InvalidOperationException("Failed to save credentials to Windows Credential Manager");
            }
        }
        else if (server.AuthenticationType == AuthenticationTypes.EntraMFA && !string.IsNullOrEmpty(username))
        {
            // For MFA auth, save username (password can be empty)
            if (!_credentialService.SaveCredential(server.Id, username, string.Empty))
            {
                throw new InvalidOperationException("Failed to save username to Windows Credential Manager");
            }
        }
        else if (server.AuthenticationType == AuthenticationTypes.ServicePrincipal && !string.IsNullOrEmpty(username) && password != null)
        {
            // For service principal, save client id (username) + client secret (password).
            // The secret lives ONLY in Windows Credential Manager (DPAPI), never in servers.json.
            if (!_credentialService.SaveCredential(server.Id, username, password))
            {
                throw new InvalidOperationException("Failed to save service principal secret to Windows Credential Manager");
            }
        }
        // ManagedIdentity stores nothing (no secret).
    }

    /* Caller holds _serversLock. */
    private void RememberSavedText(ServerConnection server)
    {
        _savedDisplayNames[server.Id] = server.DisplayName ?? "";
        _savedDatabases[server.Id] = server.DatabaseName ?? "";
    }

    /// <summary>
    /// The sentence to refuse an edit with when a field the edit changes holds a character the save rule refuses (#9787), or
    /// null. A field that keeps its saved text is not checked. The user name is judged against the credential store only when
    /// it holds a refused character. Caller holds <c>_serversLock</c>.
    /// </summary>
    private string? ChangedFieldRefusal(ServerConnection server, string? username)
    {
        if (!_savedDisplayNames.TryGetValue(server.Id, out var savedDisplayName)) savedDisplayName = null;
        if (!_savedDatabases.TryGetValue(server.Id, out var savedDatabase)) savedDatabase = null;
        _savedHosts.TryGetValue(server.Id, out var savedHost);

        string? Changed(string field, string? now, string? saved) =>
            string.Equals(now ?? "", saved ?? "", StringComparison.Ordinal) ? null : ServerFieldText.Refusal(field, now);

        var storedUsername = ServerFieldText.HasRefusedCharacter(username)
            ? _credentialService.GetCredential(server.Id)?.Username
            : null;

        return Changed("host", server.ServerName, savedHost)
            ?? Changed("display_name", server.DisplayName, savedDisplayName)
            ?? Changed("database", server.DatabaseName, savedDatabase)
            ?? Changed("username", username, storedUsername);
    }

    /// <summary>
    /// Updates an existing server. Pass a copy (<see cref="ServerConnection.CopyForEdit"/>): the listed object takes the new
    /// settings once the file and the credential are written, and a failed save changes neither (#12972).
    /// </summary>
    /// <remarks>#6352: the host check compares against the manager's own copy of the last saved host, never the live list
    /// object, which a caller can pass here already changed.</remarks>
    /// <param name="opened">A copy of the entry the edit was made on. When the listed entry no longer has its edited settings, or
    /// is gone, nothing is written and <see cref="ServerChangedException"/> is thrown. Null skips the check.</param>
    public void UpdateServer(ServerConnection server, string? username = null, string? password = null, ServerConnection? opened = null)
    {
        lock (_serversLock)
        {
            var existing = _servers.FirstOrDefault(s => s.Id == server.Id);
            /* The edit was made on the entry as it was opened: writing it would undo a change made since. */
            if (opened != null && (existing == null || !existing.HasSameEditedSettings(opened)))
            {
                throw new ServerChangedException();
            }

            if (existing == null)
            {
                throw new InvalidOperationException($"Server with ID {server.Id} not found");
            }

            /* #9787: a changed display name, host, database or login holds no control character; a kept one is not checked. */
            if (ChangedFieldRefusal(server, username) is { } fieldRefusal)
            {
                throw new InvalidOperationException(fieldRefusal);
            }

            /* #6352: a changed host is held to the add rule; an unchanged one is not (existing rows keep working). */
            if (HostRefusal(server.ServerName, _savedHosts.GetValueOrDefault(server.Id)) is { } hostRefusal)
            {
                throw new InvalidOperationException(hostRefusal);
            }

            /* #6254: the same for the Query Store replica: a changed one is held to the rule, a kept one is not. */
            if (ReplicaRefusal(server.QueryStoreReplica, _savedReplicas.GetValueOrDefault(server.Id)) is { } replicaRefusal)
            {
                throw new InvalidOperationException(replicaRefusal);
            }

            /* #4789: an edit that changes the derived id (the name, database or read-only intent) is refused when
               another server already holds the new one, before the list, servers.json or the credential store is
               touched. An edit that keeps its id is not: a pair saved before this check existed stays editable. */
            var idHolder = FindIdHolderForEditAmong(_servers, existing, server);
            if (idHolder != null)
            {
                throw new InvalidOperationException(DescribeIdHolder(server, idHolder, isEdit: true));
            }

            var index = _servers.IndexOf(existing);
            var undoCredential = CredentialUndo(server);
            var fileWritten = false;
            _servers[index] = server;
            try
            {
                SaveServers();
                fileWritten = true;
                UpdateStoredCredential(server, username, password);

                /* Collectors and open tabs hold the listed object, so it stays listed and takes the saved settings. */
                existing.CopySettingsFrom(server);
            }
            catch
            {
                _servers[index] = existing;
                if (fileWritten)
                    PutBack(undoCredential);
                throw;
            }

            _servers[index] = existing;
            _savedHosts[server.Id] = server.ServerName;
            RememberSavedText(server);
            _savedReplicas[server.Id] = server.QueryStoreReplica ?? "";
            NotificationRouteCache.Invalidate();

            /* A later step of the same save can still fail, and its retry must not count this write as someone else's. */
            opened?.CopySettingsFrom(server);
        }

        _logger?.LogInformation("Updated server '{DisplayName}' ({ServerName})", server.DisplayName, server.ServerName);
    }

    private void UpdateStoredCredential(ServerConnection server, string? username, string? password)
    {
        // Update credentials based on authentication type
        if (!ServerCredentialIds.Allows(server.Id, server.DisplayName))
        {
            // A saved password is written or deleted only for a server whose Id is a GUID (ServerCredentialIds).
        }
        else if (server.AuthenticationType == AuthenticationTypes.SqlServer && !string.IsNullOrEmpty(username) && password != null)
        {
            // For SQL Server auth, update both username and password
            if (!_credentialService.UpdateCredential(server.Id, username, password))
            {
                throw new InvalidOperationException("Failed to update credentials in Windows Credential Manager");
            }
        }
        else if (server.AuthenticationType == AuthenticationTypes.EntraMFA && !string.IsNullOrEmpty(username))
        {
            // For MFA auth, update username (password can be empty)
            if (!_credentialService.UpdateCredential(server.Id, username, string.Empty))
            {
                throw new InvalidOperationException("Failed to update username in Windows Credential Manager");
            }
        }
        else if (server.AuthenticationType == AuthenticationTypes.ServicePrincipal && !string.IsNullOrEmpty(username) && password != null)
        {
            // For service principal, update client id (username) + client secret (password).
            // The secret lives ONLY in Windows Credential Manager (DPAPI), never in servers.json.
            if (!_credentialService.UpdateCredential(server.Id, username, password))
            {
                throw new InvalidOperationException("Failed to update service principal secret in Windows Credential Manager");
            }
        }
        else if (server.AuthenticationType == AuthenticationTypes.Windows ||
                 server.AuthenticationType == AuthenticationTypes.ManagedIdentity ||
                 server.AuthenticationType == AuthenticationTypes.EntraDefaultCredential ||
                 server.AuthenticationType == AuthenticationTypes.EntraDeviceCode ||
                 server.AuthenticationType == AuthenticationTypes.EntraMFA)
        {
            // Zero-touch auth: remove any stored credential, including an orphan left by switching away from SqlServer or
            // ServicePrincipal. EntraMFA reaches this arm only with a blank username, so SP -> EntraMFA with no username
            // deletes the stale SP client secret.
            _credentialService.DeleteCredential(server.Id);
        }
    }

    /// <summary>
    /// Persists an in-place change to an existing server's non-credential settings (e.g. #1319's per-server view database
    /// filter) by re-serializing servers.json. Unlike <see cref="UpdateServer"/> it never touches Credential Manager:
    /// UpdateServer with no username/password would delete an EntraMFA server's stored username.
    /// </summary>
    public void UpdateServerSettings(ServerConnection server)
    {
        lock (_serversLock)
        {
            var existing = _servers.FirstOrDefault(s => s.Id == server.Id);
            if (existing == null)
            {
                return;
            }

            var index = _servers.IndexOf(existing);
            _servers[index] = server;
            SaveServers();
            NotificationRouteCache.Invalidate();
        }
    }

    /// <summary>
    /// Deletes a server by its ID.
    /// </summary>
    public void DeleteServer(string id)
    {
        ServerConnection? server;
        lock (_serversLock)
        {
            server = _servers.FirstOrDefault(s => s.Id == id);
            if (server != null)
            {
                var index = _servers.IndexOf(server);
                _servers.RemoveAt(index);
                try
                {
                    SaveServers();
                }
                catch
                {
                    /* Still in servers.json, so still in the list (#12972). */
                    _servers.Insert(index, server);
                    throw;
                }

                _savedHosts.Remove(id);
                _savedDisplayNames.Remove(id);
                _savedDatabases.Remove(id);
                _savedReplicas.Remove(id);
                NotificationRouteCache.Invalidate();
            }
        }

        if (server != null)
        {
            if (ServerCredentialIds.Allows(id, server.DisplayName))
            {
                _credentialService.DeleteCredential(id);
            }

            _hostBindings.Forget(id);
            _leftHosts.Forget(id);
            _connectionStatuses.TryRemove(id, out _);
            _logger?.LogInformation("Deleted server '{DisplayName}' ({ServerName})", server.DisplayName, server.ServerName);
        }
    }

    /// <summary>
    /// Updates the last connected timestamp for a server.
    /// </summary>
    public void UpdateLastConnected(string id)
    {
        lock (_serversLock)
        {
            var server = _servers.FirstOrDefault(s => s.Id == id);
            if (server != null)
            {
                server.LastConnected = DateTime.Now;
                SaveServers();
            }
        }
    }

    /// <summary>
    /// Toggles the favorite status for a server.
    /// </summary>
    public void ToggleFavorite(string id)
    {
        lock (_serversLock)
        {
            var server = _servers.FirstOrDefault(s => s.Id == id);
            if (server != null)
            {
                server.IsFavorite = !server.IsFavorite;
                SaveServers();
            }
        }
    }

    /// <summary>
    /// Gets the current connection status for a server.
    /// </summary>
    public ServerConnectionStatus GetConnectionStatus(string serverId)
    {
        if (_connectionStatuses.TryGetValue(serverId, out var status))
        {
            return status;
        }

        // Return a new status indicating not yet checked
        var newStatus = new ServerConnectionStatus { ServerId = serverId };
        _connectionStatuses[serverId] = newStatus;
        return newStatus;
    }

    /// <summary>
    /// Checks the connection status of a server.
    /// </summary>
    /// <param name="serverId">The server ID to check.</param>
    /// <param name="allowInteractiveAuth">Whether to allow interactive authentication (e.g., MFA). False for background checks.</param>
    public async Task<ServerConnectionStatus> CheckConnectionAsync(string serverId, bool allowInteractiveAuth = false)
    {
        var server = GetServerById(serverId);
        if (server == null)
        {
            return new ServerConnectionStatus
            {
                ServerId = serverId,
                IsOnline = false,
                LastChecked = DateTime.Now,
                StatusChangedAt = DateTime.Now,
                ErrorMessage = "Server not found"
            };
        }

        // Get previous status to detect status changes
        var previousStatus = GetConnectionStatus(serverId);

        /* A host this user has not confirmed is not connected to, not even for this check. The status carries the
           sentence the sidebar and the connect prompt show. IsOnline stays unknown rather than false: nothing was
           tried, so nothing is down, and a "Server Unreachable" alert would be wrong. */
        if (HostChange(server) is { } hostChange)
        {
            var unconfirmed = new ServerConnectionStatus
            {
                ServerId = serverId,
                IsOnline = null,
                LastChecked = DateTime.Now,
                StatusChangedAt = previousStatus.StatusChangedAt,
                ErrorMessage = hostChange.Describe(server),
                PreviousIsOnline = previousStatus.IsOnline
            };
            _connectionStatuses[serverId] = unconfirmed;
            return unconfirmed;
        }

        // Skip interactive modes during background checks. Asked of the mode, not as an equality test against EntraMFA, so a
        // new Entra mode forces a decision here. EntraDefaultCredential answers false: the driver leaves the interactive
        // browser out of its chain, so there is no prompt to suppress.
        if (!allowInteractiveAuth && AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType))
        {
            // Determine appropriate message based on whether user cancelled
            var errorMsg = previousStatus.UserCancelledMfa 
                ? "Authentication cancelled by user" 
                : "Skipped - requires interactive authentication";
            
            return new ServerConnectionStatus
            {
                ServerId = serverId,
                IsOnline = previousStatus.UserCancelledMfa ? false : previousStatus.IsOnline,
                LastChecked = DateTime.Now,
                StatusChangedAt = previousStatus.StatusChangedAt,
                ErrorMessage = errorMsg,
                PreviousIsOnline = previousStatus.IsOnline,
                UserCancelledMfa = previousStatus.UserCancelledMfa
            };
        }

        // Clear cancellation flag when user explicitly tries to connect (allowInteractiveAuth = true)
        // This gives them a fresh attempt at authentication
        if (allowInteractiveAuth && previousStatus.UserCancelledMfa)
        {
            _logger?.LogDebug("Clearing MFA cancellation flag for server '{DisplayName}' - user is retrying", server.DisplayName);
        }

        // CRITICAL: Prevent connection checks while Add/Edit dialog is open
        // This prevents MFA popups when user is just configuring the server
        if (Windows.AddServerDialog.IsDialogOpen &&
            AuthenticationTypes.RequiresInteractiveSignIn(server.AuthenticationType))
        {
            return new ServerConnectionStatus
            {
                ServerId = serverId,
                IsOnline = previousStatus.IsOnline,
                LastChecked = DateTime.Now,
                StatusChangedAt = previousStatus.StatusChangedAt,
                ErrorMessage = "Skipped - dialog open",
                PreviousIsOnline = previousStatus.IsOnline
            };
        }

        var status = new ServerConnectionStatus
        {
            ServerId = serverId,
            LastChecked = DateTime.Now,
            PreviousIsOnline = previousStatus.IsOnline
        };

        try
        {
            // Resolve through the same fail-closed atomic-tuple logic as the external consumers
            // (§3.1). A profile-backed server with a dangling/missing profile throws here rather than
            // silently connecting under the server's own stale inline auth.
            var connectionString = CredentialResolver.GetConnectionString(server);

            // Modify connection string to use short timeout for connectivity check
            var builder = new SqlConnectionStringBuilder(connectionString)
            {
                ConnectTimeout = ConnectionCheckTimeoutSeconds
            };

            using var connection = new SqlConnection(builder.ConnectionString);

            /* Observability only: the listener reads one Azure-Identity event and writes the chosen
               credential's type name. It is non-null for EntraDefaultCredential alone, so every other
               mode disposes nothing and logs nothing, and the window is exactly this open rather than
               the life of the process - see EntraCredentialSelectionLog for both lifetime decisions.
               This is also the site that usually gets there first: the sweep runs on a timer, and the
               driver's static credential cache means the event fires at most once per process.

               Reported in a FINALLY, so a failed open reports too. Azure.Identity raises the event
               when it ACQUIRES a token, before SQL Server has accepted or rejected the identity that
               token names - so "DefaultAzureCredential picked the wrong ambient identity" arrives as
               a login failure with the selection already captured, and that is the case this whole
               feature exists for. It is also the only chance to see it: the driver caches the
               credential the moment a token is acquired, so a retry raises nothing. */
            /* Device code is reachable from here too, not only from the Add/Edit dialog: this method
               is what "Test connection" on a saved server calls with allowInteractiveAuth: true. The
               attempt is what the driver's callback publishes the code into and what the prompt
               window cancels; for every other mode Begin returns null, the using disposes nothing
               and the token is the default one, which is never cancelled. A site that opened a
               device-code connection without this would display no code and fail three minutes
               later. */
            using (var deviceCode = EntraDeviceCodeAuth.Begin(builder))
            using (var credentialSelection = EntraCredentialSelectionLog.Begin(builder))
            {
                try
                {
                    await connection.OpenAsync(deviceCode?.Token ?? CancellationToken.None);
                }
                finally
                {
                    EntraCredentialSelectionLog.Report(credentialSelection);
                }
            }

            // Connection succeeded — server is reachable regardless of DMV permissions below.
            status.IsOnline = true;
            status.ErrorMessage = null;
            status.UserCancelledMfa = false; // Clear cancellation flag on successful connection

            // Detection query: platform/version/UTC-offset/RDS/msdb facts from scalar functions
            // that need NO permission (no sys.dm_os_sys_info), so an Azure SQL DB login lacking
            // VIEW DATABASE STATE still classifies correctly instead of mis-detecting as on-prem
            // (#1535). In its own try/catch: a failure must NOT flip IsOnline back to false.
            try
            {
                using var command = new SqlCommand(DetectionQueryText, connection);
                command.CommandTimeout = ConnectionCheckTimeoutSeconds;

                using var reader = await command.ExecuteReaderAsync();
                if (await reader.ReadAsync())
                {
                    if (!reader.IsDBNull(0))
                        status.SqlServerVersion = reader.GetString(0);
                    if (!reader.IsDBNull(1))
                        status.SqlMajorVersion = Convert.ToInt32(reader.GetValue(1));
                    if (!reader.IsDBNull(2))
                        status.UtcOffsetMinutes = Convert.ToInt32(reader.GetValue(2));
                    if (!reader.IsDBNull(3))
                        status.SqlEngineEdition = Convert.ToInt32(reader.GetValue(3));
                    if (!reader.IsDBNull(4))
                        status.IsAwsRds = Convert.ToInt32(reader.GetValue(4)) == 1;
                    if (!reader.IsDBNull(5))
                        status.HasMsdbAccess = Convert.ToInt32(reader.GetValue(5)) == 1;
                    /* #6893: RDS refuses every Extended Events session create on Web and Express, and EngineEdition is 2 for Web and Standard alike. */
                    status.IsAwsRdsWebOrExpress = status.IsAwsRds && !reader.IsDBNull(6)
                        && PerformanceMonitor.Collectors.CollectorEngineCapability.IsWebOrExpressEditionName(reader.GetString(6));
                    status.IsCloudSql = !reader.IsDBNull(7) && Convert.ToInt32(reader.GetValue(7)) == 1;
                }
            }
            catch (SqlException metaEx)
            {
                // Detection query failed (unexpected - it needs no special permission) but the
                // server IS reachable - keep IsOnline = true, just record the warning.
                status.ErrorMessage = $"Connected, but metadata query failed: {metaEx.Message}";
                _logger?.LogWarning("Metadata query failed for server '{DisplayName}' (server is still online): {Message}",
                    server.DisplayName, metaEx.Message);
            }

            // Best-effort start-time read in its OWN try/catch: sqlserver_start_time is the only
            // probe fact that genuinely needs sys.dm_os_sys_info (VIEW SERVER/DATABASE STATE), so a
            // permission gap here leaves ServerStartTime unset without flipping IsOnline or failing
            // the detection above (#1535).
            try
            {
                using var startCommand = new SqlCommand(ServerStartTimeQueryText, connection);
                startCommand.CommandTimeout = ConnectionCheckTimeoutSeconds;

                using var startReader = await startCommand.ExecuteReaderAsync();
                if (await startReader.ReadAsync() && !startReader.IsDBNull(0))
                    status.ServerStartTime = startReader.GetDateTime(0);
            }
            catch (SqlException startEx)
            {
                _logger?.LogDebug("Start-time query unavailable for server '{DisplayName}' (server is still online): {Message}",
                    server.DisplayName, startEx.Message);
            }

            _logger?.LogDebug("Connectivity check passed for server '{DisplayName}'", server.DisplayName);
        }
        catch (SqlException ex)
        {
            status.IsOnline = false;
            status.ErrorMessage = SqlClientNativeLoadFailure.Describe(ex, AppContext.BaseDirectory) ?? ServerCertificateTrustFailure.Append(ex.Message, ex, ServerEntryRules.UsesStrict(server.EncryptMode));

            // Detect MFA cancellation (error code 0 with specific message patterns)
            if (server.AuthenticationType == AuthenticationTypes.EntraMFA && MfaAuthenticationHelper.IsMfaCancelledException(ex))
            {
                status.UserCancelledMfa = true;
                status.ErrorMessage = "Authentication cancelled by user";
                _logger?.LogInformation("MFA authentication cancelled by user for server '{DisplayName}'", server.DisplayName);
            }
            else
            {
                /* The exception object, not just its Message. A federated-auth failure arrives as a
                   SqlException wrapping MSAL's exception wrapping the Windows broker's, and Message
                   is the outermost layer only; the sibling generic-catch arm below already passes the
                   whole chain, and a SqlException is the shape an Entra MFA failure actually takes. */
                _logger?.LogWarning(ex, "Connectivity check failed for server '{DisplayName}'", server.DisplayName);
            }
        }
        catch (Exception ex)
        {
            status.IsOnline = false;
            /* #6183: SqlClient's native network library failing to load arrives here as a TypeInitializationException
               ("The type initializer for 'TdsParser' threw an exception"), which does not say why. The shared
               explanation replaces it in the status the connection test and the UI show. */
            var nativeLoadFailure = SqlClientNativeLoadFailure.Describe(ex, AppContext.BaseDirectory);
            status.ErrorMessage = nativeLoadFailure ?? ServerCertificateTrustFailure.Append(ex.Message, ex, ServerEntryRules.UsesStrict(server.EncryptMode));

            // Detect MFA cancellation from generic exceptions
            if (server.AuthenticationType == AuthenticationTypes.EntraMFA && MfaAuthenticationHelper.IsMfaCancelledException(ex))
            {
                status.UserCancelledMfa = true;
                status.ErrorMessage = "Authentication cancelled by user";
                _logger?.LogInformation("MFA authentication cancelled by user for server '{DisplayName}'", server.DisplayName);
            }
            else if (ex is OperationCanceledException)
            {
                /* The user closed the device-code window. Recognised by exception TYPE rather than by
                   a message pattern, and deliberately not gated on the authentication mode: the
                   device-code attempt's token is the only cancellation token anything on this path
                   is handed - the three commands below the open are passed none, and
                   CancellationToken.None cannot fire - so this has exactly one source. Recorded on
                   the same flag as a cancelled MFA prompt, which is what stops the sweep from
                   raising another prompt at someone who just declined one. */
                status.UserCancelledMfa = true;
                status.ErrorMessage = "Authentication cancelled by user";
                _logger?.LogInformation("Device-code sign-in cancelled by user for server '{DisplayName}'", server.DisplayName);
            }
            else if (nativeLoadFailure is not null)
            {
                _logger?.LogError(ex, "Connectivity check failed for server '{DisplayName}': {Explanation}", server.DisplayName, nativeLoadFailure);
            }
            else
            {
                _logger?.LogWarning(ex, "Connectivity check error for server '{DisplayName}'", server.DisplayName);
            }
        }

        // Track when status changed (online to offline or vice versa)
        if (previousStatus.IsOnline != status.IsOnline)
        {
            // Status changed - record the change time
            status.StatusChangedAt = DateTime.Now;
        }
        else
        {
            // Status unchanged - preserve the previous change time
            status.StatusChangedAt = previousStatus.StatusChangedAt;
        }

        // Update the cached status
        _connectionStatuses[serverId] = status;

        return status;
    }

    /// <summary>
    /// Checks every server with collection on, skipping those needing interactive authentication.
    /// <para>#9084: a server with collection off gets no query here and its last answer is forgotten. Connect and the Edit
    /// dialog's Test call <see cref="CheckConnectionAsync"/> directly.</para>
    /// </summary>
    public Task CheckAllConnectionsAsync() =>
        CheckAllConnectionsAsync(id => CheckConnectionAsync(id, allowInteractiveAuth: false));

    /// <summary>
    /// <see cref="CheckAllConnectionsAsync()"/> with the per-server check passed in, so a test sees which servers the sweep
    /// checks without opening a connection.
    /// </summary>
    internal async Task CheckAllConnectionsAsync(Func<string, Task> checkServer)
    {
        var servers = GetAllServers();
        foreach (var disabled in servers.Where(s => !s.IsEnabled))
        {
            _connectionStatuses.TryRemove(disabled.Id, out _);
        }

        // Explicitly pass allowInteractiveAuth: false to prevent MFA popups during background checks
        var tasks = servers.Where(s => s.IsEnabled).Select(s => checkServer(s.Id));
        await Task.WhenAll(tasks);
    }

    /// <summary>
    /// Loads servers from the JSON config file.
    /// </summary>
    private void LoadServers()
    {
        if (!File.Exists(_configFilePath))
        {
            _servers = new List<ServerConnection>();
            SaveServers();
            return;
        }

        try
        {
            string json = File.ReadAllText(_configFilePath);
            var config = JsonSerializer.Deserialize<ServersConfig>(json);
            _servers = config?.Servers ?? new List<ServerConnection>();

            /* Create backup of valid config */
            try { File.Copy(_configFilePath, _configFilePath + ".bak", overwrite: true); }
            catch { /* best effort */ }

            // Initialize status tracking for all loaded servers
            foreach (var server in _servers)
            {
                _connectionStatuses[server.Id] = new ServerConnectionStatus { ServerId = server.Id };
                _savedHosts[server.Id] = server.ServerName;
                RememberSavedText(server);
                _savedReplicas[server.Id] = server.QueryStoreReplica ?? "";
            }

            _logger?.LogInformation("Loaded {Count} servers from configuration", _servers.Count);
        }
        catch (Exception ex)
        {
            /* #9761: the file exists and could not be read as a server list. The user's copy is kept before anything can
               write servers.json: the next save writes the list Lite is running on over it, and a fresh start with no
               usable backup runs on no servers. servers.json itself is never written here, so a file the user can still fix
               by hand is not replaced by an empty list. */
            var keptCopy = RejectedConfigCopy.Keep(_configFilePath);

            _servers = new List<ServerConnection>();
            var runningOn = "no servers (there is no servers.json.bak)";
            var bakPath = _configFilePath + ".bak";
            if (File.Exists(bakPath))
            {
                try
                {
                    string bakJson = File.ReadAllText(bakPath);
                    var bakConfig = JsonSerializer.Deserialize<ServersConfig>(bakJson);
                    _servers = bakConfig?.Servers ?? new List<ServerConnection>();

                    foreach (var server in _servers)
                    {
                        _connectionStatuses[server.Id] = new ServerConnectionStatus { ServerId = server.Id };
                        _savedHosts[server.Id] = server.ServerName;
                        RememberSavedText(server);
                        _savedReplicas[server.Id] = server.QueryStoreReplica ?? "";
                    }

                    runningOn = $"the {_servers.Count} servers in servers.json.bak";
                }
                catch (Exception bakEx)
                {
                    _servers = new List<ServerConnection>();
                    runningOn = $"no servers (servers.json.bak could not be read either: {bakEx.GetType().Name})";
                }
            }

            _logger?.LogWarning(
                "Lite could not read {File}: {Error} (JSON path {JsonPath}). Lite is running on {RunningOn}. The rejected file is kept as {KeptCopy}, and servers.json is left as it is until the next save.",
                _configFilePath, $"{ex.GetType().Name}: {ex.Message}", (ex as JsonException)?.Path ?? "none", runningOn, keptCopy);
        }
    }

    /// <summary>
    /// Imports servers from an external servers.json, keeping GUIDs so Credential Manager entries resolve. A server already
    /// monitored (address, database, read-only intent, any case, or same name or GUID) is skipped.
    /// <para>An entry whose derived id a different server holds, here or earlier in this import, is refused, counted apart
    /// and logged (#4789).</para>
    /// <para>An empty entry, or one the add dialog would refuse, is counted as refused and logged. When the import throws, the
    /// list is what it was before (#12973).</para>
    /// Returns (imported, skipped, collided, refused).
    /// </summary>
    public (int Imported, int Skipped, int Collided, int Refused) ImportServersFromFile(string serversJsonPath)
    {
        if (!File.Exists(serversJsonPath))
            throw new FileNotFoundException("servers.json not found", serversJsonPath);

        var json = File.ReadAllText(serversJsonPath);
        var config = JsonSerializer.Deserialize<ServersConfig>(json);
        var importedServers = config?.Servers ?? [];

        int imported = 0;
        int skipped = 0;
        int collided = 0;
        int refused = 0;

        lock (_serversLock)
        {
            /* #12973: the import works on a copy of the list, so an entry that throws leaves nothing unsaved in memory. */
            var before = _servers;
            var accepted = new List<ServerConnection>();
            _servers = new List<ServerConnection>(before);
            try
            {
                foreach (var server in importedServers)
                {
                    if (server is null || string.IsNullOrWhiteSpace(server.ServerName) || string.IsNullOrEmpty(server.Id))
                    {
                        refused++;
                        _logger?.LogWarning("Import Settings did not import an entry: it is empty, or has no server name or id");
                        continue;
                    }

                    /* Skip if we already have this server: the same storage name (address, database, read-only
                       intent), in any letter case. The database is part of the identity. Several monitored
                       databases on one Azure SQL Database server share an address, and each of them is its own
                       server, so comparing the address alone dropped every sibling after the first. */
                    /* #9787: an imported entry is a new registration, so a display name, host or database holding a control character is not
                       imported, as AddServer refuses it. It counts as refused, and the name is written escaped so it cannot start a second
                       log entry. servers.json carries no login. */
                    if (ServerFieldText.FirstRefusal(server.DisplayName, server.ServerName, server.DatabaseName, null) is { } fieldRefusal)
                    {
                        refused++;
                        _logger?.LogWarning("Import Settings did not import server '{DisplayName}': {Refusal}", ServerFieldText.Escape(NameForMessage(server)), fieldRefusal);
                        continue;
                    }

                    /* #6352: an imported entry is a new registration here, so a host SqlClient would read as a named pipe or
                       an admin connection is not imported. It counts as refused, and the log says which. */
                    if (HostRefusal(server.ServerName, null) is { } hostRefusal)
                    {
                        refused++;
                        _logger?.LogWarning("Import Settings did not import server '{DisplayName}': {Refusal}", NameForMessage(server), hostRefusal);
                        continue;
                    }

                    /* #6254: the same for the Query Store replica, which the import would otherwise take from any servers.json: a Windows
                       login would then be sent to the replica the file names. */
                    if (ReplicaRefusal(server.QueryStoreReplica, null) is { } replicaRefusalOnImport)
                    {
                        refused++;
                        _logger?.LogWarning("Import Settings did not import server '{DisplayName}': {Refusal}", NameForMessage(server), replicaRefusalOnImport);
                        continue;
                    }

                    var existing = _servers.FirstOrDefault(s => IsSameServerIgnoringCase(s, server));

                    if (existing != null)
                    {
                        skipped++;
                        continue;
                    }

                    // Also skip if the same GUID already exists (shouldn't happen, but defensive)
                    if (_servers.Any(s => s.Id == server.Id))
                    {
                        skipped++;
                        continue;
                    }

                    /* #4789: a different server holding this entry's derived id is a collision, not a duplicate. The
                       list already includes the entries accepted earlier in this import. The same server under
                       another spelling of its name is still just a duplicate. */
                    var idHolder = FindIdHolderAmong(_servers, server);
                    if (idHolder != null)
                    {
                        if (IsSameServer(server, idHolder))
                        {
                            skipped++;
                        }
                        else
                        {
                            collided++;
                            _logger?.LogWarning(
                                "Import Settings did not import server '{DisplayName}' ({ServerName}): its id collides with '{HolderName}' ({HolderServerName}), a different server that is already monitored. Both would collect into one history.",
                                NameForMessage(server), server.ServerName, NameForMessage(idHolder), idHolder.ServerName);
                        }

                        continue;
                    }

                    // Add with original GUID so Credential Manager entries still work
                    _servers.Add(server);
                    accepted.Add(server);
                    imported++;
                }

                if (imported > 0)
                {
                    SaveServers();
                }
            }
            catch
            {
                _servers = before;
                throw;
            }

            foreach (var server in accepted)
            {
                /* Import Settings is this user's own choice of file, so its hosts are confirmed for them. */
                _hostBindings.Confirm(server);
                _savedHosts[server.Id] = server.ServerName;
                RememberSavedText(server);
                _savedReplicas[server.Id] = server.QueryStoreReplica ?? "";
                _connectionStatuses[server.Id] = new ServerConnectionStatus { ServerId = server.Id };
            }

            if (imported > 0)
            {
                NotificationRouteCache.Invalidate();
            }
        }

        _logger?.LogInformation("Imported {Imported} servers, skipped {Skipped} duplicates, {Collided} collided, {Refused} refused", imported, skipped, collided, refused);
        return (imported, skipped, collided, refused);
    }

    /// <summary>
    /// Saves servers to the JSON config file.
    /// </summary>
    private void SaveServers()
    {
        lock (_serversLock)
        {
            try
            {
                var config = new ServersConfig { Servers = _servers };
                string json = JsonSerializer.Serialize(config, s_jsonOptions);
                File.WriteAllText(_configFilePath, json);
            }
            catch (Exception ex)
            {
                _logger?.LogError(ex, "Failed to save servers.json");
                throw;
            }
        }
    }

    /// <summary>
    /// JSON wrapper for servers list.
    /// </summary>
    private class ServersConfig
    {
        public List<ServerConnection> Servers { get; set; } = new();
    }
}
