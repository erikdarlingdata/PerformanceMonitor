/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Data.SqlClient;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;

namespace PerformanceMonitorLite.Models;

public class ServerConnection : INotifyPropertyChanged
{
    public string Id { get; set; } = Guid.NewGuid().ToString();
    public string ServerName { get; set; } = string.Empty;
    public string DisplayName { get; set; } = string.Empty;
    
    /// <summary>Legacy servers.json flag. The setter maps old configs onto AuthenticationType.</summary>
    public bool UseWindowsAuth 
    { 
        get => AuthenticationType == AuthenticationTypes.Windows;
        set 
        {
            // During JSON deserialization of old configs, update AuthenticationType based on UseWindowsAuth
            // Only apply this if AuthenticationType is still at default (indicating old JSON without that field)
            if (AuthenticationType == AuthenticationTypes.Windows && !value)
            {
                // Old config with UseWindowsAuth=false -> SQL Server auth
                AuthenticationType = AuthenticationTypes.SqlServer;
            }
            // If value is true, keep Windows (already the default)
        }
    }
    
    /// <summary>
    /// Authentication type: Windows, SqlServer, EntraMFA, ServicePrincipal, or ManagedIdentity
    /// </summary>
    public string AuthenticationType { get; set; } = AuthenticationTypes.Windows;

    /// <summary>Service-principal client id. Non-secret. The secret lives only in Windows Credential Manager.</summary>
    public string? AzureClientId { get; set; }

    /// <summary>
    /// Display-only. MDS resolves the tenant from the server's AAD authority, so it is not put in the connection string.
    /// </summary>
    public string? AzureTenantId { get; set; }

    /// <summary>
    /// Optional user-assigned managed identity client id. Blank = system-assigned identity.
    /// Non-secret; safe to persist in servers.json.
    /// </summary>
    public string? ManagedIdentityClientId { get; set; }

    /// <summary>
    /// Id of a <see cref="CredentialProfile"/> that supplies the auth type and credentials instead of the inline fields.
    /// Null = inline per-server auth.
    /// </summary>
    public string? CredentialProfileId { get; set; }

    public string? Description { get; set; }
    public DateTime CreatedDate { get; set; } = DateTime.Now;

    /// <summary>
    /// <see cref="CreatedDate"/> in UTC, converted once from the adding machine's local clock. It is the first moment Lite
    /// could have collected from this server (#3967), which separates Offline from never collected. Not persisted.
    /// </summary>
    [JsonIgnore]
    public DateTime RegisteredAtUtc => CreatedDate.ToUniversalTime();

    /// <summary>
    /// Last connection, or null for "never" (#9761). A hand-edited servers.json may carry <c>"LastConnected": null</c>
    /// (<see cref="LastConnectedJsonConverter"/>). Null sorts last when newest comes first.
    /// </summary>
    [JsonConverter(typeof(LastConnectedJsonConverter))]
    public DateTime? LastConnected { get; set; } = DateTime.Now;
    public bool IsFavorite { get; set; }
    public bool IsEnabled { get; set; } = true;

    /// <summary>
    /// Encryption mode for the connection. Valid values: Optional, Mandatory, Strict.
    /// Default is Mandatory for security. Users can opt down to Optional if needed.
    /// </summary>
    public string EncryptMode { get; set; } = "Mandatory";

    /// <summary>
    /// Whether to trust the server certificate without validation.
    /// Default is false for security. Enable for servers with self-signed certificates.
    /// </summary>
    public bool TrustServerCertificate { get; set; } = false;

    /// <summary>
    /// Monthly cost of this server in USD, used for FinOps cost attribution.
    /// Set to 0 to hide cost columns. All FinOps costs are proportional to this budget.
    /// </summary>
    public decimal MonthlyCostUsd { get; set; } = 0m;

    /// <summary>
    /// #1236: per-server alert delivery mode. Null inherits the global setting.
    /// Resolved via <see cref="PerformanceMonitor.Notifications.AlertDeliveryModeResolver"/>.
    /// </summary>
    public AlertNotificationMode? AlertDeliveryModeOverride { get; set; }

    /// <summary>
    /// Database for the initial connection. Empty connects to master. On Azure SQL Database every database is then read,
    /// but CPU, waits and memory are master's own (<see cref="PerformanceMonitor.Common.AzureMasterFigures"/>).
    /// </summary>
    public string? DatabaseName { get; set; }

    /// <summary>The engine edition a connection test of these settings read, or 0 when none did. Never saved.</summary>
    [JsonIgnore]
    internal int TestedEngineEdition { get; set; }

    /// <summary>
    /// Optional database where community stored procedures (sp_IndexCleanup) are installed.
    /// When null or empty, falls back to the connection database.
    /// </summary>
    public string? UtilityDatabase { get; set; }

    /// <summary>
    /// Sets ApplicationIntent=ReadOnly. Required for AG listener read-only replicas and Azure SQL
    /// Business Critical / Managed Instance built-in read replicas.
    /// </summary>
    public bool ReadOnlyIntent { get; set; } = false;

    /// <summary>
    /// When true, sets MultiSubnetFailover=true on the connection string.
    /// Recommended for AG listeners and FCIs spanning multiple subnets.
    /// </summary>
    public bool MultiSubnetFailover { get; set; } = false;

    /// <summary>
    /// #6254: readable replica (host[,port] or AG listener name) to read Query Store from, sparing the primary. Null or blank = off.
    /// Reached with this server's own login, password, encryption and timeouts (see
    /// <see cref="ResolveQueryStoreReplicaConnectionString"/>), so it must accept the same login.
    /// </summary>
    public string? QueryStoreReplica { get; set; }

    /// <summary>
    /// User databases skipped by per-database collectors. System databases and the connection database
    /// are always excluded and not listed here.
    /// </summary>
    public System.Collections.Generic.List<string> ExcludedDatabases { get; set; } = new();

    /// <summary>
    /// #7639: on Azure SQL Database, the databases that get database-scoped Extended Events sessions (Azure caps them per pool).
    /// Empty = every database. <see cref="ExcludedDatabases"/> still applies and wins. A session in a database left off the list
    /// is kept, except the ownerless legacy long-query session, which is dropped everywhere. Ignored on box SQL Server.
    /// </summary>
    public System.Collections.Generic.List<string> XeSessionDatabases { get; set; } = new();

    /// <summary>
    /// #1319: per-server display-only database filter. Empty = All. Unlike <see cref="ExcludedDatabases"/>
    /// it changes nothing about what is collected.
    /// </summary>
    public System.Collections.Generic.List<string> ViewFilterDatabases { get; set; } = new();

    /// <summary>A copy with the same id and saved settings, for an edit that can still be refused or fail (#12972).</summary>
    internal ServerConnection CopyForEdit()
    {
        var copy = new ServerConnection { Id = Id };
        copy.CopySettingsFrom(this);
        return copy;
    }

    /// <summary>
    /// Whether every setting that the Edit Server window and edit_server write is the same here. Left out, since neither edits them:
    /// CreatedDate, LastConnected, ExcludedDatabases, XeSessionDatabases and ViewFilterDatabases.
    /// </summary>
    internal bool HasSameEditedSettings(ServerConnection other)
    {
        static bool Same(string? a, string? b) => string.Equals(a ?? "", b ?? "", StringComparison.Ordinal);

        return Same(ServerName, other.ServerName)
            && Same(DisplayName, other.DisplayName)
            && Same(AuthenticationType, other.AuthenticationType)
            && Same(AzureClientId, other.AzureClientId)
            && Same(AzureTenantId, other.AzureTenantId)
            && Same(ManagedIdentityClientId, other.ManagedIdentityClientId)
            && Same(CredentialProfileId, other.CredentialProfileId)
            && Same(Description, other.Description)
            && IsFavorite == other.IsFavorite
            && IsEnabled == other.IsEnabled
            && Same(EncryptMode, other.EncryptMode)
            && TrustServerCertificate == other.TrustServerCertificate
            && MonthlyCostUsd == other.MonthlyCostUsd
            && AlertDeliveryModeOverride == other.AlertDeliveryModeOverride
            && Same(DatabaseName, other.DatabaseName)
            && Same(UtilityDatabase, other.UtilityDatabase)
            && ReadOnlyIntent == other.ReadOnlyIntent
            && MultiSubnetFailover == other.MultiSubnetFailover
            && Same(QueryStoreReplica, other.QueryStoreReplica);
    }

    /// <summary>Takes every setting servers.json holds except the id. The live status stays.</summary>
    internal void CopySettingsFrom(ServerConnection other)
    {
        ServerName = other.ServerName;
        DisplayName = other.DisplayName;
        AuthenticationType = other.AuthenticationType;
        AzureClientId = other.AzureClientId;
        AzureTenantId = other.AzureTenantId;
        ManagedIdentityClientId = other.ManagedIdentityClientId;
        CredentialProfileId = other.CredentialProfileId;
        Description = other.Description;
        CreatedDate = other.CreatedDate;
        LastConnected = other.LastConnected;
        IsFavorite = other.IsFavorite;
        IsEnabled = other.IsEnabled;
        EncryptMode = other.EncryptMode;
        TrustServerCertificate = other.TrustServerCertificate;
        MonthlyCostUsd = other.MonthlyCostUsd;
        AlertDeliveryModeOverride = other.AlertDeliveryModeOverride;
        DatabaseName = other.DatabaseName;
        UtilityDatabase = other.UtilityDatabase;
        ReadOnlyIntent = other.ReadOnlyIntent;
        MultiSubnetFailover = other.MultiSubnetFailover;
        QueryStoreReplica = other.QueryStoreReplica;
        ExcludedDatabases = other.ExcludedDatabases;
        XeSessionDatabases = other.XeSessionDatabases;
        ViewFilterDatabases = other.ViewFilterDatabases;
    }

    /// <summary>
    /// Server name with "(Read-Only)" suffix when ReadOnlyIntent is enabled.
    /// Used for sidebar subtitle and status text.
    /// </summary>
    [JsonIgnore]
    public string ServerNameDisplay => ReadOnlyIntent ? $"{ServerName} (Read-Only)" : ServerName;

    /// <summary>
    /// Display name with "(Read-Only)" suffix when ReadOnlyIntent is enabled.
    /// Used for alerts, tray notifications, status bar, and overview cards.
    /// </summary>
    [JsonIgnore]
    public string DisplayNameWithIntent => ReadOnlyIntent ? $"{DisplayName} (Read-Only)" : DisplayName;

    /// <summary>
    /// The sidebar's second line: the server name, or nothing when it would only repeat the display name above it.
    /// </summary>
    [JsonIgnore]
    public string SidebarDetail => string.Equals(ServerNameDisplay, DisplayNameWithIntent, StringComparison.OrdinalIgnoreCase) ? string.Empty : ServerNameDisplay;

    /// <summary>
    /// What a screen reader announces for a server in a list or drop-down box (UI Automation names an item by its text):
    /// the name the box shows, not the type name "ServerConnection".
    /// </summary>
    public override string ToString() => PickerName;

    /// <summary>
    /// The server's name in a server picker (#14110): <see cref="DisplayNameWithIntent"/>, with its address when another server has that
    /// name too. <see cref="Services.ServerManager.GetAllServers"/> sets it.
    /// </summary>
    [JsonIgnore]
    public string PickerName => _pickerName ?? DisplayNameWithIntent;

    private string? _pickerName;

    /// <summary>Sets the <see cref="PickerName"/> of every server.</summary>
    internal static void NameApart(IReadOnlyList<ServerConnection> servers)
    {
        var labels = ServerPickerLabels.Of(servers
            .Select(s => (s.DisplayNameWithIntent, Services.RemoteCollectorService.GetServerNameForStorage(s))).ToList());
        for (var i = 0; i < servers.Count; i++)
        {
            servers[i]._pickerName = labels[i];
        }
    }

    /// <summary>The labels for a list that names a server per row (#14157). <paramref name="servers"/> is every listed server, and
    /// <paramref name="nameOf"/> builds a server's name the way the rows' names are built.</summary>
    internal static SharedServerNames SharedNames(IEnumerable<ServerConnection> servers, Func<ServerConnection, string> nameOf) =>
        SharedServerNames.Of(servers.Select(s =>
            (Services.RemoteCollectorService.GetServerId(s), nameOf(s), Services.RemoteCollectorService.GetServerNameForStorage(s))));

    /// <summary>
    /// Display-only property for showing authentication type in UI.
    /// </summary>
    [JsonIgnore]
    public string AuthenticationDisplay => AuthenticationDisplayFor(AuthenticationType);

    /// <summary>
    /// The same label for a mode with no instance, so the bulk-add belt can name the mode it refuses
    /// without a second copy of this switch.
    /// </summary>
    /// <param name="authenticationType">One of the <see cref="AuthenticationTypes"/> constants.</param>
    public static string AuthenticationDisplayFor(string? authenticationType) => authenticationType switch
    {
        AuthenticationTypes.EntraMFA => "Microsoft Entra MFA",
        AuthenticationTypes.SqlServer => "SQL Server",
        AuthenticationTypes.ServicePrincipal => "Azure: Service Principal",
        AuthenticationTypes.ManagedIdentity => "Azure: Managed Identity",
        /* The label names its own precondition on purpose. "Azure - Default Credential" would be
           the driver's word for it and would tell a user nothing about what it needs; this mode
           fails outright on a machine with no Azure sign-in on it, so the requirement belongs in
           the name rather than only in a failure message. */
        AuthenticationTypes.EntraDefaultCredential => "Azure: Existing Sign-In (az login)",
        /* Named for what the user has to do, for the same reason as the label above it. "Device Code
           Flow" is the driver's phrase and describes a grant type; what a user needs to know before
           choosing it is that they will read a code off this screen and type it into a browser, and
           that the browser does not have to be on this machine - which is the whole reason the mode
           survives an elevated process. */
        AuthenticationTypes.EntraDeviceCode => "Azure: Device Code (browser on any device)",
        _ => "Windows"
    };

    /// <summary>
    /// Actual connection status from the most recent connection check.
    /// null = not checked yet, true = online, false = offline.
    /// </summary>
    [JsonIgnore]
    public bool? IsOnline { get; set; }

    /// <summary>
    /// Whether one or more collectors are currently failing for this server.
    /// null = not yet determined; true = some collectors have consecutive errors; false = all healthy.
    /// </summary>
    [JsonIgnore]
    public bool? HasCollectorErrors { get; set; }

    /// <summary>
    /// While the connection check says this server is down, the sentence naming since when and the last connect error (#7590),
    /// from <see cref="ServerConnectionStatus.UnreachableReason"/>; null otherwise. Never saved.
    /// </summary>
    [JsonIgnore]
    public string? UnreachableReason { get; set; }

    /// <summary>
    /// Sentence saying this server's host is not the one the current Windows user confirmed (see <c>ServerHostBindings</c>).
    /// Null when confirmed. Never saved: servers.json is shared and the answer differs per user.
    /// </summary>
    [JsonIgnore]
    public string? HostChangeNotice { get; set; }

    /// <summary>
    /// Sidebar status, the same <see cref="ServerCardStatus"/> the Overview card shows (#2458), both from
    /// <see cref="ServerCardStatusRules.Classify"/> (#2429).
    /// <para><c>HasCollectorErrors</c> is <c>bool?</c> here and <c>bool</c> on the card: "not yet determined" reads as false,
    /// because unestablished collector health is not failing collectors.</para>
    /// </summary>
    [JsonIgnore]
    public ServerCardStatus CardStatus => ServerCardStatusRules.Classify(IsOnline, HasCollectorErrors == true, IsEnabled);

    /// <summary>
    /// Computed dot status for the sidebar indicator. One of: "Connecting", "Online", "Warning", "Offline".
    /// Drives the Ellipse fill via DataTrigger in MainWindow.xaml.
    /// </summary>
    [JsonIgnore]
    public string DotStatus => CardStatus.Word();

    /// <summary>
    /// ToolTip for the sidebar dot (#2458). The first line is <see cref="ServerCardStatusRules.Headline"/>, word for word the card's.
    /// The middle line says the dot is a connection answer, not freshness, which the card carries in its own banded row (#2457).
    /// </summary>
    [JsonIgnore]
    public string DotTooltip => string.Join("\n",
        new[]
        {
            /* The sidebar's rail shows dots with no names beside them, so the tooltip opens on the server's name. */
            string.IsNullOrEmpty(DisplayName) ? ServerName : DisplayName,
            HostChangeNotice is { Length: > 0 } notice ? notice + "\n" + CardStatus.Headline() : CardStatus.Headline(),
            /* #7590: an unreachable server says since when and why, from the in-process connection check. */
            CardStatus == ServerCardStatus.Offline ? UnreachableReason : null,
            "It reports the connection check only, not collection freshness. The Overview card's Last Collect row bands that.",
            DotTooltipAction,
        }.Where(line => !string.IsNullOrEmpty(line)));

    /// <summary>The line the sidebar dot's tooltip ends on — the gesture the sidebar supports in both of its shapes.
    /// <c>ServerListView_MouseDoubleClick</c> connects; a single click only selects, so naming one would be
    /// naming a no-op. The rail shows the dot with no row beside it, so the sentence names no row.</summary>
    private const string DotTooltipAction = "Double-click to open this server's tab";

    /// <summary>
    /// Display-only property for showing status in UI.
    /// </summary>
    [JsonIgnore]
    public string StatusDisplay => IsEnabled ? "Enabled" : "Disabled";

    private string? _installedVersion;

    /// <summary>
    /// Lite version monitoring this server (e.g., "2.10.0"). Runtime-only, not persisted.
    /// </summary>
    [JsonIgnore]
    public string? InstalledVersion
    {
        get => _installedVersion;
        set
        {
            if (_installedVersion == value) return;
            _installedVersion = value;
            PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(InstalledVersion)));
        }
    }

    private bool _isSilenced;

    /// <summary>
    /// A whole-server alert silence is active (#2031). Runtime-only. Drives the sidebar muted-bell glyph.
    /// </summary>
    [JsonIgnore]
    public bool IsSilenced => _isSilenced;

    /// <summary>Updates the silenced indicator in place; raises change notification only on a real flip
    /// (the Lite twin of the Darling Viewer's <c>DarlingServer.SetSilenced</c>).</summary>
    public void SetSilenced(bool silenced)
    {
        if (_isSilenced == silenced) return;
        _isSilenced = silenced;
        PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(IsSilenced)));
    }

    public event PropertyChangedEventHandler? PropertyChanged;

    /// <summary>
    /// The atomic tuple fed to <see cref="ApplyAuthentication"/>, taken entirely from a credential profile or entirely from
    /// this server's inline fields, never mixed, so a profile secret cannot pair with a stale AzureClientId. See <see cref="ResolveAuth"/>.
    /// </summary>
    private readonly record struct ResolvedAuth(
        string AuthType,
        string? Username,
        string? Password,
        string? AzureClientId,
        string? ManagedIdentityClientId);

    /// <summary>
    /// Resolves the auth tuple, fail-closed. No profile: this server's inline fields. Profile found: the profile only, never a
    /// <c>this.*</c> auth field. Profile missing: throws "credential profile '{id}' not found", with no fall-through to inline auth.
    /// </summary>
    private ResolvedAuth ResolveAuth(CredentialService credentialService, IProfileLookup? profileLookup)
    {
        // No profile referenced → entirely server-self (regression-identical).
        if (string.IsNullOrEmpty(CredentialProfileId))
        {
            string? username = null;
            string? password = null;

            if (AuthenticationType == AuthenticationTypes.SqlServer ||
                AuthenticationType == AuthenticationTypes.ServicePrincipal)
            {
                /* A saved password is read only for a server whose Id is a GUID (ServerCredentialIds). */
                (string Username, string Password)? cred = null;
                var outcome = CredentialReadOutcome.NotFound;
                string? failure = null;
                if (ServerCredentialIds.Allows(Id, DisplayName))
                {
                    outcome = credentialService.TryReadCredential(Id, out cred, out failure);
                }

                if (outcome == CredentialReadOutcome.Found && cred.HasValue)
                {
                    username = cred.Value.Username;
                    password = cred.Value.Password;
                }
                else if (ServerCredentialIds.IsUsable(Id))
                {
                    /* #9730: no readable saved password under this Windows logon connects with an empty user. Say why, once. An entry
                       that exists but cannot be read (#6066) gets its own line, apart from one that is not there. */
                    if (outcome == CredentialReadOutcome.Unreadable)
                    {
                        ServerCredentialIds.WarnPasswordUnreadable(Id, DisplayName, failure);
                    }
                    else
                    {
                        ServerCredentialIds.WarnPasswordMissing(Id, DisplayName);
                    }
                }
            }
            else if (AuthenticationType == AuthenticationTypes.EntraMFA && ServerCredentialIds.Allows(Id, DisplayName)
                && credentialService.TryReadCredential(Id, out var saved, out _) == CredentialReadOutcome.Found && saved.HasValue)
            {
                /* #12595: the saved user name is the sign-in window's account hint. Entra MFA saves no password, and none is read. */
                username = saved.Value.Username;
            }
            // ManagedIdentity fetches no credential (no secret).

            return new ResolvedAuth(AuthenticationType, username, password, AzureClientId, ManagedIdentityClientId);
        }

        // Profile referenced — CLOSED, fail-closed branch (B-2). No fall-through to server-self.
        var profile = profileLookup?.GetProfile(CredentialProfileId);
        if (profile == null)
        {
            throw new InvalidOperationException(
                $"credential profile '{CredentialProfileId}' not found");
        }

        // Tuple sourced ENTIRELY from the profile (B-3). We never read this.AzureClientId /
        // this.ManagedIdentityClientId here — only the profile's own fields.
        string? profileUser = null;
        string? profileSecret = null;
        if (profile.AuthType == AuthenticationTypes.SqlServer ||
            profile.AuthType == AuthenticationTypes.ServicePrincipal)
        {
            var profileOutcome = credentialService.TryReadCredential(ProfileManager.ProfileCredentialId(profile.Id), out var cred, out var profileFailure);
            if (profileOutcome == CredentialReadOutcome.Found && cred.HasValue)
            {
                profileUser = cred.Value.Username;
                profileSecret = cred.Value.Password;
            }
            else if (profileOutcome == CredentialReadOutcome.Unreadable)
            {
                /* #9730: the entry exists but Windows refused to read it (#6066). */
                ServerCredentialIds.WarnProfileSecretUnreadable(profile.Id, profile.Name, DisplayName, profileFailure);
            }
            else
            {
                /* #9730: the same empty-user connection as a server with no saved password. */
                ServerCredentialIds.WarnProfileSecretMissing(profile.Id, profile.Name, DisplayName);
            }
        }
        // ManagedIdentity profile carries no secret.

        return new ResolvedAuth(
            profile.AuthType,
            profileUser,
            profileSecret,
            profile.AzureClientId,
            profile.ManagedIdentityClientId);
    }

    /// <summary>
    /// Builds the connection string from the credential profile when <see cref="CredentialProfileId"/> is set, else from the
    /// inline fields. The single resolution entry point, so no path bypasses a profile.
    /// </summary>
    internal static string ResolveConnectionString(
        ServerConnection server,
        CredentialService credentialService,
        IProfileLookup? profileLookup)
    {
        var auth = server.ResolveAuth(credentialService, profileLookup);
        return server.BuildConnectionString(auth);
    }

    /// <summary>
    /// #6254: this server's resolved connection string with the host replaced by <see cref="QueryStoreReplica"/> and
    /// <c>ApplicationIntent=ReadOnly</c>. Null when the setting is empty. Builds a string only, opens no connection.
    /// </summary>
    internal static string? ResolveQueryStoreReplicaConnectionString(
        ServerConnection server,
        CredentialService credentialService,
        IProfileLookup? profileLookup)
    {
        if (string.IsNullOrWhiteSpace(server.QueryStoreReplica))
            return null;

        return WithQueryStoreReplicaHost(ResolveConnectionString(server, credentialService, profileLookup), server.QueryStoreReplica);
    }

    /// <summary>
    /// Replica string with the given credentials: the server-self shape, for tests (as <see cref="BuildConnectionString(string?, string?)"/>).
    /// </summary>
    internal string? BuildQueryStoreReplicaConnectionString(string? username, string? password)
        => string.IsNullOrWhiteSpace(QueryStoreReplica)
            ? null
            : WithQueryStoreReplicaHost(BuildConnectionString(username, password), QueryStoreReplica);

    /// <summary>
    /// Replica string from a primary string and the replica host. Internal so a test can pin the swap without Credential Manager.
    /// </summary>
    internal static string WithQueryStoreReplicaHost(string primaryConnectionString, string replica)
    {
        var builder = new SqlConnectionStringBuilder(primaryConnectionString)
        {
            DataSource = ServerHostSetting.TcpDataSource(replica.Trim()),
            ApplicationIntent = ApplicationIntent.ReadOnly
        };
        return builder.ConnectionString;
    }

    /// <summary>
    /// Like <see cref="ResolveConnectionString"/> but targets <see cref="UtilityDatabase"/> when set.
    /// Used for locating community stored procedures (sp_IndexCleanup) installed in a non-default database.
    /// </summary>
    internal static string ResolveUtilityConnectionString(
        ServerConnection server,
        CredentialService credentialService,
        IProfileLookup? profileLookup)
    {
        var baseConnStr = ResolveConnectionString(server, credentialService, profileLookup);

        if (string.IsNullOrWhiteSpace(server.UtilityDatabase))
            return baseConnStr;

        var builder = new SqlConnectionStringBuilder(baseConnStr)
        {
            InitialCatalog = server.UtilityDatabase
        };
        return builder.ConnectionString;
    }

    /// <summary>
    /// Like <see cref="ResolveConnectionString"/> but targets an explicitly named database (#2407). Azure SQL Database has no
    /// cross-database execution, so a proc taking @database_name can only be handed its own database, which
    /// <see cref="ResolveUtilityConnectionString"/> (a per-server setting) does not guarantee.
    /// </summary>
    internal static string ResolveConnectionStringForDatabase(
        ServerConnection server,
        string databaseName,
        CredentialService credentialService,
        IProfileLookup? profileLookup)
    {
        var baseConnStr = ResolveConnectionString(server, credentialService, profileLookup);

        if (string.IsNullOrWhiteSpace(databaseName))
            return baseConnStr;

        var builder = new SqlConnectionStringBuilder(baseConnStr)
        {
            InitialCatalog = databaseName
        };
        return builder.ConnectionString;
    }

    /// <summary>
    /// Builds the connection string with the given credentials, for tests of the server-self shape.
    /// Production goes through <see cref="ResolveConnectionString"/>.
    /// </summary>
    internal string BuildConnectionString(string? username, string? password)
        => BuildConnectionString(new ResolvedAuth(AuthenticationType, username, password, AzureClientId, ManagedIdentityClientId));

    /// <summary>
    /// The encryption option a stored mode builds, shared with the Add Server window and <c>--add-server</c> (through <c>ServerEntryRules</c>).
    /// Fails closed: an unknown or blank mode (legacy or hand-edited servers.json) is Mandatory, never unencrypted.
    /// </summary>
    internal static SqlConnectionEncryptOption EncryptOptionFor(string? encryptMode) => encryptMode switch
    {
        "Optional" => SqlConnectionEncryptOption.Optional,
        "Strict" => SqlConnectionEncryptOption.Strict,
        _ => SqlConnectionEncryptOption.Mandatory
    };

    private string BuildConnectionString(ResolvedAuth auth)
    {
        var builder = new SqlConnectionStringBuilder
        {
            /* tcp: so SqlClient never falls back to a named pipe over SMB with this process's Windows credentials (#6352). */
            DataSource = ServerHostSetting.TcpDataSource(ServerName),
            InitialCatalog = string.IsNullOrWhiteSpace(DatabaseName) ? "master" : DatabaseName,
            ApplicationName = PerformanceMonitor.Common.MonitorApplicationNames.Lite,
            ConnectTimeout = 15,
            CommandTimeout = 60,
            TrustServerCertificate = TrustServerCertificate,
            MultipleActiveResultSets = true,
            ApplicationIntent = ReadOnlyIntent ? ApplicationIntent.ReadOnly : ApplicationIntent.ReadWrite,
            MultiSubnetFailover = MultiSubnetFailover
        };

        builder.Encrypt = EncryptOptionFor(EncryptMode);

        // The tuple is atomic: every auth field comes from the SAME source (profile or server).
        ApplyAuthentication(builder, auth.AuthType, auth.Username, auth.Password,
            auth.AzureClientId, auth.ManagedIdentityClientId);

        return builder.ConnectionString;
    }

    /// <summary>
    /// Applies the authentication keywords. Shared by <see cref="BuildConnectionString"/> and the Add/Edit dialog's Test
    /// Connection so they never diverge.
    /// </summary>
    /// <param name="builder">The builder to mutate.</param>
    /// <param name="authenticationType">One of the <see cref="AuthenticationTypes"/> constants.</param>
    /// <param name="username">SQL username, Entra UPN, or SP client id (by mode).</param>
    /// <param name="password">SQL password or SP client secret (by mode). Never logged.</param>
    /// <param name="azureClientId">SP client id fallback when <paramref name="username"/> is null.</param>
    /// <param name="managedIdentityClientId">User-assigned MI client id; blank = system-assigned.</param>
    internal static void ApplyAuthentication(
        SqlConnectionStringBuilder builder,
        string authenticationType,
        string? username,
        string? password,
        string? azureClientId,
        string? managedIdentityClientId)
    {
        if (authenticationType == AuthenticationTypes.Windows)
        {
            builder.IntegratedSecurity = true;
        }
        else if (authenticationType == AuthenticationTypes.SqlServer)
        {
            builder.IntegratedSecurity = false;
            builder.UserID = username ?? string.Empty;
            builder.Password = password ?? string.Empty;
        }
        else if (authenticationType == AuthenticationTypes.EntraMFA)
        {
            // Microsoft Entra MFA (Azure AD Interactive)
            builder.IntegratedSecurity = false;
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryInteractive;
            // Optionally set UserID (email/UPN)
            if (!string.IsNullOrWhiteSpace(username))
            {
                builder.UserID = username;
            }
        }
        else if (authenticationType == AuthenticationTypes.ServicePrincipal)
        {
            // Microsoft Entra service principal (non-interactive): client id + secret.
            builder.IntegratedSecurity = false;
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryServicePrincipal;
            builder.UserID = username ?? azureClientId ?? string.Empty;   // client/app id
            builder.Password = password ?? string.Empty;                  // client secret (from Credential Manager)
        }
        else if (authenticationType == AuthenticationTypes.ManagedIdentity)
        {
            // Azure managed identity (non-interactive): no secret.
            builder.IntegratedSecurity = false;
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryManagedIdentity;
            if (!string.IsNullOrWhiteSpace(managedIdentityClientId))
            {
                builder.UserID = managedIdentityClientId;   // user-assigned MI; omit for system-assigned
            }
        }
        else if (authenticationType == AuthenticationTypes.EntraDefaultCredential)
        {
            /* Microsoft Entra via whatever Azure credential the machine already has, and the one
               Entra mode that never reaches the Windows account broker (see
               AuthenticationTypes.EntraDefaultCredential for the two-legged proof).

               Three keywords are deliberately NOT set, and each omission is load-bearing:

               No Password, because there is nothing to hold one - the credential is established
               outside this app, by az login or the environment, and a password keyword here would be
               a secret the app stores for a mode that cannot use it.

               No UserID, which is the trap. It reads like the Entra MFA username hint beside it and
               is not: SqlClient forwards UserId on THIS path into DefaultAzureCredentialOptions as
               ManagedIdentityClientId, SharedTokenCacheUsername and WorkloadIdentityClientId at
               once (Extensions.Azure 7.0.2, :873-878). A UPN typed into that field would be handed
               to the managed-identity and workload-identity sources as a client id, which is not
               what it is, and would misconfigure two credential sources to no purpose.

               No IntegratedSecurity = true; it is set false explicitly to match the siblings, so a
               builder arriving pre-populated cannot leave integrated auth on beside an
               Authentication keyword. */
            builder.IntegratedSecurity = false;
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryDefault;
        }
        else if (authenticationType == AuthenticationTypes.EntraDeviceCode)
        {
            /* Microsoft Entra by device authorization grant: the user reads a code off a window and
               types it into a browser on whatever device they like (see
               AuthenticationTypes.EntraDeviceCode for why that is the mode that survives an
               elevated process).

               Three keywords are deliberately NOT set, and each omission is load-bearing:

               No Password. There is no secret on this path at either end - the app never holds one,
               and the credential the tenant checks is the user's own, presented to the tenant in a
               browser this process has no handle on.

               No UserID, and the reason is specific to this arm rather than borrowed from the one
               above. SqlClient does forward UserId here (GetFedAuthToken's arm for methods 2 and
               4-8 calls WithUserId), but the device-code request never reads it:
               AcquireTokenInteractiveDeviceFlowAsync consumes userId only inside its
               authenticationMethod == 4 branch, as WithLoginHint for the INTERACTIVE flow, and the
               device-code branch below it passes scopes and the callback alone (Extensions.Azure
               7.0.2, :668-689). All a UPN could still reach is TryAcquireTokenSilent's account
               match, which searches MSAL's in-memory cache - empty until this same process has
               already completed a device-code sign-in. So the field would look exactly like the
               Entra MFA username hint beside it while pre-filling nothing: the browser asks who you
               are regardless, and a typo would silently cost the one cache hit it could have bought.

               No IntegratedSecurity = true; it is set false explicitly to match the siblings, so a
               builder arriving pre-populated cannot leave integrated auth on beside an
               Authentication keyword.

               ConnectTimeout is deliberately NOT raised here either. The three minutes the user
               gets are the driver's own, from a CancellationTokenSource this connection string
               cannot reach, and a Connect Timeout overrun mid-sign-in is absorbed by
               AttemptRetryADAuthWithTimeoutError - the same path Entra MFA has always used. Raising
               it would buy nothing and would make an unreachable server hang for minutes in this
               mode alone. */
            builder.IntegratedSecurity = false;
            builder.Authentication = SqlAuthenticationMethod.ActiveDirectoryDeviceCodeFlow;
        }
    }

    /// <summary>
    /// Whether credentials are available for this server. With a profile it reflects the profile's stored secret
    /// (SP/SQL: the <c>profile_{id}</c> key, MI: true), and a dangling profile reports false. Otherwise it reflects the <c>this.Id</c> key.
    /// </summary>
    public static bool HasStoredCredentials(
        ServerConnection server,
        CredentialService credentialService,
        IProfileLookup? profileLookup)
    {
        if (!string.IsNullOrEmpty(server.CredentialProfileId))
        {
            var profile = profileLookup?.GetProfile(server.CredentialProfileId);
            if (profile == null)
            {
                // Dangling profile — no resolvable credential.
                return false;
            }
            // MI needs no secret; SQL/SP need the profile secret present.
            if (profile.AuthType == AuthenticationTypes.ManagedIdentity)
                return true;
            return credentialService.CredentialExists(ProfileManager.ProfileCredentialId(profile.Id));
        }

        // Zero-touch modes need no stored secret. EntraDefaultCredential's credential lives outside this app (az login,
        // the environment, a managed identity). EntraDeviceCode's does not exist until the user signs in through a browser.
        if (server.AuthenticationType == AuthenticationTypes.Windows ||
            server.AuthenticationType == AuthenticationTypes.EntraMFA ||
            server.AuthenticationType == AuthenticationTypes.ManagedIdentity ||
            server.AuthenticationType == AuthenticationTypes.EntraDefaultCredential ||
            server.AuthenticationType == AuthenticationTypes.EntraDeviceCode)
        {
            return true;
        }

        // SqlServer (password) and ServicePrincipal (client secret) require a stored credential.
        return ServerCredentialIds.Allows(server.Id, server.DisplayName) && credentialService.CredentialExists(server.Id);
    }
}

/// <summary>
/// #9761: reads <see cref="ServerConnection.LastConnected"/> so a JSON null (or the earliest date) means "never" and costs only that
/// field, where a refused null would reject the whole servers.json. "Never" is written as the earliest date so older builds and
/// non-nullable readers still load the file.
/// </summary>
internal sealed class LastConnectedJsonConverter : JsonConverter<DateTime?>
{
    /* Without this a null value is written as a JSON null and never reaches Write. */
    public override bool HandleNull => true;

    public override DateTime? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        if (reader.TokenType == JsonTokenType.Null)
        {
            return null;
        }

        var value = reader.GetDateTime();
        return value == DateTime.MinValue ? null : value;
    }

    public override void Write(Utf8JsonWriter writer, DateTime? value, JsonSerializerOptions options)
        => writer.WriteStringValue(value ?? DateTime.MinValue);
}
