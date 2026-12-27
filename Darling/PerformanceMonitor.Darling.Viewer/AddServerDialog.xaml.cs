/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Add / Edit server dialog: writes <c>config.config_monitored_servers</c> through <see cref="ViewerDataService"/> for the
/// service to collect. <b>Test Connection</b> queues a <c>test_connect</c> command the service runs, as it holds the network path.
/// <para>Auth (#3484): integrated, SQL, service principal and managed identity, with secrets sealed to
/// <see cref="ViewerPasswordKey"/>, never plaintext. A credential profile is resolved at write time. Interactive Entra modes have no
/// headless path and are blocked (<see cref="ServerStoreCredential"/>). Favorites stay viewer-local, filed under the server id so
/// they survive a host edit (#4768).</para>
/// <para>PostgreSQL (#3499) maps Encryption/Trust to sslmode and pins auth to SQL, enforced again at save.
/// The row shape matches <c>add_servers</c>.</para>
/// </summary>
public partial class AddServerDialog : Window
{
    private readonly ViewerDataService? _dataService;
    private readonly ViewerServerStore _serverStore;
    private readonly ViewerProfileStore _profileStore;

    /// <summary>The row being edited (null when adding); carries the existing DPAPI blob so a blank password on edit is kept.</summary>
    private readonly MonitoredServerRow? _existing;

    /// <summary>The identity of the row being edited; when the identity fields change, the old row is replaced.</summary>
    private readonly int? _originalServerId;

    private bool _testInFlight;

    /* True while the dialog, not the user, checked the Cloud SQL box, so a new server name clears it. */
    private bool _cloudSqlSetByDialog;

    /// <summary>The display name of the server that was saved (for the caller's status message), or null when cancelled.</summary>
    public string? SavedDisplayName { get; private set; }

    /// <summary>Add constructor. <paramref name="seedServerName"/>/<paramref name="seedDisplayName"/> prefill the
    /// address/name when "adopting" a server the sidebar shows but the store does not have yet.</summary>
    public AddServerDialog(
        ViewerDataService? dataService,
        ViewerServerStore serverStore,
        ViewerProfileStore profileStore,
        string? seedServerName = null,
        string? seedDisplayName = null)
    {
        InitializeComponent();
        AwsRoleNote.Text = AwsRoleSaveNote;
        AzureResourceIdNote.Text = AzureResourceIdSaveNote;
        GoogleResourceNameNote.Text = GoogleResourceNameSaveNote;
        _dataService = dataService;
        _serverStore = serverStore;
        _profileStore = profileStore;
        PopulateProfilePicker();
        ReadOccupant = row => _dataService!.GetMonitoredServerByAddressAsync(row.Host, row.Database, row.ReadOnlyIntent, row.IsPostgres, row.Port);
        WriteServer = WriteServerAsync;
        Closing += (_, e) => e.Cancel |= _writing;
        Closed += (_, _) => _closed = true;

        if (!string.IsNullOrWhiteSpace(seedServerName))
        {
            ServerNameBox.Text = seedServerName;
        }
        if (!string.IsNullOrWhiteSpace(seedDisplayName))
        {
            DisplayNameBox.Text = seedDisplayName;
        }

        ApplyReadOnlyGate();
    }

    /// <summary>Edit constructor — prefills from an existing store row.</summary>
    public AddServerDialog(
        ViewerDataService dataService,
        ViewerServerStore serverStore,
        ViewerProfileStore profileStore,
        MonitoredServerRow existing,
        bool isFavorite)
        : this(dataService, serverStore, profileStore)
    {
        ArgumentNullException.ThrowIfNull(existing);

        _existing = existing;
        _originalServerId = existing.ServerId;

        /* #3499: the engine radios REFLECT the row and are LOCKED on edit. The engine is part of what the
           server IS — every collect.* row under this server_id was collected as that engine — and #2158 made
           an edit keep its identity, so flipping the radio here would interleave two engines' histories under
           one id. Recognition goes through IsPostgres (the TargetEngine parse) rather than a token compare,
           because a darling.json-seeded row holds its raw spelling ("aurora-postgresql", "PostgreSQL", ...). */
        if (existing.IsPostgres)
        {
            PostgresEngineRadio.IsChecked = true;
            PortBox.Text = existing.Port > 0 ? existing.Port.ToString(CultureInfo.InvariantCulture) : "";

            PatroniUrlsBox.Text = existing.PatroniUrls ?? "";
        }

        /* #5452: the stored role, on either engine (#13242). The external ID is not read back: the box stays empty and the line under
           it says whether one is set. */
        AwsRoleBox.Text = existing.AwsRoleArn ?? "";
        AwsExternalIdState.Text = existing.AwsExternalIdSet ? AwsExternalIdSetNote : AwsExternalIdNoneNote;
        AzureResourceIdBox.Text = existing.AzureResourceId ?? "";
        GoogleResourceNameBox.Text = existing.GoogleResourceName ?? "";
        SqlServerEngineRadio.IsEnabled = false;
        PostgresEngineRadio.IsEnabled = false;
        SqlServerEngineRadio.ToolTip = EngineLockedOnEditTooltip;
        PostgresEngineRadio.ToolTip = EngineLockedOnEditTooltip;
        ApplyEngineTitle(existing.IsPostgres);

        ServerNameBox.Text = existing.Host;
        DisplayNameBox.Text = existing.Name;
        DatabaseNameBox.Text = existing.Database ?? "";
        EnabledCheckBox.IsChecked = existing.IsEnabled;
        TrustCertCheckBox.IsChecked = existing.TrustServerCertificate;
        ReadOnlyIntentCheckBox.IsChecked = existing.ReadOnlyIntent;
        MultiSubnetFailoverCheckBox.IsChecked = existing.MultiSubnetFailover;
        QueryStoreReplicaBox.Text = existing.QueryStoreReplica ?? "";
        MonthlyCostBox.Text = existing.MonthlyCostUsd.ToString(CultureInfo.InvariantCulture);
        /* #1236: prefill the per-server delivery override (null = "Use global setting"). */
        AlertDeliveryOverrideBox.SelectedIndex = existing.AlertDeliveryModeOverride switch
        {
            AlertNotificationMode.Summary => 1,
            AlertNotificationMode.PerEvent => 2,
            _ => 0
        };
        /* #6771: prefill the per-server plan-capture choice (null = "Use the service setting"). */
        CapturePlansBox.SelectedItem = CapturePlansBox.Items.OfType<ComboBoxItem>()
            .FirstOrDefault(item => string.Equals(item.Tag as string, CapturePlansTagOf(existing.CapturePlans), StringComparison.Ordinal))
            ?? CapturePlansBox.Items[0];
        FavoriteCheckBox.IsChecked = isFavorite;

        EncryptModeComboBox.SelectedIndex = EncryptBoxIndexFor(existing.EncryptMode);

        if (string.Equals(existing.Auth, ServerStoreCredential.Sql, StringComparison.OrdinalIgnoreCase))
        {
            SqlAuthRadio.IsChecked = true;
            UsernameBox.Text = existing.Username ?? "";
            /* The password box starts blank on an edit (#5240): a blank box keeps the stored blob, and a typed one
               replaces it. Pre-filling the decrypted password would make a change to how the server is reached send the stored
               password to the new address, as if it had been typed; with the box blank, the save and the connection
               test ask for the password again when how the server is reached changes (see TryResolveCredential). */
            StatusText.Text = KeepStoredSecretHint("password");
        }
        else if (string.Equals(existing.Auth, ServerStoreCredential.ServicePrincipal, StringComparison.OrdinalIgnoreCase))
        {
            /* #3484: prefill a service principal's client id; the secret box starts blank like the SQL password's
               (#5240): blank keeps the stored blob unless how the server is reached changes. */
            ServicePrincipalAuthRadio.IsChecked = true;
            AzureClientIdBox.Text = existing.Username ?? "";
            StatusText.Text = KeepStoredSecretHint("client secret");
        }
        else if (string.Equals(existing.Auth, ServerStoreCredential.ManagedIdentity, StringComparison.OrdinalIgnoreCase))
        {
            /* #3484: managed identity carries no secret — just the optional user-assigned client id. */
            ManagedIdentityAuthRadio.IsChecked = true;
            ManagedIdentityClientIdBox.Text = existing.Username ?? "";
        }
        else
        {
            WindowsAuthRadio.IsChecked = true;
        }
    }

    /// <summary>Disables the write actions on a read-only connection (or when disconnected), with a clear note.</summary>
    private void ApplyReadOnlyGate()
    {
        if (_dataService is null)
        {
            SaveButton.IsEnabled = false;
            TestConnectionButton.IsEnabled = false;
            StatusText.Text = "Not connected to a Darling store: server changes are unavailable.";
        }
        else if (_dataService.IsReadOnly)
        {
            SaveButton.IsEnabled = false;
            /* Test Connection enqueues a command (a config write), so a read-only seat can't run it either. */
            TestConnectionButton.IsEnabled = false;
            StatusText.Text = "This viewer is connected read-only, so servers can't be added or changed. " +
                ViewerReadOnlyException.HowToConnectAsAdmin;
        }
    }

    private void PopulateProfilePicker()
    {
        var profiles = _profileStore.GetAll();
        ProfileComboBox.ItemsSource = profiles;
        if (profiles.Count == 0)
        {
            UseProfileRadio.IsEnabled = false;
            NoProfilesNote.Visibility = Visibility.Visible;
        }
    }

    /// <summary>
    /// Toggles between the inline per-server auth UI and the credential-profile picker. When a profile is
    /// chosen the inline auth radios + all per-mode credential panels are hidden.
    /// </summary>
    private void CredentialSource_Changed(object sender, RoutedEventArgs e)
    {
        if (ProfilePickerPanel is null || InlineAuthRadios is null)
        {
            return;
        }

        var useProfile = UseProfileRadio.IsChecked == true;

        ProfilePickerPanel.Visibility = useProfile ? Visibility.Visible : Visibility.Collapsed;
        InlineAuthRadios.Visibility = useProfile ? Visibility.Collapsed : Visibility.Visible;

        if (useProfile)
        {
            if (SqlCredentialsPanel is not null) SqlCredentialsPanel.Visibility = Visibility.Collapsed;
            if (ServicePrincipalPanel is not null) ServicePrincipalPanel.Visibility = Visibility.Collapsed;
            if (ManagedIdentityPanel is not null) ManagedIdentityPanel.Visibility = Visibility.Collapsed;
        }
        else
        {
            AuthMode_Changed(sender, e);
        }
    }

    private void AuthMode_Changed(object sender, RoutedEventArgs e)
    {
        if (SqlCredentialsPanel is null || ServicePrincipalPanel is null || ManagedIdentityPanel is null)
        {
            return;
        }

        SqlCredentialsPanel.Visibility = SqlAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
        ServicePrincipalPanel.Visibility = ServicePrincipalAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
        ManagedIdentityPanel.Visibility = ManagedIdentityAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;

        /* Only the INTERACTIVE Entra mode is unsupported now (#3484): warn as soon as it is picked, since
           Save/Test will block. Service principal and managed identity are supported and do not warn.
           (A profile-backed interactive identity is caught at resolve time.) */
        if (EntraMfaAuthRadio.IsChecked == true)
        {
            StatusText.Text = ServerStoreCredential.UnsupportedAuthMessage;
        }
        else if (StatusText.Text == ServerStoreCredential.UnsupportedAuthMessage)
        {
            StatusText.Text = "";
        }
    }

    /// <summary>
    /// #3499: swaps the engine-specific parts by toggling Visibility only, so hidden checkboxes keep an edited row's stored values.
    /// The PostgreSQL arm hides the refused auth modes and force-checks SQL auth. A credential profile resolving to a non-SQL mode is
    /// refused at build time (#3486).
    /// </summary>
    private void EngineMode_Changed(object sender, RoutedEventArgs e)
    {
        /* XAML parse order: this fires for the default-checked SQL Server radio while the later-declared
           panels are still null. The XAML defaults already ARE the SQL Server arm, so returning is correct. */
        if (PostgresOptionsPanel is null || InlineAuthRadios is null ||
            ReadOnlyIntentCheckBox is null || MultiSubnetFailoverCheckBox is null || QueryStoreReplicaPanel is null)
        {
            return;
        }

        var postgres = PostgresEngineRadio.IsChecked == true;

        PostgresOptionsPanel.Visibility = postgres ? Visibility.Visible : Visibility.Collapsed;

        /* SQL-Server-only connection options: ApplicationIntent and MultiSubnetFailover are AG-listener/FCI
           concepts the PostgreSQL connection builder never reads. Hidden, not unchecked — see the summary. */
        ReadOnlyIntentCheckBox.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        MultiSubnetFailoverCheckBox.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        QueryStoreReplicaPanel.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible; /* #6254: Query Store is a SQL Server feature */

        WindowsAuthRadio.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        EntraMfaAuthRadio.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        ServicePrincipalAuthRadio.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        ManagedIdentityAuthRadio.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;

        /* PostgreSQL has exactly one inline auth mode — username/password — so hide the SQL-auth radio too
           rather than leave a lone radio mislabeled "SQL Server Authentication" on a PG target. Its
           username/password panel keeps showing regardless: UpdateAuthPanels keys the SqlCredentialsPanel on
           SqlAuthRadio.IsChecked, not its Visibility, and the force-check below keeps it checked. Force-checking
           also means a hidden radio can never be the CHECKED one — a checked-but-invisible Windows radio would
           build an integrated-auth PG row the save gate then refuses, an error the operator was given no control
           to avoid. Going back to SQL Server restores the radio and leaves SQL auth checked: it is a valid SQL
           Server mode, and un-picking a choice the operator made is worse. */
        SqlAuthRadio.Visibility = postgres ? Visibility.Collapsed : Visibility.Visible;
        if (postgres && SqlAuthRadio.IsChecked != true)
        {
            SqlAuthRadio.IsChecked = true;
        }

        ApplyEngineTitle(postgres);
    }

    /// <summary>The window title + header for the current engine and Add/Edit mode. On the SQL Server arm the
    /// strings are byte-identical to the pre-#3499 dialog — that is the regression pin, not a coincidence.</summary>
    private void ApplyEngineTitle(bool postgres)
    {
        var noun = postgres ? "PostgreSQL Server" : "SQL Server";
        var verb = _existing is null ? "Add" : "Edit";
        Title = $"{verb} {noun}";
        HeaderText.Text = $"{verb} {noun} Connection";
    }

    /// <summary>The engine radios are disabled on edit; the tooltip says why, so the lock reads as a rule
    /// rather than a bug (#3499).</summary>
    private const string EngineLockedOnEditTooltip =
        "The engine is part of what this server IS (its collected history is keyed to it), so an edit can't " +
        "change it. To move a host between engines, add it as a new server and remove this one.";

    /// <summary>
    /// The #3499 backstop on the save/test path: the backend refuses every non-SQL auth mode for a PostgreSQL target (the
    /// same rule in DarlingConfig.Validate and the MCP add_servers validation), so the dialog refuses it too rather than
    /// writing a row the service fails on every sweep. A credential PROFILE resolving to integrated / service principal /
    /// managed identity is the live route here, since the hidden radios block the inline modes.
    /// </summary>
    internal const string PostgresRequiresSqlAuthMessage =
        "A PostgreSQL target requires username/password (SQL) authentication: integrated/Kerberos and the " +
        "Microsoft Entra modes are not supported for PostgreSQL targets, matching what the service accepts. " +
        "Enter a username and password, or pick a credential profile that carries one.";

    /// <summary>
    /// Parses the PostgreSQL port box (#3499): blank (or an explicit 0) is 0, the driver's default (5432), the same
    /// omitted-means-default contract as the MCP add_servers tool's <c>port</c> field, so the same target gets the same
    /// identity from either door. Otherwise an integer in [1, 65535], range-checked here rather than failing inside Npgsql.
    /// Pure, pinned by Darling.Tests.
    /// </summary>
    internal static (int Port, string? Error) ParsePortText(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return (0, null);
        }

        if (!int.TryParse(text.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var port))
        {
            return (0, "Port must be a number: leave it blank for the default (5432).");
        }

        if (port is not 0 && port is < 1 or > 65535)
        {
            return (0, $"Port must be between 1 and 65535 (got {port}), or blank for the default (5432).");
        }

        return (port, null);
    }

    /// <summary>
    /// Parses the monthly cost box (#7197): blank is 0, the unset value every FinOps read treats as "no cost". Otherwise a
    /// plain decimal number, zero or more, in invariant form. No thousands separator is accepted, so "120,50" is refused
    /// instead of stored as 12050, and "abc", "-5" and "$120" give a message instead of silently erasing a stored cost, the
    /// same refusal edit_server makes. Pure, pinned by Darling.Tests.
    /// </summary>
    internal static (decimal Cost, string? Error) ParseMonthlyCostText(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return (0m, null);
        }

        if (!decimal.TryParse(
                text,
                NumberStyles.AllowDecimalPoint | NumberStyles.AllowLeadingSign | NumberStyles.AllowLeadingWhite | NumberStyles.AllowTrailingWhite,
                CultureInfo.InvariantCulture,
                out var cost)
            || cost < 0)
        {
            return (0m, "Monthly cost must be a number, zero or more, written like 120 or 120.50. Leave it blank for no cost.");
        }

        return (cost, null);
    }

    /// <summary>The Encryption box position of a stored mode, read as the service reads it: any case, and an unknown or blank word is Mandatory.</summary>
    internal static int EncryptBoxIndexFor(string? encryptMode) => encryptMode?.Trim().ToUpperInvariant() switch
    {
        "OPTIONAL" => 0,
        "STRICT" => 2,
        _ => 1
    };

    /// <summary>The mode to save. An edit that leaves the box where the stored word put it keeps that word (#13516).</summary>
    private string GetSelectedEncryptMode()
    {
        var index = EncryptModeComboBox.SelectedIndex;
        if (_existing is not null && index == EncryptBoxIndexFor(_existing.EncryptMode))
        {
            return _existing.EncryptMode;
        }

        return index switch
        {
            1 => "Mandatory",
            2 => "Strict",
            _ => "Optional"
        };
    }

    private static string KeepStoredSecretHint(string what) =>
        $"Leave the {what} blank to keep the stored one. If you change how the server is reached (address, database, login or encryption settings), enter it again.";

    /// <summary>True on an edit when the form's connection settings differ from the stored row's by the rule the web and MCP
    /// edit use (<see cref="ServerConnectionIdentity.Differ"/>). A port the box cannot parse counts as unchanged here, because
    /// the form's own port check reports it. The authentication and username are the ones the credential being resolved carries.</summary>
    private bool ReachMovedFromForm(string auth, string? username)
    {
        if (_existing is null)
        {
            return false;
        }

        var port = _existing.Port;
        if (PostgresEngineRadio.IsChecked == true && ParsePortText(PortBox.Text) is (var parsed, null))
        {
            port = parsed;
        }

        var database = string.IsNullOrWhiteSpace(DatabaseNameBox.Text) ? null : DatabaseNameBox.Text.Trim();
        var form = ServerConnectionIdentity.FromStoredColumns(
            ServerNameBox.Text.Trim(), port, _existing.Engine, database, ReadOnlyIntentCheckBox.IsChecked == true, auth, username,
            GetSelectedEncryptMode(), TrustCertCheckBox.IsChecked == true, MultiSubnetFailoverCheckBox.IsChecked == true, FormQueryStoreReplica());
        var stored = ViewerPasswordSealer.IdentityOf(_existing);
        return ServerConnectionIdentity.Differ(form, stored);
    }

    /// <summary>The Query Store replica the form holds, in the form it is stored and bound (#6254): trimmed, null when blank or
    /// when the target is PostgreSQL (the box is hidden there, and a hidden value must not ride along).</summary>
    private string? FormQueryStoreReplica() =>
        PostgresEngineRadio.IsChecked == true ? null : QueryStoreReplicaSetting.Normalize(QueryStoreReplicaBox.Text);

    /// <summary>
    /// Resolves the chosen credential source into the store's (auth, username, encrypted blob), or a user-facing error.
    /// Shared by Save and Test Connection so both apply the same rules, including blocking the Entra modes the service can't
    /// honor and keeping an existing blob when the password box is left blank on edit.
    /// </summary>
    private bool TryResolveCredential(out string auth, out string? username, out string? encryptedPassword, out string? secret, out string? error)
    {
        auth = ServerStoreCredential.Integrated;
        username = null;
        encryptedPassword = null;
        secret = null;
        error = null;

        if (UseProfileRadio.IsChecked == true)
        {
            if (ProfileComboBox.SelectedItem is not ViewerCredentialProfile profile)
            {
                error = "Select a credential profile, or choose \"Configure credentials on this server\".";
                return false;
            }

            var mapped = ServerStoreCredential.MapAuth(profile.AuthType);
            if (mapped is null)
            {
                error = ServerStoreCredential.UnsupportedAuthMessage;
                return false;
            }

            auth = mapped;

            /* A managed-identity profile carries no secret (#3485 review): take its optional user-assigned
               client id from ManagedIdentityClientId (a profile's Username is populated for SQL only, never
               for MI — reading it here would silently downgrade a user-assigned identity to system-assigned)
               and write no blob. Integrated profiles fall here too and carry neither, so username stays null.
               Demanding a secret would make an MI profile unusable — one is never stored, so the secret check
               below could never pass. */
            if (!ServerStoreCredential.RequiresSecret(profile.AuthType))
            {
                username = string.IsNullOrWhiteSpace(profile.ManagedIdentityClientId) ? null : profile.ManagedIdentityClientId;
                return true;
            }

            /* Secret-bearing profiles (SQL, service principal): resolve the concrete secret and write it onto
               the row — the store keeps concrete creds; profiles are a viewer authoring convenience the store
               needs no table for. */
            var profileSecret = _profileStore.GetSecret(profile.Id);
            if (profileSecret is null || string.IsNullOrEmpty(profileSecret.Value.Password))
            {
                error = $"The credential profile '{profile.Name}' has no stored secret on this machine. Re-enter it under Credential Profiles.";
                return false;
            }

            username = string.IsNullOrWhiteSpace(profileSecret.Value.Username) ? profile.Username : profileSecret.Value.Username;
            secret = profileSecret.Value.Password;
            return true;
        }

        if (WindowsAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.Integrated;
            return true;
        }

        if (SqlAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.Sql;
            username = UsernameBox.Text.Trim();
            if (string.IsNullOrEmpty(username))
            {
                error = "Username is required for SQL Server authentication.";
                return false;
            }

            var typed = PasswordBox.Password;
            if (!string.IsNullOrEmpty(typed))
            {
                secret = typed;
                return true;
            }

            /* Blank password on edit → keep the existing stored blob (Lite's "blank means leave it") — but ONLY
               when the row was ALREADY SQL auth, so switching INTO SQL from another secret-bearing mode (service
               principal) cannot silently reuse that mode's secret as a SQL password (#3485 review). */
            if (_existing is not null
                && string.Equals(_existing.Auth, ServerStoreCredential.Sql, StringComparison.OrdinalIgnoreCase)
                && !string.IsNullOrEmpty(_existing.EncryptedPassword))
            {
                /* #5240: the stored password is never reused for a different address. Any change to how the server is reached needs it
                   typed again, here for the save and the connection test alike (the data layer refuses it too). */
                if (ReachMovedFromForm(auth, username))
                {
                    error = ViewerDataService.EditPasswordNeededText;
                    return false;
                }

                encryptedPassword = _existing.EncryptedPassword;
                return true;
            }

            error = "Password is required for SQL Server authentication.";
            return false;
        }

        if (ServicePrincipalAuthRadio.IsChecked == true)
        {
            /* #3484: Entra service principal — the application/client id in username, the client secret in the
               DPAPI blob (same shape as a SQL password), so the resolve mirrors SQL auth exactly. The tenant is
               auto-discovered from the target by the driver, so AzureTenantIdBox is reference-only, not stored. */
            auth = ServerStoreCredential.ServicePrincipal;
            username = AzureClientIdBox.Text.Trim();
            if (string.IsNullOrEmpty(username))
            {
                error = "Client (Application) ID is required for service principal authentication.";
                return false;
            }

            var typedSecret = AzureClientSecretBox.Password;
            if (!string.IsNullOrEmpty(typedSecret))
            {
                secret = typedSecret;
                return true;
            }

            /* Blank secret on edit keeps the existing blob — but ONLY when the row was ALREADY a service
               principal, so switching INTO SP from SQL cannot silently reuse the old SQL password as the client
               secret (#3485 review). */
            if (_existing is not null
                && string.Equals(_existing.Auth, ServerStoreCredential.ServicePrincipal, StringComparison.OrdinalIgnoreCase)
                && !string.IsNullOrEmpty(_existing.EncryptedPassword))
            {
                /* #5240: the stored password is never reused for a different address. Any change to how the server is reached needs it
                   typed again, here for the save and the connection test alike (the data layer refuses it too). */
                if (ReachMovedFromForm(auth, username))
                {
                    error = ViewerDataService.EditPasswordNeededText;
                    return false;
                }

                encryptedPassword = _existing.EncryptedPassword;
                return true;
            }

            error = "Client secret is required for service principal authentication.";
            return false;
        }

        if (ManagedIdentityAuthRadio.IsChecked == true)
        {
            /* #3484: managed identity is secret-less. A user-assigned identity names its client id in username;
               a system-assigned identity leaves it blank. No password blob is written. */
            auth = ServerStoreCredential.ManagedIdentity;
            var miClientId = ManagedIdentityClientIdBox.Text.Trim();
            username = string.IsNullOrEmpty(miClientId) ? null : miClientId;
            return true;
        }

        /* EntraMFA (and any other interactive Entra mode) — the headless service has no interactive connect path. */
        error = ServerStoreCredential.UnsupportedAuthMessage;
        return false;
    }

    /// <summary>What the dialog says under the external ID box when one is stored: the same wording as the web form.</summary>
    internal const string AwsExternalIdSetNote = "An external ID is set. Leave the box blank to keep it, type a new one to replace it, or tick Clear external ID.";

    /// <summary>What the dialog says under the external ID box when none is stored.</summary>
    internal const string AwsExternalIdNoneNote = "No external ID is set.";

    /// <summary>The sentence when the box holds a new external ID and Clear external ID is ticked.</summary>
    internal const string AwsExternalIdTypedAndClearedMessage = "Type a new external ID or tick Clear external ID, not both.";

    /// <summary>What the dialog says about the AWS role, beside its boxes (#5452). The service runs a stored role only
    /// when it is allowed, so a save here is not the last step.</summary>
    internal const string AwsRoleSaveNote =
        "The service uses this AWS role only if it is listed in allowedAwsRoles in darling.json, or a server in "
        + "darling.json uses it. A role saved here does not take effect until then.";

    /// <summary>What the dialog says about the Azure resource id, beside its box (#12299). The service reads Azure only for an
    /// allowed subscription, so a save here is not the last step.</summary>
    internal const string AzureResourceIdSaveNote =
        "The service reads Azure metrics for this server only if the id's subscription is listed in azureMonitor.allowedAzureSubscriptions "
        + "in darling.json, or a server in darling.json names the id. An id saved here does not take effect until then.";

    /// <summary>
    /// Turns the Azure resource id box into the value to store, or a sentence for the status line (#12299): blank is "not
    /// set", and an id goes through the shared check (<see cref="AzureResourceSettings.Validate"/>). The subscription list
    /// lives in darling.json, which this seat cannot read, so the service holds that check.
    /// </summary>
    internal static (string? ResourceId, string? Error) ResolveAzureResourceId(string? text, bool isPostgres, string? host)
    {
        var resourceId = AzureResourceSettings.Normalize(text);
        var error = AzureResourceSettings.Validate(resourceId, isPostgres, host);
        return error is null ? (resourceId, null) : (null, error);
    }

    /// <summary>What the dialog says about the Google resource name, beside its box (#13213). The longer text is the box's tooltip.</summary>
    internal const string GoogleResourceNameSaveNote = "Used only if its project is listed in googleCloud.allowedProjects in darling.json.";

    /// <summary>The Google resource name box as the value to store, or a sentence for the status line (#13213): blank is "not set".
    /// The project list lives in darling.json, which this seat cannot read, so the service holds that check.</summary>
    internal static (string? ResourceName, string? Error) ResolveGoogleResourceName(string? text, bool isPostgres)
    {
        var resourceName = GoogleResourceSettings.Normalize(text);
        var error = GoogleResourceSettings.Validate(resourceName, isPostgres);
        return error is null ? (resourceName, null) : (null, error);
    }

    /// <summary>The Patroni addresses box as the value to store, or a sentence for the status line (#12875): blank is "not set".</summary>
    internal static (string? Urls, string? Error) ResolvePatroniUrls(string? text, bool isPostgres)
    {
        var urls = PatroniUrlsSetting.Normalize(text);
        var error = PatroniUrlsSetting.Validate(urls, isPostgres);
        return error is null ? (urls, null) : (null, error);
    }

    /// <summary>
    /// The two AWS boxes as values to store, or a status-line sentence (#5452). Blank is "not set", and on edit a blank role clears it.
    /// The external ID is never read back, so it counts as sent only when typed or <paramref name="clearExternalId"/> is ticked, not
    /// both. Changing the role with a stored ID needs the ID changed or cleared too, as the store's trigger refuses it otherwise.
    /// </summary>
    internal static (string? Role, string? ExternalId, bool ExternalIdSent, string? Error) ResolveAwsRole(
        string? roleText, string? externalIdText, bool clearExternalId, string? storedRole, bool storedExternalIdSet)
    {
        var role = AwsRoleSettings.Normalize(roleText);
        var externalId = AwsRoleSettings.Normalize(externalIdText);

        if (clearExternalId && externalId is not null)
        {
            return (null, null, false, AwsExternalIdTypedAndClearedMessage);
        }

        var pairError = AwsRoleSettings.ValidatePair(role, externalId);
        if (pairError is not null)
        {
            return (null, null, false, pairError);
        }

        var externalIdSent = clearExternalId || externalId is not null;
        if (AwsRoleSettings.RoleChangeNeedsExternalId(storedRole, role, storedExternalIdSet, externalIdSent))
        {
            return (null, null, false, AwsRoleSettings.RoleChangeNeedsExternalIdMessage);
        }

        return (role, externalId, externalIdSent, null);
    }

    /// <summary>Reads the form into a fresh store row (server_id derived from identity), or a user-facing error.</summary>
    internal MonitoredServerRow? BuildRowFromForm(out string? error, out string? secret)
    {
        error = null;
        secret = null;

        var host = ServerNameBox.Text.Trim();
        if (string.IsNullOrEmpty(host))
        {
            error = "Server name is required.";
            return null;
        }

        var isPostgres = PostgresEngineRadio.IsChecked == true;

        /* #6352: a SQL Server host SqlClient would read as a named pipe or an admin connection is refused before the row is
           built, so Test and Save both stop here. An edit that keeps its host is not held to it; the same rule the
           data service's upsert applies under its transaction. */
        /* #12824: a PostgreSQL row is held to the no-comma rule by the same method. */
        var hostEngine = _existing?.Engine ?? (isPostgres ? MonitoredServerRow.EnginePostgres : MonitoredServerRow.EngineSqlServer);
        if (ViewerDataService.HostRefusal(new MonitoredServerRow { Host = host, Engine = hostEngine }, _existing?.Host, _existing?.Engine) is { } hostRefusal)
        {
            error = hostRefusal;
            return null;
        }

        /* #6254: the replica is a host the service connects to with its own credentials; a protocol prefix or a path is refused here
           and again where the row is written (ViewerDataService), so no other caller can store one. */
        if (!isPostgres && QueryStoreReplicaSetting.Refusal(QueryStoreReplicaBox.Text) is { } replicaRefusal)
        {
            error = replicaRefusal;
            return null;
        }

        /* #3499: the engine string. An EDIT carries the row's stored spelling VERBATIM — the radios are
           locked, and rewriting "aurora-postgresql" to "postgres" would be the dialog silently re-spelling a
           value it did not author (harmless to TargetEngine, but an edit must not mangle what it was not asked
           to change). An Add writes the canonical token the radio names — the same value add_servers stores. */
        var engine = _existing?.Engine
            ?? (isPostgres ? MonitoredServerRow.EnginePostgres : MonitoredServerRow.EngineSqlServer);

        /* Port is PostgreSQL-only (a SQL Server target carries its port in the host string), so only the PG
           arm reads the box; the SQL Server arm PRESERVES a stored value rather than zeroing it — only ever
           non-zero for a row onboarded elsewhere, and an edit must not mangle it. */
        var port = _existing?.Port ?? 0;
        if (isPostgres)
        {
            var (parsedPort, portError) = ParsePortText(PortBox.Text);
            if (portError is not null)
            {
                error = portError;
                return null;
            }

            port = parsedPort;
        }

        if (!TryResolveCredential(out var auth, out var username, out var encryptedPassword, out secret, out var credError))
        {
            error = credError;
            return null;
        }

        /* The #3499 belt: the hidden radios keep the inline modes honest, so the live route here is a
           credential profile resolving to a mode the PostgreSQL connect path refuses. Same rule, same place
           in the flow, as the backend's own validation — the two onboarding paths cannot disagree. */
        if (isPostgres && !string.Equals(auth, ServerStoreCredential.Sql, StringComparison.OrdinalIgnoreCase))
        {
            error = PostgresRequiresSqlAuthMessage;
            return null;
        }

        /* #5452, #13242: the AWS role of a target on Amazon RDS or Aurora, of either engine. */
        var (awsRole, awsExternalId, awsExternalIdSent, awsError) = ResolveAwsRole(
            AwsRoleBox.Text, AwsExternalIdBox.Password, AwsClearExternalIdBox.IsChecked == true, _existing?.AwsRoleArn, _existing?.AwsExternalIdSet == true);
        awsError ??= awsRole is null ? null : AwsRoleSettings.ValidateTarget(isPostgres, host,
            /* What the last connect found holds for the same host only, and a stored role does not block another edit. */
            string.Equals(host, _existing?.Host, StringComparison.OrdinalIgnoreCase) && awsRole != _existing?.AwsRoleArn ? _existing?.IsAwsRds : null);
        if (awsError is not null)
        {
            error = awsError;
            return null;
        }

        var (azureResourceId, azureError) = ResolveAzureResourceId(AzureResourceIdBox.Text, isPostgres, host);
        if (azureError is not null)
        {
            error = azureError;
            return null;
        }

        var (googleResourceName, googleError) = ResolveGoogleResourceName(GoogleResourceNameBox.Text, isPostgres);
        if (googleError is not null)
        {
            error = googleError;
            return null;
        }

        /* #12875: PostgreSQL only; a SQL Server row keeps whatever it already holds. */
        var patroniUrls = _existing?.PatroniUrls;
        if (isPostgres)
        {
            var (urls, patroniError) = ResolvePatroniUrls(PatroniUrlsBox.Text, isPostgres);
            if (patroniError is not null)
            {
                error = patroniError;
                return null;
            }

            patroniUrls = urls;
        }

        var displayName = DisplayNameBox.Text.Trim();
        if (string.IsNullOrEmpty(displayName))
        {
            displayName = host;
        }

        var database = string.IsNullOrWhiteSpace(DatabaseNameBox.Text) ? null : DatabaseNameBox.Text.Trim();
        var readOnlyIntent = ReadOnlyIntentCheckBox.IsChecked == true;

        /* #9787: the four text fields hold no control character, the same rule as the web and MCP writers and the upsert. */
        if (ServerFieldText.FirstRefusal(displayName, host, database, username) is { } fieldRefusal)
        {
            error = fieldRefusal;
            return null;
        }

        var (monthlyCost, costError) = ParseMonthlyCostText(MonthlyCostBox.Text);
        if (costError is not null)
        {
            error = costError;
            return null;
        }

        return new MonitoredServerRow
        {
            /* #2158: an EDIT keeps the row's identity; only an Add derives one. Changing a server's address
               does not make it a different server — it is the same monitored instance — and every collect.*
               row is keyed by this id, so re-deriving it abandons the whole of that server's history. The old
               shape wrote a row under the new hash and deleted the old one, which left the REGISTRY tidy and
               the history orphaned with nothing pointing at it: the failure looked like a server that had
               never been monitored. Derivation now runs only where there is no history to lose. #3499 feeds
               engine and port into the derivation — the #2218 identity, and what makes a dialog-added
               PostgreSQL target derive the SAME id add_servers would; both are inert on the SQL Server arm,
               so every SQL Server Add derives the byte-identical id it always did. */
            ServerId = _originalServerId ?? ViewerDataService.ComputeServerId(host, database, readOnlyIntent, engine, port),
            ModifiedAt = _existing?.ModifiedAt,
            Name = displayName,
            Host = host,
            Database = database,
            Engine = engine,
            Port = port,
            AwsRoleArn = awsRole,
            AwsExternalId = awsExternalId,
            AwsExternalIdSent = awsExternalIdSent,
            AzureResourceId = azureResourceId,
            GoogleResourceName = googleResourceName,
            PatroniUrls = patroniUrls,
            Auth = auth,
            Username = username,
            EncryptedPassword = encryptedPassword,
            EncryptMode = GetSelectedEncryptMode(),
            TrustServerCertificate = TrustCertCheckBox.IsChecked == true,
            ReadOnlyIntent = readOnlyIntent,
            MultiSubnetFailover = MultiSubnetFailoverCheckBox.IsChecked == true,
            QueryStoreReplica = FormQueryStoreReplica(),
            /* Preserve the excluded-databases (edited via the dedicated dialog), not lost on a plain save. */
            ExcludedDatabases = _existing?.ExcludedDatabases ?? new System.Collections.Generic.List<string>(),
            MonthlyCostUsd = monthlyCost,
            CapturePlans = CapturePlansOfTag((CapturePlansBox.SelectedItem as ComboBoxItem)?.Tag as string),
            AlertDeliveryModeOverride = GetSelectedDeliveryOverride(),
            IsEnabled = EnabledCheckBox.IsChecked == true,
        };
    }

    /// <summary>The password is sealed once for the form's settings: the test and the save that follows it store the same text.</summary>
    private readonly ViewerSealCache _sealCache = new();

    /// <summary>
    /// Reads the form into a store row and seals a newly entered password (#5366) to the service's published key. A kept
    /// password (a blank box on edit) stays as stored. The error is a sentence for the status line and never carries a password.
    /// </summary>
    private async Task<(MonitoredServerRow? Row, string? Error)> BuildSealedRowFromFormAsync()
    {
        var row = BuildRowFromForm(out var error, out var secret);
        if (row is null || secret is null)
        {
            return (row, error);
        }

        if (_dataService is null)
        {
            return (null, ViewerPasswordKey.NoKeyText);
        }

        var key = await ViewerPasswordKey.GetSealKeyAsync(_dataService, this);
        if (key.Sealer is null)
        {
            return (null, key.Refusal);
        }

        if (key.Notice is not null)
        {
            StatusText.Text = key.Notice;
        }

        try
        {
            row.EncryptedPassword = _sealCache.GetOrSeal(key.Sealer, secret, row);
        }
        catch (ViewerPasswordRefusedException ex)
        {
            return (null, ex.Message);
        }

        return (row, null);
    }

    /// <summary>The per-server delivery override the combo encodes: index 0 = inherit the global (null),
    /// 1 = force Summary, 2 = force Per-event (#1236).</summary>
    private AlertNotificationMode? GetSelectedDeliveryOverride() => AlertDeliveryOverrideBox.SelectedIndex switch
    {
        1 => AlertNotificationMode.Summary,
        2 => AlertNotificationMode.PerEvent,
        _ => null
    };

    /// <summary>#6771: the Tag of the "Capture plans" combo item for a stored value: "service" = use the service setting (null), "on" = true, "off" = false.
    /// Mapped by Tag, not by position, so reordering the items in the XAML cannot swap On and Off.</summary>
    internal static string CapturePlansTagOf(bool? capturePlans) => capturePlans switch
    {
        true => "on",
        false => "off",
        _ => "service"
    };

    /// <summary>#6771: the stored value for a "Capture plans" combo item Tag (the inverse of <see cref="CapturePlansTagOf"/>).</summary>
    internal static bool? CapturePlansOfTag(string? tag) => tag switch
    {
        "on" => true,
        "off" => false,
        _ => null
    };

    /// <summary>What the Add dialog says when the address is taken by a server that is already monitored.</summary>
    private const string AlreadyMonitoredMessage =
        "A server with this address (and database / read-only intent) is already monitored. Edit it from Manage Servers instead.";

    /// <summary>
    /// What the Add dialog says when <see cref="ViewerDataService.AddMonitoredServerAsync"/> wrote nothing (#4789): the same
    /// server again reads as already monitored, a different server that hashes to the same id is named so the operator can
    /// reconcile it, and a vanished holder asks for another try.
    /// </summary>
    internal static string DescribeRefusedAdd(MonitoredServerAddResult result) => result.Outcome switch
    {
        MonitoredServerAddOutcome.Duplicate => AlreadyMonitoredMessage,
        MonitoredServerAddOutcome.Collides =>
            $"Not saved: this server's id collides with '{result.Occupant?.Name}', a different server that is already monitored. "
            + "Saving it would overwrite that server, so nothing was changed.",
        _ => "Not saved: nothing was written. Try again.",
    };

    /* A window closed before the write saves nothing. */
    private bool _closed;

    /* A write in flight keeps the window open, so its answer has somewhere to show (#13503). */
    private bool _writing;

    /// <summary>The read of the server that already holds an address. Settable for tests.</summary>
    internal Func<MonitoredServerRow, Task<MonitoredServerRow?>> ReadOccupant { get; set; }

    /// <summary>The write behind Save, <see cref="WriteServerAsync"/>. Settable for tests.</summary>
    internal Func<MonitoredServerRow, Task<string?>> WriteServer { get; set; }

    /// <summary>Writes the row, and answers null when it saved and otherwise the text to show.</summary>
    private async Task<string?> WriteServerAsync(MonitoredServerRow row)
    {
        if (_originalServerId is null)
        {
            /* An ADD (#4789) writes only into a free id. The id is a 32-bit hash of the identity, so a
               DIFFERENT server can already hold the one this row derived, and the upsert below would
               rewrite that server with this address: it stops being monitored and its collected history
               shows under the new one. The insert leaves the holder alone, and what it finds there decides
               the message — the same server is "already monitored", a different one is an id collision —
               and neither saves anything. */
            var addResult = await _dataService!.AddMonitoredServerAsync(row);
            return addResult.Outcome == MonitoredServerAddOutcome.Added ? null : DescribeRefusedAdd(addResult);
        }

        /* One row, one identity, in place — no delete. The upsert's ON CONFLICT (server_id) arm rewrites
           the address on the row that already owns this id, so the server's collected history stays
           attached to it. */
        await _dataService!.UpsertMonitoredServerAsync(row);
        return null;
    }

    private async void SaveButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || _writing)
        {
            return;
        }

        try
        {
            SaveButton.IsEnabled = false;

            /* Build (incl. sealing the password) inside the try so nothing escapes this async void. */
            var (row, error) = await BuildSealedRowFromFormAsync();
            if (_closed)
            {
                return;
            }

            if (row is null)
            {
                StatusText.Text = error;
                SaveButton.IsEnabled = true;
                return;
            }

            /* Refuse to point this definition at an address another server already monitors: on Add it
               would register one real instance twice, and on Edit it would leave two registrations collecting
               the same real instance under two identities — #2228's shape, arrived at from the registry side.

               #2158: checked against the ADDRESS rather than against a derived id. Now that an edit preserves
               its identity, a row's server_id no longer has to equal the hash of its own address, so the old
               id-based lookup would miss exactly the row it exists to protect. Comparing ids afterwards is
               what excludes "collided with myself" — an edit that leaves the address alone, or that only
               renames or re-credentials the server. #3499 widened the address to the full #2218 identity
               (engine + port), so a PostgreSQL target no longer collides with a SQL Server registration that
               merely shares its host — the guard was comparing a narrower identity than the product keys on. */
            var occupant = await ReadOccupant(row);
            if (_closed)
            {
                return;
            }

            if (occupant is not null && occupant.ServerId != row.ServerId)
            {
                StatusText.Text = AlreadyMonitoredMessage;
                SaveButton.IsEnabled = true;
                return;
            }

            string? refusal;
            StatusText.Text = "Saving…";
            _writing = true;
            try
            {
                refusal = await WriteServer(row);
            }
            finally
            {
                _writing = false;
            }

            if (refusal is not null)
            {
                StatusText.Text = refusal;
                SaveButton.IsEnabled = true;
                return;
            }

            /* Favorites are viewer-local (the service never reads them), filed under the server's id, which an
               edit of the host keeps (#2158), so the flag stays with the server (#4768). Earlier versions filed
               it under the host: the old and the new one are handed over so a leftover entry under either is
               cleared, and unchecking here leaves nothing set. */
            _serverStore.SetFavorite(row.ServerId, FavoriteCheckBox.IsChecked == true, _existing?.Host, row.Host);

            SavedDisplayName = row.Name;
            if (!this.IsGone())
            {
                DialogResult = true;
                Close();
            }
        }
        catch (ViewerReadOnlyException ex)
        {
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (ViewerSchemaSkewException ex)
        {
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (MonitoredServerChangedException ex)
        {
            /* #12951: the row moved under this window; the typed values stay on screen. */
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (MonitoredServerPasswordNeededException ex)
        {
            /* #5240: a change to how the server is reached saved without a newly entered password. The message says so, in the same
               words as the web and MCP edit; nothing was written. */
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (MonitoredServerFieldRefusedException ex)
        {
            /* #9787: the upsert refused a control character in a text field; the message names the field and nothing was written. */
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (MonitoredServerHostRefusedException ex)
        {
            /* #6352: the upsert refused a named-pipe or admin host; the message says why and nothing was written. */
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (MonitoredServerAddressClaimedException ex)
        {
            /* #5240: another writer claimed this address between the check above and the write, so the write
               refused and changed nothing. That is an expected refusal, like the two above: the message already
               says what happened, so it is shown as it is, with no "Error saving server:" prefix and no
               error-level log line. */
            StatusText.Text = ex.Message;
            SaveButton.IsEnabled = true;
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Error saving server: {ex.Message}";
            SaveButton.IsEnabled = true;
            ViewerLogger.Error("AddServerDialog", "Failed to save server definition", ex);
        }
    }

    private async void TestConnectionButton_Click(object sender, RoutedEventArgs e)
    {
        /* A test turns Save back on when it ends, so none starts while a save has it off. */
        if (_dataService is null || _testInFlight || !SaveButton.IsEnabled)
        {
            return;
        }

        try
        {
            _testInFlight = true;
            TestConnectionButton.IsEnabled = false;
            SaveButton.IsEnabled = false;

            /* Build (incl. sealing the password) inside the try — a crypto failure must not escape this async void. */
            var (row, error) = await BuildSealedRowFromFormAsync();
            if (row is null)
            {
                StatusText.Text = error;
                return;
            }

            var args = new TestConnectServer
            {
                Name = row.Name,
                Host = row.Host,
                /* #3499: engine + port ride to the probe exactly as they will ride to the registry, so Test
                   Connection exercises the connection the save will store — a PostgreSQL target is probed as
                   one (#3244's reply then answers in the right version vocabulary), not guessed at as SQL
                   Server and failed against the wrong driver. */
                Engine = row.Engine,
                Port = row.Port,
                Database = row.Database,
                Auth = row.Auth,
                Username = row.Username,
                EncryptedPassword = row.EncryptedPassword,
                ReadOnlyIntent = row.ReadOnlyIntent,
                TrustServerCertificate = row.TrustServerCertificate,
                EncryptMode = row.EncryptMode,
                MultiSubnetFailover = row.MultiSubnetFailover,
                QueryStoreReplica = row.QueryStoreReplica,
            };

            StatusText.Text = "Testing connection via the Darling service…";

            /* Enqueue + poll + delete the credential-bearing command row on a terminal result. */
            var result = await _dataService.RunTestConnectAsync(
                ViewerDataService.BuildTestConnectArgs(args),
                requestedBy: "viewer");

            StatusText.Text = DescribeTestResult(result, row.Database);
            if (result?.Status == ViewerDataService.StatusSucceeded && string.Equals(ServerNameBox.Text.Trim(), row.Host, StringComparison.Ordinal))
            {
                ApplyProbedPlatform(result.ResultJson);
            }
        }
        catch (ViewerReadOnlyException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (ViewerSchemaSkewException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Could not run the connection test: {ex.Message}";
            ViewerLogger.Error("AddServerDialog", "test_connect failed", ex);
        }
        finally
        {
            _testInFlight = false;
            /* Stay disabled on a read-only / disconnected seat (matches ApplyReadOnlyGate). */
            var writable = _dataService is { IsReadOnly: false };
            TestConnectionButton.IsEnabled = writable;
            SaveButton.IsEnabled = writable;
        }
    }

    private void ServerNameBox_TextChanged(object sender, TextChangedEventArgs e)
    {
        if (MonitoringGrantScript.IsCloudSqlHost(ServerNameBox.Text))
        {
            CheckCloudSql();
        }
        else if (_cloudSqlSetByDialog)
        {
            GrantScriptCloudSqlCheck.IsChecked = false;
            _cloudSqlSetByDialog = false;
        }
    }

    private void CheckCloudSql()
    {
        if (GrantScriptCloudSqlCheck.IsChecked != true)
        {
            GrantScriptCloudSqlCheck.IsChecked = true;
            _cloudSqlSetByDialog = true;
        }
    }

    /// <summary>#13192: checks the Cloud SQL box when a successful connection test found Google Cloud SQL.</summary>
    internal void ApplyProbedPlatform(string? resultJson)
    {
        if (string.IsNullOrWhiteSpace(resultJson))
        {
            return;
        }

        try
        {
            using var document = JsonDocument.Parse(resultJson);
            if (document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty("isCloudSql", out var cloudSql)
                && cloudSql.ValueKind == JsonValueKind.True)
            {
                CheckCloudSql();
            }
        }
        catch (JsonException)
        {
        }
    }

    /// <summary>The platform the copied script is for: the Cloud SQL box, else what the host name says.</summary>
    internal GrantPlatform GrantScriptPlatform() =>
        GrantScriptCloudSqlCheck.IsChecked == true
            ? GrantPlatform.CloudSql
            : MonitoringGrantScript.IsAwsRdsHost(ServerNameBox.Text) ? GrantPlatform.AwsRds : GrantPlatform.SqlServer;

    /// <summary>Turns a polled <c>test_connect</c> result into a one-line status: the probed facts on success,
    /// the service's error on failure, or a still-running note on timeout.</summary>
    internal static string DescribeTestResult(CommandResult? result, string? databaseName)
    {
        if (result is null)
        {
            return "The connection test is still running on the service. Try again in a moment.";
        }

        if (result.Status == ViewerDataService.StatusSucceeded)
        {
            return DescribeProbeFacts(result.ResultJson, databaseName);
        }

        var error = TryReadJsonString(result.ResultJson, "error");
        return string.IsNullOrWhiteSpace(error)
            ? $"Connection failed ({result.ResultStatus ?? "error"})."
            : $"Connection failed: {error}";
    }

    private static string DescribeProbeFacts(string? resultJson, string? databaseName)
    {
        if (string.IsNullOrWhiteSpace(resultJson))
        {
            return "Connected.";
        }

        try
        {
            using var document = JsonDocument.Parse(resultJson);
            var root = document.RootElement;

            var edition = root.TryGetProperty("engineEditionDescription", out var ed) && ed.ValueKind == JsonValueKind.String
                ? ed.GetString()
                : null;

            /* Engine-aware, and shared with AddMultipleServersDialog rather than formatted here: the probe
               reports which engine it reached, so the version it reports gets that engine's vocabulary. */
            var versionLabel = ViewerDataService.ProbeVersionLabel(root);
            var parts = new System.Collections.Generic.List<string> { "Connected" };
            if (!string.IsNullOrEmpty(versionLabel))
            {
                parts.Add(versionLabel);
            }
            if (!string.IsNullOrWhiteSpace(edition))
            {
                parts.Add(edition!);
            }

            if (root.TryGetProperty("hasMsdbAccess", out var msdb) && msdb.ValueKind == JsonValueKind.False)
            {
                parts.Add("no msdb access (SQL Agent job data unavailable)");
            }

            var masterNote = root.TryGetProperty("engineEdition", out var number) && number.ValueKind == JsonValueKind.Number
                && AzureMasterFigures.AppliesTo(number.GetInt32(), databaseName)
                    ? " " + AzureMasterFigures.Detail
                    : "";

            /* #6254: the Query Store replica's own result, after the primary's. */
            return string.Join(", ", parts) + "." + masterNote + (ViewerDataService.ProbeReplicaNote(root) is { } replicaNote ? " " + replicaNote : "") + (ViewerDataService.ProbeMissingGrantsNote(root) is { } grantsNote ? " " + grantsNote : "");
        }
        catch (JsonException)
        {
            return "Connected.";
        }
    }

    private static string? TryReadJsonString(string? json, string property)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        try
        {
            using var document = JsonDocument.Parse(json);
            return document.RootElement.ValueKind == JsonValueKind.Object
                && document.RootElement.TryGetProperty(property, out var element)
                && element.ValueKind == JsonValueKind.String
                ? element.GetString()
                : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    /// <summary>
    /// #6472: copies the login and grant script for the server in the form. The principal follows the form's authentication:
    /// the SQL login typed, the Entra identity placeholder, or for Windows authentication the account the service runs as
    /// (read from the service's registry key on this machine) or a marked placeholder when the service is elsewhere. The
    /// script comes from <see cref="MonitoringGrantScript"/>, the list the service's <c>--grant-script</c> command uses.
    /// </summary>
    private void CopyGrantScriptButton_Click(object sender, RoutedEventArgs e)
    {
        var host = ServerNameBox.Text.Trim();
        if (PostgresEngineRadio.IsChecked == true)
        {
            StatusText.Text = "The grant script is for SQL Server targets. A PostgreSQL target needs pg_monitor; see the Darling operator guide.";
            return;
        }

        if (string.IsNullOrEmpty(host))
        {
            StatusText.Text = "Enter the server name first; the script depends on where the server is.";
            return;
        }

        string? auth;
        string? username = null;
        if (UseProfileRadio.IsChecked == true && ProfileComboBox.SelectedItem is ViewerCredentialProfile profile)
        {
            /* MapAuth is null for the interactive Entra modes, which an unattended service cannot use; ChoosePrincipal would read the null
               as Windows authentication and print a machine-account script for them. */
            auth = ServerStoreCredential.MapAuth(profile.AuthType);
            if (auth is null)
            {
                StatusText.Text = ServerStoreCredential.UnsupportedAuthMessage;
                return;
            }

            username = profile.Username;
        }
        else if (SqlAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.Sql;
            username = UsernameBox.Text.Trim();
        }
        else if (ServicePrincipalAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.ServicePrincipal;
        }
        else if (ManagedIdentityAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.ManagedIdentity;
        }
        else if (WindowsAuthRadio.IsChecked == true)
        {
            auth = ServerStoreCredential.Integrated;
        }
        else
        {
            /* Microsoft Entra MFA, or nothing chosen: not an identity the service can connect with, so no script rather than a guessed principal. */
            StatusText.Text = ServerStoreCredential.UnsupportedAuthMessage;
            return;
        }

        /* The service's account is in its registry key, which any user can read. No key means the service is on another machine: the script
           then names a placeholder account instead of this machine's, and the status line says so. */
        var serviceAccount = MonitoringGrantScript.ReadServiceAccountName();
        var principal = MonitoringGrantScript.ChoosePrincipal(new GrantPrincipalInputs(
            auth, username, host, serviceAccount, Environment.MachineName, Environment.UserDomainName,
            ServiceNotOnThisMachine: serviceAccount is null));
        var isAzure = MonitoringGrantScript.IsAzureSqlDatabaseHost(host);
        var platform = isAzure ? GrantPlatform.SqlServer : GrantScriptPlatform();
        var script = MonitoringGrantScript.Build(
            principal, GrantScriptFinOpsCheck.IsChecked == true, isAzure, host, platform: platform);
        /* The shared guard: another process can hold the clipboard, and the operator can click again. */
        StatusText.Text = !PerformanceMonitor.Ui.ClipboardText.TrySetText(script)
            ? "Could not reach the clipboard. Try again."
            : principal.IsPlaceholder
                ? $"Copied the grant script with a placeholder account ({principal.Name}): the service is not on this machine, so its account is a guess. "
                    + "Replace it, or run PerformanceMonitor.Darling.Service.exe --grant-script --host <host> on the service's machine for the real one."
                : platform == GrantPlatform.CloudSql
                    ? $"Copied the Cloud SQL grant script for {principal.Name}. Review it, then run it on {host} as the sqlserver login."
                : platform == GrantPlatform.AwsRds
                    ? $"Copied the Amazon RDS grant script for {principal.Name}. Review it, then run it on {host} as the RDS master user."
                    : $"Copied the grant script for {principal.Name}. Review it, then run it on {host} as a sysadmin.";
    }

    private void CancelButton_Click(object sender, RoutedEventArgs e)
    {
        DialogResult = false;
        Close();
    }

    /// <summary>
    /// #1828: SizeToContent grows downward, so a tall auth panel can push the footer off screen (MaxHeight limits height, not
    /// position). Clamped by <see cref="WindowWorkArea"/>, shared with Lite, on the dialog's own monitor (#1891).
    /// </summary>
    private void Dialog_SizeChanged(object sender, SizeChangedEventArgs e) => WindowWorkArea.Clamp(this);

    /// <summary>
    /// The first point at which there is an HWND to ask which monitor the dialog is on, so the earliest the height cap can
    /// use that monitor and not the primary one.
    /// </summary>
    private void Dialog_SourceInitialized(object sender, EventArgs e) => WindowWorkArea.Clamp(this);

    /// <summary>
    /// Dragging the dialog to another monitor changes the work area and nothing else would notice, so a dialog moved to a
    /// shorter screen would keep the taller screen's cap.
    /// </summary>
    private void Dialog_LocationChanged(object sender, EventArgs e) => WindowWorkArea.Clamp(this);
}
