/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.ComponentModel;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// "Add Multiple Servers": paste a server list, set one shared authentication and encryption block, optionally probe each through
/// the service, and add non-duplicates with <see cref="ViewerDataService.AddMonitoredServerAsync"/>, which never overwrites a
/// different server with the same <c>server_id</c> (#4789). Each row seals the password for its own connection settings (#5366).
/// Test All runs sequentially because the service drains commands serially.
///
/// <para>SQL Server only (#3499): the numeric field in the paste grammar is the SQL Server port, while a PostgreSQL port is a
/// separate identity column. Bulk PostgreSQL onboarding is MCP <c>add_servers</c>. Dedupe keys on the full #2218 identity
/// (engine and port, <see cref="GateKey"/>, case-folded), so a SQL Server and PostgreSQL pair on one host is allowed.</para>
/// </summary>
public partial class AddMultipleServersDialog : Window
{
    private readonly ViewerDataService? _dataService;
    private readonly ViewerProfileStore _profileStore;
    private readonly ObservableCollection<BulkRowVm> _rows = new();

    /// <summary>Existing servers' dedupe keys, loaded once on open for the preview's duplicate marking (the Add
    /// path re-reads the authoritative set at write time).</summary>
    private HashSet<string> _existingKeys = new(StringComparer.OrdinalIgnoreCase);

    private bool _testRunning;

    /// <summary>One sealed value per row, so the test of a row and its save store the same text (#5366).</summary>
    private readonly Dictionary<int, ViewerSealCache> _sealCaches = [];

    private ViewerSealCache SealCacheFor(BulkServerParseLine line)
    {
        if (!_sealCaches.TryGetValue(line.LineNumber, out var cache))
        {
            cache = new ViewerSealCache();
            _sealCaches[line.LineNumber] = cache;
        }

        return cache;
    }
    private bool _cancelTest;

    /// <summary>Number of servers actually written (the caller reloads when &gt; 0).</summary>
    public int AddedCount { get; private set; }

    /// <summary>Number of rows skipped as duplicates of already-monitored servers (or earlier rows in the paste).</summary>
    public int SkippedCount { get; private set; }

    /// <summary>Number of rows that failed to build/write (per-row errors; the batch continues past them).</summary>
    public int FailedCount { get; private set; }

    /// <summary>Number of rows refused because their <c>server_id</c> is held by a DIFFERENT server (#4789): the two
    /// identities hash to one id, and nothing was written for the refused row. Counted apart from
    /// <see cref="SkippedCount"/> (the same server again) and <see cref="FailedCount"/> (a fault): the remedy
    /// differs, since a collided row must not simply be retried.</summary>
    public int CollidedCount { get; private set; }

    /// <summary>Number of lines the last Add could not read (#12969).</summary>
    public int UnreadCount { get; private set; }

    /// <summary>The Add's read of the registered servers, the store's unless a test sets it.</summary>
    internal Func<Task<List<MonitoredServerRow>>> ReadServers { get; set; }

    /// <summary>The Add's write of one server, the store's unless a test sets it.</summary>
    internal Func<MonitoredServerRow, Task<MonitoredServerAddResult>> AddServer { get; set; }

    /// <summary>The Add's read of the password key, the store's unless a test sets it.</summary>
    internal Func<BulkSharedSettings, Task<(ViewerPasswordSealer? Sealer, string? Error, string? Notice)>> ResolveSealer { get; set; }

    private bool _adding;
    private bool _closeAfterAdd;

    /// <param name="serverStore">Accepted for ctor parity with the single Add dialog; bulk sets no per-server
    /// favorites, so it is not retained.</param>
    public AddMultipleServersDialog(ViewerDataService? dataService, ViewerServerStore serverStore, ViewerProfileStore profileStore)
    {
        InitializeComponent();
        _rows.CollectionChanged += (_, _) => NoRowsMessage.Visibility = _rows.Count == 0 ? Visibility.Visible : Visibility.Collapsed;
        /* Opens taller than a 768 screen's work area, so cap it to the work area of the monitor it is on the way the Add Server
           dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _dataService = dataService;
        ReadServers = () => _dataService!.GetMonitoredServersAsync();
        ResolveSealer = ResolveSealerAsync;
        AddServer = row => _dataService!.AddMonitoredServerAsync(row);
        /* A close during an Add waits for the server being written, so the caller's count includes it (#12969). */
        Closing += (_, e) =>
        {
            if (!_adding) return;
            _closeAfterAdd = true;
            e.Cancel = true;
        };
        _profileStore = profileStore;
        PreviewGrid.ItemsSource = _rows;
        PopulateProfilePicker();
        ApplyReadOnlyGate();
        Loaded += async (_, _) => await LoadExistingKeysAsync();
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

    /// <summary>Disables the write actions on a read-only connection (or when disconnected), with a clear note
    /// (mirrors the single dialog's ApplyReadOnlyGate).</summary>
    private void ApplyReadOnlyGate()
    {
        if (_dataService is null)
        {
            AddButton.IsEnabled = false;
            TestAllButton.IsEnabled = false;
            StatusText.Text = "Not connected to a Darling store: server changes are unavailable.";
        }
        else if (_dataService.IsReadOnly)
        {
            AddButton.IsEnabled = false;
            TestAllButton.IsEnabled = false;
            StatusText.Text = "This viewer is connected read-only, so servers can't be added or changed. " +
                ViewerReadOnlyException.HowToConnectAsAdmin;
        }
    }

    private async Task LoadExistingKeysAsync()
    {
        if (_dataService is null) return;
        try
        {
            var existing = await _dataService.GetMonitoredServersAsync();
            _existingKeys = SeedGate(existing);
            RefreshPreview();
        }
        catch (Exception ex)
        {
            ViewerLogger.Warn("AddMultipleServersDialog", $"Could not load existing servers for dedupe: {ex.Message}");
        }
    }

    // ── Credential source + auth mode (copied idiom from AddServerDialog: Windows / SQL / Service Principal / Managed Identity / profile) ──

    private void CredentialSource_Changed(object sender, RoutedEventArgs e)
    {
        if (ProfilePickerPanel is null || InlineAuthRadios is null) return;

        bool useProfile = UseProfileRadio.IsChecked == true;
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
        if (SqlCredentialsPanel is null || ServicePrincipalPanel is null || ManagedIdentityPanel is null) return;
        SqlCredentialsPanel.Visibility = SqlAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
        ServicePrincipalPanel.Visibility = ServicePrincipalAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
        ManagedIdentityPanel.Visibility = ManagedIdentityAuthRadio.IsChecked == true ? Visibility.Visible : Visibility.Collapsed;
    }

    // ── Preview ─────────────────────────────────────────────────────────────────────────────────────────

    private void PasteBox_TextChanged(object sender, TextChangedEventArgs e) => RefreshPreview();

    /// <summary>Re-parses the paste box, marks duplicates (vs existing servers and earlier rows), and rebuilds
    /// the line-ordered preview (valid rows + parse errors merged on LineNumber).</summary>
    private void RefreshPreview()
    {
        var result = BulkServerListParser.Parse(PasteBox.Text);

        // Seed from the existing keys loaded on open; candidates are always read-write.
        var seen = new HashSet<string>(_existingKeys, StringComparer.OrdinalIgnoreCase);

        var rows = new List<BulkRowVm>();
        foreach (var line in result.Servers)
        {
            // Display key = BuildStorageName(name, db, ro=false), identical by construction to the built row's
            // GateKey (built.Host == line.ServerName, built.Database == line.DatabaseName, ro=false).
            var key = ServerIdHelper.BuildStorageName(line.ServerName, line.DatabaseName, false);
            bool duplicate = !seen.Add(key);
            rows.Add(new BulkRowVm
            {
                LineNumber = line.LineNumber,
                Server = line.ServerName,
                Display = line.DisplayName,
                Database = line.DatabaseName,
                IsValid = true,
                IsDuplicate = duplicate,
                ParsedLine = line,
                Status = duplicate ? "Duplicate" : "",
            });
        }

        foreach (var error in result.Errors)
        {
            rows.Add(new BulkRowVm
            {
                LineNumber = error.LineNumber,
                Server = error.RawText.Trim(),
                IsValid = false,
                Status = "Invalid: " + error.Message,
            });
        }

        rows.Sort((a, b) => a.LineNumber.CompareTo(b.LineNumber));
        _rows.Clear();
        foreach (var r in rows) _rows.Add(r);

        int newCount = rows.Count(r => r.IsValid && !r.IsDuplicate);
        int dupCount = rows.Count(r => r.IsValid && r.IsDuplicate);
        int badCount = rows.Count(r => !r.IsValid);
        StatusText.Text = rows.Count == 0
            ? ""
            : $"{CountText.Plural(newCount, "new server")}, {CountText.Plural(dupCount, "duplicate")}, {CountText.Plural(badCount, "invalid line")}.";
    }

    // ── Test All (SEQUENTIAL sweep through the service; Cancel stops between rows) ────────────────────────

    private async void TestAllButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || _testRunning) return;

        var candidates = _rows.Where(r => r.IsValid && !r.IsDuplicate).ToList();
        if (candidates.Count == 0)
        {
            StatusText.Text = "No valid, non-duplicate servers to test.";
            return;
        }

        if (!TryResolveSharedCredential(out var shared, out var error))
        {
            StatusText.Text = error;
            return;
        }

        var (sealer, sealError, sealNotice) = await ResolveSealerAsync(shared);
        if (sealError is not null)
        {
            StatusText.Text = sealError;
            return;
        }

        if (sealNotice is not null)
        {
            StatusText.Text = sealNotice;
        }

        _testRunning = true;
        _cancelTest = false;
        PasteBox.IsEnabled = false;
        AddButton.IsEnabled = false;
        TestAllButton.IsEnabled = false;
        CancelTestButton.Visibility = Visibility.Visible;

        foreach (var row in candidates) row.Status = "";

        try
        {
            int index = 0;
            foreach (var row in candidates)
            {
                index++;
                // Cancel is a between-rows STOP flag; remaining un-started rows end "Canceled" (the in-flight
                // row, if any, has already completed normally and self-deleted its command).
                if (_cancelTest)
                {
                    row.Status = "Canceled";
                    continue;
                }
                if (row.ParsedLine is null) continue;

                var (testServer, buildError) = BuildTestConnectServer(row.ParsedLine, shared, sealer, SealCacheFor(row.ParsedLine));
                if (testServer is null)
                {
                    row.Status = "Failed: " + buildError;
                    continue;
                }

                row.Status = "Testing…";
                StatusText.Text = $"Testing {index} of {candidates.Count}…";
                try
                {
                    // Do NOT pass a cancel token into the in-flight command — cancelling the poll orphans the
                    // credential-bearing row before the viewer's delete. Bound each row with a per-row timeout
                    // floored at ~30s so it can't expire before the ~5s service claim tick + connect budget.
                    var result = await _dataService.RunTestConnectAsync(
                        ViewerDataService.BuildTestConnectArgs(testServer),
                        requestedBy: "viewer-bulk",
                        timeout: TimeSpan.FromSeconds(30));
                    row.Status = DescribeTestResult(result);
                }
                catch (Exception ex)
                {
                    row.Status = "Failed: " + ex.Message;
                }
            }
        }
        finally
        {
            _testRunning = false;
            bool writable = _dataService is { IsReadOnly: false };
            PasteBox.IsEnabled = true;
            AddButton.IsEnabled = writable;
            TestAllButton.IsEnabled = writable;
            CancelTestButton.Visibility = Visibility.Collapsed;
            StatusText.Text = (_cancelTest ? "Connection test canceled." : "Connection test complete.")
                + (sealNotice is null ? "" : " " + sealNotice);
        }
    }

    private void CancelTestButton_Click(object sender, RoutedEventArgs e) => _cancelTest = true;

    // ── Add ─────────────────────────────────────────────────────────────────────────────────────────────

    private async void AddButton_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService is null || _testRunning) return;
        if (_dataService.IsReadOnly) return;

        var result = BulkServerListParser.Parse(PasteBox.Text);
        if (result.Servers.Count == 0)
        {
            StatusText.Text = "No servers to add. Enter at least one server line.";
            return;
        }

        // Resolve the shared credential ONCE; each row seals the password for its own connection settings.
        if (!TryResolveSharedCredential(out var shared, out var credError))
        {
            StatusText.Text = credError;
            return;
        }

        try
        {
            /* Noted before the key is read, so a Cancel during that read stops the Add before its first write (#13516). */
            _adding = true;
            AddButton.IsEnabled = false;
            TestAllButton.IsEnabled = false;
            // Freeze the paste box during the async add too (same rationale as the Test-All freeze): a
            // TextChanged re-parse would rebuild the row VMs while MarkRow is writing failure statuses,
            // orphaning them. The adds themselves work from the parse snapshot either way.
            PasteBox.IsEnabled = false;

            var (sealer, sealError, sealNotice) = await ResolveSealer(shared);
            if (_closeAfterAdd)
            {
                return;
            }

            if (sealError is not null)
            {
                StatusText.Text = sealError;
                return;
            }

            if (sealNotice is not null)
            {
                StatusText.Text = sealNotice;
            }

            // Seed the gate from the authoritative store (secret-free), REAL (host, db, ro). Each candidate's
            // key derives FROM THE BUILT row (one composition feeds the gate AND the stored server_id);
            // candidates are always read-write. First occurrence in the paste wins.
            var existing = await ReadServers();
            var seen = SeedGate(existing);
            _existingKeys = SeedGate(existing);

            var toAdd = new List<(BulkServerParseLine Line, MonitoredServerRow Row)>();
            int skipped = 0;
            int failed = 0;
            int collided = 0;
            var notAdded = new Dictionary<int, string>();

            foreach (var line in result.Servers)
            {
                var (row, buildError) = BuildMonitoredServerRow(line, shared, sealer, SealCacheFor(line));
                if (row is null)
                {
                    failed++;
                    notAdded[line.LineNumber] = "Failed: " + buildError;
                    continue;
                }
                if (!seen.Add(GateKey(row)))
                {
                    skipped++;
                    continue;
                }
                toAdd.Add((line, row));
            }

            string? readOnly = null;
            foreach (var (line, row) in toAdd)
            {
                if (_closeAfterAdd) break;
                if (readOnly is not null)
                {
                    failed++;
                    notAdded[line.LineNumber] = readOnly;
                    continue;
                }

                try
                {
                    // Per-row write into a FREE server_id only (#4789). The id is a 32-bit hash of the identity, so a different server
                    // can hold the one this row derived, an earlier row of this batch included. What the insert finds at the id decides
                    // the row: the same server is skipped, a different one is refused and named. No rollback, a partial batch is fine.
                    var addResult = await AddServer(row);
                    switch (addResult.Outcome)
                    {
                        case MonitoredServerAddOutcome.Added:
                            AddedCount++;
                            _existingKeys.Add(GateKey(row));
                            break;
                        case MonitoredServerAddOutcome.Duplicate:
                            skipped++;
                            break;
                        case MonitoredServerAddOutcome.Collides:
                            collided++;
                            notAdded[line.LineNumber] = DescribeCollision(addResult.Occupant);
                            break;
                        default:
                            failed++;
                            notAdded[line.LineNumber] = "Failed: not saved, nothing was written. Try again.";
                            break;
                    }
                }
                catch (ViewerReadOnlyException ex)
                {
                    // The whole seat is read-only: nothing further will write, so the rest is marked and not tried.
                    failed++;
                    readOnly = "Not added: " + ex.Message;
                    notAdded[line.LineNumber] = readOnly;
                }
                catch (MonitoredServerFieldRefusedException ex)
                {
                    // #9787: a name, host, database or login holding a control character. The sentence names the field and not the
                    // value; this row fails and the batch goes on.
                    failed++;
                    notAdded[line.LineNumber] = "Not added: " + ex.Message;
                }
                catch (Exception ex)
                {
                    failed++;
                    notAdded[line.LineNumber] = "Failed: " + ex.Message;
                }
            }

            // Added and skipped lines leave the box, so they sum over every Add. The rest is counted again by the next Add.
            SkippedCount += skipped;
            FailedCount = failed;
            CollidedCount = collided;
            UnreadCount = result.Errors.Count;

            if (notAdded.Count + result.Errors.Count > 0)
            {
                KeepNotAdded(result, notAdded);
            }
            else if (AddedCount > 0)
            {
                _closeAfterAdd = true;
            }
            else
            {
                StatusText.Text = $"No new servers to add ({CountText.Plural(skipped, "duplicate")} skipped).";
            }
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Error adding servers: {ex.Message}";
            ViewerLogger.Error("AddMultipleServersDialog", "bulk add failed", ex);
        }
        finally
        {
            _adding = false;
            bool writable = _dataService is { IsReadOnly: false };
            PasteBox.IsEnabled = true;
            AddButton.IsEnabled = writable;
            TestAllButton.IsEnabled = writable;
            if (_closeAfterAdd) Close();
        }
    }

    /// <summary>Leaves in the box only the lines that were not added (#12969), each marked with its reason. A line that could not be
    /// read gets its reason from the preview.</summary>
    private void KeepNotAdded(BulkServerParseResult result, Dictionary<int, string> notAdded)
    {
        var left = result.Servers.Where(s => notAdded.ContainsKey(s.LineNumber))
            .Select(s => (s.LineNumber, s.RawText, Reason: notAdded[s.LineNumber]))
            .Concat(result.Errors.Select(e => (e.LineNumber, e.RawText, Reason: "")))
            .OrderBy(l => l.LineNumber)
            .ToList();
        /* The sealed values are kept by line number, and these lines get new numbers. */
        _sealCaches.Clear();
        PasteBox.Text = string.Join(Environment.NewLine, left.Select(l => l.RawText));
        RefreshPreview();
        for (var i = 0; i < left.Count; i++)
        {
            if (left[i].Reason.Length > 0) MarkRow(i + 1, left[i].Reason);
        }

        StatusText.Text = CountsText() + ". The lines left in the box were not added.";
    }

    /// <summary>What this window has done, for its status line and the main window's.</summary>
    internal string CountsText()
    {
        var text = AddedCount > 0 ? $"Added {CountText.Plural(AddedCount, "server")}" : "No servers added";
        if (SkippedCount > 0) text += $", skipped {CountText.Plural(SkippedCount, "duplicate")}";
        if (CollidedCount > 0) text += $", {CollidedCount} collided (id matches another server)";
        if (FailedCount > 0) text += $", {FailedCount} failed";
        if (UnreadCount > 0) text += $", {CountText.Plural(UnreadCount, "line")} could not be read";
        return text;
    }

    /// <summary>The row mark for an Add refused because its <c>server_id</c> is held by a different server (#4789).</summary>
    internal static string DescribeCollision(MonitoredServerRow? occupant) =>
        "Not added: its id collides with " + (occupant?.Name ?? "another server");

    private void MarkRow(int lineNumber, string status)
    {
        var vm = _rows.FirstOrDefault(r => r.LineNumber == lineNumber && r.IsValid);
        if (vm is not null) vm.Status = status;
    }

    private void CancelButton_Click(object sender, RoutedEventArgs e)
    {
        DialogResult = false;
        Close();
    }

    // ── Shared settings + mapping (static helpers — unit-tested in Darling.Tests) ─────────────────────────

    private string GetSelectedEncryptMode() => EncryptModeComboBox.SelectedIndex switch
    {
        1 => "Mandatory",
        2 => "Strict",
        _ => "Optional"
    };

    /// <summary>Resolves the chosen credential source ONCE into the shared (auth type, username, password) — each row
    /// then seals that password for its own connection settings (<see cref="BuildMonitoredServerRow"/>).
    /// A picked profile is resolved to its concrete secret (the Darling store keeps no profile table); an
    /// Azure/Entra profile the service can't honor is blocked here.</summary>
    private bool TryResolveSharedCredential(out BulkSharedSettings shared, out string? error)
    {
        shared = new BulkSharedSettings();
        error = null;

        string encryptMode = GetSelectedEncryptMode();
        bool trustCert = TrustCertCheckBox.IsChecked == true;

        if (UseProfileRadio.IsChecked == true)
        {
            if (ProfileComboBox.SelectedItem is not ViewerCredentialProfile profile)
            {
                error = "Select a credential profile, or choose \"Configure credentials for all servers\".";
                return false;
            }

            if (ServerStoreCredential.MapAuth(profile.AuthType) is null)
            {
                error = ServerStoreCredential.UnsupportedAuthMessage;
                return false;
            }

            /* A managed-identity profile carries no secret (#3485 review): build the shared settings from its
               optional user-assigned client id in ManagedIdentityClientId (a profile's Username is populated
               for SQL only, never for MI — reading it here would silently downgrade a user-assigned identity
               to system-assigned) with no blob. Integrated profiles fall here too and carry neither, so the
               id stays null. Demanding a secret would make an MI profile unusable in bulk too, since one is
               never stored. */
            if (!ServerStoreCredential.RequiresSecret(profile.AuthType))
            {
                shared = new BulkSharedSettings
                {
                    AuthType = profile.AuthType,
                    Username = string.IsNullOrWhiteSpace(profile.ManagedIdentityClientId) ? null : profile.ManagedIdentityClientId,
                    EncryptMode = encryptMode,
                    TrustServerCertificate = trustCert,
                };
                return true;
            }

            var secret = _profileStore.GetSecret(profile.Id);
            if (secret is null || string.IsNullOrEmpty(secret.Value.Password))
            {
                error = $"The credential profile '{profile.Name}' has no stored secret on this machine. Re-enter it under Credential Profiles.";
                return false;
            }

            shared = new BulkSharedSettings
            {
                AuthType = profile.AuthType,
                Username = string.IsNullOrWhiteSpace(secret.Value.Username) ? profile.Username : secret.Value.Username,
                Secret = secret.Value.Password,
                EncryptMode = encryptMode,
                TrustServerCertificate = trustCert,
            };
            return true;
        }

        if (WindowsAuthRadio.IsChecked == true)
        {
            shared = new BulkSharedSettings { AuthType = AuthenticationTypes.Windows, EncryptMode = encryptMode, TrustServerCertificate = trustCert };
            return true;
        }

        if (ServicePrincipalAuthRadio.IsChecked == true)
        {
            /* #3484: one Entra service principal (client id + secret) stamped on every pasted row — the tenant is
               resolved per target by the driver. The secret is sealed the same way as a SQL password. */
            var clientId = AzureClientIdBox.Text.Trim();
            if (string.IsNullOrEmpty(clientId)) { error = "Client (Application) ID is required for service principal authentication."; return false; }
            var secret = AzureClientSecretBox.Password;
            if (string.IsNullOrEmpty(secret)) { error = "Client secret is required for service principal authentication."; return false; }
            shared = new BulkSharedSettings
            {
                AuthType = AuthenticationTypes.ServicePrincipal,
                Username = clientId,
                Secret = secret,
                EncryptMode = encryptMode,
                TrustServerCertificate = trustCert,
            };
            return true;
        }

        if (ManagedIdentityAuthRadio.IsChecked == true)
        {
            /* #3484: one shared managed identity — no secret. A user-assigned identity names its client id;
               a system-assigned identity leaves it blank. */
            var miClientId = ManagedIdentityClientIdBox.Text.Trim();
            shared = new BulkSharedSettings
            {
                AuthType = AuthenticationTypes.ManagedIdentity,
                Username = string.IsNullOrEmpty(miClientId) ? null : miClientId,
                EncryptMode = encryptMode,
                TrustServerCertificate = trustCert,
            };
            return true;
        }

        // SQL inline.
        var username = UsernameBox.Text.Trim();
        if (string.IsNullOrEmpty(username)) { error = "Username is required for SQL Server authentication."; return false; }
        var typed = PasswordBox.Password;
        if (string.IsNullOrEmpty(typed)) { error = "Password is required for SQL Server authentication."; return false; }

        shared = new BulkSharedSettings
        {
            AuthType = AuthenticationTypes.SqlServer,
            Username = username,
            Secret = typed,
            EncryptMode = encryptMode,
            TrustServerCertificate = trustCert,
        };
        return true;
    }

    /// <summary>Maps one parsed row + the shared settings into a <see cref="MonitoredServerRow"/> (the store
    /// upsert shape). REJECTS an auth the Darling service can't honor via <see cref="ServerStoreCredential.MapAuth"/>
    /// (the belt — the trimmed radios never offer Azure, but a profile could resolve to one). A blank/whitespace
    /// database maps to NULL, NEVER "master" (coercing would mint a mismatched server_id and split collected data).</summary>
    internal static (MonitoredServerRow? Row, string? Error) BuildMonitoredServerRow(
        BulkServerParseLine line, BulkSharedSettings shared, ViewerPasswordSealer? sealer = null, ViewerSealCache? cache = null)
    {
        var mapped = ServerStoreCredential.MapAuth(shared.AuthType);
        if (mapped is null)
        {
            return (null, ServerStoreCredential.UnsupportedAuthMessage);
        }

        var host = line.ServerName;
        var database = string.IsNullOrWhiteSpace(line.DatabaseName) ? null : line.DatabaseName.Trim();
        var displayName = string.IsNullOrEmpty(line.DisplayName) ? host : line.DisplayName;

        var row = new MonitoredServerRow
        {
            ServerId = ViewerDataService.ComputeServerId(host, database, readOnlyIntent: false),
            Name = displayName,
            Host = host,
            Database = database,
            Auth = mapped,
            Username = shared.Username,
            EncryptMode = shared.EncryptMode,
            TrustServerCertificate = shared.TrustServerCertificate,
            ReadOnlyIntent = false,
            MultiSubnetFailover = false,
            MonthlyCostUsd = 0m,
            IsEnabled = true,
        };

        if (!string.IsNullOrEmpty(shared.Secret))
        {
            if (sealer is null)
            {
                return (null, ViewerPasswordKey.NoKeyText);
            }

            try
            {
                row.EncryptedPassword = cache is null ? sealer.Seal(shared.Secret, row) : cache.GetOrSeal(sealer, shared.Secret, row);
            }
            catch (ViewerPasswordRefusedException ex)
            {
                return (null, ex.Message);
            }
        }

        return (row, null);
    }

    /// <summary>Reads the key the shared password is sealed with, once for the whole batch. No key is read when the
    /// shared credential carries no password.</summary>
    private async Task<(ViewerPasswordSealer? Sealer, string? Error, string? Notice)> ResolveSealerAsync(BulkSharedSettings shared)
    {
        if (string.IsNullOrEmpty(shared.Secret) || _dataService is null)
        {
            return (null, null, null);
        }

        var key = await ViewerPasswordKey.GetSealKeyAsync(_dataService, this);
        return key.Sealer is null ? (null, key.Refusal, null) : (key.Sealer, null, key.Notice);
    }

    /// <summary>Maps one parsed row + the shared settings into a <see cref="TestConnectServer"/> for the probe —
    /// the same fields as the store row (single source of truth via <see cref="BuildMonitoredServerRow"/>).</summary>
    internal static (TestConnectServer? Server, string? Error) BuildTestConnectServer(
        BulkServerParseLine line, BulkSharedSettings shared, ViewerPasswordSealer? sealer = null, ViewerSealCache? cache = null)
    {
        var (row, error) = BuildMonitoredServerRow(line, shared, sealer, cache);
        if (row is null)
        {
            return (null, error);
        }

        return (new TestConnectServer
        {
            Name = row.Name,
            Host = row.Host,
            Database = row.Database,
            Auth = row.Auth,
            Username = row.Username,
            EncryptedPassword = row.EncryptedPassword,
            ReadOnlyIntent = row.ReadOnlyIntent,
            TrustServerCertificate = row.TrustServerCertificate,
            EncryptMode = row.EncryptMode,
            MultiSubnetFailover = row.MultiSubnetFailover,
        }, null);
    }

    /// <summary>The dedupe gate key for a built row: the shared storage-name identity (case-folded by the gate's comparer),
    /// the full #2218 identity including engine and port (#3499). Engine and port are inert for the rows this dialog builds
    /// (SQL Server, port 0).</summary>
    internal static string GateKey(MonitoredServerRow row) =>
        ServerIdHelper.BuildStorageName(row.Host, row.Database, row.ReadOnlyIntent, row.Engine, row.Port);

    /// <summary>Seeds the OrdinalIgnoreCase dedupe gate from the existing servers' REAL (host, db, read-only) keys.</summary>
    internal static HashSet<string> SeedGate(IEnumerable<MonitoredServerRow> existing)
        => new(existing.Select(GateKey), StringComparer.OrdinalIgnoreCase);

    // ── test_connect result formatting (copied from AddServerDialog per the COPY rule) ───────────────────

    private static string DescribeTestResult(CommandResult? result)
    {
        if (result is null)
        {
            return "Still running on the service. Try again in a moment.";
        }

        if (result.Status == ViewerDataService.StatusSucceeded)
        {
            return DescribeProbeFacts(result.ResultJson);
        }

        var error = TryReadJsonString(result.ResultJson, "error");
        return string.IsNullOrWhiteSpace(error)
            ? $"Failed ({result.ResultStatus ?? "error"})."
            : $"Failed: {error}";
    }

    private static string DescribeProbeFacts(string? resultJson)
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

            /* Engine-aware, and shared with AddServerDialog rather than formatted here: the probe reports
               which engine it reached, so the version it reports gets that engine's vocabulary. */
            var versionLabel = ViewerDataService.ProbeVersionLabel(root);
            var parts = new List<string> { "Connected" };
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

            /* #6254: the Query Store replica's own result, after the primary's. */
            return string.Join(", ", parts) + "." + (ViewerDataService.ProbeReplicaNote(root) is { } replicaNote ? " " + replicaNote : "") + (ViewerDataService.ProbeMissingGrantsNote(root) is { } grantsNote ? " " + grantsNote : "");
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

    /// <summary>One preview row (a parsed server or a parse error). Status is mutable + observable so the
    /// sequential Test All can update it live.</summary>
    private sealed class BulkRowVm : INotifyPropertyChanged
    {
        public int LineNumber { get; init; }
        public string Server { get; init; } = "";
        public string? Display { get; init; }
        public string? Database { get; init; }
        public bool IsValid { get; init; }
        public bool IsDuplicate { get; init; }
        public BulkServerParseLine? ParsedLine { get; init; }

        private string _status = "";
        public string Status
        {
            get => _status;
            set
            {
                if (_status == value) return;
                _status = value;
                PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(nameof(Status)));
            }
        }

        public event PropertyChangedEventHandler? PropertyChanged;
    }
}

/// <summary>The one shared auth/encryption block applied to every bulk row. <see cref="AuthType"/> is the
/// viewer <see cref="AuthenticationTypes"/> value (mapped to the store's <c>auth</c> by the mapping helper);
/// <see cref="Secret"/> is the one password every row seals for its own connection settings.</summary>
internal sealed class BulkSharedSettings
{
    public string AuthType { get; init; } = AuthenticationTypes.Windows;
    public string? Username { get; init; }
    public string? Secret { get; init; }
    public string EncryptMode { get; init; } = "Mandatory";
    public bool TrustServerCertificate { get; init; }
}
