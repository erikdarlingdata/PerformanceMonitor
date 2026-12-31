/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Navigation;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Windows;

public partial class SettingsWindow : Window
{
    private readonly ScheduleManager _scheduleManager;
    private readonly ServerManager _serverManager;
    private readonly CollectionBackgroundService? _backgroundService;
    private readonly McpHostService? _mcpService;
    private readonly MuteRuleService? _muteRuleService;
    private readonly DuckDbNotificationRouteStore? _routeStore;
    private readonly LocalDataService? _dataService;
    private readonly PerformanceMonitor.Common.IInvestigationNoteStore? _noteStore;

    public SettingsWindow(
        ScheduleManager scheduleManager,
        ServerManager serverManager,
        CollectionBackgroundService? backgroundService = null,
        McpHostService? mcpService = null,
        MuteRuleService? muteRuleService = null,
        DuckDbNotificationRouteStore? routeStore = null,
        LocalDataService? dataService = null,
        PerformanceMonitor.Common.IInvestigationNoteStore? noteStore = null)
    {
        InitializeComponent();
        /* The window asks for 750 DIPs of height; on a work area shorter than that (a small laptop screen with the taskbar up)
           the bottom of the form, and the Save button under it, sat off-screen. Cap it to the monitor's work area the way the
           Add Server dialog does, once there is an HWND to ask which monitor, and again when the window is dragged to another. */
        SourceInitialized += (_, _) => WindowWorkArea.Clamp(this);
        LocationChanged += (_, _) => WindowWorkArea.Clamp(this);
        _scheduleManager = scheduleManager;
        _serverManager = serverManager;
        _backgroundService = backgroundService;
        _mcpService = mcpService;
        _muteRuleService = muteRuleService;
        _routeStore = routeStore;
        _dataService = dataService;
        _noteStore = noteStore;

        LoadServerScheduleSummary();
        UpdateCollectionStatus();
        LoadMcpSettings();
        UpdateMcpStatus();
        LoadDefaultTimeRange();
        LoadConnectionTimeout();
        LoadDuckDbMemoryLimit();
        LoadCsvSeparator();
        LoadColorTheme();
        LoadTimeDisplayMode();
        LoadCheckForUpdates();
        LoadAlertSettings();
        SmtpPasswordBox.PasswordChanged += (_, _) => _smtpPasswordTyped = SmtpPasswordBox.Password.Length > 0;
        LoadSmtpSettings();
        LoadWebhookSettings();
        SelectTabByName(App.SettingsWindowTab);
    }

    // ── Tabs (#5846) ──

    /// <summary>The tab that holds <paramref name="element"/>, or null for the window-wide parts (the title, Save and
    /// Close). Walks the LOGICAL tree: a tab that is not selected keeps its content as a logical child, while that
    /// content is out of the visual tree.</summary>
    internal static TabItem? TabOf(DependencyObject? element)
    {
        for (var node = element; node is not null; node = LogicalTreeHelper.GetParent(node))
        {
            if (node is TabItem tab)
            {
                return tab;
            }
        }
        return null;
    }

    /// <summary>The invalid values the Save in progress found, across every writer that checks one. Each writer's
    /// own dialog still names its problem; when Save is done, the first of these tabs (left to right) is opened.</summary>
    private SettingsValidationErrors _saveErrors = new();

    /// <summary>Records an invalid value for this Save and opens its tab, so the dialog that follows is about a field
    /// the operator can see.</summary>
    private void NoteInvalid(string message, DependencyObject source)
    {
        _saveErrors.Add(message, source);
        if (TabOf(source) is { } tab)
        {
            SettingsTabs.SelectedItem = tab;
        }
    }

    /// <summary>Opens the first tab, in tab order, that holds a control with an invalid value, and returns it (null
    /// when no error sits on a tab). Tab order, not the order Save checked the fields in, so the operator starts from
    /// the left.</summary>
    internal TabItem? SelectFirstTabWithError(SettingsValidationErrors errors)
    {
        var first = errors.Sources
            .Select(TabOf)
            .OfType<TabItem>()
            .OrderBy(tab => SettingsTabs.Items.IndexOf(tab))
            .FirstOrDefault();
        if (first is not null)
        {
            SettingsTabs.SelectedItem = first;
        }
        return first;
    }

    /// <summary>Each message prefixed with the name of the tab its field is on.</summary>
    private static IEnumerable<string> DescribeErrors(SettingsValidationErrors errors) =>
        errors.Messages.Zip(errors.Sources, (message, source) =>
            TabOf(source) is { } tab ? $"{tab.Header}: {message}" : message);

    private void SelectTabByName(string? name)
    {
        var tab = SettingsTabs.Items.OfType<TabItem>().FirstOrDefault(t => t.Name == name);
        if (tab is not null)
        {
            SettingsTabs.SelectedItem = tab;
        }
    }

    /// <summary>Writes one settings.json key for the remembered tab. A seam so a test can keep the write off the
    /// real settings file; the app writes it the way the overview sort is kept (<see cref="App.WriteSetting"/>).</summary>
    internal Action<string> PersistSelectedTab { get; set; } =
        name => App.WriteSetting("settings window tab", root => root["settings_window_tab"] = name);

    /// <summary>Keeps the open tab (#5846) so the window reopens on it. Runs on close, and writes only on a change.</summary>
    internal void RememberSelectedTab()
    {
        var current = (SettingsTabs.SelectedItem as TabItem)?.Name ?? "";
        if (App.SettingsWindowTab == current)
        {
            return;
        }
        App.SettingsWindowTab = current;
        /* A failed write only means the window opens on another tab next time; WriteSetting logs why. */
        PersistSelectedTab(current);
    }

    private void LoadServerScheduleSummary()
    {
        var servers = _serverManager.GetAllServers();
        var rows = servers.Select(s =>
        {
            /* One read per row, so Preset, Status and the tooltip all describe the same schedule list. */
            var summary = _scheduleManager.GetServerScheduleSummary(s.Id);
            return new ServerScheduleRow
            {
                ServerId = s.Id,
                ServerName = s.PickerName,
                Preset = summary.Preset,
                Status = summary.Status,
                PresetDetail = summary.PresetDetail
            };
        }).ToList();

        ServerScheduleGrid.ItemsSource = rows;
        DefaultPresetText.Text = _scheduleManager.GetActivePreset();
    }

    private void EditServerSchedule_Click(object sender, RoutedEventArgs e)
    {
        OpenServerScheduleEditor();
    }

    private void ServerScheduleGrid_DoubleClick(object sender, MouseButtonEventArgs e)
    {
        // A double-click on a column header, the scrollbar or the empty area is not a row (#7210).
        if (!DataGridRowHit.IsOnRow(e.OriginalSource)) return;
        OpenServerScheduleEditor();
    }

    private void OpenServerScheduleEditor()
    {
        if (ServerScheduleGrid.SelectedItem is not ServerScheduleRow row) return;

        var server = _serverManager.GetAllServers().FirstOrDefault(s => s.Id == row.ServerId);
        if (server == null) return;

        var editor = new CollectorScheduleEditorWindow(_scheduleManager, _serverManager, server) { Owner = this };
        editor.ShowDialog();

        if (editor.Saved)
        {
            LoadServerScheduleSummary();
        }
    }

    private void EditDefaultSchedule_Click(object sender, RoutedEventArgs e)
    {
        var editor = new CollectorScheduleEditorWindow(_scheduleManager, _serverManager) { Owner = this };
        editor.ShowDialog();

        if (editor.Saved)
        {
            LoadServerScheduleSummary();
        }
    }

    private void ApplyDefaultToAll_Click(object sender, RoutedEventArgs e)
    {
        var servers = _serverManager.GetAllServers();
        var customCount = servers.Count(s => _scheduleManager.HasServerOverride(s.Id));

        if (customCount == 0)
        {
            InAppMessage.Show(this, "Apply Default", "All servers are already using the default schedule.");
            return;
        }

        var result = MessageBox.Show(
            $"Remove custom schedules from {CountText.Plural(customCount, "server")} and revert {(customCount == 1 ? "it" : "them")} to the default schedule?\n\nThis cannot be undone.",
            "Apply Default to All",
            MessageBoxButton.YesNo,
            MessageBoxImage.Warning);

        if (result != MessageBoxResult.Yes) return;

        try
        {
            _scheduleManager.RemoveServerOverrides(servers.Select(s => s.Id));
        }
        catch (Exception ex)
        {
            MessageBox.Show(this, $"Could not save the collector schedules: {ex.Message}", "Apply Default to All", MessageBoxButton.OK, MessageBoxImage.Error);
        }

        LoadServerScheduleSummary();
    }

    private class ServerScheduleRow
    {
        public string ServerId { get; set; } = "";
        public string ServerName { get; set; } = "";
        public string Preset { get; set; } = "";
        public string Status { get; set; } = "";
        public string PresetDetail { get; set; } = "";
    }

    private void UpdateCollectionStatus()
    {
        if (_backgroundService == null)
        {
            CollectionStatusText.Text = "Status: Not running";
            PauseResumeButton.IsEnabled = false;
            return;
        }

        if (_backgroundService.IsPaused)
        {
            CollectionStatusText.Text = "Status: Paused";
            /* The "_" keeps Alt+L alive across the state swap — see the XAML for why the key is on
               "Collection" (the word both states share) rather than on the verb. */
            PauseResumeButton.Content = "Resume Co_llection";
        }
        else
        {
            CollectionStatusText.Text = _backgroundService.IsCollecting
                ? "Status: Collecting..."
                : "Status: Active";
            PauseResumeButton.Content = "Pause Co_llection";
        }
    }

    /* #2431: why settings.json could not be read, or null. Without it this window presents the fallback
       "off, port 5151" as though it were the user's configuration -- an unticked box and a status line
       reading "Disabled", which is the app agreeing that the endpoint was never wanted. */
    private string? _mcpSettingsProblem;

    private void LoadMcpSettings()
    {
        var settings = McpSettings.Load(App.ConfigDirectory);
        _mcpSettingsProblem = settings.Problem;
        McpEnabledCheckBox.IsChecked = settings.Enabled;
        McpPortTextBox.Text = settings.Port.ToString();
        _mcpTokenless = settings.AllowTokenlessLoopback;
        LoadMcpToken();
    }

    /* The MCP token lives in Windows Credential Manager for this Windows user (McpTokenStore). This window reads it:
       the token is made when the server first starts with none, or when Copy is used before then. New token replaces it. */
    private readonly McpTokenStore _mcpTokens = McpTokenStore.ForApp();
    private bool _mcpTokenless;

    private void LoadMcpToken()
    {
        if (_mcpTokenless)
        {
            McpTokenTextBox.Text = "No token is required (mcp_allow_tokenless_loopback is on in settings.json)";
            CopyMcpTokenButton.IsEnabled = false;
            NewMcpTokenButton.IsEnabled = false;
            return;
        }

        var token = _mcpTokens.Read(out var failure);
        McpTokenTextBox.Text = token ?? (failure is null
            ? "Made the first time the MCP server starts, or when you copy it"
            : "Could not be read: " + failure);
    }

    /// <summary>The token to copy: the stored one, made first when there is none. Null with the status line set when it cannot be had.</summary>
    private string? TokenForCopy()
    {
        var token = _mcpTokens.GetOrCreate(out var failure, out _);
        if (token is null)
        {
            McpStatusText.Text = "Couldn't get the MCP token: " + failure;
            return null;
        }

        McpTokenTextBox.Text = token;
        return token;
    }

    private void UpdateMcpStatus()
    {
        /* Cleared first, so a re-run after the file is fixed does not leave the unreadable-file
           explanation hanging off a status line that no longer says it. */
        McpStatusText.ToolTip = null;

        if (_mcpService != null)
        {
            /* Asked of the running host rather than re-read from settings.json, which may have been
               broken since the endpoint started -- and would then hand back the 5151 fallback and print
               it as the live port. */
            McpStatusText.Text = $"Status: Running on http://localhost:{_mcpService.Port}";
        }
        else if (_mcpSettingsProblem != null)
        {
            /* Not "Disabled": nobody disabled it. Kept to one short line because this TextBlock does not
               wrap; the part that does not fit is on the tooltip. */
            McpStatusText.Text = "Status: Off. settings.json could not be read";
            McpStatusText.ToolTip =
                $"settings.json could not be read ({_mcpSettingsProblem}), so the MCP server did not start and "
                + "the tickbox and port above are defaults rather than your settings.\n\n"
                + "Fix the file and restart Lite to get the endpoint back. Saving from this window instead "
                + "copies the unreadable file aside first, but it saves what you can see here, which is not "
                + "what the file said.";
        }
        else
        {
            var isEnabled = McpEnabledCheckBox.IsChecked == true;
            McpStatusText.Text = isEnabled
                ? "Status: Not running (restart app to apply)"
                : "Status: Disabled";
        }
    }

    private void PauseResumeButton_Click(object sender, RoutedEventArgs e)
    {
        if (_backgroundService == null)
        {
            return;
        }

        _backgroundService.IsPaused = !_backgroundService.IsPaused;
        UpdateCollectionStatus();
    }

    /// <summary>
    /// One read of settings.json, ten writers mutating the same document, one write (#2433), so "did this Save work?" has one
    /// answer. The read is <see cref="App.SettingsRootForWrite"/>, which throws only when settings.json could not be parsed and
    /// could not be copied aside (#2425): that stops the save and says so.
    /// </summary>
    private async void SaveButton_Click(object sender, RoutedEventArgs e)
    {
        _saveErrors = new SettingsValidationErrors();
        SaveButton.IsEnabled = false;
        try
        {
            await SaveCoreAsync();
        }
        finally
        {
            SaveButton.IsEnabled = true;
            /* #5846: each writer's dialog opened its own field's tab; once they are all answered, land on the
               leftmost tab with a problem, the way the operator reads the tab strip. */
            SelectFirstTabWithError(_saveErrors);
        }
    }

    private async Task SaveCoreAsync()
    {
        _credentialFailures.Clear();
        _webhookValueHeld = false;

        /* An SMTP login that would go to the mail server unencrypted is confirmed before anything is applied:
           No cancels the whole save and leaves the window open to fix it. Not blocked - an internal relay on
           port 25 is a real setup. */
        if (!ConfirmCleartextSmtp("Save"))
        {
            return;
        }

        JsonNode root;
        bool mcpChanged, mcpValid, alertsValid, webhooksValid, memoryLimitValid;

        /* The read AND every mutator, under one catch. Before the consolidation each writer carried its
           own try, so an exception thrown while BUILDING a value -- not just on the disk I/O -- was caught,
           logged under that one setting, and the remaining writers still ran. Guarding only the read and
           the write would have left the nine mutators between them unguarded, so an unexpected throw would
           escape into App's generic "An error occurred" dispatcher dialog instead of the honest answer this
           method now owes the user. Nothing was written in that case either, and that is what to say. */
        try
        {
            root = App.SettingsRootForWrite();

            (mcpChanged, mcpValid) = await SaveMcpSettingsAsync(root);
            SaveDefaultTimeRange(root);
            SaveConnectionTimeout(root);
            memoryLimitValid = SaveDuckDbMemoryLimit(root);
            SaveCsvSeparator(root);
            SaveColorTheme(root);
            SaveTimeDisplayMode(root);
            SaveCheckForUpdates(root);
            alertsValid = SaveAlertSettings(root);
            var smtpValid = SaveSmtpSettings(root);
            /* A refused port or recipient list is reported by its own dialog; folding it into webhooksValid makes the outcome
               "written with objections" so no second success box contradicts it. */
            webhooksValid = SaveWebhookSettings(root) && smtpValid;
        }
        catch (Exception ex)
        {
            RestoreSmtpAccount();
            AppLogger.Error("Settings", "Failed to save settings", ex);
            MessageBox.Show(
                $"Nothing was saved.\n\n{ex.Message}",
                "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        bool written = App.WriteSettingsDocument(root, "settings");
        if (written)
        {
            SettingsWritten();
        }
        else
        {
            RestoreSmtpAccount();
        }

        /* _saved is what stops OnClosing reverting the live theme preview, so it has to
           mean "the theme reached settings.json" and not "Save was clicked". Set unconditionally it makes
           the window contradict itself: the dialog below says nothing was saved while the unpersisted theme
           stays applied for the rest of the run and comes back to its old value on the next launch. */
        _saved = written;

        /* Gated on the write for the same reason _saved is, and the consequence is louder. MainWindow
           reads this after ShowDialog and, when it is set, stops and restarts the MCP server -- dropping
           every connected client -- then reloads the port from settings.json on DISK, not from the document
           above. On a failed write that is a disruptive restart back onto the OLD configuration, moments
           after the app has told the user nothing was saved. */
        if (mcpChanged && written) McpSettingsChanged = true;

        /* #2431: the save above copies an unreadable settings.json aside and writes a fresh one, so a
           warning raised when this window opened may simply not be true any more — and this window stays
           open afterwards, so it would otherwise keep saying "settings.json could not be read" over a file
           that now reads fine. Re-read rather than assume the save fixed it: a write that failed leaves
           the file exactly as unreadable as it was, and this is the one surface in Lite claiming to show
           the endpoint's state. (#2433 turned the ten writes into one, which is why this now sits after a
           single `written` rather than after ten independent attempts — but the reason it re-reads instead
           of assuming is the same reason, and is if anything sharper now that `written` can be false.) */
        if (_mcpSettingsProblem != null)
        {
            _mcpSettingsProblem = McpSettings.Load(App.ConfigDirectory).Problem;
            UpdateMcpStatus();
        }

        /* #5772: the password, webhook URL and routing key writes go to Credential Manager, not to
           settings.json, and they happen inside the mutators above. Their failures are reported here, after
           `written` is known, so the one dialog can say what happened to the rest of the page. */
        var credentialText = SettingsSaveReport.CredentialFailureText(written, _credentialFailures, _webhookValueHeld);

        switch (SettingsSaveReport.Classify(written, mcpChanged, alertsValid, mcpValid, webhooksValid, memoryLimitValid,
                    credentialsSaved: _credentialFailures.Count == 0))
        {
            case SettingsSaveOutcome.NothingWritten:
                MessageBox.Show(
                    credentialText ?? SettingsSaveReport.NothingWrittenText,
                    "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;

            case SettingsSaveOutcome.WrittenWithObjections:
                /* A writer that objected has already raised its own dialog naming what it rejected, and the
                   rest of the document DID reach disk. Adding a second dialog here would either repeat it
                   or contradict it. The one thing no writer could say yet is that a value did not reach
                   Credential Manager, so that is shown here. */
                if (credentialText != null)
                {
                    MessageBox.Show(credentialText, "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
                }
                return;

            case SettingsSaveOutcome.SavedAndMcpNeedsRestart:
                InAppMessage.Show(this, "Settings",
                    "Settings saved. MCP changes take effect after restarting the application."
                    + MemoryLimitRestartNote());
                return;

            default:
                InAppMessage.Show(this, "Settings", "Settings saved." + MemoryLimitRestartNote());
                return;
        }
    }

    /* #5772: values the Save click could not store in Windows Credential Manager, one sentence each, and
       whether one of them is a webhook value Lite keeps in memory for this run. Filled by the SMTP and
       webhook mutators, reported by SaveButton_Click after the settings.json write is known. */
    private readonly System.Collections.Generic.List<string> _credentialFailures = new();
    private bool _webhookValueHeld;

    /* #5457: the DuckDB memory limit last saved on this page when it differs from the value the running
       process started with. memory_limit belongs to a DuckDB instance, so a change takes effect at the next
       start and the save dialogs say so. */
    private int? _pendingDuckDbMemoryLimitGb;

    private string MemoryLimitRestartNote() =>
        _pendingDuckDbMemoryLimitGb is int gb && gb != Database.DuckDbInitializer.ConfiguredMemoryLimitGb
            ? $"\n\nThe DuckDB memory limit ({gb} GB) takes effect after Lite restarts."
            : "";

    /// <summary>
    /// Shows the stored value (not the running one), so a value saved earlier in this session and still waiting
    /// for a restart is what the box shows when the window is opened again.
    /// </summary>
    private void LoadDuckDbMemoryLimit()
    {
        var settings = SettingsFileGuard.Read(System.IO.Path.Combine(App.ConfigDirectory, "settings.json"));
        var gb = DuckDbMemoryLimitSetting.Resolve(
            settings.State == SettingsFileState.Unreadable ? null : settings.Text,
            DuckDbMemoryLimitSetting.PhysicalMemoryBytes(),
            out _);
        DuckDbMemoryLimitBox.Text = gb.ToString(CultureInfo.InvariantCulture);
        DuckDbMemoryLimitHint.Text =
            $"GB, {DuckDbMemoryLimitSetting.RangeText(DuckDbMemoryLimitSetting.PhysicalMemoryBytes())}, default "
            + $"{DuckDbMemoryLimitSetting.DefaultGb}. Takes effect after a restart.";
    }

    /// <summary>
    /// Validates the DuckDB memory limit box and writes it to the shared document. An entry outside the range is rejected with
    /// a message that states the range and leaves the stored value; returns false so the save report notes the objection.
    /// </summary>
    private bool SaveDuckDbMemoryLimit(JsonNode root)
    {
        var physical = DuckDbMemoryLimitSetting.PhysicalMemoryBytes();
        var text = DuckDbMemoryLimitBox.Text.Trim();

        if (!int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var gb)
            || !DuckDbMemoryLimitSetting.IsInRange(gb, physical))
        {
            NoteInvalid("DuckDB memory limit", DuckDbMemoryLimitBox);
            MessageBox.Show(
                $"The DuckDB memory limit must be {DuckDbMemoryLimitSetting.RangeText(physical)}. "
                + $"\"{DuckDbMemoryLimitBox.Text}\" was not saved; the other settings were.",
                "DuckDB memory limit", MessageBoxButton.OK, MessageBoxImage.Warning);
            return false;
        }

        root[DuckDbMemoryLimitSetting.SettingsKey] = gb;
        _pendingDuckDbMemoryLimitGb = gb;
        return true;
    }

    /// <summary>
    /// Mutates the MCP keys on the shared document (#2433). <c>Valid</c> means the port survived validation and the bind
    /// probe, not that a write happened (<see cref="SaveButton_Click"/> reports that).
    /// </summary>
    private async Task<(bool Changed, bool Valid)> SaveMcpSettingsAsync(JsonNode root)
    {
        try
        {
            var oldEnabled = root["mcp_enabled"]?.GetValue<bool>() ?? false;
            var oldPort = root["mcp_port"]?.GetValue<int>() ?? 5151;
            var newEnabled = McpEnabledCheckBox.IsChecked == true;
            int.TryParse(McpPortTextBox.Text, out var newPort);

            if (newEnabled && (newPort != oldPort || !oldEnabled))
            {
                if (newPort < 1024 || newPort > IPEndPoint.MaxPort)
                {
                    NoteInvalid("MCP port", McpPortTextBox);
                    MessageBox.Show(
                        $"MCP port must be between 1024 and {IPEndPoint.MaxPort}.\nPorts 0–1023 are well-known privileged ports reserved by the operating system.",
                        "Validation", MessageBoxButton.OK, MessageBoxImage.Warning);
                    return (true, false);
                }

                // CanBindTcpPortAsync attempts an actual bind, which is more reliable
                // than checking listeners (TOCTOU is still possible but less likely)
                bool canBind = await PortUtilityService.CanBindTcpPortAsync(newPort, IPAddress.Loopback);
                if (!canBind)
                {
                    NoteInvalid("MCP port", McpPortTextBox);
                    MessageBox.Show(
                        $"Port {newPort} is already in use. Choose a different port for the MCP server.",
                        "Port Conflict", MessageBoxButton.OK, MessageBoxImage.Warning);
                    return (true, false);
                }
            }

            root["mcp_enabled"] = newEnabled;

            bool portValid = true;
            if (newPort >= 1024 && newPort <= IPEndPoint.MaxPort)
            {
                root["mcp_port"] = newPort;
            }
            else
            {
                portValid = false;
            }

            if (!portValid)
            {
                NoteInvalid("MCP port", McpPortTextBox);
                MessageBox.Show(
                    "MCP port failed validation - must be a valid TCP port number.\nOther MCP settings were saved.",
                    "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
            }

            return (oldEnabled != newEnabled || oldPort != newPort, portValid);
        }
        catch (Exception ex)
        {
            /* All that is left in here is the bind probe — the read and the write have both moved out. If
               it threw we do not know whether the port is free, so the MCP keys are left as they were and
               the caller is told the page did not validate. Reporting Valid = true here was the #2433
               instance the review bot found, and it is not survivable now that this method writes nothing
               it could be wrong about. */
            AppLogger.Error("Settings", $"Failed to save MCP settings: {ex.Message}", ex);
            MessageBox.Show(
                $"The MCP port could not be checked, so the MCP settings were left unchanged:\n\n{ex.Message}",
                "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
            return (false, false);
        }
    }

    private void LoadDefaultTimeRange()
    {
        /* The default is a preset or a calendar period: default_time_range, else the legacy hours key through
           FromLegacyHours (#5562). The picker's zone is this machine's, since no server is in play here. */
        DefaultTimeRangePicker.Value = App.DefaultTimeRange;
    }

    /* The local WriteSetting alias is gone with #2433: every Save* below now mutates the one document
       SaveButton_Click opened, rather than opening, parsing and rewriting settings.json for itself.
       App.WriteSetting survives for the single-value knobs outside this window (MainWindow's Overview sort
       selector), which really are one read and one write on their own. */

    private void SaveDefaultTimeRange(JsonNode root)
    {
        /* A typed or picked fixed range is not a default (it would reopen on a window that has moved on): the saved
           default is left as it was. Everything else follows the one split the toolbar uses, so the two keys never disagree. */
        var (rangeId, hours) = LiteTimeRange.SettingsFor(DefaultTimeRangePicker.Value);
        if (rangeId == null && hours == null)
        {
            return;
        }

        App.ApplyDefaultTimeRange(rangeId, hours);
        App.WriteDefaultTimeRange(root, rangeId, hours);
    }

    private void CopyMcpCommandButton_Click(object sender, RoutedEventArgs e)
    {
        var port = McpPortTextBox.Text;
        string command;
        if (_mcpTokenless)
        {
            command = $"claude mcp add --transport http --scope user sql-monitor http://localhost:{port}/";
        }
        else
        {
            var token = TokenForCopy();
            if (token is null) return;
            command = McpTokenStore.ClientCommand(int.TryParse(port, out var p) ? p : McpSettings.DefaultPort, token);
        }

        /* Use SetDataObject with copy=false to avoid WPF's problematic Clipboard.Flush(). The command carries the token, so it is
           kept out of Clipboard History and the cloud clipboard (SecretClipboard); without a token it is plain text. */
        McpStatusText.Text = ClipboardText.TrySetDataObject(_mcpTokenless ? command : SecretClipboard.Build(command))
            ? "Copied to clipboard!"
            : "Couldn't copy: the clipboard is in use.";
    }

    /// <summary>Ctrl+C and the context-menu Copy in the token box: the same clipboard path as Copy Token (kept out of history and cloud sync).</summary>
    private void McpTokenTextBox_Copy(object sender, ExecutedRoutedEventArgs e)
    {
        var text = McpTokenTextBox.SelectedText.Length > 0 ? McpTokenTextBox.SelectedText : McpTokenTextBox.Text;
        if (!_mcpTokenless && text.Length > 0)
        {
            McpStatusText.Text = ClipboardText.TrySetDataObject(SecretClipboard.Build(text))
                ? "Copied to clipboard!"
                : "Couldn't copy: the clipboard is in use.";
        }

        e.Handled = true;
    }

    private void CopyMcpTokenButton_Click(object sender, RoutedEventArgs e)
    {
        var token = TokenForCopy();
        if (token is null) return;
        McpStatusText.Text = ClipboardText.TrySetDataObject(SecretClipboard.Build(token))
            ? "Token copied to clipboard! Send it as the header \"Authorization: Bearer <token>\"."
            : "Couldn't copy: the clipboard is in use.";
    }

    /// <summary>Makes a new token and stores it over the old one. The running server uses it at once (the old token stops
    /// working), so the MCP client needs the new config.</summary>
    private void NewMcpTokenButton_Click(object sender, RoutedEventArgs e)
    {
        var token = _mcpTokens.Replace(out var failure);
        if (token is null)
        {
            McpStatusText.Text = "Couldn't make a new token: " + failure;
            return;
        }

        McpTokenTextBox.Text = token;

        /* The window may hold no host reference (it was opened while the server was still starting) or the swap may be refused;
           closing Settings then restarts the host from the stored token, so the old token never outlives this click. */
        var swapped = _mcpService?.ReplaceToken(token) ?? false;
        McpSettingsChanged = true;
        McpStatusText.Text = swapped
            ? "New token made. The old one no longer works: your MCP client needs the new config (use Copy MCP config)."
            : "New token made. The old one stops working when you close Settings: your MCP client needs the new config (use Copy MCP config).";
    }

    private async void AutoPortButton_Click(object sender, RoutedEventArgs e)
    {
        try
        {
            int port = await PortUtilityService.GetFreeTcpPortAsync();
            McpPortTextBox.Text = port.ToString();
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Could not find an available port: {ex.Message}",
                "Error", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
    }

    private void LoadConnectionTimeout()
    {
        ConnectionTimeoutBox.Text = App.ConnectionTimeoutSeconds.ToString();
    }

    private void SaveConnectionTimeout(JsonNode root)
    {
        if (int.TryParse(ConnectionTimeoutBox.Text, out var timeout) && timeout >= 5 && timeout <= 60)
        {
            App.ConnectionTimeoutSeconds = timeout;
        }

        root["connection_timeout_seconds"] = App.ConnectionTimeoutSeconds;
    }

    private void LoadCsvSeparator()
    {
        foreach (ComboBoxItem item in CsvSeparatorCombo.Items)
        {
            if (item.Tag?.ToString() == App.CsvSeparator)
            {
                CsvSeparatorCombo.SelectedItem = item;
                break;
            }
        }
        if (CsvSeparatorCombo.SelectedItem == null)
            CsvSeparatorCombo.SelectedIndex = 0;
    }

    private void SaveCsvSeparator(JsonNode root)
    {
        if (CsvSeparatorCombo.SelectedItem is ComboBoxItem selected && selected.Tag is string sep)
        {
            App.CsvSeparator = sep;
        }

        root["csv_separator"] = App.CsvSeparator;
    }

    private bool _isLoadingTheme;
    private readonly string _originalTheme = ThemeManager.CurrentTheme;
    /// <summary>
    /// Whether Save reached settings.json. <c>OnClosing</c> reads it to revert the live theme preview (#2433), so a theme
    /// previewed but never persisted does not survive.
    /// </summary>
    private bool _saved;
    public bool McpSettingsChanged { get; private set; }

    private void ColorThemeCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_isLoadingTheme) return;
        if (ColorThemeCombo.SelectedItem is ComboBoxItem selected && selected.Tag is string theme)
            ThemeManager.Apply(theme);
    }

    private void LoadColorTheme()
    {
        _isLoadingTheme = true;
        foreach (ComboBoxItem item in ColorThemeCombo.Items)
        {
            if (item.Tag?.ToString() == App.ColorTheme)
            {
                ColorThemeCombo.SelectedItem = item;
                break;
            }
        }
        if (ColorThemeCombo.SelectedItem == null)
            ColorThemeCombo.SelectedIndex = 0;
        _isLoadingTheme = false;
    }

    private void SaveColorTheme(JsonNode root)
    {
        if (ColorThemeCombo.SelectedItem is ComboBoxItem selected && selected.Tag is string theme)
        {
            App.ColorTheme = theme;
            ThemeManager.Apply(theme);
        }

        root["color_theme"] = App.ColorTheme;
    }

    private void LoadTimeDisplayMode()
    {
        foreach (ComboBoxItem item in TimeDisplayModeCombo.Items)
        {
            if (item.Tag?.ToString() == App.TimeDisplayMode)
            {
                TimeDisplayModeCombo.SelectedItem = item;
                break;
            }
        }
        if (TimeDisplayModeCombo.SelectedItem == null)
            TimeDisplayModeCombo.SelectedIndex = 0;
    }

    private void SaveTimeDisplayMode(JsonNode root)
    {
        if (TimeDisplayModeCombo.SelectedItem is ComboBoxItem selected && selected.Tag is string mode)
        {
            App.TimeDisplayMode = mode;
            if (System.Enum.TryParse<TimeDisplayMode>(mode, out var tdm))
                ServerTimeHelper.CurrentDisplayMode = tdm;
        }

        root["time_display_mode"] = App.TimeDisplayMode;
    }

    /// <summary>
    /// #2413: gates <c>MainWindow.CheckForUpdatesOnStartupAsync</c> and defaults to on. Written through its own
    /// <see cref="App.WriteSetting"/> call, not <c>SaveAlertSettings</c>: it is application behavior, so it must not gray out
    /// with the "Enable notifications" switch, Restore Defaults must not reset it, and it is no alert setting:
    /// the alert Save neither sets nor writes it. AboutWindow's check stays unconditional because
    /// opening About is asking. Lite has no Help menu, so the tooltip says "the sidebar's About button".
    /// </summary>
    private void LoadCheckForUpdates()
    {
        CheckForUpdatesOnStartupCheckBox.IsChecked = App.CheckForUpdatesOnStartup;
    }

    private void SaveCheckForUpdates(JsonNode root)
    {
        App.CheckForUpdatesOnStartup = CheckForUpdatesOnStartupCheckBox.IsChecked == true;

        root["check_for_updates_on_startup"] = App.CheckForUpdatesOnStartup;
    }

    private void LoadAlertSettings()
    {
        MinimizeToTrayCheckBox.IsChecked = App.MinimizeToTray;
        AlertsEnabledCheckBox.IsChecked = App.AlertsEnabled;
        NotifyConnectionCheckBox.IsChecked = App.NotifyConnectionChanges;
        NotifyConnectionDownAtStartupCheckBox.IsChecked = App.NotifyConnectionDownAtStartup;
        ConnectionRefireMinutesBox.Text = App.ConnectionRefireMinutes.ToString();
        NotifyAgHealthCheckBox.IsChecked = App.NotifyAgHealth;
        AgLagAlertSecondsBox.Text = App.AgLagAlertSeconds.ToString();
        AgRedoQueueAlertKbBox.Text = App.AgRedoQueueAlertKb.ToString();
        AgDisconnectRefireMinutesBox.Text = App.AgDisconnectRefireMinutes.ToString();
        AlertCpuCheckBox.IsChecked = App.AlertCpuEnabled;
        AlertCpuThresholdBox.Text = App.AlertCpuThreshold.ToString();
        AlertCpuModeBox.SelectedIndex = App.AlertCpuMode == CpuAlertMode.SqlOnly ? 1 : 0;
        AlertBlockingCheckBox.IsChecked = App.AlertBlockingEnabled;
        AlertBlockingThresholdBox.Text = App.AlertBlockingThreshold.ToString();
        AlertBlockingWaitSecondsBox.Text = App.AlertBlockingWaitSecondsThreshold.ToString();
        AlertDeadlockCheckBox.IsChecked = App.AlertDeadlockEnabled;
        AlertDeadlockThresholdBox.Text = App.AlertDeadlockThreshold.ToString();
        AlertPoisonWaitCheckBox.IsChecked = App.AlertPoisonWaitEnabled;
        AlertRunnableQueueCheckBox.IsChecked = App.AlertRunnableQueueEnabled;
        AlertRunnableQueueWarningBox.Text = App.AlertRunnableQueueWarningPerScheduler.ToString();
        AlertRunnableQueueCriticalBox.Text = App.AlertRunnableQueueCriticalPerScheduler.ToString();
        AlertClientTimeoutsCheckBox.IsChecked = App.AlertClientTimeoutsEnabled;
        AlertClientTimeoutsWarningBox.Text = App.AlertClientTimeoutsWarningPerMinute.ToString();
        AlertClientTimeoutsCriticalBox.Text = App.AlertClientTimeoutsCriticalPerMinute.ToString();
        AlertClientTimeoutsWarningMultipleBox.Text = App.AlertClientTimeoutsWarningMultiple.ToString();
        AlertClientTimeoutsCriticalMultipleBox.Text = App.AlertClientTimeoutsCriticalMultiple.ToString();
        AlertLongRunningQueryCheckBox.IsChecked = App.AlertLongRunningQueryEnabled;
        AlertLongRunningQueryThresholdBox.Text = App.AlertLongRunningQueryThresholdMinutes.ToString();
        AlertLongRunningQueryMaxResultsBox.Text = App.AlertLongRunningQueryMaxResults.ToString();
        LrqExcludeSpServerDiagnosticsCheckBox.IsChecked = App.AlertLongRunningQueryExcludeSpServerDiagnostics;
        LrqExcludeWaitForCheckBox.IsChecked = App.AlertLongRunningQueryExcludeWaitFor;
        LrqExcludeBackupsCheckBox.IsChecked = App.AlertLongRunningQueryExcludeBackups;
        LrqExcludeMiscWaitsCheckBox.IsChecked = App.AlertLongRunningQueryExcludeMiscWaits;
        LrqExcludeCdcCheckBox.IsChecked = App.AlertLongRunningQueryExcludeCdc;
        FillList(AlertLrqExcludedProgramNamePrefixesBox, App.AlertLongRunningQueryExcludedProgramNamePrefixes);
        FillList(AlertLrqExcludedLoginsBox, App.AlertLongRunningQueryExcludedLogins);
        FillList(AlertExcludedDatabasesBox, App.AlertExcludedDatabases);
        FillList(AlertExcludedVolumesBox, App.AlertExcludedVolumes);
        AlertTempDbSpaceCheckBox.IsChecked = App.AlertTempDbSpaceEnabled;
        AlertTempDbSpaceThresholdBox.Text = App.AlertTempDbSpaceThresholdPercent.ToString();
        AlertTempDbLogSpaceCheckBox.IsChecked = App.AlertTempDbLogSpaceEnabled;
        AlertTempDbLogSpaceThresholdBox.Text = App.AlertTempDbLogSpaceThresholdPercent.ToString();
        AlertTempDbGrowthFitCheckBox.IsChecked = App.AlertTempDbGrowthFitEnabled;
        AlertInstanceRestartedCheckBox.IsChecked = App.AlertInstanceRestartedEnabled;
        AlertMemoryDumpsCheckBox.IsChecked = App.AlertMemoryDumpsEnabled;
        AlertSevereErrorCheckBox.IsChecked = App.AlertSevereErrorEnabled;
        AlertWaitPileupCheckBox.IsChecked = App.AlertWaitPileupEnabled;
        AlertWaitPileupWarningBox.Text = App.AlertWaitPileupWarningRequests.ToString();
        AlertWaitPileupCriticalBox.Text = App.AlertWaitPileupCriticalRequests.ToString();
        AlertWaitPileupWindowBox.Text = App.AlertWaitPileupWindowMinutes.ToString();
        AlertLowDiskCheckBox.IsChecked = App.AlertLowDiskEnabled;
        AlertLowDiskThresholdPercentBox.Text = App.AlertLowDiskThresholdPercent.ToString();
        AlertLowDiskThresholdGbBox.Text = App.AlertLowDiskThresholdGb.ToString();
        AlertPvsCheckBox.IsChecked = App.AlertPvsEnabled;
        AlertPvsThresholdPercentBox.Text = App.AlertPvsThresholdPercent.ToString();
        AlertPvsFloorGbBox.Text = App.AlertPvsFloorGb.ToString();
        AlertFileGrowthCheckBox.IsChecked = App.AlertFileGrowthEnabled;
        AlertFileGrowthRiseMbBox.Text = App.AlertFileGrowthRiseMb.ToString();
        AlertFileGrowthVolumePercentBox.Text = App.AlertFileGrowthVolumePercent.ToString();
        AlertFileGrowthLookbackMinutesBox.Text = App.AlertFileGrowthLookbackMinutes.ToString();
        AlertLongRunningJobCheckBox.IsChecked = App.AlertLongRunningJobEnabled;
        AlertLongRunningJobMultiplierBox.Text = App.AlertLongRunningJobMultiplier.ToString();
        AlertLongRunningJobMaxMinutesBox.Text = App.AlertLongRunningJobMaxMinutes.ToString();
        AlertFailedJobCheckBox.IsChecked = App.AlertFailedJobEnabled;
        AlertFailedJobLookbackBox.Text = App.AlertFailedJobLookbackMinutes.ToString();
        AlertDatabaseStateCheckBox.IsChecked = App.AlertDatabaseStateEnabled;
        AlertCooldownBox.Text = App.AlertCooldownMinutes.ToString();
        EmailCooldownBox.Text = App.EmailCooldownMinutes.ToString();
        AlertDeliveryModeBox.SelectedIndex = App.AlertDeliveryMode == AlertNotificationMode.PerEvent ? 1 : 0;
        AlertPerEventMaxBox.Text = App.AlertPerEventMaxPerCycle.ToString();
        MuteRuleDefaultExpirationCombo.SelectedIndex = App.MuteRuleDefaultExpiration switch
        {
            "1 hour" => 0,
            "24 hours" => 1,
            "7 days" => 2,
            _ => 3
        };
        LogAlertDismissalsCheckBox.IsChecked = App.LogAlertDismissals;
        AnalysisEnabledCheckBox.IsChecked = App.AnalysisEnabled;
        QueryStoreBackfillCheckBox.IsChecked = App.QueryStoreBackfillEnabled;
        AnalysisNotificationsCheckBox.IsChecked = App.AnalysisNotificationsEnabled;
        AnalysisIntervalBox.Text = App.AnalysisIntervalMinutes.ToString();
        AnalysisNotifySeverityBox.Text = SettingsNumberText.Format(App.AnalysisNotifySeverity);
        AnalysisNotifyCooldownBox.Text = App.AnalysisNotifyCooldownMinutes.ToString();
        /* #3712: checked = digest (the shipped default), unchecked = page. */
        AnalysisUncorroboratedDigestCheckBox.IsChecked = App.AnalysisUncorroboratedRoute == FindingRoute.Digest;
        UpdateAlertControlStates();
    }

    /// <summary>
    /// Mutates the alert keys on the shared document (#2433). The bool means whether every box validated. The write reports
    /// separately.
    /// </summary>
    private bool SaveAlertSettings(JsonNode root)
    {
        var validationErrors = new SettingsValidationErrors();
        ApplyAlertSettings(root, validationErrors);
        return ReportRefused(validationErrors, "alert");
    }

    /// <summary>Names the values a writer refused, in one message, and opens their tab. True when there are none.</summary>
    private bool ReportRefused(SettingsValidationErrors validationErrors, string group)
    {
        if (validationErrors.Count > 0)
        {
            foreach (var (message, source) in validationErrors.Messages.Zip(validationErrors.Sources))
            {
                _saveErrors.Add(message, source);
            }
            /* #5846: the field may sit on a tab that is not showing. Open the first tab holding one, and name each
               message's tab, so the warning never points at a page the operator cannot see. */
            SelectFirstTabWithError(validationErrors);
            MessageBox.Show(
                $"Some {group} settings have invalid values and were not changed:\n\n" +
                string.Join("\n", DescribeErrors(validationErrors)),
                "Settings", MessageBoxButton.OK, MessageBoxImage.Warning);
            return false;
        }

        return true;
    }

    /// <summary>The text of each exclusion list box when it was filled or last saved. A box that still shows it was not edited.</summary>
    private readonly Dictionary<System.Windows.Controls.TextBox, string> _listTextAsFilled = new();

    /// <summary>The list texts of a Save whose file is not written yet. After a failed write the boxes still count as edited, so the next Save takes their text again.</summary>
    private readonly Dictionary<System.Windows.Controls.TextBox, string> _listTextApplied = new();

    /// <summary>The file holds this Save now: its list texts count as saved, and its mail account is not taken back by a later Save that fails.</summary>
    internal void SettingsWritten()
    {
        _smtpAccountBeforeSave = null;
        foreach (var (box, text) in _listTextApplied)
        {
            _listTextAsFilled[box] = text;
        }
    }

    private void FillList(System.Windows.Controls.TextBox box, List<string> entries)
    {
        box.Text = SettingsListText.Join(entries);
        _listTextAsFilled[box] = box.Text;
    }

    /// <summary>The list a Save takes from a box: <paramref name="current"/> while the box is unedited, so a change
    /// <c>update_alert_settings</c> made since the window opened stays. Otherwise the box's text.</summary>
    private List<string> ReadList(System.Windows.Controls.TextBox box, List<string> current, Func<string?, List<string>> split) =>
        _listTextAsFilled.TryGetValue(box, out var filled) && string.Equals(box.Text, filled, StringComparison.Ordinal)
            ? current.ToList()
            : split(box.Text);

    /// <summary>Reads a whole-number box. A value that is not a number from <paramref name="min"/> to <paramref name="max"/> adds one error
    /// naming the box, so Save stops instead of changing the value (#12944).</summary>
    private static bool WholeNumberBox(
        System.Windows.Controls.TextBox box, long min, long max, string label, SettingsValidationErrors errors, out long value, bool zeroIsOff = false)
    {
        if (long.TryParse(box.Text, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out value)
            && value >= min && value <= max)
            return true;

        var range = max == int.MaxValue
            ? string.Create(System.Globalization.CultureInfo.InvariantCulture, $"of {min} or more")
            : string.Create(System.Globalization.CultureInfo.InvariantCulture, $"from {min} to {max}");
        errors.Add($"{label} must be a whole number {range}{(zeroIsOff ? " (0 = off)" : "")}.", box);
        return false;
    }

    private static bool WholeNumberBox(
        System.Windows.Controls.TextBox box, int min, int max, string label, SettingsValidationErrors errors, out int value, bool zeroIsOff = false)
    {
        var ok = WholeNumberBox(box, (long)min, max, label, errors, out long parsed, zeroIsOff);
        value = ok ? (int)parsed : 0;
        return ok;
    }

    /// <summary>Applies the alert and analysis controls to <see cref="App"/> and <paramref name="root"/>, adding each
    /// value it refuses to <paramref name="validationErrors"/> with the control it came from (a refused value keeps
    /// its stored one).</summary>
    internal void ApplyAlertSettings(JsonNode root, SettingsValidationErrors validationErrors)
    {
        _listTextApplied.Clear();
        App.MinimizeToTray = MinimizeToTrayCheckBox.IsChecked == true;
        App.AlertsEnabled = AlertsEnabledCheckBox.IsChecked == true;
        App.NotifyConnectionChanges = NotifyConnectionCheckBox.IsChecked == true;
        App.NotifyConnectionDownAtStartup = NotifyConnectionDownAtStartupCheckBox.IsChecked == true;
        if (WholeNumberBox(ConnectionRefireMinutesBox, 0, 1440, "Re-alert while a problem lasts every (min)", validationErrors, out var refireValue, zeroIsOff: true))
            App.ConnectionRefireMinutes = refireValue;
        App.NotifyAgHealth = NotifyAgHealthCheckBox.IsChecked == true;
        if (WholeNumberBox(AgLagAlertSecondsBox, 0, 86400, "Alert when a secondary is behind by (sec)", validationErrors, out var aglagValue, zeroIsOff: true))
            App.AgLagAlertSeconds = aglagValue;
        if (WholeNumberBox(AgRedoQueueAlertKbBox, 0L, 1073741824L, "Redo queue reaches (KB)", validationErrors, out var redoValue, zeroIsOff: true))
            App.AgRedoQueueAlertKb = redoValue;
        if (WholeNumberBox(AgDisconnectRefireMinutesBox, 0, 1440, "Re-alert while a replica is still disconnected every (min)", validationErrors, out var agreValue, zeroIsOff: true))
            App.AgDisconnectRefireMinutes = agreValue;
        App.AlertCpuEnabled = AlertCpuCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertCpuThresholdBox, 1, 100, "CPU above (%)", validationErrors, out var cpuValue))
            App.AlertCpuThreshold = cpuValue;
        App.AlertCpuMode = AlertCpuModeBox.SelectedIndex == 1 ? CpuAlertMode.SqlOnly : CpuAlertMode.Total;
        App.AlertBlockingEnabled = AlertBlockingCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertBlockingThresholdBox, PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue, "Blocking events", validationErrors, out var blkValue))
            App.AlertBlockingThreshold = blkValue;
        /* #1839: 0 is this setting's OFF value, so the range starts at 0. */
        if (WholeNumberBox(AlertBlockingWaitSecondsBox, 0, int.MaxValue, "Long blocking wait (seconds)", validationErrors, out var bwaitValue, zeroIsOff: true))
            App.AlertBlockingWaitSecondsThreshold = bwaitValue;
        App.AlertDeadlockEnabled = AlertDeadlockCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertDeadlockThresholdBox, PostgresAlertEvaluator.CountThresholdFloor, int.MaxValue, "Deadlocks", validationErrors, out var dlValue))
            App.AlertDeadlockThreshold = dlValue;
        App.AlertPoisonWaitEnabled = AlertPoisonWaitCheckBox.IsChecked == true;
        App.AlertRunnableQueueEnabled = AlertRunnableQueueCheckBox.IsChecked == true;
        /* #5641: the pair is checked together (RunnableQueueBarsInput): the engine's ClampBars rules, refused with a
           message instead of clamped silently, and applied both-or-neither. */
        var queueErrors = new List<string>();
        var (queueWarning, queueCritical) = RunnableQueueBarsInput.Validate(
            AlertRunnableQueueWarningBox.Text, AlertRunnableQueueCriticalBox.Text, queueErrors);
        if (queueErrors.Count == 0)
        {
            App.AlertRunnableQueueWarningPerScheduler = queueWarning;
            App.AlertRunnableQueueCriticalPerScheduler = queueCritical;
        }
        else
        {
            validationErrors.AddRange(queueErrors, AlertRunnableQueueWarningBox);
        }
        /* #5640: the Client Timeouts pair, the same both-or-neither check (ClientTimeoutsBarsInput), whatever the switch says. */
        App.AlertClientTimeoutsEnabled = AlertClientTimeoutsCheckBox.IsChecked == true;
        var timeoutErrors = new List<string>();
        var (timeoutWarning, timeoutCritical) = ClientTimeoutsBarsInput.Validate(
            AlertClientTimeoutsWarningBox.Text, AlertClientTimeoutsCriticalBox.Text, timeoutErrors);
        if (timeoutErrors.Count == 0)
        {
            App.AlertClientTimeoutsWarningPerMinute = timeoutWarning;
            App.AlertClientTimeoutsCriticalPerMinute = timeoutCritical;
        }
        else
        {
            validationErrors.AddRange(timeoutErrors, AlertClientTimeoutsWarningBox);
        }
        /* #5736: the two multiples, the same both-or-neither rule (each a whole number of at least 1, Critical never below Warning). */
        var multipleErrors = new List<string>();
        var (multipleWarning, multipleCritical) = ClientTimeoutsBarsInput.ValidateMultiples(
            AlertClientTimeoutsWarningMultipleBox.Text, AlertClientTimeoutsCriticalMultipleBox.Text, multipleErrors);
        if (multipleErrors.Count == 0)
        {
            App.AlertClientTimeoutsWarningMultiple = multipleWarning;
            App.AlertClientTimeoutsCriticalMultiple = multipleCritical;
        }
        else
        {
            validationErrors.AddRange(multipleErrors, AlertClientTimeoutsWarningMultipleBox);
        }
        App.AlertLongRunningQueryEnabled = AlertLongRunningQueryCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertLongRunningQueryThresholdBox, 1, int.MaxValue, "Long-running queries over (minutes)", validationErrors, out var lrqValue))
            App.AlertLongRunningQueryThresholdMinutes = lrqValue;
        if (WholeNumberBox(AlertLongRunningQueryMaxResultsBox, 1, 1000, "Long-running queries return up to (results)", validationErrors, out var lrqmaxValue))
            App.AlertLongRunningQueryMaxResults = lrqmaxValue;
        App.AlertLongRunningQueryExcludeSpServerDiagnostics = LrqExcludeSpServerDiagnosticsCheckBox.IsChecked == true;
        App.AlertLongRunningQueryExcludeWaitFor = LrqExcludeWaitForCheckBox.IsChecked == true;
        App.AlertLongRunningQueryExcludeBackups = LrqExcludeBackupsCheckBox.IsChecked == true;
        App.AlertLongRunningQueryExcludeMiscWaits = LrqExcludeMiscWaitsCheckBox.IsChecked == true;
        App.AlertLongRunningQueryExcludeCdc = LrqExcludeCdcCheckBox.IsChecked == true;
        /* #3653 (A5, Q5): one entry per line in the box, normalised through the shared rule (trim, blanks dropped,
           case-insensitive dedupe) so the list the engine reads is the list the card shows. An emptied box is an
           EMPTY list, persisted as such below: the seeded defaults are defaults, and clearing one is the
           operator's decision to evaluate that arm's sessions. */
        /* #12805: the same limit the web and update_alert_settings give these lists. A refused list keeps the stored one. */
        var excludedPrefixes = ReadList(AlertLrqExcludedProgramNamePrefixesBox, App.AlertLongRunningQueryExcludedProgramNamePrefixes, SettingsListText.SplitLines);
        if (LongRunningQueryExclusions.Refusal(excludedPrefixes, "Excluded program name prefixes") is { } tooManyPrefixes)
            validationErrors.Add(tooManyPrefixes, AlertLrqExcludedProgramNamePrefixesBox);
        else
        {
            App.AlertLongRunningQueryExcludedProgramNamePrefixes = LongRunningQueryExclusions.Normalize(excludedPrefixes).ToList();
            _listTextApplied[AlertLrqExcludedProgramNamePrefixesBox] = AlertLrqExcludedProgramNamePrefixesBox.Text;
        }
        var excludedLogins = ReadList(AlertLrqExcludedLoginsBox, App.AlertLongRunningQueryExcludedLogins, SettingsListText.SplitLines);
        if (LongRunningQueryExclusions.Refusal(excludedLogins, "Excluded logins") is { } tooManyLogins)
            validationErrors.Add(tooManyLogins, AlertLrqExcludedLoginsBox);
        else
        {
            App.AlertLongRunningQueryExcludedLogins = LongRunningQueryExclusions.Normalize(excludedLogins).ToList();
            _listTextApplied[AlertLrqExcludedLoginsBox] = AlertLrqExcludedLoginsBox.Text;
        }
        App.AlertExcludedDatabases = ReadList(AlertExcludedDatabasesBox, App.AlertExcludedDatabases, SettingsListText.SplitLines);
        App.AlertExcludedVolumes = ReadList(AlertExcludedVolumesBox, App.AlertExcludedVolumes, text => VolumeExclusions.Normalize(SettingsListText.SplitLinesAndCommas(text)).ToList());
        _listTextApplied[AlertExcludedDatabasesBox] = AlertExcludedDatabasesBox.Text;
        _listTextApplied[AlertExcludedVolumesBox] = AlertExcludedVolumesBox.Text;
        App.AlertTempDbSpaceEnabled =AlertTempDbSpaceCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertTempDbSpaceThresholdBox, 1, 100, "tempdb space usage over (%)", validationErrors, out var tdbValue))
            App.AlertTempDbSpaceThresholdPercent = tdbValue;
        App.AlertTempDbLogSpaceEnabled = AlertTempDbLogSpaceCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertTempDbLogSpaceThresholdBox, 1, 100, "tempdb log used over (%)", validationErrors, out var tdblogValue))
            App.AlertTempDbLogSpaceThresholdPercent = tdblogValue;
        App.AlertTempDbGrowthFitEnabled = AlertTempDbGrowthFitCheckBox.IsChecked == true;
        App.AlertInstanceRestartedEnabled = AlertInstanceRestartedCheckBox.IsChecked == true;
        App.AlertMemoryDumpsEnabled = AlertMemoryDumpsCheckBox.IsChecked == true;
        App.AlertSevereErrorEnabled = AlertSevereErrorCheckBox.IsChecked == true;
        /* #10153: the Wait Pile-up pair is checked together (WaitPileupSettingsInput), both-or-neither like the Runnable Queue pair, and the window
           on its own; whatever the switch says. */
        App.AlertWaitPileupEnabled = AlertWaitPileupCheckBox.IsChecked == true;
        var pileupErrors = new List<string>();
        var (pileupWarning, pileupCritical) = WaitPileupSettingsInput.ValidateBars(
            AlertWaitPileupWarningBox.Text, AlertWaitPileupCriticalBox.Text, pileupErrors);
        if (pileupErrors.Count == 0)
        {
            App.AlertWaitPileupWarningRequests = pileupWarning;
            App.AlertWaitPileupCriticalRequests = pileupCritical;
        }
        else
        {
            validationErrors.AddRange(pileupErrors, AlertWaitPileupWarningBox);
        }
        var pileupWindowErrors = new List<string>();
        var pileupWindow = WaitPileupSettingsInput.ValidateWindow(AlertWaitPileupWindowBox.Text, pileupWindowErrors);
        if (pileupWindowErrors.Count == 0)
        {
            App.AlertWaitPileupWindowMinutes = pileupWindow;
        }
        else
        {
            validationErrors.AddRange(pileupWindowErrors, AlertWaitPileupWindowBox);
        }
        App.AlertLowDiskEnabled = AlertLowDiskCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertLowDiskThresholdPercentBox, 0, 100, "Volume free space under (%)", validationErrors, out var ldpValue))
            App.AlertLowDiskThresholdPercent = ldpValue;
        if (WholeNumberBox(AlertLowDiskThresholdGbBox, 0, int.MaxValue, "Volume free space under (GB)", validationErrors, out var ldgValue))
            App.AlertLowDiskThresholdGb = ldgValue;
        App.AlertPvsEnabled = AlertPvsCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertPvsThresholdPercentBox, 0, 100, "Version store (PVS) over (% of database)", validationErrors, out var pvspValue))
            App.AlertPvsThresholdPercent = pvspValue;
        if (WholeNumberBox(AlertPvsFloorGbBox, 0, int.MaxValue, "Version store (PVS) at least (GB)", validationErrors, out var pvsfValue))
            App.AlertPvsFloorGb = pvsfValue;
        App.AlertFileGrowthEnabled = AlertFileGrowthCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertFileGrowthRiseMbBox, 0, int.MaxValue, "Database file growing over (MB/hr)", validationErrors, out var riseValue, zeroIsOff: true))
            App.AlertFileGrowthRiseMb = riseValue;
        if (WholeNumberBox(AlertFileGrowthVolumePercentBox, 0, 100, "Database file over (% of its volume)", validationErrors, out var vpctValue, zeroIsOff: true))
            App.AlertFileGrowthVolumePercent = vpctValue;
        if (WholeNumberBox(AlertFileGrowthLookbackMinutesBox, 5, 1440, "Database file growth averaged over (min)", validationErrors, out var lookValue))
            App.AlertFileGrowthLookbackMinutes = lookValue;
        App.AlertLongRunningJobEnabled = AlertLongRunningJobCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertLongRunningJobMultiplierBox, 2, 20, "Agent jobs running over (x historical average)", validationErrors, out var multValue))
            App.AlertLongRunningJobMultiplier = multValue;
        if (WholeNumberBox(AlertLongRunningJobMaxMinutesBox, 0, 10080, "The Long-Running Job limit (minutes)", validationErrors, out var jobMaxMinutes, zeroIsOff: true))
            App.AlertLongRunningJobMaxMinutes = jobMaxMinutes;
        App.AlertFailedJobEnabled = AlertFailedJobCheckBox.IsChecked == true;
        if (WholeNumberBox(AlertFailedJobLookbackBox, 1, 1440, "Agent job failed in the last (minutes)", validationErrors, out var jobfValue))
            App.AlertFailedJobLookbackMinutes = jobfValue;
        App.AlertDatabaseStateEnabled = AlertDatabaseStateCheckBox.IsChecked == true;
        /* #5881: the value saved is held in a local, not read back from App.AlertCooldownMinutes at the root write below:
           another thread can rewrite that process-wide static between the parse and the write, and the file then carries
           a value the operator never typed. A refused value keeps the stored one. */
        var alertCooldownToSave = App.AlertCooldownMinutes;
        if (int.TryParse(AlertCooldownBox.Text, out var alertCooldown) && alertCooldown >= 1 && alertCooldown <= 120)
        {
            alertCooldownToSave = alertCooldown;
            App.AlertCooldownMinutes = alertCooldown;
        }
        else
            validationErrors.Add("Tray notification cooldown must be between 1 and 120 minutes.", AlertCooldownBox);
        if (int.TryParse(EmailCooldownBox.Text, out var emailCooldown) && emailCooldown >= 1 && emailCooldown <= 120)
            App.EmailCooldownMinutes = emailCooldown;
        else
            validationErrors.Add("Email alert cooldown must be between 1 and 120 minutes.", EmailCooldownBox);
        App.AlertDeliveryMode = AlertDeliveryModeBox.SelectedIndex == 1 ? AlertNotificationMode.PerEvent : AlertNotificationMode.Summary;
        if (int.TryParse(AlertPerEventMaxBox.Text, out var perEventMax) && perEventMax >= 1 && perEventMax <= 100)
            App.AlertPerEventMaxPerCycle = perEventMax;
        else
            validationErrors.Add("Per-event max-per-cycle must be between 1 and 100.", AlertPerEventMaxBox);
        App.MuteRuleDefaultExpiration = (MuteRuleDefaultExpirationCombo.SelectedItem as ComboBoxItem)?.Content?.ToString() ?? "24 hours";
        App.LogAlertDismissals = LogAlertDismissalsCheckBox.IsChecked == true;
        App.AnalysisEnabled = AnalysisEnabledCheckBox.IsChecked == true;
        App.QueryStoreBackfillEnabled = QueryStoreBackfillCheckBox.IsChecked == true;
        App.AnalysisNotificationsEnabled = AnalysisNotificationsCheckBox.IsChecked == true;
        if (int.TryParse(AnalysisIntervalBox.Text, out var analysisInterval) && analysisInterval >= 5 && analysisInterval <= 360)
            App.AnalysisIntervalMinutes = analysisInterval;
        else
            validationErrors.Add("Analysis interval must be between 5 and 360 minutes.", AnalysisIntervalBox);
        if (double.TryParse(AnalysisNotifySeverityBox.Text, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var analysisSeverity)
            && analysisSeverity >= 0.0 && analysisSeverity <= 2.0)
            App.AnalysisNotifySeverity = analysisSeverity;
        else
            validationErrors.Add("Analysis notify severity must be between 0.0 and 2.0.", AnalysisNotifySeverityBox);
        /* Same range App.LoadAlertSettings clamps this key to on read, so the value the box accepts and the
           value the next launch honors can never disagree -- Lite's settings adapter passes the static
           straight through to AnalysisNotificationService without a second clamp. */
        if (int.TryParse(AnalysisNotifyCooldownBox.Text, out var analysisCooldown) && analysisCooldown >= 30 && analysisCooldown <= 10080)
            App.AnalysisNotifyCooldownMinutes = analysisCooldown;
        else
            validationErrors.Add("Analysis re-notify cooldown must be between 30 and 10080 minutes.", AnalysisNotifyCooldownBox);
        /* #3712: the checkbox IS the route — no third state, so no validation arm. */
        App.AnalysisUncorroboratedRoute = AnalysisUncorroboratedDigestCheckBox.IsChecked == true
            ? FindingRoute.Digest
            : FindingRoute.Page;

        root["minimize_to_tray"] = App.MinimizeToTray;
        /* #9639: the keys are written by WriteAlertKeys, the method update_alert_settings calls over MCP too. */
        WriteAlertKeys(root, alertCooldownToSave);
    }

    /// <summary>The one writer of the alert and analysis keys in settings.json (#9639). Save (through <see cref="ApplyAlertSettings"/>)
    /// and the MCP <c>update_alert_settings</c> tool both set the <see cref="App"/> statics and then call this, so the two cannot
    /// disagree about which keys exist. <paramref name="alertCooldownMinutes"/> is the value the caller just set, passed in rather than
    /// re-read from the static (#5881: another thread can rewrite the static between the set and this write).</summary>
    internal static void WriteAlertKeys(JsonNode root, int alertCooldownMinutes)
    {
        root["alerts_enabled"] = App.AlertsEnabled;
        root["notify_connection_changes"] = App.NotifyConnectionChanges;
        root["notify_connection_down_at_startup"] = App.NotifyConnectionDownAtStartup;
        root["connection_refire_minutes"] = App.ConnectionRefireMinutes;
        root["notify_ag_health"] = App.NotifyAgHealth;
        root["ag_lag_alert_seconds"] = App.AgLagAlertSeconds;
        root["ag_redo_queue_alert_kb"] = App.AgRedoQueueAlertKb;
        root["ag_disconnect_refire_minutes"] = App.AgDisconnectRefireMinutes;
        root["alert_cpu_enabled"] = App.AlertCpuEnabled;
        root["alert_cpu_threshold"] = App.AlertCpuThreshold;
        root["alert_cpu_mode"] = App.AlertCpuMode.ToString();
        root["alert_blocking_enabled"] = App.AlertBlockingEnabled;
        root["alert_blocking_threshold"] = App.AlertBlockingThreshold;
        root["alert_blocking_wait_seconds_threshold"] = App.AlertBlockingWaitSecondsThreshold;
        root["alert_blocking_defaults_applied"] = true;  /* #7083: the marker that makes a saved 1 / 0 count as a choice, see the loader in App.xaml.cs */
        root["alert_deadlock_enabled"] = App.AlertDeadlockEnabled;
        root["alert_deadlock_threshold"] = App.AlertDeadlockThreshold;
        root["alert_database_state_enabled"] = App.AlertDatabaseStateEnabled;
        root["alert_poison_wait_enabled"] = App.AlertPoisonWaitEnabled;
        root["alert_poison_wait_threshold_ms"] = App.AlertPoisonWaitThresholdMs;
        root["alert_runnable_queue_enabled"] = App.AlertRunnableQueueEnabled;
        root["alert_runnable_queue_warning_per_scheduler"] = App.AlertRunnableQueueWarningPerScheduler;
        root["alert_runnable_queue_critical_per_scheduler"] = App.AlertRunnableQueueCriticalPerScheduler;
        App.WriteClientTimeoutsSwitch(root);
        root["alert_client_timeouts_warning_per_minute"] = App.AlertClientTimeoutsWarningPerMinute;
        root["alert_client_timeouts_critical_per_minute"] = App.AlertClientTimeoutsCriticalPerMinute;
        root["alert_client_timeouts_warning_multiple"] = App.AlertClientTimeoutsWarningMultiple;
        root["alert_client_timeouts_critical_multiple"] = App.AlertClientTimeoutsCriticalMultiple;
        root["alert_long_running_query_enabled"] = App.AlertLongRunningQueryEnabled;
        root["alert_long_running_query_threshold_minutes"] = App.AlertLongRunningQueryThresholdMinutes;
        root["alert_long_running_query_max_results"] = App.AlertLongRunningQueryMaxResults;
        root["alert_long_running_query_exclude_sp_server_diagnostics"] = App.AlertLongRunningQueryExcludeSpServerDiagnostics;
        root["alert_long_running_query_exclude_waitfor"] = App.AlertLongRunningQueryExcludeWaitFor;
        root["alert_long_running_query_exclude_backups"] = App.AlertLongRunningQueryExcludeBackups;
        root["alert_long_running_query_exclude_misc_waits"] = App.AlertLongRunningQueryExcludeMiscWaits;
        root["alert_long_running_query_exclude_cdc"] = App.AlertLongRunningQueryExcludeCdc;
        var dbArray = new System.Text.Json.Nodes.JsonArray();
        foreach (var db in App.AlertExcludedDatabases) dbArray.Add(db);
        root["alert_excluded_databases"] = dbArray;
        var volumeArray = new System.Text.Json.Nodes.JsonArray();
        foreach (var volume in App.AlertExcludedVolumes) volumeArray.Add(volume);
        root["alert_excluded_volumes"] = volumeArray;
        var lrqProgramArray = new System.Text.Json.Nodes.JsonArray();
        foreach (var name in App.AlertLongRunningQueryExcludedProgramNamePrefixes) lrqProgramArray.Add(name);
        root["alert_long_running_query_excluded_program_name_prefixes"] = lrqProgramArray;
        var lrqLoginArray = new System.Text.Json.Nodes.JsonArray();
        foreach (var login in App.AlertLongRunningQueryExcludedLogins) lrqLoginArray.Add(login);
        root["alert_long_running_query_excluded_logins"] = lrqLoginArray;
        root["alert_tempdb_space_enabled"] = App.AlertTempDbSpaceEnabled;
        root["alert_tempdb_space_threshold_percent"] = App.AlertTempDbSpaceThresholdPercent;
        root["alert_tempdb_log_space_enabled"] = App.AlertTempDbLogSpaceEnabled;
        root["alert_tempdb_log_space_threshold_percent"] = App.AlertTempDbLogSpaceThresholdPercent;
        root["alert_tempdb_growth_fit_enabled"] = App.AlertTempDbGrowthFitEnabled;
        root["alert_instance_restarted_enabled"] = App.AlertInstanceRestartedEnabled;
        root["alert_memory_dumps_enabled"] = App.AlertMemoryDumpsEnabled;
        root["alert_severe_error_enabled"] = App.AlertSevereErrorEnabled;
        root["alert_wait_pileup_enabled"] = App.AlertWaitPileupEnabled;
        root["alert_wait_pileup_warning_requests"] = App.AlertWaitPileupWarningRequests;
        root["alert_wait_pileup_critical_requests"] = App.AlertWaitPileupCriticalRequests;
        root["alert_wait_pileup_window_minutes"] = App.AlertWaitPileupWindowMinutes;
        root["alert_low_disk_enabled"] = App.AlertLowDiskEnabled;
        root["alert_low_disk_threshold_percent"] = App.AlertLowDiskThresholdPercent;
        root["alert_low_disk_threshold_gb"] = App.AlertLowDiskThresholdGb;
        root["alert_disk_critical_free_percent"] = App.AlertDiskCriticalFreePercent;
        root["alert_disk_critical_free_gb"] = App.AlertDiskCriticalFreeGb;
        root["alert_pvs_enabled"] = App.AlertPvsEnabled;
        root["alert_pvs_threshold_percent"] = App.AlertPvsThresholdPercent;
        root["alert_pvs_floor_gb"] = App.AlertPvsFloorGb;
        root["alert_file_growth_enabled"] = App.AlertFileGrowthEnabled;
        root["alert_file_growth_rise_mb"] = App.AlertFileGrowthRiseMb;
        root["alert_file_growth_volume_percent"] = App.AlertFileGrowthVolumePercent;
        root["alert_file_growth_lookback_minutes"] = App.AlertFileGrowthLookbackMinutes;
        root["alert_long_running_job_enabled"] = App.AlertLongRunningJobEnabled;
        root["alert_long_running_job_multiplier"] = App.AlertLongRunningJobMultiplier;
        root["alert_long_running_job_max_minutes"] = App.AlertLongRunningJobMaxMinutes;
        root["alert_failed_job_enabled"] = App.AlertFailedJobEnabled;
        root["alert_failed_job_lookback_minutes"] = App.AlertFailedJobLookbackMinutes;
        root["alert_cooldown_minutes"] = alertCooldownMinutes;
        root["email_cooldown_minutes"] = App.EmailCooldownMinutes;
        root["alert_delivery_mode"] = App.AlertDeliveryMode.ToString();
        root["alert_per_event_max_per_cycle"] = App.AlertPerEventMaxPerCycle;
        root["mute_rule_default_expiration"] = App.MuteRuleDefaultExpiration;
        root["log_alert_dismissals"] = App.LogAlertDismissals;
        root["analysis_enabled"] = App.AnalysisEnabled;
        root["query_store_backfill_enabled"] = App.QueryStoreBackfillEnabled;
        root["analysis_notifications_enabled"] = App.AnalysisNotificationsEnabled;
        root["analysis_interval_minutes"] = App.AnalysisIntervalMinutes;
        root["analysis_notify_severity"] = App.AnalysisNotifySeverity;
        root["analysis_notify_cooldown_minutes"] = App.AnalysisNotifyCooldownMinutes;
        /* #3712: persisted as its wire spelling ('digest' / 'page'), the one App.LoadAlertSettings parses back. */
        root["analysis_uncorroborated_route"] = App.AnalysisUncorroboratedRoute.ToWireText();
    }

    private void AlertsEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdateAlertControlStates();
    }

    private void RestoreAlertDefaultsButton_Click(object sender, RoutedEventArgs e)
    {
        AlertCpuThresholdBox.Text = "80";
        AlertCpuModeBox.SelectedIndex = 0; // Total
        AlertBlockingThresholdBox.Text = BlockingPageRule.CountThresholdDefault.ToString(CultureInfo.InvariantCulture);
        AlertBlockingWaitSecondsBox.Text = BlockingPageRule.WaitSecondsThresholdDefault.ToString(CultureInfo.InvariantCulture);
        AlertDeadlockThresholdBox.Text = "1";
        AlertRunnableQueueWarningBox.Text = RunnableQueueEvaluator.DefaultWarningPerScheduler.ToString(CultureInfo.InvariantCulture);
        AlertRunnableQueueCriticalBox.Text = RunnableQueueEvaluator.DefaultCriticalPerScheduler.ToString(CultureInfo.InvariantCulture);
        AlertWaitPileupWarningBox.Text = WaitPileupEvaluator.DefaultWarningRequests.ToString(CultureInfo.InvariantCulture);
        AlertWaitPileupCriticalBox.Text = WaitPileupEvaluator.DefaultCriticalRequests.ToString(CultureInfo.InvariantCulture);
        AlertWaitPileupWindowBox.Text = WaitPileupEvaluator.DefaultWindowMinutes.ToString(CultureInfo.InvariantCulture);
        AlertClientTimeoutsWarningBox.Text = AttentionEvaluator.DefaultWarningPerMinute.ToString(CultureInfo.InvariantCulture);
        AlertClientTimeoutsCriticalBox.Text = AttentionEvaluator.DefaultCriticalPerMinute.ToString(CultureInfo.InvariantCulture);
        AlertClientTimeoutsWarningMultipleBox.Text = AttentionBaselineMath.DefaultWarningMultiple.ToString(CultureInfo.InvariantCulture);
        AlertClientTimeoutsCriticalMultipleBox.Text = AttentionBaselineMath.DefaultCriticalMultiple.ToString(CultureInfo.InvariantCulture);
        AlertLongRunningQueryThresholdBox.Text = "30";
        AlertLongRunningQueryMaxResultsBox.Text = "5";
        AlertTempDbSpaceThresholdBox.Text = "80";
        AlertTempDbLogSpaceThresholdBox.Text = "80";
        AlertLowDiskThresholdPercentBox.Text = "10";
        AlertLowDiskThresholdGbBox.Text = "5";
        AlertPvsThresholdPercentBox.Text = "40";
        AlertPvsFloorGbBox.Text = "1";
        AlertFileGrowthRiseMbBox.Text = "10240";
        AlertFileGrowthVolumePercentBox.Text = "60";
        AlertFileGrowthLookbackMinutesBox.Text = "60";
        AlertLongRunningJobMultiplierBox.Text = "3";
        AlertLongRunningJobMaxMinutesBox.Text = "0";
        AlertFailedJobLookbackBox.Text = "60";
        AlertCooldownBox.Text = "5";
        EmailCooldownBox.Text = "15";
        AlertDeliveryModeBox.SelectedIndex = 0;
        AlertPerEventMaxBox.Text = AlertDefaults.PerEventMax.ToString(CultureInfo.InvariantCulture);
        AnalysisIntervalBox.Text = "30";
        AnalysisNotifySeverityBox.Text = "1.5";
        AnalysisNotifyCooldownBox.Text = "360";
        AnalysisUncorroboratedDigestCheckBox.IsChecked = true;
        /* Restored defaults are an edit, even where a box already showed them. */
        _listTextAsFilled.Clear();
        AlertExcludedDatabasesBox.Text = "";
        AlertExcludedVolumesBox.Text = "";
        /* #3653 (A5, Q5): "defaults" for the opt-out knob are the SEEDS, not empty boxes. */
        AlertLrqExcludedProgramNamePrefixesBox.Text = SettingsListText.Join(LongRunningQueryExclusions.DefaultProgramNamePrefixes);
        AlertLrqExcludedLoginsBox.Text = SettingsListText.Join(LongRunningQueryExclusions.DefaultLogins);
        MuteRuleDefaultExpirationCombo.SelectedIndex = 1; // 24 hours
        UpdateAlertPreviewText();
    }

    private void ManageMuteRulesButton_Click(object sender, RoutedEventArgs e)
    {
        if (_muteRuleService == null) return;
        var window = new ManageMuteRulesWindow(_muteRuleService,
            () => ServerConnection.SharedNames(_serverManager.GetAllServers(), s => s.DisplayNameWithIntent)) { Owner = this };
        window.ShowDialog();
    }

    private void ManageNotificationRoutesButton_Click(object sender, RoutedEventArgs e)
    {
        if (_routeStore == null || _dataService == null) return;
        var window = new NotificationRoutesWindow(_routeStore, _dataService, _serverManager) { Owner = this };
        window.ShowDialog();
    }

    private void ReviewAgentNotesButton_Click(object sender, RoutedEventArgs e)
    {
        if (_noteStore == null) return;
        var window = new InvestigationNotesWindow(_noteStore,
            () => ServerConnection.SharedNames(_serverManager.GetAllServers(), s => s.DisplayNameWithIntent)) { Owner = this };
        window.ShowDialog();
    }

    private void ConfigureDatabaseStatesButton_Click(object sender, RoutedEventArgs e)
    {
        var window = new DatabaseStateOverridesWindow(_serverManager) { Owner = this };
        window.ShowDialog();
    }

    private void UpdateAlertPreviewText()
    {
        var parts = new System.Collections.Generic.List<string>();

        if (AlertCpuCheckBox.IsChecked == true)
        {
            string cpuLabel = AlertCpuModeBox.SelectedIndex == 1 ? "SQL CPU" : "Total CPU";
            parts.Add($"{cpuLabel} > {AlertCpuThresholdBox.Text}%");
        }
        if (AlertBlockingCheckBox.IsChecked == true)
        {
            parts.Add($"blocking >= {AlertBlockingThresholdBox.Text}");
            /* #1839: only summarize the wait gate when it is actually on (0 = off). */
            if (int.TryParse(AlertBlockingWaitSecondsBox.Text, out var blockingWaitPreview) && blockingWaitPreview > 0)
                parts.Add($"blocked wait >= {blockingWaitPreview}s");
        }
        if (AlertDeadlockCheckBox.IsChecked == true)
            parts.Add($"deadlocks >= {AlertDeadlockThresholdBox.Text}");
        if (AlertPoisonWaitCheckBox.IsChecked == true)
            /* #3539 A4: the live bar, from the shared constants — not the retired ms box, which nothing reads. */
            parts.Add(string.Create(CultureInfo.InvariantCulture,
                $"poison waits >= {PoisonWaitEvaluator.WarningAvgWaiters * PoisonWaitEvaluator.WindowMinutes * 60:N0}s accumulated in {PoisonWaitEvaluator.WindowMinutes}min"));
        if (AlertRunnableQueueCheckBox.IsChecked == true)
            parts.Add($"runnable tasks per scheduler >= {AlertRunnableQueueWarningBox.Text} (critical {AlertRunnableQueueCriticalBox.Text}) over {RunnableQueueEvaluator.WindowMinutes}min");
        if (AlertClientTimeoutsCheckBox.IsChecked == true)
            parts.Add($"client timeouts >= max({AlertClientTimeoutsWarningBox.Text} per minute (critical {AlertClientTimeoutsCriticalBox.Text}), {AlertClientTimeoutsWarningMultipleBox.Text}x (critical {AlertClientTimeoutsCriticalMultipleBox.Text}x) the server's own baseline) over {AttentionEvaluator.WindowMinutes}min");
        if (AlertLongRunningQueryCheckBox.IsChecked == true)
            parts.Add($"queries > {AlertLongRunningQueryThresholdBox.Text}min");
        if (AlertTempDbSpaceCheckBox.IsChecked == true)
            parts.Add($"tempdb > {AlertTempDbSpaceThresholdBox.Text}%");
        if (AlertTempDbLogSpaceCheckBox.IsChecked == true)
            parts.Add($"tempdb log > {AlertTempDbLogSpaceThresholdBox.Text}%");
        if (AlertTempDbGrowthFitCheckBox.IsChecked == true)
            parts.Add("tempdb growth will not fit");
        if (AlertInstanceRestartedCheckBox.IsChecked == true)
            parts.Add("instance restarted");
        if (AlertMemoryDumpsCheckBox.IsChecked == true)
            parts.Add("memory dumps");
        if (AlertSevereErrorCheckBox.IsChecked == true)
            parts.Add("severe errors");
        if (AlertWaitPileupCheckBox.IsChecked == true)
            parts.Add($"wait pile-up >= {AlertWaitPileupWarningBox.Text}/{AlertWaitPileupCriticalBox.Text} requests for {AlertWaitPileupWindowBox.Text}min");
        if (AlertLowDiskCheckBox.IsChecked == true)
            parts.Add($"disk free < {AlertLowDiskThresholdPercentBox.Text}% or {AlertLowDiskThresholdGbBox.Text}GB");
        if (AlertPvsCheckBox.IsChecked == true)
            parts.Add($"PVS >= {AlertPvsThresholdPercentBox.Text}% of database");
        if (AlertFileGrowthCheckBox.IsChecked == true)
            /* #3539 A8c: the rise is a RATE (MB per hour) averaged over the lookback, in the same unit phrase the
               row's label, the alert's threshold line and the MCP payload description use. It used to read
               "10240MB/60m", which was the per-window delta the engine then compared literally. */
            parts.Add($"file growth > {AlertFileGrowthRiseMbBox.Text} {AlertContextBuilders.FileGrowthRiseUnit} over {AlertFileGrowthLookbackMinutesBox.Text}m or volume > {AlertFileGrowthVolumePercentBox.Text}%");
        if (AlertLongRunningJobCheckBox.IsChecked == true)
            parts.Add(int.TryParse(AlertLongRunningJobMaxMinutesBox.Text, out var summaryJobMax) && summaryJobMax > 0
                ? $"jobs > {AlertLongRunningJobMultiplierBox.Text}x avg or > {summaryJobMax}m"
                : $"jobs > {AlertLongRunningJobMultiplierBox.Text}x avg");
        if (AlertFailedJobCheckBox.IsChecked == true)
            parts.Add($"failed jobs (last {AlertFailedJobLookbackBox.Text}m)");

        AlertPreviewText.Text = parts.Count > 0
            ? $"Will alert when: {string.Join(", ", parts)}"
            : "No alerts enabled";
    }

    private void UpdateAlertControlStates()
    {
        bool enabled = AlertsEnabledCheckBox.IsChecked == true;
        NotifyConnectionCheckBox.IsEnabled = enabled;
        AlertCpuCheckBox.IsEnabled = enabled;
        AlertCpuThresholdBox.IsEnabled = enabled;
        AlertCpuModeBox.IsEnabled = enabled;
        AlertBlockingCheckBox.IsEnabled = enabled;
        AlertBlockingThresholdBox.IsEnabled = enabled;
        AlertBlockingWaitSecondsBox.IsEnabled = enabled;
        AlertDeadlockCheckBox.IsEnabled = enabled;
        AlertDeadlockThresholdBox.IsEnabled = enabled;
        AlertPoisonWaitCheckBox.IsEnabled = enabled;
        AlertRunnableQueueCheckBox.IsEnabled = enabled;
        AlertRunnableQueueWarningBox.IsEnabled = enabled;
        AlertRunnableQueueCriticalBox.IsEnabled = enabled;
        AlertClientTimeoutsCheckBox.IsEnabled = enabled;
        AlertClientTimeoutsWarningBox.IsEnabled = enabled;
        AlertClientTimeoutsCriticalBox.IsEnabled = enabled;
        AlertClientTimeoutsWarningMultipleBox.IsEnabled = enabled;
        AlertClientTimeoutsCriticalMultipleBox.IsEnabled = enabled;
        AlertLongRunningQueryCheckBox.IsEnabled = enabled;
        AlertLongRunningQueryThresholdBox.IsEnabled = enabled;
        AlertLongRunningQueryMaxResultsBox.IsEnabled = enabled;
        /* #3653 (A5, Q5): the opt-out knob's two lists ride the master switch like every other threshold box. */
        AlertLrqExcludedProgramNamePrefixesBox.IsEnabled = enabled;
        AlertLrqExcludedLoginsBox.IsEnabled = enabled;
        AlertTempDbSpaceCheckBox.IsEnabled = enabled;
        AlertTempDbSpaceThresholdBox.IsEnabled = enabled;
        AlertTempDbLogSpaceCheckBox.IsEnabled = enabled;
        AlertTempDbLogSpaceThresholdBox.IsEnabled = enabled;
        AlertTempDbGrowthFitCheckBox.IsEnabled = enabled;
        AlertInstanceRestartedCheckBox.IsEnabled = enabled;
        AlertMemoryDumpsCheckBox.IsEnabled = enabled;
        AlertSevereErrorCheckBox.IsEnabled = enabled;
        AlertWaitPileupCheckBox.IsEnabled = enabled;
        AlertWaitPileupWarningBox.IsEnabled = enabled;
        AlertWaitPileupCriticalBox.IsEnabled = enabled;
        AlertWaitPileupWindowBox.IsEnabled = enabled;
        AlertLowDiskCheckBox.IsEnabled = enabled;
        AlertLowDiskThresholdPercentBox.IsEnabled = enabled;
        AlertLowDiskThresholdGbBox.IsEnabled = enabled;
        AlertPvsCheckBox.IsEnabled = enabled;
        AlertPvsThresholdPercentBox.IsEnabled = enabled;
        AlertPvsFloorGbBox.IsEnabled = enabled;
        AlertFileGrowthCheckBox.IsEnabled = enabled;
        AlertFileGrowthRiseMbBox.IsEnabled = enabled;
        AlertFileGrowthVolumePercentBox.IsEnabled = enabled;
        AlertFileGrowthLookbackMinutesBox.IsEnabled = enabled;
        AlertLongRunningJobCheckBox.IsEnabled = enabled;
        AlertLongRunningJobMultiplierBox.IsEnabled = enabled;
        AlertLongRunningJobMaxMinutesBox.IsEnabled = enabled;
        AlertFailedJobCheckBox.IsEnabled = enabled;
        AlertFailedJobLookbackBox.IsEnabled = enabled;
        UpdateAlertPreviewText();
    }

    /* False while the box holds what the window filled in, or nothing. */
    private bool _smtpPasswordTyped;

    /* The mail account as it was before the last save changed it. Null when that save kept it. */
    private (string Server, int Port, bool UseSsl, string Login, string? Password, bool PasswordTyped)? _smtpAccountBeforeSave;

    /// <summary>Puts the mail account and its password back after a save that did not reach settings.json, so the next start does not pair
    /// the stored server with another server's password.</summary>
    internal void RestoreSmtpAccount()
    {
        if (_smtpAccountBeforeSave is not { } before)
        {
            return;
        }

        _smtpAccountBeforeSave = null;
        (App.SmtpServer, App.SmtpPort, App.SmtpUseSsl, App.SmtpUsername) = (before.Server, before.Port, before.UseSsl, before.Login);
        _smtpPasswordTyped = before.PasswordTyped;
        if (App.SaveSmtpPassword(before.Password ?? "", before.Login) is { } failure)
        {
            _credentialFailures.Add(failure);
        }
    }

    /// <summary>True when the server, port, SSL flag or login in the boxes differs from the live one and only the saved password is there to use.
    /// A login needs its password typed again then, as in the Viewer.</summary>
    private bool SmtpPasswordMustBeTyped(int port)
    {
        var login = SmtpUsernameBox.Text?.Trim() ?? "";
        return login.Length > 0 && !_smtpPasswordTyped && !string.IsNullOrEmpty(App.GetSmtpPassword())
            && !(string.Equals(SmtpServerBox.Text?.Trim() ?? "", App.SmtpServer?.Trim(), StringComparison.OrdinalIgnoreCase)
                && port == App.SmtpPort && (SmtpSslCheckBox.IsChecked == true) == App.SmtpUseSsl && login == App.SmtpUsername?.Trim());
    }

    private void LoadSmtpSettings()
    {
        SmtpEnabledCheckBox.IsChecked = App.SmtpEnabled;
        SmtpServerBox.Text = App.SmtpServer;
        SmtpPortBox.Text = App.SmtpPort.ToString();
        SmtpSslCheckBox.IsChecked = App.SmtpUseSsl;
        SmtpUsernameBox.Text = App.SmtpUsername;
        SmtpFromBox.Text = App.SmtpFromAddress;
        SmtpRecipientsBox.Text = App.SmtpRecipients;

        /* Load password from credential store */
        var password = App.GetSmtpPassword();
        if (!string.IsNullOrEmpty(password))
        {
            SmtpPasswordBox.Password = password;
        }

        _smtpPasswordTyped = false;
        UpdateSmtpControlStates();
    }

    /// <summary>
    /// Mutates the SMTP keys on the shared document (#2433). It performs no write itself. False when a value was refused.
    /// </summary>
    private bool SaveSmtpSettings(JsonNode root)
    {
        var validationErrors = new SettingsValidationErrors();
        ApplySmtpSettings(root, validationErrors);
        return ReportRefused(validationErrors, "email");
    }

    /// <summary>Applies the SMTP controls to <see cref="App"/> and <paramref name="root"/>. While email is on, a refused port or
    /// recipient list is added to <paramref name="validationErrors"/> and keeps its stored value. So do the server, port, SSL flag and login
    /// when their password has to be typed again or could not be stored.</summary>
    internal void ApplySmtpSettings(JsonNode root, SettingsValidationErrors validationErrors)
    {
        _smtpAccountBeforeSave = null;
        App.SmtpEnabled = SmtpEnabledCheckBox.IsChecked == true;
        var portRefusal = EmailSendCore.PortRefusal(SmtpPortBox.Text, out var port);
        if (portRefusal is not null && App.SmtpEnabled)
            validationErrors.Add(portRefusal, SmtpPortBox);
        if (SmtpPasswordMustBeTyped(portRefusal is null ? port : App.SmtpPort))
        {
            if (App.SmtpEnabled)
                validationErrors.Add("The mail server, port, SSL setting or login changed: type the SMTP password again.", SmtpPasswordBox);
        }
        else
        {
            var login = SmtpUsernameBox.Text?.Trim() ?? "";
            var before = (App.SmtpServer, App.SmtpPort, App.SmtpUseSsl, App.SmtpUsername, App.GetSmtpPassword(), _smtpPasswordTyped);
            /* The password first: a server it could not be stored for never becomes the live one. */
            if (!string.IsNullOrEmpty(SmtpPasswordBox.Password) && App.SaveSmtpPassword(SmtpPasswordBox.Password, login) is { } smtpFailure)
            {
                _credentialFailures.Add(smtpFailure);
            }
            else
            {
                _smtpAccountBeforeSave = before;
                App.SmtpServer = SmtpServerBox.Text?.Trim() ?? "";
                if (portRefusal is null)
                    App.SmtpPort = port;
                App.SmtpUseSsl = SmtpSslCheckBox.IsChecked == true;
                App.SmtpUsername = login;
                _smtpPasswordTyped = false;
            }
        }

        App.SmtpFromAddress = SmtpFromBox.Text?.Trim() ?? "";

        /* #7184: one recipient the send cannot parse (an Outlook-style "a@x.com;b@x.com") fails every alert email, valid
           addresses included, and "a@x.com; b@x.com" silently drops the first. An enabled channel keeps its stored recipients and says so, like the other writers do. */
        var typedRecipients = SmtpRecipientsBox.Text?.Trim() ?? "";
        if (App.SmtpEnabled && EmailSendCore.RecipientsRefusal(typedRecipients) is { } recipientsRefusal)
        {
            validationErrors.Add("Default recipients: " + recipientsRefusal, SmtpRecipientsBox);
        }
        else
        {
            App.SmtpRecipients = typedRecipients;
        }

        root["smtp_enabled"] = App.SmtpEnabled;
        root["smtp_server"] = App.SmtpServer;
        root["smtp_port"] = App.SmtpPort;
        root["smtp_use_ssl"] = App.SmtpUseSsl;
        root["smtp_username"] = App.SmtpUsername;
        root["smtp_from_address"] = App.SmtpFromAddress;
        root["smtp_recipients"] = App.SmtpRecipients;
    }

    private void SmtpEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdateSmtpControlStates();
    }

    private void UpdateSmtpControlStates()
    {
        bool enabled = SmtpEnabledCheckBox.IsChecked == true;
        SmtpServerBox.IsEnabled = enabled;
        SmtpPortBox.IsEnabled = enabled;
        SmtpSslCheckBox.IsEnabled = enabled;
        SmtpUsernameBox.IsEnabled = enabled;
        SmtpPasswordBox.IsEnabled = enabled;
        SmtpFromBox.IsEnabled = enabled;
        SmtpRecipientsBox.IsEnabled = enabled;
        TestEmailButton.IsEnabled = enabled;
        ValidateSmtpButton.IsEnabled = enabled;
    }

    private void ValidateSmtpButton_Click(object sender, RoutedEventArgs e)
    {
        var errors = new System.Collections.Generic.List<string>();

        if (string.IsNullOrWhiteSpace(SmtpServerBox.Text))
            errors.Add("SMTP server is required");
        if (EmailSendCore.PortRefusal(SmtpPortBox.Text, out _) is { } portRefusal)
            errors.Add(portRefusal);
        if (string.IsNullOrWhiteSpace(SmtpFromBox.Text))
            errors.Add("From address is required");
        else if (!SmtpFromBox.Text.Trim().Contains('@'))
            errors.Add("From address must be a valid email");
        if (string.IsNullOrWhiteSpace(SmtpRecipientsBox.Text))
            errors.Add("At least one recipient is required");
        else if (EmailSendCore.RecipientsRefusal(SmtpRecipientsBox.Text) is { } recipientsRefusal)
            errors.Add("Default recipients: " + recipientsRefusal);

        if (errors.Count == 0)
        {
            SmtpStatusText.Text = CleartextSmtpWarning()
                ?? "Settings look good. Use 'Send Test Email' to verify delivery.";
        }
        else
        {
            SmtpStatusText.Text = "";
            MessageBox.Show(
                "SMTP configuration has issues:\n\n" + string.Join("\n", errors),
                "SMTP Validation", MessageBoxButton.OK, MessageBoxImage.Warning);
        }
    }

    /// <summary>
    /// Whether a password will be sent with the login: the one typed here, or the one already in the
    /// credential store (Save never clears the stored password when the box is empty).
    /// </summary>
    private bool SmtpPasswordIsSet() =>
        !string.IsNullOrEmpty(SmtpPasswordBox.Password) || !string.IsNullOrEmpty(App.GetSmtpPassword());

    /// <summary>The unencrypted-login warning for the SMTP settings as they stand in the boxes, or null.</summary>
    private string? CleartextSmtpWarning() =>
        EmailSendCore.CleartextCredentialsWarning(
            SmtpSslCheckBox.IsChecked == true, SmtpUsernameBox.Text?.Trim(), SmtpPasswordIsSet());

    /// <summary>
    /// Confirm shown at Save and Send Test when SSL is off and a login is set, so the credentials would go to the mail server
    /// unencrypted. Yes proceeds, No cancels. <paramref name="action"/> is the verb ("Save" / "Send"). Not blocked outright:
    /// an internal relay on port 25 is a real setup.
    /// </summary>
    private bool ConfirmCleartextSmtp(string action)
    {
        if (SmtpEnabledCheckBox.IsChecked != true)
        {
            return true;
        }

        var warning = CleartextSmtpWarning();
        if (warning == null)
        {
            return true;
        }

        var result = MessageBox.Show(
            $"{warning}\n\n{action} anyway?",
            "Unencrypted SMTP Login", MessageBoxButton.YesNo, MessageBoxImage.Warning);
        return result == MessageBoxResult.Yes;
    }

    private async void TestEmailButton_Click(object sender, RoutedEventArgs e)
    {
        if (!ConfirmCleartextSmtp("Send"))
        {
            return;
        }

        var (sent, error) = await SendTestEmailFromBoxesAsync(settings => EmailSendCore.SendTestEmailAsync(settings, Services.EmailAlertService.Branding));
        if (!sent)
        {
            return;
        }

        if (error == null)
        {
            InAppMessage.Show(this, "Test Email", "Test email sent successfully!");
        }
        else
        {
            MessageBox.Show($"Failed to send test email:\n\n{error}\n\nCheck the SMTP server, port and login on the Delivery tab in Settings.", "Test Email Failed", MessageBoxButton.OK, MessageBoxImage.Error);
        }
    }

    /// <summary>Sends a test with a copy of the values in the boxes. The <see cref="App"/> values stay as they are: alerts send with them
    /// during the test, and Save stays available (#13607). Sent is false when the port was refused or a changed
    /// server or login needs its password, and the status line says so.</summary>
    internal async Task<(bool Sent, string? Error)> SendTestEmailFromBoxesAsync(Func<IAlertSettings, Task<string?>> send)
    {
        if (EmailSendCore.PortRefusal(SmtpPortBox.Text, out var port) is { } portRefusal)
        {
            SmtpStatusText.Text = "The test email was not sent. " + portRefusal;
            return (false, null);
        }

        var server = SmtpServerBox.Text?.Trim() ?? "";
        var login = SmtpUsernameBox.Text?.Trim() ?? "";
        var password = SmtpPasswordBox.Password;
        if (SmtpPasswordMustBeTyped(port))
        {
            SmtpStatusText.Text = "Not sent. The mail server, port, SSL setting or login changed: type the SMTP password again.";
            return (false, null);
        }

        if (!_smtpPasswordTyped)
        {
            password = login.Length > 0 ? App.GetSmtpPassword() ?? "" : "";
        }

        SmtpStatusText.Text = "";
        TestEmailButton.IsEnabled = false;
        TestEmailButton.Content = "Sending...";

        try
        {
            return (true, await send(new TestEmailSettings(
                server,
                port,
                SmtpSslCheckBox.IsChecked == true,
                login,
                password,
                SmtpFromBox.Text?.Trim() ?? "",
                SmtpRecipientsBox.Text?.Trim() ?? "")));
        }
        finally
        {
            TestEmailButton.Content = "Send Test _Email";
            TestEmailButton.IsEnabled = SmtpEnabledCheckBox.IsChecked == true;
        }
    }

    // ============================================
    // Webhooks (Teams / Slack / Generic)
    // ============================================

    private void LoadWebhookSettings()
    {
        TeamsWebhookEnabledCheckBox.IsChecked = App.TeamsWebhookEnabled;
        TeamsWebhookUrlBox.Text = App.TeamsWebhookUrl;
        TeamsProxyAddressBox.Text = App.TeamsProxyAddress;
        SlackWebhookEnabledCheckBox.IsChecked = App.SlackWebhookEnabled;
        SlackWebhookUrlBox.Text = App.SlackWebhookUrl;
        SlackProxyAddressBox.Text = App.SlackProxyAddress;
        GenericWebhookEnabledCheckBox.IsChecked = App.GenericWebhookEnabled;
        GenericWebhookUrlBox.Text = App.GenericWebhookUrl;
        GenericWebhookHeadersBox.Text = App.GenericWebhookHeadersJson;
        /* Blank means "use the built-in default" — show it, so the operator has something to edit
           rather than a blank box they have to guess the shape of. */
        GenericWebhookBodyBox.Text = string.IsNullOrWhiteSpace(App.GenericWebhookBodyTemplate)
            ? WebhookAlertService.DefaultGenericBodyTemplate
            : App.GenericWebhookBodyTemplate;
        GenericWebhookProxyAddressBox.Text = App.GenericWebhookProxyAddress;
        PagerDutyWebhookEnabledCheckBox.IsChecked = App.PagerDutyWebhookEnabled;
        PagerDutyRoutingKeyBox.Text = App.PagerDutyRoutingKey;
        PagerDutyEuRegionCheckBox.IsChecked = App.PagerDutyUseEuRegion;
        PagerDutyAutoResolveCheckBox.IsChecked = App.PagerDutyAutoResolve;
        PagerDutyProxyAddressBox.Text = App.PagerDutyProxyAddress;
        UpdateTeamsControlStates();
        UpdateSlackControlStates();
        UpdateGenericControlStates();
        UpdatePagerDutyControlStates();
        ShowGenericSigning();
    }

    // ── Generic webhook signing key (#6012) ──

    private static LiteSigningState GenericSigningState() => new(App.GenericSigningSet, App.GenericSigningUntilUtc);

    /// <summary>Shows only that a key is saved and when a rotation ends; never the key. The new-key box is cleared and hidden.</summary>
    private void ShowGenericSigning()
    {
        var state = GenericSigningState();
        var unreadable = state.HasKey && new AppAlertSettings().GenericSigningKeyUnreadable;
        GenericSigningStatusText.Text = LiteWebhookSigningKeys.StatusText(state, DateTime.UtcNow, unreadable);
        GenericSigningGenerateButton.Content = LiteWebhookSigningKeys.ActionText(state);
        GenericSigningRemoveButton.IsEnabled = state.HasKey;
        GenericSigningNewKeyBox.Text = "";
        GenericSigningNewKeyBox.Visibility = Visibility.Collapsed;
        GenericSigningShownOnceText.Visibility = Visibility.Collapsed;
    }

    /// <summary>Writes the two plain facts to settings.json now: a key was just saved to Credential Manager, so the flag that says so
    /// is saved with it, not left for the Save button. True only when the file was written.</summary>
    private static bool PersistGenericSigning(LiteSigningState state) =>
        App.TryWriteSetting("generic signing key", root =>
        {
            root["generic_signing_set"] = state.HasKey;
            root["generic_signing_until"] = state.PreviousUntilUtc?.ToString("o", System.Globalization.CultureInfo.InvariantCulture) ?? "";
        });

    /// <summary>The flag's save for a Generate or Rotate: the in-memory flag moves with the file, and goes back when the file is not
    /// written. Null when saved, else why not (#6012).</summary>
    private static string? SaveGenericSigningState(LiteSigningState next)
    {
        var before = GenericSigningState();
        App.GenericSigningSet = next.HasKey;
        App.GenericSigningUntilUtc = next.PreviousUntilUtc;
        if (PersistGenericSigning(next))
        {
            return null;
        }

        App.GenericSigningSet = before.HasKey;
        App.GenericSigningUntilUtc = before.PreviousUntilUtc;
        return "settings.json could not be written";
    }

    private void GenericSigningGenerate_Click(object sender, RoutedEventArgs e)
    {
        var result = LiteWebhookSigningKeys.Generate(
            RouteSecretAccess.CredentialManager(), LiteWebhookSigningKeys.SettingsName(false), LiteWebhookSigningKeys.SettingsName(true),
            GenericSigningState(), DateTime.UtcNow, SaveGenericSigningState);
        if (result.Error is { } error)
        {
            MessageBox.Show(error, "Signing key", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        ShowGenericSigning();

        /* The key is shown once, in a read-only box to copy from. It is in no label, tooltip or log, and not on the clipboard. */
        GenericSigningShownOnceText.Text = LiteWebhookSigningKeys.ShownOnceText;
        GenericSigningShownOnceText.Visibility = Visibility.Visible;
        GenericSigningNewKeyBox.Text = result.NewKey;
        GenericSigningNewKeyBox.Visibility = Visibility.Visible;
        GenericSigningNewKeyBox.Focus();
        GenericSigningNewKeyBox.SelectAll();
    }

    private void GenericSigningRemove_Click(object sender, RoutedEventArgs e)
    {
        var state = LiteWebhookSigningKeys.Remove(
            RouteSecretAccess.CredentialManager(), LiteWebhookSigningKeys.SettingsName(false), LiteWebhookSigningKeys.SettingsName(true),
            GenericSigningState(), out var error);
        if (error is not null)
        {
            MessageBox.Show(error, "Signing key", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        if (!PersistGenericSigning(state))
        {
            /* The keys are gone and settings.json still says one is saved. Keep the flag as the file has it (fail closed): the
               destination reads as unreadable and posts to it are held back until Remove is tried again. */
            ShowGenericSigning();
            MessageBox.Show(LiteWebhookSigningKeys.RemoveNotSavedText, "Signing key", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        App.GenericSigningSet = state.HasKey;
        App.GenericSigningUntilUtc = state.PreviousUntilUtc;
        ShowGenericSigning();
    }

    /// <summary>
    /// Persists the webhook settings. Returns false when the generic channel is enabled with a headers JSON or body template
    /// that cannot produce a valid request. The values are still saved so the operator keeps their typing. The caller suppresses
    /// the "Settings saved" toast on false, as for <see cref="SaveAlertSettings"/>. Mutates the shared document (#2433).
    /// </summary>
    private bool SaveWebhookSettings(JsonNode root)
    {
        /* Cleartext warning (#1506): an http:// generic-webhook URL carrying headers sends the Authorization
           token in the clear. Confirm before persisting a config that will transmit credentials unencrypted;
           Yes proceeds, No cancels the webhook save (the typed values stay in the still-open dialog to fix).
           NOT blocked — a plaintext POST to a trusted LAN listener is legitimate. */
        if (GenericWebhookEnabledCheckBox.IsChecked == true
            && WebhookAlertService.IsCleartextHttpWithHeaders(GenericWebhookUrlBox.Text?.Trim(), GenericWebhookHeadersBox.Text?.Trim())
            && !ConfirmCleartextWebhook("Save"))
        {
            return false;
        }

        App.TeamsWebhookEnabled = TeamsWebhookEnabledCheckBox.IsChecked == true;
        App.TeamsWebhookUrl = TeamsWebhookUrlBox.Text?.Trim() ?? "";
        App.TeamsProxyAddress = TeamsProxyAddressBox.Text?.Trim() ?? "";
        App.SlackWebhookEnabled = SlackWebhookEnabledCheckBox.IsChecked == true;
        App.SlackWebhookUrl = SlackWebhookUrlBox.Text?.Trim() ?? "";
        App.SlackProxyAddress = SlackProxyAddressBox.Text?.Trim() ?? "";
        App.GenericWebhookEnabled = GenericWebhookEnabledCheckBox.IsChecked == true;
        App.GenericWebhookUrl = GenericWebhookUrlBox.Text?.Trim() ?? "";
        App.GenericWebhookHeadersJson = GenericWebhookHeadersBox.Text?.Trim() ?? "";
        /* Persist the empty "use built-in default" sentinel unless the operator actually edited the body box
           (LoadWebhookSettings pre-fills it with the default), so a future release can still improve it. */
        App.GenericWebhookBodyTemplate = WebhookAlertService.IsDefaultBodyTemplate(GenericWebhookBodyBox.Text)
            ? ""
            : GenericWebhookBodyBox.Text?.Trim() ?? "";
        App.GenericWebhookProxyAddress = GenericWebhookProxyAddressBox.Text?.Trim() ?? "";
        App.PagerDutyWebhookEnabled = PagerDutyWebhookEnabledCheckBox.IsChecked == true;
        App.PagerDutyRoutingKey = PagerDutyRoutingKeyBox.Text?.Trim() ?? "";
        App.PagerDutyUseEuRegion = PagerDutyEuRegionCheckBox.IsChecked == true;
        App.PagerDutyAutoResolve = PagerDutyAutoResolveCheckBox.IsChecked == true;
        App.PagerDutyProxyAddress = PagerDutyProxyAddressBox.Text?.Trim() ?? "";

        /* Save webhook URLs to Credential Manager instead of settings.json. The generic channel's headers
           JSON goes there too — it carries the Authorization bearer token (#1506). The PagerDuty routing
           key is a bearer secret like the webhook URLs. */
        foreach (var failure in new[]
        {
            App.SaveWebhookUrl("TeamsWebhook", App.TeamsWebhookUrl),
            App.SaveWebhookUrl("SlackWebhook", App.SlackWebhookUrl),
            App.SaveWebhookUrl("GenericWebhook", App.GenericWebhookUrl),
            App.SaveWebhookUrl("GenericWebhookHeaders", App.GenericWebhookHeadersJson),
            App.SaveWebhookUrl("PagerDutyWebhook", App.PagerDutyRoutingKey)
        })
        {
            if (failure != null)
            {
                _credentialFailures.Add(failure);
                _webhookValueHeld = true;
            }
        }

        /* #5772: a refused Credential Manager write used to vanish. The failures are collected here and
           shown by SaveButton_Click once the settings.json write is known, so no dialog raised from this
           method claims anything about the rest of the page. */

        root["teams_webhook_enabled"] = App.TeamsWebhookEnabled;
        root["teams_proxy_address"] = App.TeamsProxyAddress;
        root["slack_webhook_enabled"] = App.SlackWebhookEnabled;
        root["slack_proxy_address"] = App.SlackProxyAddress;

        /* The generic channel's URL + headers are secrets and live in Credential Manager; only these
           three are safe to persist in settings.json (#1506). The PagerDuty routing key is also a
           secret and lives in Credential Manager; only the enable flag and EU-region toggle are safe. */
        root["generic_webhook_enabled"] = App.GenericWebhookEnabled;
        root["generic_proxy_address"] = App.GenericWebhookProxyAddress;
        root["generic_body_template"] = App.GenericWebhookBodyTemplate;
        /* #6012: the signing key's two plain facts; the keys are in Credential Manager. */
        root["generic_signing_set"] = App.GenericSigningSet;
        root["generic_signing_until"] = App.GenericSigningUntilUtc?.ToString("o", System.Globalization.CultureInfo.InvariantCulture) ?? "";

        root["pagerduty_webhook_enabled"] = App.PagerDutyWebhookEnabled;
        root["pagerduty_use_eu_region"] = App.PagerDutyUseEuRegion;
        root["pagerduty_proxy_address"] = App.PagerDutyProxyAddress;
        root["pagerduty_auto_resolve"] = App.PagerDutyAutoResolve;

        /* Remove legacy plaintext webhook URLs from settings.json */
        if (root is JsonObject obj)
        {
            obj.Remove("teams_webhook_url");
            obj.Remove("slack_webhook_url");
        }

        if (App.GenericWebhookEnabled)
        {
            var configError = WebhookAlertService.ValidateGenericConfig(
                App.GenericWebhookHeadersJson, App.GenericWebhookBodyTemplate);

            if (configError != null)
            {
                NoteInvalid(configError, GenericWebhookHeadersBox);
                MessageBox.Show(
                    $"The generic webhook is enabled but its configuration is not valid, so it will not deliver alerts:\n\n{configError}",
                    "Generic Webhook", MessageBoxButton.OK, MessageBoxImage.Warning);
                return false;
            }
        }

        return true;
    }

    private void TeamsWebhookEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdateTeamsControlStates();
    }

    private void SlackWebhookEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdateSlackControlStates();
    }

    private void UpdateTeamsControlStates()
    {
        bool enabled = TeamsWebhookEnabledCheckBox.IsChecked == true;
        TeamsWebhookUrlBox.IsEnabled = enabled;
        TeamsProxyAddressBox.IsEnabled = enabled;
        TestTeamsButton.IsEnabled = enabled;
    }

    private void GenericWebhookEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdateGenericControlStates();
    }

    private void UpdateGenericControlStates()
    {
        bool enabled = GenericWebhookEnabledCheckBox.IsChecked == true;
        GenericWebhookUrlBox.IsEnabled = enabled;
        GenericWebhookHeadersBox.IsEnabled = enabled;
        GenericWebhookBodyBox.IsEnabled = enabled;
        GenericWebhookProxyAddressBox.IsEnabled = enabled;
        TestGenericButton.IsEnabled = enabled;
    }

    private void UpdateSlackControlStates()
    {
        bool enabled = SlackWebhookEnabledCheckBox.IsChecked == true;
        SlackWebhookUrlBox.IsEnabled = enabled;
        SlackProxyAddressBox.IsEnabled = enabled;
        TestSlackButton.IsEnabled = enabled;
    }

    private void PagerDutyWebhookEnabledCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        UpdatePagerDutyControlStates();
    }

    private void UpdatePagerDutyControlStates()
    {
        bool enabled = PagerDutyWebhookEnabledCheckBox.IsChecked == true;
        PagerDutyRoutingKeyBox.IsEnabled = enabled;
        PagerDutyEuRegionCheckBox.IsEnabled = enabled;
        PagerDutyAutoResolveCheckBox.IsEnabled = enabled;
        PagerDutyProxyAddressBox.IsEnabled = enabled;
        TestPagerDutyButton.IsEnabled = enabled;
    }

    private async void TestPagerDutyButton_Click(object sender, RoutedEventArgs e)
    {
        TestPagerDutyButton.IsEnabled = false;
        TestPagerDutyButton.Content = "Sending...";

        try
        {
            var routingKey = PagerDutyRoutingKeyBox.Text?.Trim() ?? "";
            var useEuRegion = PagerDutyEuRegionCheckBox.IsChecked == true;
            var error = await WebhookAlertService.SendTestPagerDutyAsync(routingKey, useEuRegion, EmailAlertService.Branding, PagerDutyProxyAddressBox.Text?.Trim());

            if (error == null)
            {
                InAppMessage.Show(this, "Test Webhook", "PagerDuty test notification sent successfully!");
            }
            else
            {
                MessageBox.Show($"Failed to send PagerDuty test notification:\n\n{error}\n\nCheck the PagerDuty routing key on the Delivery tab in Settings.", "Test Webhook Failed", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to send PagerDuty test notification:\n\n{ex.Message}\n\nCheck the PagerDuty routing key on the Delivery tab in Settings.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            TestPagerDutyButton.Content = "Send Test Notification";
            TestPagerDutyButton.IsEnabled = PagerDutyWebhookEnabledCheckBox.IsChecked == true;
        }
    }

    private async void TestTeamsButton_Click(object sender, RoutedEventArgs e)
    {
        TestTeamsButton.IsEnabled = false;
        TestTeamsButton.Content = "Sending...";

        try
        {
            var url = TeamsWebhookUrlBox.Text?.Trim() ?? "";
            var proxy = TeamsProxyAddressBox.Text?.Trim();
            var error = await WebhookAlertService.SendTestTeamsAsync(url, proxy, EmailAlertService.Branding);

            if (error == null)
            {
                InAppMessage.Show(this, "Test Webhook", "Teams test notification sent successfully!");
            }
            else
            {
                MessageBox.Show($"Failed to send Teams test notification:\n\n{error}\n\nCheck the Teams webhook URL on the Delivery tab in Settings.", "Test Webhook Failed", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to send Teams test notification:\n\n{ex.Message}\n\nCheck the Teams webhook URL on the Delivery tab in Settings.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            TestTeamsButton.Content = "Send Test to _Teams";
            TestTeamsButton.IsEnabled = TeamsWebhookEnabledCheckBox.IsChecked == true;
        }
    }

    private async void TestSlackButton_Click(object sender, RoutedEventArgs e)
    {
        TestSlackButton.IsEnabled = false;
        TestSlackButton.Content = "Sending...";

        try
        {
            var url = SlackWebhookUrlBox.Text?.Trim() ?? "";
            var proxy = SlackProxyAddressBox.Text?.Trim();
            var error = await WebhookAlertService.SendTestSlackAsync(url, proxy, EmailAlertService.Branding);

            if (error == null)
            {
                InAppMessage.Show(this, "Test Webhook", "Slack test notification sent successfully!");
            }
            else
            {
                MessageBox.Show($"Failed to send Slack test notification:\n\n{error}\n\nCheck the Slack webhook URL on the Delivery tab in Settings.", "Test Webhook Failed", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to send Slack test notification:\n\n{ex.Message}\n\nCheck the Slack webhook URL on the Delivery tab in Settings.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            TestSlackButton.Content = "Send Test to Slac_k";
            TestSlackButton.IsEnabled = SlackWebhookEnabledCheckBox.IsChecked == true;
        }
    }

    /// <summary>
    /// Confirm shown when an http:// generic-webhook URL carries headers, so the Authorization token would go out in cleartext
    /// (#1506). Yes proceeds, No cancels. <paramref name="action"/> is the verb ("Save" / "Send"). Not blocked outright:
    /// a plaintext POST to a trusted LAN listener is legitimate.
    /// </summary>
    private bool ConfirmCleartextWebhook(string action)
    {
        var result = MessageBox.Show(
            "The webhook URL uses http://, so the Authorization header and any credentials are sent in cleartext " +
            $"and can be intercepted on the network.\n\n{action} anyway?",
            "Insecure Webhook URL", MessageBoxButton.YesNo, MessageBoxImage.Warning);
        return result == MessageBoxResult.Yes;
    }

    /// <summary>
    /// Tests the generic webhook with the values in the boxes, not the saved ones. A malformed headers JSON or body template
    /// comes back as the error message rather than an exception.
    /// </summary>
    private async void TestGenericButton_Click(object sender, RoutedEventArgs e)
    {
        var url = GenericWebhookUrlBox.Text?.Trim() ?? "";
        var headers = GenericWebhookHeadersBox.Text?.Trim();

        /* Warn before a cleartext http:// POST would send the Authorization header unencrypted (#1506). */
        if (WebhookAlertService.IsCleartextHttpWithHeaders(url, headers) && !ConfirmCleartextWebhook("Send"))
        {
            return;
        }

        TestGenericButton.IsEnabled = false;
        TestGenericButton.Content = "Sending...";

        try
        {
            var body = GenericWebhookBodyBox.Text?.Trim();
            var proxy = GenericWebhookProxyAddressBox.Text?.Trim();
            /* #6012: Lite is the sender, so its test is signed with the saved key. A saved key that will not open sends nothing. */
            var signing = LiteWebhookSigningKeys.Open(
                RouteSecretAccess.CredentialManager(), LiteWebhookSigningKeys.SettingsName(false), LiteWebhookSigningKeys.SettingsName(true),
                GenericSigningState(), DateTime.UtcNow, out var signingUnreadable);
            var error = signingUnreadable
                ? LiteWebhookSigningKeys.UnreadableText
                : await WebhookAlertService.SendTestGenericAsync(url, headers, body, proxy, EmailAlertService.Branding, signing);

            if (error == null)
            {
                InAppMessage.Show(this, "Test Webhook", "Generic webhook test notification sent successfully!");
            }
            else
            {
                MessageBox.Show($"Failed to send generic webhook test notification:\n\n{error}\n\nCheck the generic webhook URL on the Delivery tab in Settings.", "Test Webhook Failed", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }
        catch (Exception ex)
        {
            MessageBox.Show($"Failed to send generic webhook test notification:\n\n{ex.Message}\n\nCheck the generic webhook URL on the Delivery tab in Settings.", "Error", MessageBoxButton.OK, MessageBoxImage.Error);
        }
        finally
        {
            TestGenericButton.Content = "Send Test to _Webhook";
            TestGenericButton.IsEnabled = GenericWebhookEnabledCheckBox.IsChecked == true;
        }
    }

    private void Hyperlink_RequestNavigate(object sender, RequestNavigateEventArgs e)
    {
        try
        {
            Process.Start(new ProcessStartInfo { FileName = e.Uri.AbsoluteUri, UseShellExecute = true });
        }
        catch { }
        e.Handled = true;
    }

    private void CopyCell_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyCell(sender);
    private void CopyRow_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyRow(sender);
    private void CopyAllRows_Click(object sender, RoutedEventArgs e) => DataGridExport.CopyAllRows(sender);
    private void ExportToCsv_Click(object sender, RoutedEventArgs e) => DataGridExport.ExportToCsv(sender, "schedules", App.CsvSeparator);

    /* OnClosing reverts the unsaved theme preview, and Close() always reaches it (#7228). */
    private void CloseButton_Click(object sender, RoutedEventArgs e) => Close();

    protected override void OnClosing(System.ComponentModel.CancelEventArgs e)
    {
        RememberSelectedTab();

        if (!_saved)
            ThemeManager.Apply(_originalTheme);
        base.OnClosing(e);
    }
}
