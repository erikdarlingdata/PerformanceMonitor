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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's collector-schedule editor over the fleet default (<c>server_id</c> NULL) or one server's override, overlaying the
/// sparse <c>config.config_collector_schedules</c> rows on <see cref="CollectorSchedulePresets.BuildDefaultSchedule"/>.
/// The Aggressive, Balanced and Low-Impact presets change frequencies and turn default-on collectors back on only when every
/// collector is off. Off turns every collector off and keeps frequencies, run times and retention (#9569), as in Lite. A read-only
/// seat shows a banner and disables the writes.
///
/// <para>Run at (#4938) lives in its own table <c>config.config_collector_run_times</c>, because the schedule Save deletes and
/// reinserts the schedule rows. Save writes both in ONE call and ONE transaction
/// (<see cref="ViewerDataService.SaveCollectorScheduleAsync"/>), so a failed Save writes neither.</para>
///
/// <para>Reset also deletes that scope's run times in the same transaction (defaults have no fixed time). "Apply Default to All
/// Servers" deletes every server's schedule rows and run times in one call.</para>
/// </summary>
public partial class CollectorScheduleEditorWindow : Window
{
    private readonly ViewerDataService _dataService;
    private readonly IReadOnlyList<DarlingServer> _servers;

    private List<CollectorScheduleRow> _allOverrides = new();
    private List<CollectorRunTimeRow> _runTimes = new();
    private List<CollectorScheduleEditItem> _editing = new();
    private int? _scopeServerId;           // null = fleet-wide default scope
    private bool _resetToDefaults;         // Reset to Defaults was confirmed for this scope and not saved yet (#4938)
    private bool _suppressPresetChange;
    private bool _suppressScopeReload;

    private (CollectorScheduleEditItem Item, DataGridColumn Column)? _badCell;   // a number cell whose text is not a number (#12969)
    private string _shownCells = "";       // the cells as last shown or saved, to tell whether there are unsaved edits (#12969)
    private int _scopeIndex = -1;          // the scope box's item the grid shows
    private bool _saving;

    /// <summary>True until the opening read ended. The editor is off so long, because a scope shown before it has no stored rows (#13606).</summary>
    private bool _opening;

    /* How many times the stored rows are being replaced or read again after a write. What is typed then would be lost. */
    private int _rereads;
    private bool _editable = true;   // false on "Use default schedule"
    private bool _confirming;
    private bool _closeAsked;
    private bool _allowClose;

    /* What the Run at line needs to know about the scope's server (#4938): its clock from the newest
       server_properties row (null until it has one, which reads the time as UTC) and whether it is an Azure SQL
       Database, which always reports UTC. Both are read once per scope and stay null/false on the fleet scope. */
    private ServerClock? _scopeClock;
    private bool _scopeIsAzureSqlDatabase;

    /* No successful read, no write (#4938): what a failed read said, empty while it has worked. A read that failed leaves the
       window holding nothing for it, which looks exactly like a store with nothing stored, so the Save must not write what it
       never saw (CollectorScheduleOverlay.BuildSavePlan), and the warning stays in front of every later status text
       (ShowStatus) until a reload of that read succeeds. */
    private string _scheduleReadWarning = "";
    private string _runTimeReadWarning = "";
    private bool SchedulesRead => _scheduleReadWarning.Length == 0;
    private bool RunTimesRead => _runTimeReadWarning.Length == 0;

    /// <summary>True when the user saved changes (the caller then re-reads if it cares).</summary>
    public bool Saved { get; private set; }

    /* #11044: the Save's re-read is cancelled when the window closes, and a Save whose window closed during it writes nothing. */
    private readonly CancellationTokenSource _closing = new();
    private bool _closed;

    /// <summary>The Save's re-read of the schedule rows (#11044), the store's read unless a test sets it.</summary>
    internal Func<CancellationToken, Task<List<CollectorScheduleRow>>> ReadSchedulesForSave { get; set; }

    /// <summary>The Save's re-read of the run times (#11130), the store's read unless a test sets it.</summary>
    internal Func<CancellationToken, Task<List<CollectorRunTimeRow>>> ReadRunTimesForSave { get; set; }

    /// <summary>The Save's write (scope, rows, run-time changes, clear the scope's run times), the store's unless a test sets it.</summary>
    internal Func<int?, IEnumerable<CollectorScheduleRow>, IReadOnlyList<CollectorRunTimeChange>, bool, Task> WriteSchedules { get; set; }

    /// <summary>The window's read of the schedule rows (at open and after "Apply Default to All Servers"), the store's read unless a test sets it.</summary>
    internal Func<Task<List<CollectorScheduleRow>>> ReadSchedules { get; set; }

    /// <summary>The window's read of the run times (at open and after "Apply Default to All Servers"), the store's read unless a test sets it.</summary>
    internal Func<Task<List<CollectorRunTimeRow>>> ReadRunTimes { get; set; }

    /// <summary>"Apply Default to All Servers"'s one write (every server's schedule rows and run times), the store's unless a test sets it.</summary>
    internal Func<Task<CollectorScheduleResetCounts>> ResetAllServerSchedules { get; set; }

    /// <summary>How "Reset to Defaults" and "Apply Default to All Servers" ask to go on (text, caption, icon), a Yes/No message box unless a test sets it.</summary>
    internal Func<string, string, MessageBoxImage, MessageBoxResult> AskYesNo { get; set; } =
        static (text, caption, image) => MessageBox.Show(text, caption, MessageBoxButton.YesNo, image);

    /// <summary>How the Save and "Apply Default to All Servers" show a refusal or an error (text, caption, icon), a message box unless a test sets it.</summary>
    internal Action<string, string, MessageBoxImage> ShowSaveMessage { get; set; } =
        static (text, caption, image) => MessageBox.Show(text, caption, MessageBoxButton.OK, image);

    /// <summary>How unsaved changes are asked about before they are left (#12969), a Yes/No/Cancel message box unless a test sets it.</summary>
    internal Func<MessageBoxResult> AskLeave { get; set; }

    /// <summary>How long the Save's re-read may take before the Save is refused (#11044).</summary>
    internal TimeSpan SaveReReadBound { get; set; } = TimeSpan.FromSeconds(30);

    public CollectorScheduleEditorWindow(ViewerDataService dataService, IReadOnlyList<DarlingServer> servers)
    {
        ArgumentNullException.ThrowIfNull(dataService);
        ArgumentNullException.ThrowIfNull(servers);

        InitializeComponent();
        _dataService = dataService;
        _servers = servers;
        AskLeave = () => MessageBox.Show(this,
            "There are unsaved changes. Yes saves them, No discards them, and Cancel keeps editing.",
            "Save changes?", MessageBoxButton.YesNoCancel, MessageBoxImage.Warning);
        ReadSchedules = () => _dataService.GetCollectorSchedulesAsync();
        ReadRunTimes = () => _dataService.GetCollectorRunTimesAsync();
        ResetAllServerSchedules = () => _dataService.ResetAllServerSchedulesAsync();
        ReadSchedulesForSave = cancellationToken => _dataService.GetCollectorSchedulesAsync(cancellationToken);
        ReadRunTimesForSave = cancellationToken => _dataService.GetCollectorRunTimesAsync(cancellationToken);
        WriteSchedules = (serverId, rows, runTimeChanges, clearRunTimes) =>
            _dataService.SaveCollectorScheduleAsync(serverId, rows, runTimeChanges, clearRunTimes);

        Loaded += OnLoaded;
        Closed += (_, _) =>
        {
            _closed = true;
            _closing.Cancel();
        };
    }

    private async void OnLoaded(object sender, RoutedEventArgs e)
    {
        Loaded -= OnLoaded;

        if (_dataService.IsReadOnly)
        {
            ReadOnlyBanner.Visibility = Visibility.Visible;
            SaveButton.IsEnabled = false;
            ApplyDefaultToAllButton.IsEnabled = false;
        }

        PopulateScopeCombos();

        /* The delta cadence cap (#3532), from the shared constants so the shown numbers and collector
           list can never drift from what ValidateSchedule enforces. */
        var deltaNames = CollectorSchedulePresets.BuildDefaultSchedule()
            .Where(s => CollectorDeltaCalculator.IsDeltaFamily(s.Name))
            .Select(s => s.Name);
        FooterHintText.ToolTip +=
            $" Delta collectors ({string.Join(", ", deltaNames)}) accept at most {CollectorDeltaCalculator.MaxDeltaFrequencyMinutes} minutes. " +
            $"Past {CollectorDeltaCalculator.DefaultMaxGapSeconds / 60} minutes every reading is discarded as stale and recorded as zero.";

        /* #11043: the collectors whose raw rows the anomaly baselines read keep at least the baseline window, so the hint names them. */
        var baselineNames = CollectorSchedulePresets.BuildDefaultSchedule()
            .Where(s => CollectorScheduleBounds.RetentionFloorDays(s.Name) > 1)
            .Select(s => s.Name);
        FooterHintText.ToolTip +=
            $" Keep (days) is at least {BaselineMath.BaselineWindowDays} for {string.Join(", ", baselineNames)}, which the anomaly baselines read.";

        /* Default to the fleet scope (index 0). */
        SelectScope(0);

        _opening = true;
        SetControls();
        try
        {
            /* #13606: a reload that began later shows its own answer, and typed edits may already stand on it. */
            if (await ReloadStoredAsync())
            {
                LoadScopeSchedule();
            }
        }
        finally
        {
            _opening = false;
            SetControls();
        }
    }

    private int _storedLoad;

    /// <summary>Reads the stored schedules and run times. False when a later reload has taken over, whose answer then stands (#13606).</summary>
    private async Task<bool> ReloadStoredAsync()
    {
        var load = ++_storedLoad;
        await ReloadSchedulesAsync(load);
        if (load == _storedLoad)
        {
            await ReloadRunTimesAsync(load);
        }

        return load == _storedLoad;
    }

    /// <summary>
    /// Reads the stored schedule rows. A failure leaves no rows shown and is recorded as a warning that
    /// <see cref="ShowStatus"/> keeps in front of every later status text, and a Save is refused until a reload succeeds
    /// (<see cref="CollectorScheduleOverlay.BuildSavePlan"/>), because a Save of rows the window never read would replace
    /// them with the defaults it shows (#4938).
    /// </summary>
    private async Task ReloadSchedulesAsync(int load)
    {
        try
        {
            var rows = await ReadSchedules();
            if (load != _storedLoad)
            {
                return;
            }

            _allOverrides = rows;
            _scheduleReadWarning = "";
        }
        catch (Exception ex)
        {
            if (load != _storedLoad)
            {
                return;
            }

            _allOverrides = new List<CollectorScheduleRow>();
            _scheduleReadWarning = $"Could not read the current schedules: {ex.Message} A Save is refused until they are read: close this window and open it again.";
        }
    }

    /// <summary>
    /// Reads the run times (#4938) from their own table. A store below V160 has no such table and
    /// <see cref="ViewerDataService.GetCollectorRunTimesAsync"/> answers with no run times, so every Run at cell reads "Use
    /// default". Any other failure is recorded as a warning that <see cref="ShowStatus"/> keeps visible, and Save sends no
    /// run-time change until a reload succeeds, because no run times shown looks the same as none stored.
    /// </summary>
    private async Task ReloadRunTimesAsync(int load)
    {
        try
        {
            var runTimes = await ReadRunTimes();
            if (load != _storedLoad)
            {
                return;
            }

            _runTimes = runTimes;
            _runTimeReadWarning = "";
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (load != _storedLoad)
            {
                return;
            }

            _runTimes = new List<CollectorRunTimeRow>();
            _runTimeReadWarning = $"Could not read the run times: {ex.Message} No run time is saved or cleared until they are read: close this window and open it again.";
        }
    }

    /// <summary>The ONE place the status line is written (#4938): the warnings of any read that failed come first and stay, so a
    /// later status text (a scope change, the reset result) cannot overwrite them.</summary>
    private void ShowStatus(string text) =>
        StatusText.Text = string.Join(" ", new[] { _scheduleReadWarning, _runTimeReadWarning, text }.Where(t => t.Length > 0));

    internal void PopulateScopeCombos()
    {
        ScopeCombo.Items.Clear();
        ScopeCombo.Items.Add(new ComboBoxItem { Content = "All servers (default schedule)", Tag = null });
        foreach (var server in _servers)
        {
            ScopeCombo.Items.Add(new ComboBoxItem { Content = server.DisplayName, Tag = server.ServerId });
        }

        CopyFromServerCombo.ItemsSource = _servers;
        CopyFromServerCombo.DisplayMemberPath = nameof(DarlingServer.DisplayName);
        if (_servers.Count > 0)
        {
            CopyFromServerCombo.SelectedIndex = 0;
        }
        else
        {
            CopyFromServerCombo.IsEnabled = false;
            CopyFromServerButton.IsEnabled = false;
        }
    }

    private async void ScopeCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressScopeReload)
        {
            return;
        }

        if (HasUnsavedChanges())
        {
            var next = ScopeCombo.SelectedIndex;
            SelectScope(_scopeIndex);
            if (!await ConfirmLeaveAsync())
            {
                return;
            }

            SelectScope(next);
        }

        LoadScopeSchedule();
    }

    private void SelectScope(int index)
    {
        _suppressScopeReload = true;
        ScopeCombo.SelectedIndex = index;
        _suppressScopeReload = false;
    }

    internal void LoadScopeSchedule()
    {
        _scopeServerId = (ScopeCombo.SelectedItem as ComboBoxItem)?.Tag as int?;
        _scopeIndex = ScopeCombo.SelectedIndex;
        _resetToDefaults = false;   /* a Reset belongs to the scope it was made in, and a reload shows what is stored */

        var isServerScope = _scopeServerId is not null;
        UseDefaultCheckBox.Visibility = isServerScope ? Visibility.Visible : Visibility.Collapsed;
        /* The purge reads one retention per collector for every server, so a server scope does not edit it. */
        KeepColumn.IsReadOnly = isServerScope;

        if (isServerScope)
        {
            HeaderText.Text = $"Collector Schedules: {(ScopeCombo.SelectedItem as ComboBoxItem)?.Content}";
            SubHeaderText.Text = "This server's custom schedule. Keep (days) is fleet-wide: change it under All servers.";
            var hasOverride = CollectorScheduleOverlay.ServerHasOverride(_allOverrides, _runTimes, _scopeServerId!.Value);

            _suppressPresetChange = true;
            UseDefaultCheckBox.IsChecked = !hasOverride;
            _suppressPresetChange = false;
        }
        else
        {
            HeaderText.Text = "Collector Schedules: All servers";
            SubHeaderText.Text = "The schedule for every server without its own override.";
        }

        /* The run time is read on the scope's own server clock, so a server scope reads that server's clock and engine
           (the fleet scope has no one clock: its line shows the spread instead). */
        _scopeClock = null;
        _scopeIsAzureSqlDatabase = false;

        RebuildEditingForScope();

        if (_scopeServerId is int scopeServer)
        {
            _ = LoadScopeContextAsync(scopeServer);
        }
    }

    /// <summary>
    /// Reads the scope server's clock (its newest <c>server_properties</c> row) and whether it is an Azure SQL Database, then
    /// refreshes the Run at line. Best effort: a failed read leaves the clock unknown, which the line says (the time reads as
    /// UTC), and nothing here blocks the grid. A scope the user has moved away from meanwhile is left alone.
    /// </summary>
    private async Task LoadScopeContextAsync(int serverId)
    {
        ServerClock? clock = null;
        var azureSqlDatabase = false;
        try
        {
            var clocks = await _dataService.GetServerClocksAsync(serverId, CancellationToken.None);
            clock = clocks.TryGetValue(serverId, out var found) ? found : null;
            azureSqlDatabase = await _dataService.GetRecommendationEngineEditionAsync(serverId)
                == CollectorEngineCapability.AzureSqlDatabaseEngineEdition;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            if (_scopeServerId == serverId)
            {
                StatusText.Text += $" Could not read this server's clock: {ex.Message}";
            }
        }

        if (_scopeServerId != serverId)
        {
            return;
        }

        _scopeClock = clock;
        _scopeIsAzureSqlDatabase = azureSqlDatabase;
        RefreshRunAtDetail();
    }

    private void ScheduleGrid_SelectionChanged(object sender, SelectionChangedEventArgs e) => RefreshRunAtDetail();

    /// <summary>A cell edit is committed after this event, so the line is refreshed once it has been.</summary>
    private void ScheduleGrid_CellEditEnding(object sender, DataGridCellEditEndingEventArgs e)
    {
        TrackBadCell(e);
        Dispatcher.BeginInvoke(new Action(RefreshRunAtDetail), DispatcherPriority.Background);
    }

    /// <summary>Notes a number cell whose text its column cannot store (#12969), by the same source update and error check the grid's
    /// own commit runs. The grid then leaves the cell in edit with the old number behind it, whichever cell the person goes to next.</summary>
    private void TrackBadCell(DataGridCellEditEndingEventArgs e)
    {
        if (e.EditingElement is not TextBox box || e.Row.Item is not CollectorScheduleEditItem item)
        {
            return;
        }

        var bad = false;
        if (e.EditAction == DataGridEditAction.Commit)
        {
            box.GetBindingExpression(TextBox.TextProperty)?.UpdateSource();
            bad = Validation.GetHasError(box);
        }

        if (bad)
        {
            _badCell = (item, e.Column);
        }
        else if (_badCell is { } known && ReferenceEquals(known.Item, item) && known.Column == e.Column)
        {
            _badCell = null;
        }
    }

    /// <summary>Commits the cell being edited, and a bad cell the person left earlier. False when a cell still holds no number.</summary>
    private bool CommitCells()
    {
        ScheduleGrid.CommitEdit(DataGridEditingUnit.Row, true);
        if (_badCell is { } bad)
        {
            ScheduleGrid.CurrentCell = new DataGridCellInfo(bad.Item, bad.Column);
            ScheduleGrid.CommitEdit(DataGridEditingUnit.Row, true);
        }

        return _badCell is null;
    }

    /// <summary>Puts the keyboard in one cell, in edit.</summary>
    private void FocusCell(CollectorScheduleEditItem item, DataGridColumn column)
    {
        ScheduleGrid.SelectedItem = item;
        ScheduleGrid.ScrollIntoView(item, column);
        ScheduleGrid.CurrentCell = new DataGridCellInfo(item, column);
        if (column.GetCellContent(item) is TextBox editor)
        {
            editor.Focus();
            return;
        }

        ScheduleGrid.Focus();
        ScheduleGrid.BeginEdit();
    }

    private string BadCellRefusal(CollectorScheduleEditItem item, DataGridColumn column)
    {
        var (least, most) = column == KeepColumn
            ? (CollectorScheduleBounds.RetentionFloorDays(item.Name), CollectorScheduleDefaults.MaxRetentionDays)
            : (0, CollectorDeltaCalculator.IsDeltaFamily(item.Name) ? CollectorDeltaCalculator.MaxDeltaFrequencyMinutes : CollectorScheduleDefaults.MaxFrequencyMinutes);
        return $"{column.Header} for {item.Name} must be a whole number from {least} to {most}.";
    }

    /// <summary>The grid's cells as text, to tell whether anything was changed since they were shown.</summary>
    private string CellsAsText() => string.Join('\n', _editing.Select(i =>
        $"{i.Name}|{i.Enabled}|{i.FrequencyMinutes}|{i.RetentionDays}|{i.RunAtText}|{i.DatabasesText}"));

    private bool CellsChanged() => !_dataService.IsReadOnly && (!CommitCells() || CellsAsText() != _shownCells);

    private bool HasUnsavedChanges() =>
        CellsChanged()
        || (!_dataService.IsReadOnly && _resetToDefaults)
        || (!_dataService.IsReadOnly && _editing.Count > 0 && _scopeServerId is int serverId
            && UseDefaultCheckBox.IsChecked == CollectorScheduleOverlay.ServerHasOverride(_allOverrides, _runTimes, serverId));

    /// <summary>Asks what to do with unsaved changes (#12969). True when they were saved or discarded, false to stay.</summary>
    private async Task<bool> ConfirmLeaveAsync()
    {
        if (_confirming) return false;
        _confirming = true;
        _closeAsked = false;
        try
        {
            var answer = AskLeave();
            if (answer == MessageBoxResult.No) return true;
            if (answer != MessageBoxResult.Yes || !await SaveAsync() || _closed) return false;

            _rereads++;
            SetControls();
            try
            {
                await ReloadStoredAsync();
            }
            finally
            {
                _rereads--;
                SetControls();
            }

            _shownCells = CellsAsText();
            _resetToDefaults = false;
            if (_closed) return false;
            if (!_closeAsked) return true;

            _allowClose = true;
            _ = Dispatcher.InvokeAsync(Close);
            return false;
        }
        finally { _confirming = false; }
    }

    /* WPF refuses Close() while the Closing event that asked is still running, so the close is issued again from a later frame.
       A close during a Save goes on, and that Save writes nothing (#11044). A close while a saved schedule is read again waits for the read. */
    private async void Window_Closing(object? sender, System.ComponentModel.CancelEventArgs e)
    {
        if (_allowClose || _saving || !HasUnsavedChanges()) return;
        e.Cancel = true;
        if (_confirming)
        {
            _closeAsked = true;
            return;
        }

        if (!await ConfirmLeaveAsync()) return;
        _allowClose = true;
        await Dispatcher.InvokeAsync(Close);
    }

    /// <summary>
    /// The line under the grid for the selected row (#4938): what its Run at time means on the server's clock and in UTC, the
    /// spread on a fleet row, the next run on a server row, and the refusal text when the save would refuse the cell. All of it
    /// comes from <see cref="CollectorScheduleRunAtText.Describe"/>.
    /// </summary>
    private void RefreshRunAtDetail()
    {
        if (ScheduleGrid.SelectedItem is not CollectorScheduleEditItem item)
        {
            RunAtDetailText.Text = "Select a collector to see what its Run at time means on its server's clock.";
            return;
        }

        int? fleetRunAt = _runTimes
            .FirstOrDefault(r => r.ServerId is null && string.Equals(r.CollectorName, item.Name, StringComparison.OrdinalIgnoreCase))
            ?.RunAtMinute;

        /* #4938: a server on "Use default schedule" shows the FLEET's schedule in the grid, so the cell holds the fleet's own time.
           The line reads it as the server falling through to that time and says it uses the fleet-wide run time. */
        var usesDefaultSchedule = _scopeServerId is not null && UseDefaultCheckBox.IsChecked == true;

        try
        {
            RunAtDetailText.Text = $"{item.Name}: " + CollectorScheduleRunAtText.Describe(
                item.Name, item.RunAtText, item.FrequencyMinutes, _scopeServerId, fleetRunAt,
                _scopeClock, _scopeIsAzureSqlDatabase, DateTime.UtcNow, usesDefaultSchedule: usesDefaultSchedule, scheduleRows: _allOverrides);
        }
        catch (Exception ex) when (ex is ArgumentException or InvalidOperationException or FormatException)
        {
            RunAtDetailText.Text = $"{item.Name}: could not work out this run time ({ex.Message}).";
        }
    }

    /// <summary>Rebuilds the editable list for the current scope + use-default state and re-binds the grid.</summary>
    private void RebuildEditingForScope()
    {
        var usesDefault = _scopeServerId is not null && UseDefaultCheckBox.IsChecked == true;

        /* Fleet scope, or a server "using default", shows the fleet-over-default effective (server rows
           excluded); a customizing server shows its own effective schedule. */
        var overlayScope = usesDefault ? (int?)null : _scopeServerId;
        _editing = CollectorScheduleOverlay.BuildEffectiveSchedule(_allOverrides, _runTimes, overlayScope);
        _shownCells = CellsAsText();

        BindGrid();
        UpdateEditableState(!usesDefault);
        DetectActivePreset();
    }

    private void BindGrid()
    {
        ScheduleGrid.ItemsSource = null;
        ScheduleGrid.ItemsSource = _editing;
        _badCell = null;
        /* #6768: a new ItemsSource (a scope change, Reset, Copy from) comes with a fresh view that has no filter, so the filter is
           applied again after every bind. */
        ApplyFilter();
        RefreshRunAtDetail();
    }

    /// <summary>
    /// #6768: shows only the rows that match the search box and "Disabled only" box. The filter is on the grid's view and never
    /// removes a row from <c>_editing</c>, which Save, Reset to Defaults, Apply Default to All Servers, the presets and Copy
    /// from all read and replace, so a hidden row is still saved, reset and copied. The matching rows are worked out once and
    /// kept until the filter text, the box or the scope changes, so a row ticked under "Disabled only" stays in place.
    /// </summary>
    private void ApplyFilter()
    {
        CollectorScheduleFilter.Apply(ScheduleGrid, _editing, i => i.Name, i => i.Enabled,
            FilterBox.Text, DisabledOnlyCheckBox.IsChecked == true, NoMatchText);
    }

    private void Filter_Changed(object sender, RoutedEventArgs e) => ApplyFilter();

    private void FilterBox_KeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (e.Key == System.Windows.Input.Key.Escape && FilterBox.Text.Length > 0)
        {
            FilterBox.Clear();
            e.Handled = true;   /* clears the text instead of closing the window; Escape in an empty box still cancels */
        }
    }

    /// <summary>
    /// The ONE place that turns the controls on and off (#13606). An edit, a pick or a Save made while a Save runs or the stored
    /// rows are read would be lost or act on the wrong scope, whichever of these ends first.
    /// </summary>
    private void SetControls()
    {
        var free = !_opening && !_saving && _rereads == 0;
        var writable = !_dataService.IsReadOnly;
        var editable = free && writable && _editable;
        ScopeCombo.IsEnabled = free;
        UseDefaultCheckBox.IsEnabled = free;
        ScheduleGrid.IsEnabled = free;
        SaveButton.IsEnabled = free && writable;
        ApplyDefaultToAllButton.IsEnabled = free && writable;
        PresetCombo.IsEnabled = editable;
        ResetDefaultsButton.IsEnabled = editable;
        CopyFromServerCombo.IsEnabled = editable && _servers.Count > 0;
        CopyFromServerButton.IsEnabled = editable && _servers.Count > 0;
    }

    private void UpdateEditableState(bool editable)
    {
        _editable = editable;
        var writable = editable && !_dataService.IsReadOnly;
        ScheduleGrid.IsReadOnly = !writable;
        ScheduleGrid.Opacity = writable ? 1.0 : 0.6;
        SetControls();

        if (_dataService.IsReadOnly)
        {
            ShowStatus("Read-only connection: schedules can't be changed.");
        }
        else if (_scopeServerId is null)
        {
            ShowStatus("Fleet-wide default schedule. Applies to every server without its own override.");
        }
        else
        {
            ShowStatus(writable
                ? "Custom schedule. Changes apply only to this server."
                : "Using the fleet-wide default (read-only). Uncheck 'Use default schedule' to customize this server.");
        }
    }

    private async void UseDefaultCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (_suppressPresetChange || _scopeServerId is null)
        {
            return;
        }

        if (CellsChanged())
        {
            var next = UseDefaultCheckBox.IsChecked;
            SetUseDefault(next != true);
            if (!await ConfirmLeaveAsync())
            {
                return;
            }

            SetUseDefault(next);
        }

        RebuildEditingForScope();
    }

    private void SetUseDefault(bool? value)
    {
        _suppressPresetChange = true;
        UseDefaultCheckBox.IsChecked = value;
        _suppressPresetChange = false;
    }

    private void DetectActivePreset()
    {
        _suppressPresetChange = true;
        try
        {
            var active = CollectorSchedulePresets.DetectPreset(_editing);
            for (var i = 0; i < PresetCombo.Items.Count; i++)
            {
                if (PresetCombo.Items[i] is ComboBoxItem item &&
                    string.Equals(item.Content?.ToString(), active, StringComparison.OrdinalIgnoreCase))
                {
                    PresetCombo.SelectedIndex = i;
                    return;
                }
            }

            PresetCombo.SelectedIndex = 0; /* Custom */
        }
        finally
        {
            _suppressPresetChange = false;
        }
    }

    private void PresetCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressPresetChange || PresetCombo.SelectedItem is not ComboBoxItem selected)
        {
            return;
        }

        var presetName = selected.Content?.ToString() ?? "";
        if (presetName == CollectorSchedulePresets.Custom)
        {
            return;
        }

        var message = presetName == CollectorSchedulePresets.Off
            ? "Apply the \"Off\" preset?\n\nThis turns off every collector in this scope. Frequencies, run times and retention are kept, and a named preset then turns the collectors that are on by default back on."
            : $"Apply the \"{presetName}\" preset?\n\nThis changes all collection frequencies. Retention is not affected. Enabled/disabled state is not affected either, unless every collector is off, and then this turns the collectors that are on by default back on.";
        var result = MessageBox.Show(
            message,
            "Apply Collection Preset", MessageBoxButton.YesNo, MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            DetectActivePreset();
            return;
        }

        CollectorSchedulePresets.ApplyPreset(_editing, presetName);
        BindGrid();
        DetectActivePreset();
    }

    private void ResetDefaults_Click(object sender, RoutedEventArgs e)
    {
        var result = AskYesNo(
            "Replace the current values with the built-in default frequencies and retention, and clear every run time?",
            "Reset to Defaults", MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        _editing = CollectorSchedulePresets.BuildDefaultSchedule();
        /* #4938: back to the shipped defaults means no fixed time, so the Save deletes this scope's run-time rows by scope, in
           its own transaction with the schedule rows, and not only the ones this window loaded. */
        _resetToDefaults = true;
        BindGrid();
        DetectActivePreset();
    }

    private void CopyFromServer_Click(object sender, RoutedEventArgs e)
    {
        if (CopyFromServerCombo.SelectedItem is not DarlingServer source)
        {
            return;
        }

        var result = MessageBox.Show(
            $"Replace the current values with a copy of {source.DisplayName}'s effective schedule?",
            "Copy from Server", MessageBoxButton.YesNo, MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        _editing = CollectorScheduleOverlay.BuildEffectiveSchedule(_allOverrides, _runTimes, source.ServerId);
        BindGrid();
        DetectActivePreset();
    }

    private async void SaveButton_Click(object sender, RoutedEventArgs e)
    {
        if (await SaveAsync())
        {
            _allowClose = true;
            Close();
        }
    }

    /// <summary>Shows why one cell stops the Save (#12969) and puts the keyboard in it.</summary>
    private void RefuseCell(string refusal, CollectorScheduleEditItem item, DataGridColumn column)
    {
        ShowSaveMessage(refusal, "Collector Schedules", MessageBoxImage.Warning);
        FocusCell(item, column);
    }

    /// <summary>Writes the scope on screen. False when it was refused, which the person has then been told.</summary>
    private async Task<bool> SaveAsync()
    {
        if (!CommitCells() && _badCell is { } bad)
        {
            RefuseCell(BadCellRefusal(bad.Item, bad.Column), bad.Item, bad.Column);
            return false;
        }

        foreach (var item in _editing)
        {
            if (!CollectorScheduleOverlay.TryParseRunAt(item.RunAtText, out _, out var runAtError))
            {
                /* The filter may be hiding the row (#6768). */
                FilterBox.Clear();
                DisabledOnlyCheckBox.IsChecked = false;
                RefuseCell($"'{item.Name}': {runAtError}", item, RunAtColumn);
                return false;
            }
        }

        /* #11044: every value the Save uses is taken here, before the re-read's await, and the scope, the preset and the grid are
           disabled while it runs, so a scope picked during the re-read never receives the plan of the scope the Save started on. */
        var scopeServerId = _scopeServerId;
        var usesDefault = scopeServerId is not null && UseDefaultCheckBox.IsChecked == true;
        var editing = _editing;
        var runTimes = _runTimes;
        var resetToDefaults = _resetToDefaults;
        var schedulesRead = SchedulesRead;
        var runTimesRead = RunTimesRead;
        var scheduleRows = _allOverrides;

        _saving = true;
        SetControls();
        try
        {
            /* #4938: the run times go to their own table, each change a statement of its own and never through the
               schedule rows' delete-and-reinsert. ONE call writes both on one connection in one transaction, so a Save
               whose schedule write fails does not leave the run time saved, and a store that cannot take the run times
               (below V160, which the viewer says in its own words) is refused with nothing written. A Save that did not
               change a run time sends none, so it still saves its schedules on such a store. */
            /* A schedule Reset (Reset to Defaults, or a server on "Use default schedule") also deletes this scope's run-time
               rows, by scope and in the same transaction, because the shipped defaults have no fixed time. The changes are then
               worked out against an empty scope: no delete for a "Use default" cell, and an insert for every time the grid holds.
               No successful read, no write: after a failed run-time read the plan carries no run-time change and no clear, and
               after a failed schedule read the Save is refused (CollectorScheduleOverlay.BuildSavePlan). */
            /* #11044, #11130: the schedule rows, and the run times when the plan writes one, are read again first, and a Save is
               refused when the rows it writes changed since this window read them (the fleet rows under a server's own rows too), so
               it never overwrites another session's change or is judged on rows that are no longer stored. */
            var plan = await CollectorScheduleOverlay.PlanSaveAsync(
                editing, runTimes, scopeServerId, usesDefault, resetToDefaults, schedulesRead, runTimesRead,
                scheduleRows, ReadSchedulesForSave, ReadRunTimesForSave, SaveReReadBound, _closing.Token);
            if (_closed)
            {
                /* The window closed during the re-read: nothing is saved and nothing is shown. */
                return false;
            }

            if (plan.Refusal is string refusal)
            {
                /* #6768: a refusal can name a collector that the filter may be hiding, so show every row. */
                FilterBox.Clear();
                DisabledOnlyCheckBox.IsChecked = false;
                ShowSaveMessage(refusal, "Collector Schedules", MessageBoxImage.Warning);
                return false;
            }

            await WriteSchedules(scopeServerId, plan.Rows, plan.RunTimeChanges, plan.ClearRunTimes);

            Saved = true;
            return true;
        }
        catch (ViewerReadOnlyException ex)
        {
            ShowSaveMessage(ex.Message, "Read-only connection", MessageBoxImage.Warning);
        }
        catch (ViewerSchemaSkewException ex)
        {
            ShowSaveMessage(ex.Message, "Store out of date", MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            ShowSaveMessage($"Could not save the collector schedules:\n\n{ex.Message}", "Error", MessageBoxImage.Error);
        }
        finally
        {
            _saving = false;
            SetControls();
        }

        return false;
    }

    /// <summary>
    /// "Apply Default to All Servers": removes EVERY server's per-server schedule override in one write
    /// (<see cref="ViewerDataService.ResetAllServerSchedulesAsync"/>) so they all fall back to the fleet-wide default, which is
    /// untouched. Confirmed first, then the editor re-reads so the current scope reflects the reset.
    /// </summary>
    private async void ApplyDefaultToAll_Click(object sender, RoutedEventArgs e)
    {
        if (_dataService.IsReadOnly)
        {
            return;
        }

        if (HasUnsavedChanges() && !await ConfirmLeaveAsync())
        {
            return;
        }

        var result = AskYesNo(
            "Reset every server to the fleet-wide default schedule?\n\n" +
            "This removes all per-server schedule overrides and run times; the fleet-wide default schedule and run times are not changed. " +
            "This can't be undone.",
            "Apply Default to All Servers", MessageBoxImage.Warning);

        if (result != MessageBoxResult.Yes)
        {
            return;
        }

        _rereads++;
        SetControls();
        try
        {
            /* #4938: a server's run time is part of its override, so this one call deletes every server's schedule rows and
               run times together, in one transaction. */
            var removed = await ResetAllServerSchedules();
            Saved = true;

            /* Re-read the overrides so the editor reflects the reset (every per-server row is now gone) and
               reload the current scope's grid + preset detection. */
            if (await ReloadStoredAsync())
            {
                LoadScopeSchedule();
            }

            /* #4938: the schedule overrides and the run times it removed are counted apart and each named. */
            ShowStatus(CollectorScheduleOverlay.FormatResetStatus(removed));
        }
        catch (ViewerReadOnlyException ex)
        {
            ShowSaveMessage(ex.Message, "Read-only connection", MessageBoxImage.Warning);
        }
        catch (ViewerSchemaSkewException ex)
        {
            ShowSaveMessage(ex.Message, "Store out of date", MessageBoxImage.Warning);
        }
        catch (Exception ex)
        {
            ShowSaveMessage($"Could not reset the schedules:\n\n{ex.Message}", "Error", MessageBoxImage.Error);
        }
        finally
        {
            _rereads--;
            SetControls();
        }
    }

    private void CancelButton_Click(object sender, RoutedEventArgs e) => Close();
}
