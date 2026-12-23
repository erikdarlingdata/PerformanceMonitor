/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

public partial class CollectorScheduleEditorWindow : Window
{
    private readonly ScheduleManager _scheduleManager;
    private readonly ServerManager _serverManager;
    private readonly string? _serverId;
    private List<CollectorSchedule> _editingSchedules = new();
    private bool _suppressPresetChange;
    private bool _isEditingDefault;

    /// <summary>
    /// True if the user saved changes.
    /// </summary>
    public bool Saved { get; private set; }

    /// <summary>How "Reset to Defaults" and "Apply Default to All Servers" ask to go on (text, caption, icon), a Yes/No message box unless a test sets it.</summary>
    internal Func<string, string, MessageBoxImage, MessageBoxResult> AskYesNo { get; set; } =
        static (text, caption, image) => MessageBox.Show(text, caption, MessageBoxButton.YesNo, image);

    /// <summary>
    /// Opens the editor for a specific server's schedule.
    /// </summary>
    public CollectorScheduleEditorWindow(
        ScheduleManager scheduleManager,
        ServerManager serverManager,
        string serverId,
        string serverDisplayName)
    {
        InitializeComponent();
        _scheduleManager = scheduleManager;
        _serverManager = serverManager;
        _serverId = serverId;
        _isEditingDefault = false;

        Title = $"Collector Schedules: {serverDisplayName}";
        HeaderText.Text = $"Collector Schedules: {serverDisplayName}";
        SubHeaderText.Text = "This server's custom schedule.";

        SetupCopyFromServerCombo();
        LoadServerSchedule();
        SetDeltaBoundHint();
        SetLookBackHint();
    }

    /// <summary>
    /// Opens the editor for the default schedule.
    /// </summary>
    public CollectorScheduleEditorWindow(
        ScheduleManager scheduleManager,
        ServerManager serverManager)
    {
        InitializeComponent();
        _scheduleManager = scheduleManager;
        _serverManager = serverManager;
        _isEditingDefault = true;

        Title = "Default Collector Schedule";
        HeaderText.Text = "Default Collector Schedule";
        SubHeaderText.Text = "The schedule for every server without its own override.";

        /* Hide server-specific controls */
        UseDefaultCheckBox.Visibility = Visibility.Collapsed;
        CopyFromDefaultButton.Visibility = Visibility.Collapsed;

        LoadDefaultSchedule();
        SetDeltaBoundHint();
        SetLookBackHint();
        SetRunAtHint();
        RefreshNextRunText();
    }

    private void LoadDefaultSchedule()
    {
        _editingSchedules = CloneScheduleList(_scheduleManager.GetDefaultSchedule());
        BindGrid();
        DetectActivePreset();
    }

    /* A new ItemsSource is filtered again, so every bind goes through here. */
    private void BindGrid()
    {
        ScheduleGrid.ItemsSource = null;
        ScheduleGrid.ItemsSource = _editingSchedules;
        ApplyFilter();
    }

    private void ApplyFilter() =>
        CollectorScheduleFilter.Apply(ScheduleGrid, _editingSchedules, s => s.Name, s => s.Enabled,
            FilterBox.Text, DisabledOnlyCheckBox.IsChecked == true, NoMatchText);

    private void Filter_Changed(object sender, RoutedEventArgs e) => ApplyFilter();

    private void FilterBox_KeyDown(object sender, System.Windows.Input.KeyEventArgs e)
    {
        if (e.Key == System.Windows.Input.Key.Escape && FilterBox.Text.Length > 0)
        {
            FilterBox.Clear();
            e.Handled = true;   /* clears the text instead of closing the window; Escape in an empty box still cancels */
        }
    }

    private void ResetDefaults_Click(object sender, RoutedEventArgs e)
    {
        var result = AskYesNo(
            "Replace the current values with the built-in default frequencies and retention, and clear every run time?",
            "Reset to Defaults", MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes) return;

        _editingSchedules = ScheduleManager.GetDefaultSchedules();
        BindGrid();
        DetectActivePreset();
        RefreshNextRunText();
    }

    /* Written at once, apart from Save, and the window re-reads so it shows what is stored. */
    private void ApplyDefaultToAll_Click(object sender, RoutedEventArgs e)
    {
        var result = AskYesNo(
            "Reset every server to the default schedule?\n\n" +
            "This removes all per-server schedule overrides and run times; the default schedule and run times are not changed. " +
            "This can't be undone.",
            "Apply Default to All Servers", MessageBoxImage.Warning);

        if (result != MessageBoxResult.Yes) return;

        var removed = _scheduleManager.RemoveAllServerOverrides();
        Saved = true;

        if (_isEditingDefault)
        {
            LoadDefaultSchedule();
            RefreshNextRunText();
        }
        else
        {
            LoadServerSchedule();
        }

        StatusText.Text = removed == 0
            ? "No server had its own schedule."
            : $"Removed {removed} server schedule override(s). Every server now follows the default schedule.";
    }

    private void SetupCopyFromServerCombo()
    {
        var servers = _serverManager.GetAllServers()
            .Where(s => s.Id != _serverId)
            .ToList();

        if (servers.Count > 0)
        {
            CopyFromServerCombo.Visibility = Visibility.Visible;
            CopyFromServerButton.Visibility = Visibility.Visible;
            CopyFromServerCombo.DisplayMemberPath = "DisplayName";
            CopyFromServerCombo.SelectedValuePath = "Id";
            CopyFromServerCombo.ItemsSource = servers;
            CopyFromServerCombo.SelectedIndex = 0;
        }
    }

    private void LoadServerSchedule()
    {
        bool usesDefault = !_scheduleManager.HasServerOverride(_serverId!);
        UseDefaultCheckBox.IsChecked = usesDefault;

        _editingSchedules = CloneScheduleList(_scheduleManager.GetSchedulesForServer(_serverId!));
        BindGrid();
        UpdateEditableState(usesDefault);
        DetectActivePreset();
        SetRunAtHint();
        RefreshNextRunText();
    }

    private void UpdateEditableState(bool usesDefault)
    {
        bool editable = !usesDefault;
        ScheduleGrid.IsReadOnly = usesDefault;
        ScheduleGrid.Opacity = usesDefault ? 0.6 : 1.0;
        PresetComboBox.IsEnabled = editable;
        CopyFromDefaultButton.IsEnabled = editable;
        CopyFromServerButton.IsEnabled = editable;
        CopyFromServerCombo.IsEnabled = editable;
        ResetDefaultsButton.IsEnabled = editable;

        StatusText.Text = usesDefault
            ? "Using default schedule (read-only). Uncheck 'Use default schedule' to customize this server."
            : "Custom schedule. Changes apply only to this server.";
    }

    private void UseDefaultCheckBox_Changed(object sender, RoutedEventArgs e)
    {
        if (_isEditingDefault) return;

        bool usesDefault = UseDefaultCheckBox.IsChecked == true;

        /* Reset to a fresh copy of the default schedule; UpdateEditableState makes it read-only when 'use default' is checked. */
        _editingSchedules = CloneScheduleList(_scheduleManager.GetDefaultSchedule());
        BindGrid();

        UpdateEditableState(usesDefault);
        DetectActivePreset();
        RefreshNextRunText();
    }

    private void DetectActivePreset()
    {
        _suppressPresetChange = true;
        try
        {
            string active = ScheduleManager.DetectPreset(_editingSchedules);
            for (int i = 0; i < PresetComboBox.Items.Count; i++)
            {
                if (PresetComboBox.Items[i] is ComboBoxItem item &&
                    string.Equals(item.Content?.ToString(), active, StringComparison.OrdinalIgnoreCase))
                {
                    PresetComboBox.SelectedIndex = i;
                    return;
                }
            }
            PresetComboBox.SelectedIndex = 0;
        }
        finally
        {
            _suppressPresetChange = false;
        }
    }

    private void PresetComboBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_suppressPresetChange) return;
        if (PresetComboBox.SelectedItem is not ComboBoxItem selected) return;

        string presetName = selected.Content?.ToString() ?? "";
        if (presetName == "Custom") return;

        var message = presetName == ScheduleManager.PresetOff
            ? "Apply the \"Off\" preset?\n\nThis turns off every collector in this scope. Frequencies, run times and retention are kept, and a named preset then turns the collectors that are on by default back on."
            : $"Apply the \"{presetName}\" preset?\n\nThis will change all collector frequencies. Retention settings are not affected. Enabled/disabled state is not affected either, unless every collector is off, and then this turns the collectors that are on by default back on.";
        var result = MessageBox.Show(
            message,
            "Apply Collection Preset",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes)
        {
            DetectActivePreset();
            return;
        }

        ScheduleManager.ApplyPreset(_editingSchedules, presetName);
        BindGrid();
        DetectActivePreset();
        RefreshNextRunText();
    }

    private void CopyFromDefault_Click(object sender, RoutedEventArgs e)
    {
        var result = MessageBox.Show(
            "Replace this server's schedule with a copy of the default schedule?",
            "Copy from Default",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes) return;

        _editingSchedules = CloneScheduleList(_scheduleManager.GetDefaultSchedule());
        BindGrid();
        DetectActivePreset();
        RefreshNextRunText();
    }

    private void CopyFromServer_Click(object sender, RoutedEventArgs e)
    {
        if (CopyFromServerCombo.SelectedItem is not Models.ServerConnection selected) return;
        var sourceServerId = selected.Id;

        var result = MessageBox.Show(
            $"Replace this server's schedule with a copy of {selected.DisplayName}'s schedule?",
            "Copy from Server",
            MessageBoxButton.YesNo,
            MessageBoxImage.Question);

        if (result != MessageBoxResult.Yes) return;

        _editingSchedules = CloneScheduleList(_scheduleManager.GetSchedulesForServer(sourceServerId));
        BindGrid();
        DetectActivePreset();
        RefreshNextRunText();
    }

    private void SaveButton_Click(object sender, RoutedEventArgs e)
    {
        /* Flush any in-progress cell edit into the bound items before we read them. */
        ScheduleGrid.CommitEdit(DataGridEditingUnit.Row, true);

        /* #4938: a blank Run at cell is no run time, and the file carries run_at only where one is set. */
        foreach (var row in _editingSchedules)
        {
            row.RunAt = ScheduleManager.NormalizeRunAt(row.RunAt);
        }

        bool revertingToDefault = !_isEditingDefault && UseDefaultCheckBox.IsChecked == true;
        if (!revertingToDefault && !ValidateSchedule(out var error))
        {
            /* The refused row may be hidden by the filter. */
            var refused = ScheduleGrid.SelectedItem;
            FilterBox.Clear();
            DisabledOnlyCheckBox.IsChecked = false;
            if (refused != null)
            {
                ScheduleGrid.SelectedItem = refused;
                ScheduleGrid.ScrollIntoView(refused);
            }

            MessageBox.Show(error, "Collector Schedules", MessageBoxButton.OK, MessageBoxImage.Warning);
            return;
        }

        if (_isEditingDefault)
        {
            /* Save to default schedule */
            foreach (var edited in _editingSchedules)
            {
                _scheduleManager.UpdateSchedule(edited.Name,
                    enabled: edited.Enabled,
                    frequencyMinutes: edited.FrequencyMinutes,
                    retentionDays: edited.RetentionDays,
                    runAt: edited.RunAt,
                    changeRunAt: true);
            }
        }
        else if (UseDefaultCheckBox.IsChecked == true)
        {
            /* Revert to default — remove override */
            _scheduleManager.RemoveServerOverride(_serverId!);
        }
        else
        {
            /* Save per-server override */
            _scheduleManager.SetScheduleForServer(_serverId!, _editingSchedules);
        }

        Saved = true;
        Close();
    }

    private void CancelButton_Click(object sender, RoutedEventArgs e)
    {
        Close();
    }

    // ──────────────────────────────────────────────────────────────────
    //  Helpers
    // ──────────────────────────────────────────────────────────────────

    /// <summary>Refuses a schedule the pipeline can't honor before it is saved (mirrors the Darling
    /// viewer's editor): negative frequency, a Look back under a day, or a delta-family cadence past the
    /// gap-policy cap (#3532) — the message names the policy so the refusal isn't mysterious.</summary>
    private bool ValidateSchedule(out string error)
    {
        foreach (var item in _editingSchedules)
        {
            if (ScheduleManager.FrequencyError(item.Name, item.FrequencyMinutes) is string frequencyError)
            {
                error = frequencyError;
                return false;
            }

            if (ScheduleManager.LookBackError(item.Name, item.RetentionDays) is string lookBackError)
            {
                error = lookBackError;
                return false;
            }

            /* #4938: the run time's own texts (a bad time, or a collector that runs more often than once a day). They
               do not name the row, so the row is selected. */
            if (ScheduleManager.RunAtError(item.Name, item.FrequencyMinutes, item.RunAt) is string runAtError)
            {
                ScheduleGrid.SelectedItem = item;
                error = runAtError;
                return false;
            }
        }

        error = "";
        return true;
    }

    /// <summary>#4938: what the Run at column means, and the sentence that says Lite runs a collector only while it is open.</summary>
    private void SetRunAtHint()
    {
        RunAtHintText.Text = $"Run at: server time, for collectors that run daily or less often. {ScheduleManager.RunAtLiteClosedNote}";
        RunAtHintText.ToolTip =
            "An optional 24-hour time (HH:MM) on the monitored server's clock, for a collector with a frequency of 1440 minutes " +
            "or a multiple of it, or an on-load collector. Each server runs within the hour after that time, at its own minute.";
    }

    /// <summary>#4938: lists when each collector that has a run time runs next, so a collector that waits for its time shows when.
    /// Text only: it never touches the grid, so it is safe while a row is being edited.</summary>
    private void RefreshNextRunText()
    {
        var lines = _scheduleManager.DescribeRunTimes(_isEditingDefault ? null : _serverId, _editingSchedules, DateTime.UtcNow);
        NextRunText.Text = string.Join(Environment.NewLine, lines);
        NextRunText.Visibility = lines.Count == 0 ? Visibility.Collapsed : Visibility.Visible;
    }

    /* The row commits after this event, so the list is read once it has: a change to a run time or a frequency shows its next run. */
    private void ScheduleGrid_RowEditEnding(object? sender, DataGridRowEditEndingEventArgs e)
    {
        Dispatcher.BeginInvoke(System.Windows.Threading.DispatcherPriority.Background, new Action(RefreshNextRunText));
    }

    /// <summary>The always-visible cadence-cap note under the grid, built from the shared constants so
    /// the shown numbers and collector list can never drift from what the validation enforces.</summary>
    private void SetDeltaBoundHint()
    {
        var deltaNames = ScheduleManager.GetDefaultSchedules()
            .Where(s => CollectorDeltaCalculator.IsDeltaFamily(s.Name))
            .Select(s => s.Name);

        DeltaBoundText.Text =
            $"Delta collectors ({string.Join(", ", deltaNames)}) accept at most {CollectorDeltaCalculator.MaxDeltaFrequencyMinutes} minutes: " +
            $"they store the change in cumulative counters between runs, and past the {CollectorDeltaCalculator.DefaultMaxGapSeconds / 60}-minute " +
            "delta gap policy every reading would be discarded as stale and recorded as zero.";
    }

    /// <summary>
    /// #11043: the Look back column is not a delete age. Hot rows move to the archive after
    /// <see cref="ArchiveService.HotDataDays"/> days and an archive file is deleted at
    /// <see cref="RetentionService.ArchiveRetentionMonths"/> months. Only the Query Store backfill horizon
    /// (<c>RemoteCollectorService.BackfillHorizonFor</c>) reads the value. Built from the constants so the text matches the
    /// services.
    /// </summary>
    private void SetLookBackHint()
    {
        LookBackHintText.Text =
            "Look back (days) deletes nothing. It sets how far back Query Store backfill goes. " +
            $"Lite archives rows after {ArchiveService.HotDataDays} days " +
            $"and deletes archives after about {RetentionService.ArchiveRetentionMonths} months, whatever this column says.";
    }

    private static List<CollectorSchedule> CloneScheduleList(IReadOnlyList<CollectorSchedule> source)
    {
        return source.Select(s => new CollectorSchedule
        {
            Name = s.Name,
            Enabled = s.Enabled,
            FrequencyMinutes = s.FrequencyMinutes,
            RetentionDays = s.RetentionDays,
            Description = s.Description,
            /* #4938: keep a hand-set run time, so saving a server's override does not erase it. */
            RunAt = s.RunAt
        }).ToList();
    }
}
