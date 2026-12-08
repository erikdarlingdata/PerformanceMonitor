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
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

public partial class CollectorScheduleEditorWindow : Window
{
    private readonly ScheduleManager _scheduleManager;
    private readonly ServerManager _serverManager;
    private readonly string? _serverId;
    private readonly string? _serverDisplayName;
    private List<CollectorSchedule> _editingSchedules = new();
    private bool _suppressPresetChange;
    private bool _isEditingDefault;

    /// <summary>
    /// True if the user saved changes.
    /// </summary>
    public bool Saved { get; private set; }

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
        _serverDisplayName = serverDisplayName;
        _isEditingDefault = false;

        Title = $"Collector Schedules - {serverDisplayName}";
        HeaderText.Text = $"Collector Schedules - {serverDisplayName}";
        SubHeaderText.Text = $"Server: {serverDisplayName}";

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
        SubHeaderText.Text = "This schedule applies to all servers without a custom override.";

        /* Hide server-specific controls */
        UseDefaultCheckBox.Visibility = Visibility.Collapsed;
        CopyFromDefaultButton.Visibility = Visibility.Collapsed;

        _editingSchedules = CloneScheduleList(_scheduleManager.GetDefaultSchedule());
        ScheduleGrid.ItemsSource = _editingSchedules;
        DetectActivePreset();
        SetDeltaBoundHint();
        SetLookBackHint();
        SetRunAtHint();
        RefreshNextRunText();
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
        ScheduleGrid.ItemsSource = _editingSchedules;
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
        ScheduleGrid.ItemsSource = _editingSchedules;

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
        ScheduleGrid.ItemsSource = null;
        ScheduleGrid.ItemsSource = _editingSchedules;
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
        ScheduleGrid.ItemsSource = _editingSchedules;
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
        ScheduleGrid.ItemsSource = _editingSchedules;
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
    /// viewer's editor): negative frequency, retention under a day, or a delta-family cadence past the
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

            if (item.RetentionDays < 1)
            {
                error = $"'{item.Name}': retention (days) must be at least 1.";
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
        RunAtHintText.Text =
            "Run at is an optional 24-hour time (HH:MM) on the monitored server's clock, for a collector that runs once a day " +
            "or less often (a frequency of 1440 minutes or a multiple of it, or an on-load collector). Each server runs within " +
            $"the hour after that time, at its own minute. {ScheduleManager.RunAtLiteClosedNote}";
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
    /// #11043: the Look back column was labelled Retention and read as a delete age, but Lite never deletes rows by it.
    /// Hot rows move to the archive after <see cref="ArchiveService.HotDataDays"/> days and an archive file is deleted at
    /// <see cref="RetentionService.ArchiveRetentionMonths"/> months, whatever the column says. The value is read by the Query
    /// Store backfill horizon (<c>RemoteCollectorService.BackfillHorizonFor</c>), and by the baseline provider, which only
    /// logs a warning when a baseline source is set under the baseline window. Built from the constants so the text cannot
    /// drift from what the services do.
    /// </summary>
    private void SetLookBackHint()
    {
        LookBackHintText.Text =
            "Look back (days) deletes nothing. The query_store collector reads it as how far back its Query Store backfill goes, " +
            $"and Lite writes a log warning when a collector that feeds the anomaly baselines is set under {BaselineMath.BaselineWindowDays} days, " +
            "but the warning changes nothing, because the baselines read the hot rows and the archive files whatever this column says. " +
            $"Lite keeps rows for {ArchiveService.HotDataDays} days, then moves them to archive files, " +
            $"and deletes an archive file after about {RetentionService.ArchiveRetentionMonths} months, whatever this column says.";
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
