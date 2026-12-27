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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Per-database expected-state editor for the baseline-deviation database-state alert (the Viewer twin of Lite's window).
/// Writes flow through <see cref="ViewerDataService"/> so a read-only seat surfaces a message rather than a raw 42501.
/// </summary>
public partial class DatabaseStateOverridesWindow : Window
{
    private readonly ViewerDataService _dataService;

    internal sealed class ServerPick
    {
        public string DisplayName { get; set; } = "";
        public int ServerId { get; set; }
        public string ServerName { get; set; } = "";
        public int EngineEdition { get; set; }
        public string? EngineKind { get; set; }
    }

    internal sealed class EditRow
    {
        public string DatabaseName { get; set; } = "";
        public string CurrentState { get; set; } = "";
        public string ExpectedState { get; set; } = "";
        public string OriginalExpected { get; set; } = "";
        /// <summary>The stored expectation as read, empty when there is none; <see cref="OriginalExpected"/> is "not set" then.</summary>
        public string StoredExpected { get; set; } = "";
        public bool IsUserOverride { get; set; }

        /// <summary>The states of the server's list, set by the load.</summary>
        public IReadOnlyList<string> States { get; set; } = [];

        /// <summary>What the row's list offers. "Not set" is a choice only while no state is stored, because a save cannot remove one.</summary>
        public IReadOnlyList<string> Choices => IsNotSet(OriginalExpected) ? [DatabaseStateTokens.NotSetText, .. States] : States;

        public string SourceLabel =>
            IsNotSet(ExpectedState) ? "Pending"
            : string.Equals(ExpectedState, DatabaseStateTokens.Ignore, StringComparison.Ordinal) ? "Ignored"
            : IsUserOverride ? "Override"
            : "Baseline";
    }

    private static bool IsNotSet(string state) =>
        string.IsNullOrEmpty(state) || string.Equals(state, DatabaseStateTokens.NotSetText, StringComparison.Ordinal);

    private List<EditRow> _rows = new();

    private List<ServerPick> _picks = new();

    public DatabaseStateOverridesWindow(ViewerDataService dataService, IReadOnlyList<DarlingServer> servers)
    {
        InitializeComponent();
        AskUnsaved = () => MessageBox.Show(this,
            "There are unsaved changes. Yes saves them, No discards them, and Cancel keeps editing.",
            "Save changes?", MessageBoxButton.YesNoCancel, MessageBoxImage.Warning);
        _dataService = dataService;

        var picks = servers
            .Select(s => new ServerPick
            {
                DisplayName = s.DisplayName,
                ServerId = s.ServerId,
                ServerName = s.ServerName,
                EngineEdition = s.EngineEdition,
                EngineKind = s.EngineKind
            })
            .OrderBy(p => p.DisplayName, StringComparer.OrdinalIgnoreCase)
            .ToList();

        _picks = picks;
        ServerCombo.ItemsSource = picks;
        if (picks.Count > 0)
        {
            ServerCombo.SelectedIndex = 0; // triggers the initial load
        }
        else
        {
            StatusText.Text = "No servers are configured.";
        }
    }

    private int? SelectedServerId => (ServerCombo.SelectedItem as ServerPick)?.ServerId;

    /// <summary>
    /// The note for a server whose engine does not run the database_states collector (an Azure SQL Database, or a PostgreSQL
    /// target) or on which it has never run, or null where it runs, where the engine is not read yet, or for a server not in
    /// <paramref name="picks"/>. Looked up by the server id a load captured, not by re-reading the combo. The latest-run read is
    /// passed in so a named skip such as PERMISSIONS is explained like on every other surface (#6861).
    /// </summary>
    internal static async System.Threading.Tasks.Task<string?> GapNoteForAsync(
        IEnumerable<ServerPick> picks, ViewerServerTab.CollectorLastRunReader readLastRun,
        ViewerServerTab.CollectorOutcomeReader readLatestOutcome, int serverId, int rowCount,
        ViewerServerTab.ServiceStartReader? readServiceStarted = null)
    {
        var pick = picks.FirstOrDefault(p => p.ServerId == serverId);
        if (pick is null)
        {
            return null;
        }

        var (text, visibility) = await ViewerServerTab.ReadEngineGapStateAsync(
            readLastRun, null, pick.ServerId, pick.ServerName, pick.EngineEdition, pick.EngineKind, "database_states", rowCount, readLatestOutcome, awsRdsKind: AwsRdsKind.None, readServiceStarted);

        return visibility == Visibility.Visible ? text : null;
    }

    private readonly PerformanceMonitor.Ui.ScopedLoadGenerations _loads = new();

    /// <summary>Asks what to do with unsaved edits; a test answers in its place.</summary>
    internal Func<MessageBoxResult> AskUnsaved { get; set; }

    private ServerPick? _shownPick;
    private bool _movingServer;
    private bool _confirming;
    private bool _allowClose;

    private bool HasUnsavedChanges()
    {
        StatesGrid.CommitEdit(DataGridEditingUnit.Cell, true);
        StatesGrid.CommitEdit(DataGridEditingUnit.Row, true);
        return _rows.Any(IsChanged);
    }

    private static bool IsChanged(EditRow row) => !string.Equals(row.ExpectedState, row.OriginalExpected, StringComparison.Ordinal);

    /// <summary>True when the rows on screen may be replaced: nothing is unsaved, or the user saved or discarded it.</summary>
    private async System.Threading.Tasks.Task<bool> ConfirmLeaveAsync()
    {
        if (_busy || _confirming)
        {
            return false;
        }

        if (!HasUnsavedChanges())
        {
            return true;
        }

        _confirming = true;
        try
        {
            var answer = AskUnsaved();
            if (answer == MessageBoxResult.Yes)
            {
                return await SaveAsync();
            }

            if (answer != MessageBoxResult.No)
            {
                return false;
            }

            foreach (var row in _rows)
            {
                row.ExpectedState = row.OriginalExpected;
            }

            StatesGrid.Items.Refresh();
            return true;
        }
        finally
        {
            _confirming = false;
        }
    }

    private void SelectServer(ServerPick? pick)
    {
        _movingServer = true;
        try
        {
            ServerCombo.SelectedItem = pick;
        }
        finally
        {
            _movingServer = false;
        }
    }

    private async void ServerCombo_SelectionChanged(object sender, SelectionChangedEventArgs e)
    {
        if (_movingServer)
        {
            return;
        }

        var next = ServerCombo.SelectedItem as ServerPick;
        if (HasUnsavedChanges())
        {
            /* The save writes to the selected server, so the rows' own server is selected while it runs. */
            SelectServer(_shownPick);
            if (!await ConfirmLeaveAsync())
            {
                return;
            }

            SelectServer(next);
        }

        _shownPick = next;
        await LoadAsync();
    }

    private async void RefreshButton_Click(object sender, RoutedEventArgs e)
    {
        if (await ConfirmLeaveAsync())
        {
            await LoadAsync();
        }
    }

    /// <summary>
    /// Holds the close while there are unsaved edits and asks from a later dispatcher frame, because WPF refuses
    /// <c>Close()</c> inside <c>Closing</c> and the Close button asks to close twice.
    /// </summary>
    protected override void OnClosing(System.ComponentModel.CancelEventArgs e)
    {
        base.OnClosing(e);
        if (_allowClose || (!_busy && !HasUnsavedChanges()))
        {
            return;
        }

        e.Cancel = true;
        if (!_confirming)
        {
            _ = Dispatcher.InvokeAsync(async () =>
            {
                if (!_allowClose && await ConfirmLeaveAsync())
                {
                    _allowClose = true;
                    Close();
                }
            });
        }
    }

    /// <summary>
    /// Loads the selected server's database states into the grid.
    ///
    /// <para>The scope is captured before the read and checked after it (#2924), because two loads can be in flight.
    /// <see cref="Save_Click"/> writes from <see cref="_rows"/>, so one server's rows must never be saved against
    /// another's selection.</para>
    ///
    /// <para>Also ordered by generation (#2933): after A, B, A, the first A answer carries the same scope as the third
    /// and could land last. Same idiom as Lite's picker charts.</para>
    /// </summary>
    private async System.Threading.Tasks.Task LoadAsync()
    {
        if (SelectedServerId is not int serverId)
        {
            return;
        }

        var gen = _loads.Claim(nameof(LoadAsync));

        /* An edit made while the read runs would be replaced by its answer, and a failed read must leave no rows to save. */
        _rows = new();
        StatesGrid.ItemsSource = null;

        try
        {
            var rows = await _dataService.GetDatabaseStateExpectationsAsync(serverId);

            /* Where the database_states collector cannot run (Azure SQL Database) or has never run for this server, there are no
               rows, so the status line says so in place of a count of zero. Read here, with the rows and above the checks below, so
               every paint stays below them. */
            var rowCount = rows.Count;
            var gap = rowCount == 0
                ? await GapNoteForAsync(
                    _picks, (id, collector) => _dataService.GetCollectorLastRunAsync(id, collector),
                    (id, collector) => _dataService.GetLatestCollectorOutcomeAsync(id, collector), serverId, rowCount,
                    () => _dataService.GetServiceStartedAsync())
                : null;

            /* A newer load for this grid has started, so this answer is not the one the operator is
               waiting for even if the combo came back to the same server. */
            if (_loads.Superseded(nameof(LoadAsync), gen))
            {
                return;
            }

            /* The combo moved while the read was in flight, so this answer is for a server the operator has
               left. Drop it ahead of every paint below, _rows included. */
            if (SelectedServerId != serverId)
            {
                return;
            }

            _rows = rows.Select(r => new EditRow
            {
                DatabaseName = r.DatabaseName,
                CurrentState = r.CurrentState,
                ExpectedState = string.IsNullOrEmpty(r.ExpectedState) ? DatabaseStateTokens.NotSetText : r.ExpectedState,
                OriginalExpected = string.IsNullOrEmpty(r.ExpectedState) ? DatabaseStateTokens.NotSetText : r.ExpectedState,
                StoredExpected = r.ExpectedState ?? "",
                IsUserOverride = r.IsUserOverride
            }).ToList();

            /* The dropdown offers the standard state tokens plus (ignore), unioned with any state value
               actually present (a baseline or current state the token list doesn't enumerate, e.g. COPYING). */
            var options = new List<string>(DatabaseStateExpectedStore.StandardStates);
            foreach (var extra in _rows.SelectMany(r => new[] { r.ExpectedState, r.CurrentState })
                         .Where(s => !IsNotSet(s) && !options.Contains(s)))
            {
                options.Add(extra);
            }
            foreach (var row in _rows)
            {
                row.States = options;
            }

            StatesGrid.ItemsSource = _rows;
            var deviating = _rows.Count(r => !IsNotSet(r.ExpectedState) && !string.Equals(r.ExpectedState, DatabaseStateTokens.Ignore, StringComparison.Ordinal)
                && !string.Equals(r.CurrentState, r.ExpectedState, StringComparison.Ordinal));
            StatusText.Text = (gap ?? $"{CountText.Plural(_rows.Count, "database")}; {deviating} currently deviating from expected.")
                + (_dataService.IsReadOnly ? "  Read-only connection." : "");
        }
        catch (Exception ex)
        {
            /* Both of the success path's tests, for the same reasons: a failure reading the departed
               server's states must not blank the grid the operator is now looking at, and a superseded
               load's failure must not overwrite the newest load's answer. */
            if (_loads.Superseded(nameof(LoadAsync), gen))
            {
                return;
            }

            if (SelectedServerId != serverId)
            {
                return;
            }

            StatesGrid.ItemsSource = null;
            StatusText.Text = $"Could not load database states: {ex.Message}";
        }
    }

    private async void ResetSelected_Click(object sender, RoutedEventArgs e)
    {
        if (SelectedServerId is not int serverId || StatesGrid.SelectedItem is not EditRow row || !await ConfirmLeaveAsync())
        {
            return;
        }

        SetBusy(true);
        try
        {
            await _dataService.ResetDatabaseStateExpectedToCurrentAsync(serverId, row.DatabaseName);
            await LoadAsync();
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Could not reset {row.DatabaseName}: {ex.Message}";
        }
        finally
        {
            SetBusy(false);
        }
    }

    /// <summary>True while a save or a reset runs: no edit, second write or other server until it ends.</summary>
    private bool _busy;

    private void SetBusy(bool busy)
    {
        _busy = busy;
        StatesGrid.IsEnabled = !busy;
        ServerCombo.IsEnabled = !busy;
        RefreshButton.IsEnabled = !busy;
    }

    private async void Save_Click(object sender, RoutedEventArgs e)
    {
        if (!_busy && !_confirming && await SaveAsync() && !this.IsGone())
        {
            DialogResult = true;
        }
    }

    /// <summary>Writes the changed rows. A row whose stored expectation is not the one read is left alone and named (#12970).
    /// True when every change was saved.</summary>
    internal async System.Threading.Tasks.Task<bool> SaveAsync()
    {
        if (!HasUnsavedChanges() || SelectedServerId is not int serverId)
        {
            return true;
        }

        SetBusy(true);
        try
        {
            var refused = new List<string>();
            foreach (var row in _rows.Where(IsChanged).ToList())
            {
                if (await _dataService.TrySetDatabaseStateExpectedAsync(serverId, row.DatabaseName, row.ExpectedState, row.StoredExpected))
                {
                    row.OriginalExpected = row.StoredExpected = row.ExpectedState;
                    row.IsUserOverride = true;
                }
                else
                {
                    refused.Add(row.DatabaseName);
                }
            }

            StatesGrid.Items.Refresh();
            if (refused.Count == 0)
            {
                return true;
            }

            StatusText.Text = $"Not saved, because the expected state changed since this window read it: {string.Join(", ", refused)}. "
                + "Any other change was saved. Press Refresh to see the stored states.";
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Could not save: {ex.Message}";
        }
        finally
        {
            SetBusy(false);
        }

        return false;
    }

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;
}
