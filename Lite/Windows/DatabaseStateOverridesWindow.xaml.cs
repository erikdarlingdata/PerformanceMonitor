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
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Helpers;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Services;

namespace PerformanceMonitorLite.Windows;

/// <summary>
/// Per-database expected-state editor for the baseline-deviation database-state alert. Lists every database in the selected
/// server's latest snapshot with its current and expected state (auto-seeded baseline or user override), lets the operator
/// change the expected state, including the <c>(ignore)</c> opt-out, and re-baseline a database. Writes go to
/// <c>config_database_state_expected</c> via <see cref="LocalDataService"/>.
/// </summary>
public partial class DatabaseStateOverridesWindow : Window
{
    private readonly ServerManager _serverManager;
    private readonly LocalDataService _dataService;

    private sealed class ServerPick
    {
        public string DisplayName { get; set; } = "";
        public int ServerId { get; set; }
    }

    internal sealed class EditRow
    {
        public string DatabaseName { get; set; } = "";
        public string CurrentState { get; set; } = "";
        public string ExpectedState { get; set; } = "";
        public string OriginalExpected { get; set; } = "";
        public bool IsUserOverride { get; set; }

        /// <summary>The states of the server's list, set by the load.</summary>
        public IReadOnlyList<string> States { get; set; } = [];

        /// <summary>What the row's list offers. "Not set" is a choice only while no state is stored, because a save cannot remove one.</summary>
        public IReadOnlyList<string> Choices => IsNotSet(OriginalExpected) ? [DatabaseStateTokens.NotSetText, .. States] : States;

        public bool IsDeviating => DatabaseStateTokens.Deviates(CurrentState, ExpectedState);

        public string SourceLabel =>
            IsNotSet(ExpectedState) ? "Pending"
            : string.Equals(ExpectedState, DatabaseStateTokens.Ignore, StringComparison.Ordinal) ? "Ignored"
            : IsUserOverride ? "Override"
            : "Baseline";
    }

    internal static EditRow ToEditRow(DatabaseStateExpectedRow row)
    {
        var expected = string.IsNullOrEmpty(row.ExpectedState) ? DatabaseStateTokens.NotSetText : row.ExpectedState;
        return new EditRow
        {
            DatabaseName = row.DatabaseName,
            CurrentState = row.CurrentState,
            ExpectedState = expected,
            OriginalExpected = expected,
            IsUserOverride = row.IsUserOverride
        };
    }

    private static bool IsNotSet(string state) =>
        string.IsNullOrEmpty(state) || string.Equals(state, DatabaseStateTokens.NotSetText, StringComparison.Ordinal);

    internal List<EditRow> _rows = new();

    public DatabaseStateOverridesWindow(ServerManager serverManager)
    {
        InitializeComponent();
        AskUnsaved = () => MessageBox.Show(this,
            "There are unsaved changes. Yes saves them, No discards them, and Cancel keeps editing.",
            "Save changes?", MessageBoxButton.YesNoCancel, MessageBoxImage.Warning);
        _serverManager = serverManager;
        _dataService = new LocalDataService(new DuckDbInitializer(App.DatabasePath));

        var picks = _serverManager.GetAllServers()
            .Select(s => new ServerPick
            {
                DisplayName = s.PickerName,
                ServerId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(s))
            })
            .OrderBy(p => p.DisplayName, StringComparer.OrdinalIgnoreCase)
            .ToList();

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
        if (_writeInFlight || _confirming)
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
        if (_allowClose || _writeInFlight || !HasUnsavedChanges())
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

    /// <summary>Which collectors have ever run for the server. A failed read gives the empty history, which makes no claim.</summary>
    private async System.Threading.Tasks.Task<CollectorRunHistory> ReadCollectorRunsAsync(int serverId)
    {
        try
        {
            /* #5457: off the UI thread, where the read waits on the store lock. */
            return await System.Threading.Tasks.Task.Run(() => _dataService.GetCollectorRunHistoryAsync(serverId));
        }
        catch (Exception)
        {
            return CollectorRunHistory.Empty;
        }
    }

    /// <summary>
    /// Loads the selected server's database states into the grid.
    /// <para>The scope is checked after the read (#2924): two combo changes can leave two loads in flight, and
    /// <see cref="_rows"/>, which <see cref="Save_Click"/> writes from, could be saved against the wrong server.</para>
    /// <para>A generation check also orders reads (#2933): after A, B, A the first read's scope matches again. Neither check
    /// replaces the other (same idiom as <c>ServerTab.Pickers.cs</c>).</para>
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
            /* #5457: the reads run on the pool, not the dispatcher: each takes the store read lock, which an archive or compaction
               pass can hold. The same lock-and-query-on-one-thread rule as Lite/Controls (TabLoadsOffUiThreadTests). */
            var rows = await System.Threading.Tasks.Task.Run(() => _dataService.GetDatabaseStateExpectationsAsync(serverId));

            /* Read with the rows, ahead of the two checks below, so those checks still guard every paint. An unknown
               edition (no stored row, or a failed read) makes no claim. */
            var engineEdition = await System.Threading.Tasks.Task.Run(() => McpEngineCapability.EngineEditionAsync(_dataService, serverId));
            var runs = await ReadCollectorRunsAsync(serverId);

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

            _rows = rows.Select(ToEditRow).ToList();

            /* The dropdown offers the standard state tokens plus (ignore), unioned with any state value
               actually present (a baseline or current state the token list doesn't enumerate, e.g. COPYING). */
            var options = new List<string>
            {
                DatabaseStateTokens.Online, DatabaseStateTokens.Offline, DatabaseStateTokens.Restoring,
                DatabaseStateTokens.Recovering, DatabaseStateTokens.RecoveryPending, DatabaseStateTokens.Suspect,
                DatabaseStateTokens.Emergency, DatabaseStateTokens.Standby, DatabaseStateTokens.Ignore
            };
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
            var deviating = _rows.Count(r => r.IsDeviating);
            var serverName = ServerCombo.Items.OfType<ServerPick>().FirstOrDefault(p => p.ServerId == serverId)?.DisplayName ?? "";
            /* With no rows the line says why when the collector does not collect for this server. On an Azure SQL Database that is
               the sentence the MCP tools return as not_collected. Elsewhere it is the tabs' sentence for a collector with no run:
               not run yet inside its first-run grace, never ran after it. An unknown edition (no stored row) and a failed history
               read make no claim, so the count shows as it always did. */
            StatusText.Text = ServerTab.EngineGapStateFromRuns(serverName, engineEdition == CollectorEngineCapability.AzureSqlDatabaseEngineEdition, "database_states", _rows.Count, skipped: null, runs, awsRdsKind: AwsRdsKind.None) is { Visibility: Visibility.Visible } gap
                ? gap.Text
                : $"{CountText.Plural(_rows.Count, "database")}; {deviating} currently deviating from expected.";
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
        if (SelectedServerId is not int serverId || StatesGrid.SelectedItem is not EditRow row)
        {
            return;
        }

        if (_writeInFlight || !await ConfirmLeaveAsync())
        {
            return;
        }

        if (PendingRestoreNotice.Refuse(PreservedTableRestore.ExpectedStateTable, this)) return;

        SetWriteInFlight(true, $"resetting {row.DatabaseName}");
        try
        {
            var databaseName = row.DatabaseName;
            await System.Threading.Tasks.Task.Run(() => _dataService.ResetDatabaseStateExpectedToCurrentAsync(serverId, databaseName));
            if (!IsLoaded)
            {
                return;   // closed while it waited
            }

            SetWriteInFlight(false);
            await LoadAsync();
        }
        catch (StoreLockTimeoutException ex)
        {
            if (IsLoaded)
            {
                StatusText.Text = StoreBusyReport.Report("DatabaseStates", $"Reset {row.DatabaseName} to last known state", ex, $"resetting {row.DatabaseName}");
            }
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Could not reset {row.DatabaseName}: {ex.Message}";
        }
        finally
        {
            if (IsLoaded)
            {
                SetWriteInFlight(false);
            }
        }
    }

    /* #5650: a save or a reset can wait up to 30 s for the local database (LocalDataService.OpenUserWriteConnectionAsync)
       while archival or a collector write holds it. While it waits, the grid, the server picker and both write buttons
       are off, so a second click cannot start another write, and the line above the buttons says what is happening.
       Close stays enabled; the continuations check IsLoaded so a window closed during the wait is left alone. */
    private bool _writeInFlight;

    private void SetWriteInFlight(bool inFlight, string? doing = null)
    {
        _writeInFlight = inFlight;
        StatesGrid.IsEnabled = !inFlight;
        ServerCombo.IsEnabled = !inFlight;
        RefreshButton.IsEnabled = !inFlight;
        ResetButton.IsEnabled = !inFlight;
        SaveButton.IsEnabled = !inFlight;
        if (inFlight && doing is not null)
        {
            StatusText.Text = StoreBusyReport.WaitingText(doing);
        }
    }

    private async void Save_Click(object sender, RoutedEventArgs e)
    {
        if (!_writeInFlight && !_confirming && await SaveAsync() && IsLoaded)
        {
            DialogResult = true;
        }
    }

    /// <summary>Writes the changed rows. True when every change was saved.</summary>
    private async System.Threading.Tasks.Task<bool> SaveAsync()
    {
        if (!HasUnsavedChanges() || SelectedServerId is not int serverId)
        {
            return true;
        }

        var changed = _rows.Where(IsChanged).ToList();
        var saved = 0;
        SetWriteInFlight(true, "saving the overrides");
        try
        {
            foreach (var row in changed)
            {
                var databaseName = row.DatabaseName;
                var expectedState = row.ExpectedState;
                await System.Threading.Tasks.Task.Run(() => _dataService.SetDatabaseStateExpectedAsync(serverId, databaseName, expectedState));
                row.OriginalExpected = expectedState;
                saved++;
            }

            return true;
        }
        catch (StoreLockTimeoutException ex)
        {
            if (IsLoaded)
            {
                /* Each row is its own write, so a timeout after the first leaves the earlier ones saved. Say which, and
                   mark them as no longer changed, so the retry writes only the rest. */
                var outcome = saved == 0
                    ? "nothing was changed"
                    : $"{saved} of {CountText.Plural(changed.Count, "change")} {(saved == 1 ? "was" : "were")} saved and the rest were not";
                StatusText.Text = StoreBusyReport.Report("DatabaseStates", "Save database state overrides", ex, "saving the overrides", outcome);
            }
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Could not save: {ex.Message}";
        }
        finally
        {
            if (IsLoaded)
            {
                SetWriteInFlight(false);
            }
        }

        return false;
    }

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;
}
