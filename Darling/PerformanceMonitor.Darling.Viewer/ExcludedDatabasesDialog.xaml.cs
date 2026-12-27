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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The viewer's Excluded Databases editor: a checkbox picker over the databases the service has collected for this server
/// (<c>v_database_config</c> / <c>v_database_size_stats</c>), since the viewer never connects to the monitored server. A
/// not-yet-collected database can be added by hand. Persists to <c>config.config_monitored_servers.excluded_databases</c>,
/// keyed by <c>server_id</c>.
/// </summary>
public partial class ExcludedDatabasesDialog : Window
{
    private readonly ViewerDataService _dataService;
    private readonly MonitoredServerRow _row;
    private ObservableCollection<ExcludedDatabaseItem> _items = new();

    /// <summary>The stored list the boxes were filled from; a save replaces only this one (#12970). Null until the boxes are filled.</summary>
    private List<string>? _readList;

    /// <summary>Set true when the exclusion list was changed and saved, so the caller refreshes.</summary>
    public bool ExclusionsModified { get; private set; }

    /// <param name="dataService">The store this reads the collected-database list from and writes the exclusions to.</param>
    /// <param name="row">The store row being edited (its <c>ExcludedDatabases</c> is updated in place on save).</param>
    /// <param name="displayName">The header label (the server's display name with its read-only-intent suffix).</param>
    /// <param name="xeSessionsMode">#7639: true to edit the databases that get Extended Events sessions on Azure SQL Database (V247)
    /// instead of the excluded databases. An empty list means every database.</param>
    public ExcludedDatabasesDialog(ViewerDataService dataService, MonitoredServerRow row, string displayName, bool xeSessionsMode = false)
    {
        InitializeComponent();
        _dataService = dataService ?? throw new ArgumentNullException(nameof(dataService));
        _row = row ?? throw new ArgumentNullException(nameof(row));
        _xeSessionsMode = xeSessionsMode;
        if (xeSessionsMode)
        {
            Title = "Databases for Extended Events Sessions";
            HeaderText.Text = $"Databases for Extended Events Sessions: {displayName}";
            DescriptionText.Text = "Azure SQL Database only. Checked databases get Extended Events sessions. With none checked, every database does. "
                + "Excluded databases still win. Unchecked databases keep their sessions until you drop them.";
            DescriptionText.ToolTip = "Azure caps database-scoped Extended Events sessions per pool, and Darling makes up to four per database "
                + "(deadlock, blocked process, client timeout, long query completions). The old long query session is still removed everywhere.";
        }
        else
        {
            HeaderText.Text = $"Excluded Databases: {displayName}";
            ManualAddBox.ToolTip = "Enter a database name the service has not collected yet, or a pattern such as archive_*, then click Add. "
                + "* matches any run of characters, so archive_* skips every database whose name starts with archive_.";
        }

        WriteList = (names, read) => _xeSessionsMode
            ? _dataService.SetMonitoredServerXeSessionDatabasesAsync(_row.ServerId, names, read: read)
            : _dataService.SetMonitoredServerExcludedDatabasesAsync(_row.ServerId, names, read: read);
        Closing += (_, e) => e.Cancel |= _writing;
        Loaded += async (_, _) => await LoadAsync();
    }

    /* A write in flight keeps the window open, so its answer has somewhere to show (#13503). */
    private bool _writing;

    /// <summary>The write behind Save: the checked names, and the stored list they replace. Settable for tests.</summary>
    internal Func<List<string>, List<string>, Task> WriteList { get; set; }

    /// <summary>#7639: true when the dialog edits the Extended Events session databases instead of the excluded databases.</summary>
    private readonly bool _xeSessionsMode;

    /// <summary>
    /// #7639: the saved Extended Events session database list, or the reason it could not be read. A failed read is not an empty list:
    /// the caller must not offer a Save, since an empty list saved over the stored one means every database.
    /// </summary>
    public static async Task<(List<string> List, string? Failure)> ReadXeSessionDatabasesAsync(Func<Task<List<string>>> read)
    {
        try
        {
            return (await read(), null);
        }
        catch (Exception ex)
        {
            return (new List<string>(), ex.Message);
        }
    }

    private async Task LoadAsync()
    {
        var existing = _row.ExcludedDatabases ?? new List<string>();
        if (_xeSessionsMode)
        {
            var read = await ReadXeSessionDatabasesAsync(() => _dataService.GetMonitoredServerXeSessionDatabasesAsync(_row.ServerId));
            if (read.Failure is not null)
            {
                /* #7639: an empty list in place of the unreadable one would let a Save replace the stored list with it, and an empty
                   list means every database. Show why and turn Save off, so a failed read can never be saved over the stored list. */
                ViewerLogger.Warn("ExcludedDatabasesDialog", $"Could not read the Extended Events session databases: {read.Failure}");
                SaveButton.IsEnabled = false;
                StatusText.Text = $"Could not read the saved list ({read.Failure}). Save is turned off so the stored list is not replaced. Close this window and open it again to retry.";
                return;
            }

            existing = read.List;
        }
        else
        {
            try
            {
                /* The caller's row can be older than this window, and a save is refused unless the stored list is the one read here. */
                existing = (await _dataService.GetMonitoredServerAsync(_row.ServerId))?.ExcludedDatabases ?? existing;
            }
            catch (Exception ex)
            {
                ViewerLogger.Warn("ExcludedDatabasesDialog", $"Could not read the current excluded databases: {ex.Message}");
            }
        }

        StatusText.Text = "Loading collected databases…";

        List<string> collected = new();
        var collectedCount = 0;
        try
        {
            /* The config row already carries the shared server_id, so the collected-database read needs no
               name→id lookup (unlike the old registry path). */
            collected = await _dataService.GetCollectedDatabaseNamesAsync(_row.ServerId);
            collectedCount = collected.Count;
        }
        catch (Exception ex)
        {
            /* A store read failure must never block editing exclusions — fall back to manual-only. */
            ViewerLogger.Warn("ExcludedDatabasesDialog", $"Could not read collected databases: {ex.Message}");
        }

        _items = new ObservableCollection<ExcludedDatabaseItem>(BuildDatabaseItems(collected, existing));
        DatabasesItemsControl.ItemsSource = _items;
        _readList = existing;

        StatusText.Text = collectedCount > 0
            ? $"{CountText.Plural(collectedCount, "collected database")}, {existing.Count} currently excluded."
            : $"No collected databases for this server yet. Add names to exclude. {existing.Count} currently excluded.";
    }

    /// <summary>
    /// Merges the store's collected user-database names with the entry's existing exclusions into the checkbox list. An existing
    /// exclusion the store has not collected is kept as a checked "(not collected)" row so saving never drops it. Case-insensitive.
    /// </summary>
    public static List<ExcludedDatabaseItem> BuildDatabaseItems(IEnumerable<string> collectedNames, IEnumerable<string> existingExclusions)
    {
        var excluded = new HashSet<string>(
            (existingExclusions ?? Enumerable.Empty<string>())
                .Where(n => !string.IsNullOrWhiteSpace(n))
                .Select(n => n.Trim()),
            StringComparer.OrdinalIgnoreCase);

        var collected = (collectedNames ?? Enumerable.Empty<string>())
            .Where(n => !string.IsNullOrWhiteSpace(n))
            .Select(n => n.Trim())
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(n => n, StringComparer.OrdinalIgnoreCase)
            .ToList();
        var collectedSet = new HashSet<string>(collected, StringComparer.OrdinalIgnoreCase);

        var items = new List<ExcludedDatabaseItem>();
        foreach (var name in collected)
        {
            items.Add(new ExcludedDatabaseItem
            {
                Name = name,
                DisplayName = name,
                IsExcluded = excluded.Contains(name),
                IsCollected = true
            });
        }

        /* Existing exclusions the store hasn't collected (yet, or ever): keep them, checked, so a save
           preserves them. Enabled (not disabled like Lite's stale rows) — the viewer can't confirm the
           database is truly gone, and this is exactly the not-yet-collected manual case. */
        foreach (var name in excluded.Where(n => !collectedSet.Contains(n)).OrderBy(n => n, StringComparer.OrdinalIgnoreCase))
        {
            items.Add(new ExcludedDatabaseItem
            {
                Name = name,
                DisplayName = $"{name}  (not collected)",
                IsExcluded = true,
                IsCollected = false
            });
        }

        return items;
    }

    private void ManualAddBox_KeyDown(object sender, KeyEventArgs e)
    {
        if (e.Key == Key.Enter)
        {
            AddManualDatabase();
            e.Handled = true;
        }
    }

    private void ManualAdd_Click(object sender, RoutedEventArgs e) => AddManualDatabase();

    private void AddManualDatabase()
    {
        var name = ManualAddBox.Text.Trim();
        if (name.Length == 0)
        {
            return;
        }

        var match = _items.FirstOrDefault(i => string.Equals(i.Name, name, StringComparison.OrdinalIgnoreCase));
        if (match is not null)
        {
            /* Already listed (collected or previously added) — just tick it. */
            match.IsExcluded = true;
            StatusText.Text = $"'{name}' is already in the list; marked excluded.";
        }
        else
        {
            _items.Insert(0, new ExcludedDatabaseItem
            {
                Name = name,
                DisplayName = $"{name}  (not collected)",
                IsExcluded = true,
                IsCollected = false
            });
            StatusText.Text = $"Added '{name}'.";
        }

        ManualAddBox.Clear();
        ManualAddBox.Focus();
    }

    private async void Save_Click(object sender, RoutedEventArgs e)
    {
        if (_readList is not { } read)
        {
            StatusText.Text = "The database list is still loading, so nothing was saved. Press Save again when it is shown.";
            return;
        }

        SaveButton.IsEnabled = false;
        try
        {
            /* A name typed but not added counts as added. */
            AddManualDatabase();
            var names = _items
                .Where(i => i.IsExcluded)
                .Select(i => i.Name)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();

            StatusText.Text = "Saving…";
            _writing = true;
            try
            {
                await WriteList(names, read);
            }
            finally
            {
                _writing = false;
            }

            if (!_xeSessionsMode)
            {
                _row.ExcludedDatabases = names;
            }

            ExclusionsModified = true;
            if (!this.IsGone())
            {
                DialogResult = true;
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
        catch (MonitoredServerChangedException ex)
        {
            StatusText.Text = ex.Message;
        }
        catch (Exception ex)
        {
            StatusText.Text = $"Failed to save: {ex.Message}";
            ViewerLogger.Error("ExcludedDatabasesDialog", "Failed to save exclusions", ex);
        }
        finally
        {
            SaveButton.IsEnabled = true;
        }
    }

    private void Cancel_Click(object sender, RoutedEventArgs e) => DialogResult = false;
}

/// <summary>
/// One row of the Excluded Databases picker. Mirrors Lite's <c>DatabaseExclusionItem</c>, but not-collected rows stay enabled
/// because the viewer cannot verify liveness.
/// </summary>
public sealed class ExcludedDatabaseItem : INotifyPropertyChanged
{
    public string Name { get; set; } = "";
    public string DisplayName { get; set; } = "";

    private bool _isExcluded;
    public bool IsExcluded
    {
        get => _isExcluded;
        set { _isExcluded = value; OnPropertyChanged(nameof(IsExcluded)); }
    }

    /// <summary>True when the store has collected this database; false for a manually-added / not-yet-collected name.</summary>
    public bool IsCollected { get; set; } = true;

    /// <summary>Always editable — the viewer can't confirm a database is truly gone, so nothing is disabled.</summary>
    public bool IsEnabled => true;

    public Brush ForegroundBrush => IsCollected
        ? (Brush)Application.Current.FindResource("ForegroundBrush")
        : (Brush)Application.Current.FindResource("ForegroundMutedBrush");

    public event PropertyChangedEventHandler? PropertyChanged;
    private void OnPropertyChanged(string propertyName)
        => PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(propertyName));
}
