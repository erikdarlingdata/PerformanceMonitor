/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Data;
using System.Windows.Media;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Non-generic interface for looking up filter state from a shared dictionary.
/// </summary>
public interface IDataGridFilterManager
{
    Dictionary<string, ColumnFilterState> Filters { get; }
    void SetFilter(ColumnFilterState filterState);
    void ClearFilters();

    /// <summary>
    /// #5565: the user's "Clear all filters" on the grid: <see cref="ClearFilters"/> plus the stored copy, so the
    /// filters do not come back after a restart.
    /// </summary>
    void ClearAllFilters();

    /// <summary>
    /// #5565: the values a column's filter popup lists, from every row the grid holds now (before any filter), or
    /// null when the column gets no list (not a text column, query/plan/XML/prose text, too long, or no rows yet).
    /// </summary>
    ColumnValueCatalog? GetValueCatalog(string columnName);

    /// <summary>Raised after the user set or cleared a filter, from the popup or from the grid's "Clear filters" link.</summary>
    event Action? FiltersChanged;

    /// <summary>The grid has at least one active filter.</summary>
    bool AnyFilterActive { get; }

    /// <summary>Every row the grid was last given, before any filter; null before the first load.</summary>
    System.Collections.ICollection? AllRows { get; }

    /// <summary>#13846: takes every row out of the grid and keeps its filters.</summary>
    void EmptyRows();
}

/// <summary>
/// Manages column filter state, unfiltered data capture and filter application for a single DataGrid, preserving the user's
/// sort order across refresh and filter cycles. Shared by Lite and Dashboard.
/// </summary>
public class DataGridFilterManager<T> : IDataGridFilterManager
{
    private readonly DataGrid _dataGrid;
    private readonly Dictionary<string, ColumnFilterState> _filters = new();

    /// <inheritdoc />
    public event Action? FiltersChanged;

    private List<T>? _unfilteredData;

    public DataGridFilterManager(DataGrid dataGrid)
    {
        _dataGrid = dataGrid;
    }

    public Dictionary<string, ColumnFilterState> Filters => _filters;

    public bool AnyFilterActive => HasActiveFilters();

    /// <summary>Every row the grid was last given through <see cref="UpdateData"/>, before any filter; null before the first load.</summary>
    public IReadOnlyList<T>? UnfilteredRows => _unfilteredData;

    System.Collections.ICollection? IDataGridFilterManager.AllRows => _unfilteredData;

    public void EmptyRows() => UpdateData([]);

    /// <summary>Whether an active filter is set on the named column.</summary>
    public bool HasActiveFilterOn(string columnName) => _filters.TryGetValue(columnName, out var filter) && filter.IsActive;

    /// <summary>The server scope the stored filters were last loaded for; null until the first scoped refresh.</summary>
    private string? _loadedScope;

    /// <summary>
    /// Called when new data arrives (refresh cycle). Captures unfiltered data,
    /// then re-applies any active filters. Preserves user sort order.
    /// </summary>
    public void UpdateData(List<T> newData)
    {
        _unfilteredData = newData;
        LoadStoredFilters();

        /* An empty grid says so (Lite click-through F15) instead of showing a bare header row. */
        EmptyState.Show(_dataGrid, newData.Count == 0);

        if (!HasActiveFilters())
        {
            ShowFilteredOutState(false);
            SetItemsSourcePreservingSort(newData, fromRead: true);
            return;
        }

        ApplyFilters(fromRead: true);
    }

    /// <summary>
    /// #8187: filters that hide every row say so, with a link that clears them, instead of a bare header row. A filter kept from
    /// an earlier session (#5565) applies on the first refresh, so this is what a server whose rows do not match it shows.
    /// </summary>
    private void ShowFilteredOutState(bool allHidden) => EmptyState.ShowFilteredOut(_dataGrid, allHidden, ClearAllFilters);

    /// <summary>
    /// Applies or removes a filter and re-filters the data.
    /// </summary>
    public void SetFilter(ColumnFilterState filterState)
    {
        LoadStoredFilters(); /* a filter set before the first scoped refresh must not wipe the stored ones */

        if (filterState.IsActive)
            _filters[filterState.ColumnName] = filterState;
        else
            _filters.Remove(filterState.ColumnName);

        ApplyFilters();
        UpdateFilterButtonStyles();
        SaveStoredFilters();
        FiltersChanged?.Invoke();
    }

    /// <summary>
    /// #2306: drops every filter and restores the unfiltered data (sort preserved, funnel icons dimmed). It exists for a SERVER
    /// SWITCH on a cross-server surface: a DatabaseName filter set against server A would zero server B's grid while count
    /// indicators, computed from the unfiltered list, stay full, and Refresh cannot clear it because <see cref="UpdateData"/>
    /// re-applies active filters on the same server. Only an explicit context change goes through here.
    /// </summary>
    public void ClearFilters()
    {
        /* #5565: the stored copy is not touched (a context change is not the user clearing the filters), but the next
           refresh loads whatever is stored for the scope it then finds, so a server switch brings that server's own. */
        _loadedScope = null;

        if (_filters.Count == 0)
        {
            return;
        }

        _filters.Clear();
        ShowFilteredOutState(false);

        if (_unfilteredData is not null)
        {
            SetItemsSourcePreservingSort(_unfilteredData);
        }

        UpdateFilterButtonStyles();
    }

    /// <summary>
    /// #5565: "Clear all filters" on the grid. Drops every filter like <see cref="ClearFilters"/> and removes the
    /// grid's stored copy too, so nothing comes back after a restart.
    /// </summary>
    public void ClearAllFilters()
    {
        var scope = CurrentScope();
        ClearFilters();
        _loadedScope = scope;
        SaveStoredFilters();
        FiltersChanged?.Invoke();
    }

    /// <summary>The server scope and grid name the stored filters are keyed by, or null for a grid kept for the session only.</summary>
    private string? CurrentScope()
    {
        if (ColumnFilterStore.Current is null || string.IsNullOrEmpty(_dataGrid.Name))
            return null;
        var scope = ColumnFilterScope.GetServer(_dataGrid);
        return string.IsNullOrEmpty(scope) ? null : scope;
    }

    /// <summary>
    /// #5565: on the first refresh under a server scope (and again after <see cref="ClearFilters"/> changed the context), brings
    /// back the filters stored for this server's grid. A stored filter whose column the grid lacks is ignored, and a filter
    /// already set this session wins over a stored one on the same column.
    /// </summary>
    private void LoadStoredFilters()
    {
        var scope = CurrentScope();
        if (scope is null || scope == _loadedScope)
            return;
        _loadedScope = scope;

        IReadOnlyList<ColumnFilterState> stored;
        try
        {
            stored = ColumnFilterStore.Current!.Load(scope, _dataGrid.Name);
        }
        catch (Exception)
        {
            return; // a store that cannot answer never blocks a grid
        }

        if (stored.Count == 0)
            return;

        var known = KnownColumns();
        foreach (var filter in stored)
        {
            /* A Server column can be bound to ServerLabel, and a filter stored by 3.16.0 or earlier names it ServerName. */
            if (filter.ColumnName == "ServerName" && !known.Contains("ServerName") && known.Contains("ServerLabel"))
                filter.ColumnName = "ServerLabel";
            /* The blocking grid's Source filter: 3.16.0 stored it as Source with raw tags (#14264), 3.17.0 as SourceText with the words (#14609). */
            if (filter.ColumnName == "SourceText" && !known.Contains("SourceText") && known.Contains("SourceLabel"))
                filter.ColumnName = "SourceLabel";
            if (filter.ColumnName == "Source" && !known.Contains("Source") && known.Contains("SourceLabel"))
            {
                filter.ColumnName = "SourceLabel";
                filter.Value = BlockingSourceLabel.WordsForPart(filter.Value);
                filter.Values = new HashSet<string>(filter.Values.Select(v => BlockingSourceLabel.Words(v)!), StringComparer.OrdinalIgnoreCase);
            }
            if (known.Contains(filter.ColumnName) && !_filters.ContainsKey(filter.ColumnName))
                _filters[filter.ColumnName] = filter;
        }
        UpdateFilterButtonStyles();
    }

    private void SaveStoredFilters()
    {
        var scope = CurrentScope();
        if (scope is null)
            return;
        try
        {
            ColumnFilterStore.Current!.Save(scope, _dataGrid.Name, _filters.Values);
        }
        catch (Exception)
        {
            /* a store that cannot save never blocks a grid; the store reports its own file problems */
        }
    }

    /// <summary>The columns the grid has: each bound column's path and each filter button's Tag.</summary>
    private HashSet<string> KnownColumns()
    {
        var known = new HashSet<string>(StringComparer.Ordinal);
        foreach (var column in _dataGrid.Columns)
        {
            if (column is DataGridBoundColumn { Binding: Binding binding } && !string.IsNullOrEmpty(binding.Path?.Path))
                known.Add(binding.Path.Path);
            if (column.Header is Panel panel && panel.Children.OfType<Button>().FirstOrDefault()?.Tag is string tag)
                known.Add(tag);
        }
        return known;
    }

    /// <summary>
    /// #5565: the values the column's popup lists. Null when the column gets none: it is excluded by name (query, plan, XML,
    /// prose, display strings), is not a text property of the row type, sorts by another member than it shows (a time shown as
    /// text), has a value over the length limit, or there are no rows yet.
    /// </summary>
    public ColumnValueCatalog? GetValueCatalog(string columnName)
    {
        if (_unfilteredData is null || ColumnValueListColumns.IsExcluded(columnName))
            return null;

        var property = typeof(T).GetProperty(columnName);
        if (property is null || property.PropertyType != typeof(string) || property.GetIndexParameters().Length != 0)
            return null;

        foreach (var column in _dataGrid.Columns)
        {
            if (column is DataGridBoundColumn { Binding: Binding binding } && binding.Path?.Path == columnName &&
                !string.IsNullOrEmpty(column.SortMemberPath) && column.SortMemberPath != columnName)
                return null;
        }

        var catalog = ColumnValueCatalog.Build(_unfilteredData.Select(item => (string?)property.GetValue(item)));
        return catalog.IsListable ? catalog : null;
    }

    private bool HasActiveFilters()
    {
        return _filters.Count > 0 && _filters.Values.Any(f => f.IsActive);
    }

    private void ApplyFilters(bool fromRead = false)
    {
        if (_unfilteredData == null) return;

        if (!HasActiveFilters())
        {
            SetItemsSourcePreservingSort(_unfilteredData, fromRead);
            ShowFilteredOutState(false);
            return;
        }

        var filteredData = _unfilteredData.Where(item =>
        {
            foreach (var filter in _filters.Values)
            {
                if (filter.IsActive && !ColumnFilterMatcher.MatchesFilter(item!, filter))
                    return false;
            }
            return true;
        }).ToList();

        /* After the rows, because a grid that still waits for its read gets no such text. */
        SetItemsSourcePreservingSort(filteredData, fromRead);
        ShowFilteredOutState(_unfilteredData.Count > 0 && filteredData.Count == 0);
    }

    /// <summary>The property each bound column shows, by its binding path, read once per path.</summary>
    private readonly Dictionary<string, System.Reflection.PropertyInfo?[]> _columnProperties = new();

    /// <summary>
    /// The values the grid's bound columns show for <paramref name="row"/>, or null when no column is bound. A refresh hands the
    /// grid new row objects, so the selected row is found again by what it shows: the new row with the same value in every bound
    /// column. Dotted paths are followed and a path the row type lacks reads as null.
    /// </summary>
    private object?[]? RowKey(T row)
    {
        var key = new List<object?>();
        foreach (var column in _dataGrid.Columns)
        {
            if (column is not DataGridBoundColumn { Binding: Binding { Path.Path: { Length: > 0 } path } })
                continue;

            if (!_columnProperties.TryGetValue(path, out var chain))
            {
                var parts = path.Split('.');
                chain = new System.Reflection.PropertyInfo?[parts.Length];
                Type? type = typeof(T);
                for (var i = 0; i < parts.Length && type is not null; i++)
                {
                    chain[i] = type.GetProperty(parts[i]);
                    type = chain[i]?.PropertyType;
                }
                _columnProperties[path] = chain;
            }

            object? value = row;
            foreach (var property in chain)
            {
                value = value is null || property is null ? null : property.GetValue(value);
            }
            key.Add(value);
        }

        return key.Count == 0 ? null : key.ToArray();
    }

    /// <summary>Row keys compare by their values in order, so a set of them finds the new rows without a scan per saved key.</summary>
    private sealed class RowKeyComparer : IEqualityComparer<object?[]>
    {
        public static readonly RowKeyComparer Instance = new();

        public bool Equals(object?[]? x, object?[]? y) => x is not null && y is not null && x.SequenceEqual(y);

        public int GetHashCode(object?[] key)
        {
            var hash = new HashCode();
            foreach (var value in key)
                hash.Add(value);
            return hash.ToHashCode();
        }
    }

    /// <summary>MultiSelector's protected batch calls. The grid is built by XAML, so no subclass can call them directly.</summary>
    private static readonly System.Reflection.MethodInfo? BeginUpdateSelectedItems = MultiSelectorMethod("BeginUpdateSelectedItems");
    private static readonly System.Reflection.MethodInfo? EndUpdateSelectedItems = MultiSelectorMethod("EndUpdateSelectedItems");

    private static System.Reflection.MethodInfo? MultiSelectorMethod(string name) =>
        typeof(System.Windows.Controls.Primitives.MultiSelector).GetMethod(name, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);

    private void SetItemsSourcePreservingSort(System.Collections.IEnumerable? newSource, bool fromRead = false)
    {
        var savedSorts = DataGridSort.Save(_dataGrid);
        var selectedKey = _dataGrid.SelectedItem is T selected ? RowKey(selected) : null;
        var multi = _dataGrid.SelectionMode != DataGridSelectionMode.Single;
        HashSet<object?[]>? selectedKeys = null;
        /* Ctrl+A then a refresh puts the selection back with one SelectAll, which raises one SelectionChanged. An Add per row raises
           one each, and a handler that walks the selection per event costs rows times rows (#10089). */
        var allSelected = multi && _dataGrid.SelectedItems.Count > 1 && _dataGrid.SelectedItems.Count == _dataGrid.Items.Count;
        if (multi && !allSelected && _dataGrid.SelectedItems.Count > 1)
        {
            selectedKeys = new HashSet<object?[]>(RowKeyComparer.Instance);
            foreach (var item in _dataGrid.SelectedItems)
            {
                if (item is T row && RowKey(row) is { } key)
                    selectedKeys.Add(key);
            }
        }

        EmptyState.SetRows(_dataGrid, newSource, fromRead);

        /* Every selected row survives the swap as the new row that shows the same values (#10089), the old current row staying the
           grid's SelectedItem. A single-row selection keeps the first match only. */
        if ((selectedKey is not null || selectedKeys is not null || allSelected) && newSource is not null)
        {
            T? current = default;
            var others = new List<T>();
            foreach (var item in newSource)
            {
                if (item is not T row || RowKey(row) is not { } key)
                    continue;

                if (current is null && selectedKey is not null && key.SequenceEqual(selectedKey))
                {
                    current = row;
                    if (selectedKeys is null)
                        break;
                }
                else if (selectedKeys is not null && selectedKeys.Contains(key))
                {
                    others.Add(row);
                }
            }

            if (allSelected)
            {
                _dataGrid.SelectAll();
                if (current is not null && !ReferenceEquals(_dataGrid.CurrentItem, current))
                    _dataGrid.CurrentItem = current;
            }
            else
            {
                /* A partial selection goes in as one change too: an Add per row took 606 ms for 2,500 of 5,000 rows with no handler
                   attached. MultiSelector holds the SelectionChanged back between its protected Begin and End calls. */
                if (current is not null)
                    _dataGrid.SelectedItem = current;
                BeginUpdateSelectedItems?.Invoke(_dataGrid, null);
                try
                {
                    foreach (var row in others)
                        _dataGrid.SelectedItems.Add(row);
                }
                finally
                {
                    EndUpdateSelectedItems?.Invoke(_dataGrid, null);
                }
            }
        }

        DataGridSort.Restore(_dataGrid, savedSorts);
    }

    /// <summary>
    /// Updates filter icon colors (gold when active, dim when inactive).
    /// </summary>
    public void UpdateFilterButtonStyles()
    {
        foreach (var column in _dataGrid.Columns)
        {
            if (column.Header is Panel headerPanel)
            {
                var filterButton = headerPanel.Children.OfType<Button>().FirstOrDefault();
                if (filterButton != null && filterButton.Tag is string columnName)
                {
                    bool hasActive = _filters.TryGetValue(columnName, out var filter) && filter.IsActive;

                    var textBlock = new TextBlock
                    {
                        Text = hasActive ? "\uE16E" : "\uE71C",
                        FontFamily = new FontFamily("Segoe MDL2 Assets"),
                        Foreground = hasActive
                            ? new SolidColorBrush(Color.FromRgb(0xFF, 0xD7, 0x00))
                            : (Application.Current?.TryFindResource("ForegroundDimBrush") as Brush ?? Brushes.Gray) /* no Application in a headless test: a plain grey */
                    };
                    filterButton.Content = textBlock;

                    filterButton.ToolTip = hasActive && filter != null
                        ? $"Filter: {filter.DisplayText}\n(Click to modify)"
                        : "Click to filter";
                }
            }
        }
    }
}
