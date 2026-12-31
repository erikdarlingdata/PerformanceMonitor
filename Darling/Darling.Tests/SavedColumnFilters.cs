/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

/// <summary>
/// #14308: every column filter the last release could save is still set after an update. Each test project's
/// <c>Fixtures/saved-filter-columns.txt</c> holds one <c>scope|grid|property,property</c> line per grid. The scope is what the
/// filters are saved under: <c>all</c>, <c>picked</c> (the FinOps tab's server) or the server's <c>id</c>, <c>name</c> or <c>display</c>.
/// </summary>
internal static class SavedColumnFilters
{
    /// <summary>Set to the repository root, it makes the test write its data file instead of checking it.</summary>
    internal const string RewriteVariable = "PM_SAVED_FILTER_COLUMNS_ROOT";

    private const string FileName = "saved-filter-columns.txt";
    internal const string ServerId = "336";
    internal const string ServerName = "saved-filter-name";
    internal const string ServerDisplayName = "saved-filter-display";
    private const string PickedServer = "saved-filter-picked";

    /// <summary>
    /// Call it on the test thread, with one instance of every other tab whose grids have a server scope. The server tab gets a
    /// server made of <see cref="ServerId"/>, <see cref="ServerName"/> and <see cref="ServerDisplayName"/>.
    /// </summary>
    /// <param name="finOps">The one tab that gets its scope here, because it takes it from the picked server.</param>
    /// <param name="removed">Grid, or grid.property, taken out of the app on purpose, with the reason.</param>
    internal static void Check(string projectFolder, IReadOnlyDictionary<string, string> removed, FrameworkElement finOps, params FrameworkElement[] others)
    {
        var unscoped = others.Where(t => string.IsNullOrEmpty(ColumnFilterScope.GetServer(t))).Select(t => t.GetType().Name).ToList();
        Assert.True(unscoped.Count == 0, "These tabs set no filter scope, so their filters are not saved: " + string.Join(", ", unscoped));
        ColumnFilterScope.SetServer(finOps, PickedServer);
        FrameworkElement[] tabs = [finOps, .. others];

        var grids = tabs.SelectMany(ManagersOf).Select(m => (Manager: m, Grid: GridOf(m)))
            .Where(g => !string.IsNullOrEmpty(ColumnFilterScope.GetServer(g.Grid)))
            .ToDictionary(g => (Scope: ScopeWord(g.Grid), g.Grid.Name));

        var uncovered = tabs.SelectMany(DataGridsIn)
            .Where(g => !string.IsNullOrEmpty(ColumnFilterScope.GetServer(g)) && FilterProperties(g).Any())
            .Except(grids.Values.Select(g => g.Grid))
            .Select(g => g.Name)
            .ToList();
        Assert.True(uncovered.Count == 0, "These grids have filter buttons and no filter manager, so nothing checks them: " + string.Join(", ", uncovered));

        var path = Path.Combine(Path.GetTempPath(), "saved-filters-" + Guid.NewGuid().ToString("N") + ".json");
        var before = ColumnFilterStore.Current;
        try
        {
            using var store = new ColumnFilterStore(path, debounce: TimeSpan.FromHours(1));
            ColumnFilterStore.Current = store;

            if (Environment.GetEnvironmentVariable(RewriteVariable) is { Length: > 0 } root)
            {
                File.WriteAllLines(Path.Combine(root, projectFolder, "Fixtures", FileName), grids
                    .Select(g => (g.Key, Columns: SavableColumns(store, g.Value.Grid)))
                    .Where(g => g.Columns.Count > 0)
                    .Select(g => $"{g.Key.Scope}|{g.Key.Name}|{string.Join(',', g.Columns)}")
                    .Order(StringComparer.Ordinal));
                return;
            }

            var lines = File.ReadAllLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", FileName));
            Assert.NotEmpty(lines);

            var lost = new List<string>();
            foreach (var line in lines)
            {
                var parts = line.Split('|');
                var (scope, name) = (parts[0], parts[1]);
                if (removed.ContainsKey(name))
                    continue;
                if (!grids.TryGetValue((scope, name), out var grid))
                {
                    lost.Add($"{name} (no such grid under the scope '{scope}')");
                    continue;
                }

                lost.AddRange(parts[2].Split(',')
                    .Where(column => !removed.ContainsKey(name + "." + column) && !IsSetAfterLoad(store, grid.Manager, grid.Grid, column))
                    .Select(column => name + "." + column));
            }

            Assert.True(lost.Count == 0, "These saved filters are lost after an update: " + string.Join(", ", lost)
                + ". Carry the old name over in DataGridFilterManager.LoadStoredFilters, or list a column removed on purpose in the test.");
        }
        finally
        {
            ColumnFilterStore.Current = before;
            File.Delete(path);
        }
    }

    /// <summary>A filter on a property the row type lacks matches every row, so the row type must have the property too.</summary>
    private static bool IsSetAfterLoad(ColumnFilterStore store, IDataGridFilterManager manager, DataGrid grid, string column)
    {
        store.Save(ColumnFilterScope.GetServer(grid)!, grid.Name, [Filter(column)]);
        manager.ClearFilters(); // the next refresh loads the stored filters again
        manager.EmptyRows();
        var rowType = manager.GetType().GetGenericArguments()[0];
        return manager.Filters.Values.Any(f => f.IsActive && rowType.GetProperty(f.ColumnName) is not null);
    }

    /// <summary>The properties of the grid's filter buttons, which name the column of a filter, less those the store never keeps.</summary>
    private static List<string> SavableColumns(ColumnFilterStore store, DataGrid grid)
    {
        var scope = ColumnFilterScope.GetServer(grid)!;
        store.Save(scope, grid.Name, FilterProperties(grid).Select(Filter));
        return store.Load(scope, grid.Name).Select(f => f.ColumnName).Order(StringComparer.Ordinal).ToList();
    }

    private static IEnumerable<string> FilterProperties(DataGrid grid) => grid.Columns
        .SelectMany(c => ButtonsIn(c.Header))
        .Select(b => b.Tag)
        .OfType<string>()
        .Distinct(StringComparer.Ordinal);

    private static ColumnFilterState Filter(string column) => new() { ColumnName = column, Operator = FilterOperator.Contains, Value = "x" };

    private static IEnumerable<Button> ButtonsIn(object? element) => element switch
    {
        Button button => [button],
        DependencyObject parent => LogicalTreeHelper.GetChildren(parent).Cast<object>().SelectMany(ButtonsIn),
        _ => [],
    };

    private static IEnumerable<DataGrid> DataGridsIn(object element) => element switch
    {
        DataGrid grid => [grid],
        DependencyObject parent => LogicalTreeHelper.GetChildren(parent).Cast<object>().SelectMany(DataGridsIn),
        _ => [],
    };

    private static string ScopeWord(DataGrid grid) => ColumnFilterScope.GetServer(grid) switch
    {
        ColumnFilterScope.AllServers => "all",
        PickedServer => "picked",
        ServerId => "id",
        ServerName => "name",
        ServerDisplayName => "display",
        var other => "unknown scope " + other,
    };

    private static IEnumerable<IDataGridFilterManager> ManagersOf(FrameworkElement tab) => tab.GetType()
        .GetFields(BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public)
        .Select(f => f.GetValue(tab))
        .SelectMany(value => value switch
        {
            IDataGridFilterManager one => [one],
            IReadOnlyDictionary<DataGrid, IDataGridFilterManager> many => many.Values,
            _ => Enumerable.Empty<IDataGridFilterManager>(),
        })
        .Distinct();

    private static DataGrid GridOf(IDataGridFilterManager manager) =>
        (DataGrid)manager.GetType().GetField("_dataGrid", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
}
