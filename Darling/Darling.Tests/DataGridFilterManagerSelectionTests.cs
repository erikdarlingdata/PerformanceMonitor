/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using System.Windows.Controls;
using System.Windows.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A refresh hands the grid a new list of row objects, and the selected row is one of the old ones. The grid manager finds the new row
/// that shows the same value in every bound column and selects it again, so a refresh of Active Queries keeps the row the user is
/// reading. A row the new list no longer holds leaves the grid with no selection.
/// </summary>
[Collection("application-theme")] // it replaces ColumnFilterStore.Current, and so does SavedColumnFiltersTests
public sealed class DataGridFilterManagerSelectionTests
{
    private sealed class Row
    {
        public int SessionId { get; set; }
        public string QueryText { get; set; } = "";
        public long CpuMs { get; set; }
        public string ServerLabel { get; set; } = "";
    }

    private static DataGrid NewGrid()
    {
        var grid = new DataGrid { AutoGenerateColumns = false, CanUserAddRows = false, Name = "QuerySnapshotsGrid" };
        foreach (var path in new[] { "SessionId", "QueryText", "CpuMs" })
            grid.Columns.Add(new DataGridTextColumn { Header = path, Binding = new Binding(path) });
        return grid;
    }

    private static List<Row> Rows(params (int Session, string Text, long Cpu)[] rows) =>
        rows.Select(r => new Row { SessionId = r.Session, QueryText = r.Text, CpuMs = r.Cpu }).ToList();

    [Fact]
    public void UpdateData_SelectsTheNewRowThatShowsTheSameValues()
    {
        var selected = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 20), (53, "SELECT 3", 30)));
            grid.SelectedItem = grid.Items[1];

            var refreshed = Rows((54, "SELECT 4", 40), (52, "SELECT 2", 20), (53, "SELECT 3", 30));
            manager.UpdateData(refreshed);

            return (Expected: refreshed[1], Actual: grid.SelectedItem as Row);
        });

        Assert.Same(selected.Expected, selected.Actual);
    }

    [Fact]
    public void UpdateData_LeavesNoSelection_WhenTheRowIsGone_OrShowsOtherValues()
    {
        var (gone, changed) = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 20)));
            grid.SelectedItem = grid.Items[1];
            manager.UpdateData(Rows((51, "SELECT 1", 10)));
            var afterGone = grid.SelectedItem;

            manager.UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 20)));
            grid.SelectedItem = grid.Items[1];
            manager.UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 25)));
            return (afterGone, grid.SelectedItem);
        });

        Assert.Null(gone);
        Assert.Null(changed);
    }

    [Fact]
    public void UpdateData_KeepsEverySelectedRowOfAnExtendedGrid_AndDropsTheOnesThatLeft()
    {
        var (expected, actual, current, expectedCurrent) = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            grid.SelectionMode = DataGridSelectionMode.Extended;
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 20), (53, "SELECT 3", 30), (54, "SELECT 4", 40), (55, "SELECT 5", 50)));
            grid.SelectedItem = grid.Items[3];
            grid.SelectedItems.Add(grid.Items[0]);
            grid.SelectedItems.Add(grid.Items[2]);
            grid.SelectedItems.Add(grid.Items[4]);

            /* Session 55 left the data, 52 was never selected, and the rest come back as new objects. */
            var refreshed = Rows((56, "SELECT 6", 60), (51, "SELECT 1", 10), (52, "SELECT 2", 20), (53, "SELECT 3", 30), (54, "SELECT 4", 40));
            manager.UpdateData(refreshed);

            return (new[] { refreshed[1], refreshed[3], refreshed[4] },
                    grid.SelectedItems.Cast<Row>().ToArray(),
                    grid.SelectedItem as Row,
                    refreshed[4]);
        });

        Assert.Equal(expected.Length, actual.Length);
        Assert.All(expected, row => Assert.Contains(row, actual));
        Assert.Same(expectedCurrent, current);
    }

    [Fact]
    public void UpdateData_PutsASelectAllBackAsOneSelectionChange()
    {
        const int rowCount = 3000;
        var (expectedCount, actualCount, events, current, expectedCurrent) = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            grid.SelectionMode = DataGridSelectionMode.Extended;
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList());
            grid.SelectedItem = grid.Items[10];
            grid.SelectAll();

            var refreshed = Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList();
            var changes = 0;
            grid.SelectionChanged += (_, e) => changes += e.AddedItems.Count > 0 ? 1 : 0; /* the swap's own clear adds nothing, and a handler pays only for a selection */
            manager.UpdateData(refreshed);

            return (rowCount, grid.SelectedItems.Count, changes, grid.CurrentItem as Row, refreshed[10]);
        });

        Assert.Equal(expectedCount, actualCount);
        Assert.True(events <= 1, $"{events} SelectionChanged events for one refresh");
        Assert.Same(expectedCurrent, current);
    }

    [Fact]
    public void UpdateData_PutsAPartialSelectionBackAsAFewSelectionChanges_NotOnePerRow()
    {
        const int rowCount = 5000;
        var (selected, events) = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            grid.SelectionMode = DataGridSelectionMode.Extended;
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList());
            for (var i = 0; i < rowCount; i += 2)
                grid.SelectedItems.Add(grid.Items[i]);

            var refreshed = Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList();
            var changes = 0;
            grid.SelectionChanged += (_, e) => changes += e.AddedItems.Count > 0 ? 1 : 0;
            manager.UpdateData(refreshed);
            return (grid.SelectedItems.Count, changes);
        });

        Assert.Equal(rowCount / 2, selected);
        Assert.True(events <= 2, $"{events} SelectionChanged events for one refresh");
    }

    [Fact]
    public void AFilterStoredForServerName_LoadsForTheServerLabelColumn()
    {
        var path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "darling-server-" + System.Guid.NewGuid().ToString("N") + ".json");
        var before = ColumnFilterStore.Current;
        using var store = new ColumnFilterStore(path, debounce: System.TimeSpan.FromHours(1));
        store.Save("all", "HistoryGrid", new[] { new ColumnFilterState { ColumnName = "ServerName", Operator = FilterOperator.Contains, Value = "sales" } });
        ColumnFilterStore.Current = store;
        try
        {
            var shown = StaTestThread.Run(() =>
            {
                var grid = new DataGrid { AutoGenerateColumns = false, CanUserAddRows = false, Name = "HistoryGrid" };
                grid.Columns.Add(new DataGridTextColumn { Header = "Server", Binding = new Binding("ServerLabel") });
                ColumnFilterScope.SetServer(grid, "all");
                new DataGridFilterManager<Row>(grid).UpdateData([new Row { ServerLabel = "Sales" }, new Row { ServerLabel = "Billing" }]);
                return grid.Items.Cast<Row>().Select(r => r.ServerLabel).ToArray();
            });

            Assert.Equal(["Sales"], shown);
        }
        finally
        {
            ColumnFilterStore.Current = before;
            System.IO.File.Delete(path);
        }
    }

    [Fact]
    public void ATemplateColumnWithADockPanelHeader_GetsItsStoredFilterBack_AndShowsTheMark()
    {
        var path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "darling-dock-" + System.Guid.NewGuid().ToString("N") + ".json");
        var before = ColumnFilterStore.Current;
        using var store = new ColumnFilterStore(path, debounce: System.TimeSpan.FromHours(1));
        store.Save("srv-13511", "DockGrid", new[] { new ColumnFilterState { ColumnName = "CpuMs", Operator = FilterOperator.Contains, Value = "20" } });
        /* Query text columns are never stored (ColumnValueListColumns), so the filter is on a number (#13511). */
        Assert.Single(store.Load("srv-13511", "DockGrid"));
        ColumnFilterStore.Current = store;
        try
        {
            var (shown, mark) = StaTestThread.Run(() =>
            {
                var button = new Button { Tag = "CpuMs" };
                var header = new DockPanel();
                header.Children.Add(button);
                var grid = new DataGrid { AutoGenerateColumns = false, CanUserAddRows = false, Name = "DockGrid" };
                grid.Columns.Add(new DataGridTemplateColumn { Header = header });
                ColumnFilterScope.SetServer(grid, "srv-13511");

                new DataGridFilterManager<Row>(grid).UpdateData(Rows((51, "SELECT 1", 10), (52, "SELECT 2", 20)));
                return (grid.Items.Count, (button.Content as TextBlock)?.Text);
            });

            Assert.Equal(1, shown);
            Assert.Equal("\uE16E", mark);
        }
        finally
        {
            ColumnFilterStore.Current = before;
            System.IO.File.Delete(path);
        }
    }

    /// <summary>The Blocked Process Reports grid's Source filter: 3.16.0 stored it as Source with raw tags (#14264), 3.17.0 as SourceText with the words (#14609).</summary>
    [Theory]
    [InlineData("Source", true, "")]
    [InlineData("Source", false, "blocked-process-report")]
    [InlineData("Source", false, "blocked-process")]
    [InlineData("SourceText", true, "")]
    [InlineData("SourceText", false, "blocked process report")]
    public void AStoredSourceFilter_IsActiveOnSourceLabel_AndFindsTheSameRow(string storedAs, bool picked, string text)
    {
        var path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "darling-source-" + System.Guid.NewGuid().ToString("N") + ".json");
        var before = ColumnFilterStore.Current;
        using var store = new ColumnFilterStore(path, debounce: System.TimeSpan.FromHours(1));
        var filter = new ColumnFilterState { ColumnName = storedAs, Operator = FilterOperator.Contains, Value = text };
        if (picked)
        {
            filter.ValueMode = ColumnValueMode.ShowOnly;
            filter.Values.Add(storedAs == "Source" ? BlockingSourceLabel.BlockedProcessReport : BlockingSourceLabel.Words(BlockingSourceLabel.BlockedProcessReport)!);
        }

        store.Save("srv-14264", "BlockedProcessReportGrid", new[] { filter });
        ColumnFilterStore.Current = store;
        try
        {
            var (active, shown, hasList) = StaTestThread.Run(() =>
            {
                var button = new Button { Tag = "SourceLabel" };
                var header = new StackPanel();
                header.Children.Add(button);
                var grid = new DataGrid { AutoGenerateColumns = false, CanUserAddRows = false, Name = "BlockedProcessReportGrid" };
                grid.Columns.Add(new DataGridTextColumn { Header = header, Binding = new Binding("SourceLabel") });
                ColumnFilterScope.SetServer(grid, "srv-14264");

                var manager = new DataGridFilterManager<ViewerBlockedProcessRow>(grid);
                manager.UpdateData(new List<ViewerBlockedProcessRow>
                {
                    new() { Source = BlockingSourceLabel.DmvSnapshot },
                    new() { Source = BlockingSourceLabel.BlockedProcessReport },
                });
                return (manager.Filters.TryGetValue("SourceLabel", out var f) && f.IsActive,
                    grid.Items.Cast<ViewerBlockedProcessRow>().Select(r => r.Source).ToArray(),
                    manager.GetValueCatalog("SourceLabel") is not null);
            });

            Assert.True(active);
            Assert.Equal(new[] { BlockingSourceLabel.BlockedProcessReport }, shown);
            Assert.True(hasList);
        }
        finally
        {
            ColumnFilterStore.Current = before;
            System.IO.File.Delete(path);
        }
    }
}
