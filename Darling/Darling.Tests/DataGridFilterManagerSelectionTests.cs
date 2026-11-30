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
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// A refresh hands the grid a new list of row objects, and the selected row is one of the old ones. The grid manager finds the new row
/// that shows the same value in every bound column and selects it again, so a refresh of Active Queries keeps the row the user is
/// reading. A row the new list no longer holds leaves the grid with no selection.
/// </summary>
public sealed class DataGridFilterManagerSelectionTests
{
    private sealed class Row
    {
        public int SessionId { get; set; }
        public string QueryText { get; set; } = "";
        public long CpuMs { get; set; }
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
    public void Measure_PartialSelection()
    {
        const int rowCount = 5000;
        var ms = StaTestThread.Run(() =>
        {
            var grid = NewGrid();
            grid.SelectionMode = DataGridSelectionMode.Extended;
            var manager = new DataGridFilterManager<Row>(grid);
            manager.UpdateData(Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList());
            for (var i = 0; i < rowCount; i += 2)
                grid.SelectedItems.Add(grid.Items[i]);

            var refreshed = Enumerable.Range(0, rowCount).Select(i => new Row { SessionId = i, QueryText = "SELECT " + i, CpuMs = i }).ToList();
            var ev = 0; grid.SelectionChanged += (_, e) => ev += e.AddedItems.Count > 0 ? 1 : 0;
            var sw = System.Diagnostics.Stopwatch.StartNew();
            manager.UpdateData(refreshed);
            sw.Stop();
            return (sw.ElapsedMilliseconds, grid.SelectedItems.Count, ev, ReferenceEquals(grid.SelectedItem, refreshed[0]));
        });

        var names = string.Join(",", typeof(System.Windows.Controls.Primitives.MultiSelector).GetMethods(System.Reflection.BindingFlags.Instance|System.Reflection.BindingFlags.NonPublic|System.Reflection.BindingFlags.Public|System.Reflection.BindingFlags.DeclaredOnly).Where(m=>m.Name.Contains("Selected")||m.Name.Contains("Update")).Select(m=>m.Name+(m.IsPublic?"+":m.IsFamily?"#":"-")));
        Assert.Fail($"{names} MEASURED {ms.Item1} ms, selected {ms.Item2}, events {ms.Item3}, selectedItemIsFirst {ms.Item4}");
    }
}
