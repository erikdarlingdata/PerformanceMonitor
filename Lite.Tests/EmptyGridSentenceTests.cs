/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>What the deadlock grid and the CPU Scheduler page say when a grid has no rows (#12805).</summary>
public sealed class EmptyGridSentenceTests
{
    [Theory]
    [InlineData(0, 0, 0, DeadlockGridEmptyText.NoDeadlocks)]
    [InlineData(1, 0, 0, "1 deadlock in this window, but its report has no process details.")]
    [InlineData(3, 0, 0, "3 deadlocks in this window, but their reports have no process details.")]
    [InlineData(3, 6, 0, DeadlockGridEmptyText.NoneForChosenDatabases)]
    [InlineData(3, 6, 2, DeadlockGridEmptyText.NoDeadlocks)]
    public void TheDeadlockGridSaysWhyItIsEmpty(int reports, int processes, int shown, string expected) =>
        Assert.Equal(expected, DeadlockGridEmptyText.For(reports, processes, shown));

    [Fact]
    public void TheCpuSchedulerPage_HidesAnEmptyGrid_AndSaysOneSentence() => StaTestThread.Run(() =>
    {
        const string Empty = "No CPU scheduler data in this window.";
        var grid = new DataGrid();
        var note = new TextBlock();
        var page = new Grid();

        CpuSchedulerPageState.Show(grid, note, page, gap: null, chartHasData: true, Empty);
        Assert.Equal(Visibility.Collapsed, grid.Visibility);
        Assert.Equal((Visibility.Visible, Empty), (note.Visibility, note.Text));

        CpuSchedulerPageState.Show(grid, note, page, gap: null, chartHasData: false, Empty);
        Assert.Equal(Visibility.Collapsed, note.Visibility);

        grid.ItemsSource = new[] { "row" };
        CpuSchedulerPageState.Show(grid, note, page, gap: null, chartHasData: true, Empty);
        Assert.Equal((Visibility.Visible, Visibility.Collapsed), (grid.Visibility, note.Visibility));
    });
}
