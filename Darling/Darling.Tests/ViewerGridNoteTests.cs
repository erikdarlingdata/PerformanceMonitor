/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#12805: a grid whose only message is its empty text says why it is empty, not that nothing happened.</summary>
[Collection("application-theme")]
public sealed class ViewerGridNoteTests
{
    private const string Own = "No active queries in this window.";

    private static string? TextAfter(DateTime? collectorLastRun, string status)
    {
        var now = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);

        return StaTestThread.Run(() =>
        {
            var grid = new DataGrid();
            var cell = new Grid();
            cell.Children.Add(grid);

            /* Stand-in reads complete at once, so the task is done when it returns. */
            ViewerServerTab.ShowGridNoteAsync(grid, 0, Own, () => ViewerServerTab.ReadEngineGapStateAsync(
                (_, _) => Task.FromResult<(DateTime?, DateTime?, DateTime?)>((collectorLastRun, now, now.AddDays(-30))),
                null, 1, "server", CollectorEngineCapability.UnknownEngineEdition, null, "query_snapshots", 0,
                (_, _) => Task.FromResult<(string?, string?, DateTime?)>((status, "denied", now)),
                default)).GetAwaiter().GetResult();

            return EmptyState.GetText(grid);
        });
    }

    [Fact]
    public void ACollectorThatNeverRanOrWasSkippedSaysSo()
    {
        Assert.Contains("query_snapshots collector has not run", TextAfter(null, "SUCCESS"), StringComparison.Ordinal);

        var skipped = TextAfter(new DateTime(2026, 6, 1, 11, 0, 0, DateTimeKind.Utc), "PERMISSIONS");
        Assert.NotEqual(Own, skipped);
        Assert.Contains("query_snapshots", skipped, StringComparison.Ordinal);
    }

    /// <summary>#13682: a range that drew while the note was read owns the grid's text, also when it has no rows.</summary>
    [Fact]
    public void ALateNote_LeavesTheTextOfTheRangeThatDrewMeanwhile() => StaTestThread.Run(async () =>
    {
        const string range = "No active queries in the picked range.";
        var grid = new DataGrid();
        var cell = new Grid();
        cell.Children.Add(grid);
        var held = new TaskCompletionSource<(string Text, Visibility Visibility)>();
        var owns = true;

        var note = ViewerServerTab.ShowGridNoteAsync(grid, 0, Own, () => held.Task, () => owns);
        EmptyState.SetText(grid, range);
        owns = false;
        held.SetResult(("The collector has not run.", Visibility.Visible));
        await note;

        Assert.Equal(range, EmptyState.GetText(grid));
    });

    [Fact]
    public void ACollectorThatRanKeepsTheGridsOwnText() =>
        Assert.Equal(Own, TextAfter(new DateTime(2026, 6, 1, 11, 0, 0, DateTimeKind.Utc), "SUCCESS"));
}
