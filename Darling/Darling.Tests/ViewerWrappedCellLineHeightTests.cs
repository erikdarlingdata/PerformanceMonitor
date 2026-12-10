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
using System.Windows.Media;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10512: a wrapped text cell of the Viewer's grids was capped at 90 px, which at a 16 px line is five lines and part of a sixth, so
/// a long SQL text showed its last visible line cut through its letters. The cell now has a fixed line height and a height cap of
/// exactly five lines, with an ellipsis where the text is cut. The real Blocking grid and the real Wait Drill-Down grid are shown
/// with a ten-line value and a one-line value, themed as the app themes them. The captured plans grid (#10511) shows a pretty-printed
/// plan on one trimmed line.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerWrappedCellLineHeightTests
{
    private static readonly string TenLines = string.Join("\r\n", Enumerable.Range(1, 10).Select(i => $"SELECT col{i} FROM dbo.Table{i} WHERE id = {i}"));
    private const string OneLine = "SELECT 1;";

    [Fact]
    public void BlockingGrid_BlockedSql_ShowsWholeLinesOnly_AndTheWholeTextInTheTooltip()
    {
        var cells = StaTestThread.Run(() => Themed(() => Realize(
            BlockingGrid(),
            new object[] { new ViewerBlockedProcessRow { BlockedSqlText = TenLines }, new ViewerBlockedProcessRow { BlockedSqlText = OneLine } })));
        AssertWholeLines(cells, "Blocking grid Blocked SQL");
    }

    [Fact]
    public void WaitDrillDown_QueryText_ShowsWholeLinesOnly_AndTheWholeTextInTheTooltip()
    {
        var cells = StaTestThread.Run(() => Themed(() => Realize(
            DrillDownGrid(),
            new object[] { new ViewerQuerySnapshotRow { QueryText = TenLines }, new ViewerQuerySnapshotRow { QueryText = OneLine } })));
        AssertWholeLines(cells, "Wait Drill-Down Query Text");
    }

    [Fact]
    public void CapturedPlansGrid_ShowsAMultiLinePlanOnOneLine_AndTheWholePlanInTheTooltip()
    {
        var plan = "{\r\n  \"Node Type\": \"Seq Scan\",\r\n  \"Relation Name\": \"orders\",\r\n  \"Plans\": []\r\n}";
        var cells = StaTestThread.Run(() => Themed(() => Realize(
            TabGrid("PgCapturedPlansGrid"),
            new object[] { new PgDisplay.CapturedPlanRow { PlanJson = plan }, new PgDisplay.CapturedPlanRow { PlanJson = "{}" } },
            longValue: plan, shortValue: "{}")));

        Assert.False(cells.Long.Text.IndexOfAny(['\r', '\n']) >= 0, "the plan cell shows the plan's own line breaks");
        Assert.Equal(plan, cells.Long.ToolTip);
        Assert.Equal(cells.Short.Height, cells.Long.Height, 0.5);
    }

    private static void AssertWholeLines(Cells cells, string what)
    {
        Assert.Equal(TenLines, cells.Long.ToolTip);
        Assert.Equal(OneLine, cells.Short.ToolTip);
        // One line is what the rendered one-line cell measures, not what the style says, so a cell with no line height set still fails.
        var line = cells.Short.Height;
        Assert.True(line > 0, $"{what}: the one-line cell has no height");
        // The same text with the same font, wrap, line height and width but no height cap runs past five lines, so five lines is the cap.
        Assert.True(cells.Long.UncappedHeight > 5 * line + 0.5,
            $"{what}: the uncapped long text is {cells.Long.UncappedHeight:F1} px tall, not past five {line:F1} px lines");
        Assert.True(Math.Abs(cells.Long.Height - 5 * line) <= 0.5,
            $"{what}: the long cell is {cells.Long.Height:F1} px tall, which is {cells.Long.Height / line:F2} lines of {line:F1} px, not five");
    }

    private sealed record Cell(string Text, object? ToolTip, double Height, double UncappedHeight);

    private sealed record Cells(Cell Long, Cell Short);

    private static DataGrid TabGrid(string name)
    {
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
            new DarlingServer(1, "wrapped-cell-test", "wrapped-cell-test", true, null));
        return (DataGrid)tab.FindName(name);
    }

    private static DataGrid BlockingGrid() => TabGrid("BlockedProcessReportGrid");

    private static DataGrid DrillDownGrid()
    {
        var window = new WaitDrillDownWindow(
            new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"), 1, "wrapped-cell-test", "LCK_M_X",
            DateTime.UtcNow.AddHours(-1), DateTime.UtcNow);
        return (DataGrid)window.FindName("ResultsDataGrid");
    }

    /// <summary>
    /// Shows the grid on its own in a window with a long row and a short row and reads each row's cell, found by the tooltip that
    /// carries the whole value. The grid comes off its tab or window first so that nothing loads data for it.
    /// </summary>
    private static Cells Realize(DataGrid grid, object[] rows, string? longValue = null, string? shortValue = null)
    {
        Detach(grid);
        grid.ItemsSource = rows;
        var window = new Window { Content = grid, Width = 1280, Height = 600, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            var blocks = ClippedTextProbe.Descendants(grid).OfType<TextBlock>().ToList();
            TextBlock Find(string value) => blocks.FirstOrDefault(t => Equals(t.ToolTip, value))
                ?? throw new Xunit.Sdk.XunitException($"the cell for '{value[..Math.Min(20, value.Length)]}' was not realized");
            Cell Read(TextBlock t)
            {
                var uncapped = new TextBlock
                {
                    Text = t.Text, FontFamily = t.FontFamily, FontSize = t.FontSize, FontWeight = t.FontWeight, FontStyle = t.FontStyle,
                    TextWrapping = t.TextWrapping, LineHeight = t.LineHeight, LineStackingStrategy = t.LineStackingStrategy,
                };
                uncapped.Measure(new Size(t.ActualWidth, double.PositiveInfinity));
                return new Cell(t.Text, t.ToolTip, t.ActualHeight, uncapped.DesiredSize.Height);
            }
            return new Cells(Read(Find(longValue ?? TenLines)), Read(Find(shortValue ?? OneLine)));
        }
        finally
        {
            window.Close();
        }
    }

    private static void Detach(FrameworkElement element)
    {
        switch (element.Parent)
        {
            case Panel panel: panel.Children.Remove(element); break;
            case Decorator decorator: decorator.Child = null; break;
            case ContentControl content: content.Content = null; break;
            default: throw new Xunit.Sdk.XunitException($"{element.Name} sits in a {element.Parent?.GetType().Name ?? "null"}, which this test does not know how to take it out of");
        }
    }

    /// <summary>Runs the body with the Viewer's Dark theme merged at application level, as App.xaml supplies it, and takes it back out.</summary>
    private static T Themed<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            return body();
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    }
}
