/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using Darling.Tests;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10512: a wrapped text cell of Lite's grids was capped at 90 px, which at a 16 px line is five lines and part of a sixth, so a
/// long SQL text showed its last visible line cut through its letters. The cell now has a fixed line height and a height cap of
/// exactly five lines, with an ellipsis where the text is cut. The real Blocking grid and the real Wait Drill-Down grid are shown
/// with a ten-line value and a one-line value, themed as the app themes them. The Viewer's twin is
/// ViewerWrappedCellLineHeightTests in Darling.Tests.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class WrappedCellLineHeightTests
{
    private static readonly string TenLines = string.Join("\r\n", Enumerable.Range(1, 10).Select(i => $"SELECT col{i} FROM dbo.Table{i} WHERE id = {i}"));
    private const string OneLine = "SELECT 1;";

    [Fact]
    public void BlockingGrid_BlockedSql_ShowsWholeLinesOnly_AndTheWholeTextInTheTooltip()
    {
        var cells = WithStore(duckDb => Themed(() =>
        {
            var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "wrapped-cell", DisplayName = "wrapped-cell", IsEnabled = true };
            var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
            return Realize((DataGrid)tab.FindName("BlockedProcessReportGrid"),
                new object[] { new BlockedProcessReportRow { BlockedSqlText = TenLines }, new BlockedProcessReportRow { BlockedSqlText = OneLine } });
        }));
        AssertWholeLines(cells, "Blocking grid Blocked SQL");
    }

    [Fact]
    public void WaitDrillDown_QueryText_ShowsWholeLinesOnly_AndTheWholeTextInTheTooltip()
    {
        var cells = WithStore(duckDb => Themed(() =>
        {
            var window = new WaitDrillDownWindow(new LocalDataService(duckDb), 1, "wrapped-cell", "LCK_M_X", 1, TimeZoneInfo.Utc);
            return Realize((DataGrid)window.FindName("ResultsDataGrid"),
                new object[] { new QuerySnapshotRow { QueryText = TenLines }, new QuerySnapshotRow { QueryText = OneLine } });
        }));
        AssertWholeLines(cells, "Wait Drill-Down Query Text");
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

    private sealed record Cell(object? ToolTip, double Height, double UncappedHeight);

    private sealed record Cells(Cell Long, Cell Short);

    private static Cells WithStore(Func<DuckDbInitializer, Func<Cells>> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "WrappedCell_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            return StaTestThread.Run(body(duckDb));
        }
        finally
        {
            try { Directory.Delete(dir, true); } catch (IOException) { /* a temp folder left behind is not a failure */ }
        }
    }

    /// <summary>
    /// Shows the grid on its own in a window with a long row and a short row and reads each row's cell, found by the tooltip that
    /// carries the whole value. The grid comes off its tab or window first so that nothing loads data for it.
    /// </summary>
    private static Cells Realize(DataGrid grid, object[] rows)
    {
        Detach(grid);
        grid.ItemsSource = rows;
        var window = new Window { Content = grid, Width = 1280, Height = 600, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            var blocks = ClippedTextProbe.Descendants(grid).OfType<TextBlock>().ToList();
            Cell Find(string value)
            {
                var t = blocks.FirstOrDefault(b => Equals(b.ToolTip, value))
                    ?? throw new Xunit.Sdk.XunitException($"the cell for '{value[..Math.Min(20, value.Length)]}' was not realized");
                var uncapped = new TextBlock
                {
                    Text = t.Text, FontFamily = t.FontFamily, FontSize = t.FontSize, FontWeight = t.FontWeight, FontStyle = t.FontStyle,
                    TextWrapping = t.TextWrapping, LineHeight = t.LineHeight, LineStackingStrategy = t.LineStackingStrategy,
                };
                uncapped.Measure(new Size(t.ActualWidth, double.PositiveInfinity));
                return new Cell(t.ToolTip, t.ActualHeight, uncapped.DesiredSize.Height);
            }
            return new Cells(Find(TenLines), Find(OneLine));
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

    /// <summary>Runs the body with Lite's Dark theme merged at application level, as App.xaml supplies it, and takes it back out.</summary>
    private static Func<Cells> Themed(Func<Cells> body) => () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("DataGridCellText"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }
        try
        {
            return body();
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    };
}
