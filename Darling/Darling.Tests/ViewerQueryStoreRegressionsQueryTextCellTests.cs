/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10504: the Query Text cell of the Viewer's Query Store Regressions grid shows the query on one trimmed line, the way every
/// other Query Text column in the server tab does. The sample keeps the batch's own line breaks and indentation, so a wrapped cell
/// would make each row several lines tall and cut the last visible line through its letters. The real grid is taken off a real
/// server tab, themed as the app themes it, and shown with a short single-line row and a long multi-line row: the long row is as
/// tall as the short one, its cell text has no line break, and the tooltip, Copy Cell, the CSV export, the repro script and the
/// double-click history window all still get the whole text.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerQueryStoreRegressionsQueryTextCellTests
{
    private const string Tail = "ORDER BY o.OrderDate DESC;";

    /* One formatted statement as Query Store keeps it: CRLF line breaks, a tab and space indentation. */
    private const string Statement =
        "SELECT\r\n\to.OrderId,\r\n        o.CustomerId,\r\n        o.OrderTotal\r\nFROM dbo.Orders AS o\r\nJOIN dbo.Customers AS c\r\n    ON c.CustomerId = o.CustomerId\r\nWHERE o.OrderDate >= @since\r\n";

    /* Longer than OneLineTextConverter.MaxLength, so a copy that read the one-line form would lose the tail. */
    private static readonly string LongSample = string.Concat(Enumerable.Repeat(Statement + "UNION ALL\r\n", 12)) + Statement + Tail;

    private static ViewerQueryStoreRegressionRow ShortRow() => new() { QueryId = 1, DatabaseName = "SalesDemo", QueryTextSample = "SELECT 1;" };

    private static ViewerQueryStoreRegressionRow LongRow() => new() { QueryId = 2, DatabaseName = "SalesDemo", QueryTextSample = LongSample };

    [Fact]
    public void ALongMultiLineSample_ShowsOneTrimmedLine_AtTheSingleLineRowHeight_WithTheWholeTextInItsTooltip()
    {
        Assert.True(LongSample.Length > OneLineTextConverter.MaxLength, "the sample must be longer than the one-line form");

        var shown = StaTestThread.Run(() => Themed(Rendered));

        Assert.False(shown.Text.IndexOfAny(['\r', '\n']) >= 0, "the Query Text cell shows the sample's own line breaks");
        Assert.Equal(TextWrapping.NoWrap, shown.Wrapping);
        Assert.Equal(TextTrimming.CharacterEllipsis, shown.Trimming);
        Assert.Equal(LongSample, shown.ToolTip);
        Assert.True(shown.CellHeight < shown.FontSize * 2,
            $"the Query Text cell is {shown.CellHeight:F0} px tall at a {shown.FontSize:F0} px font, so it shows more than one line");
        Assert.True(shown.LongRowHeight <= shown.ShortRowHeight + 0.5,
            $"the long row is {shown.LongRowHeight:F1} px tall and the single-line row {shown.ShortRowHeight:F1} px");
    }

    [Fact]
    public void CopyExportReproAndHistory_ReadTheWholeSample_NotTheOneLineForm()
    {
        var read = StaTestThread.Run(() => Themed(() =>
        {
            var grid = RegressionsGrid();
            var row = LongRow();
            var column = grid.Columns.OfType<DataGridTemplateColumn>().Single(c => c.SortMemberPath == nameof(ViewerQueryStoreRegressionRow.QueryTextSample));
            return (
                CopyCell: DataGridExport.GetRawCellValue(column, row),
                Csv: DataGridExport.GetCellValue(column, row),
                Repro: ViewerServerTab.BuildReproScriptForRow(row, null, "test") ?? "",
                History: ViewerServerTab.MapQueryStoreRegressionHistoryKey(row)?.QueryText);
        }));

        Assert.Equal(LongSample, read.CopyCell);
        Assert.Equal(LongSample, read.Csv);
        Assert.Contains(Tail, read.Repro, StringComparison.Ordinal);
        Assert.Equal(LongSample, read.History);
    }

    private sealed record Shown(string Text, TextWrapping Wrapping, TextTrimming Trimming, object? ToolTip, double CellHeight, double FontSize, double LongRowHeight, double ShortRowHeight);

    private static DataGrid RegressionsGrid()
    {
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
            new DarlingServer(1, "regressions-text-test", "regressions-text-test", true, null));
        return (DataGrid)tab.FindName("QueryStoreRegressionsGrid");
    }

    /// <summary>
    /// Shows the Regressions grid on its own in a window with a short and a long row and reads the long row's realized Query Text
    /// cell, found by the tooltip that carries the whole sample. The grid comes off the tab first: its templates and row style were
    /// resolved when the tab loaded, and on its own it realizes its rows without the tab's sub-tabs.
    /// </summary>
    private static Shown Rendered()
    {
        var grid = RegressionsGrid();
        Detach(grid);
        var shortRow = ShortRow();
        var longRow = LongRow();
        grid.ItemsSource = new[] { shortRow, longRow };
        var window = new Window { Content = grid, Width = 1280, Height = 600, Left = 0, Top = 0 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            ClippedTextProbe.Settle(window);
            var text = ClippedTextProbe.Descendants(grid).OfType<TextBlock>().SingleOrDefault(t => Equals(t.ToolTip, LongSample))
                ?? throw new Xunit.Sdk.XunitException("the long row's Query Text cell was not realized");
            var longContainer = RowOf(text);
            var shortContainer = grid.ItemContainerGenerator.ContainerFromItem(shortRow) as DataGridRow
                ?? throw new Xunit.Sdk.XunitException("the single-line row was not realized");
            return new Shown(text.Text, text.TextWrapping, text.TextTrimming, text.ToolTip, text.ActualHeight, text.FontSize,
                longContainer.ActualHeight, shortContainer.ActualHeight);
        }
        finally
        {
            window.Close();
        }
    }

    private static DataGridRow RowOf(DependencyObject element)
    {
        for (var current = element; current is not null; current = VisualTreeHelper.GetParent(current))
        {
            if (current is DataGridRow row)
            {
                return row;
            }
        }

        throw new Xunit.Sdk.XunitException("the Query Text cell sits in no DataGridRow");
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
