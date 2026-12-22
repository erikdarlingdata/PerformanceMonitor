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
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12749: the CPU, Elapsed and UDF cells of the plan viewer's Statements grid hold a time such as 59m 59s whole, end a longer
/// value in an ellipsis with the whole value in the cell's tooltip, give an empty cell no tooltip, and the panel opens wide enough
/// for the widest set of columns with no sideways scroll bar. The control is hosted on the shared STA thread in a window, laid out
/// at a stated width, and everything is read from the laid-out visual tree.
/// </summary>
public sealed class PlanViewerStatementsTimeColumnsTests
{
    private const string Ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
    private const long FiftyNineMinutes59Seconds = (59 * 60 + 59) * 1000L;
    private const long ALongTimeMs = 111_900 * 60_000L;
    private static readonly string[] TimeHeaders = { "CPU", "Elapsed", "UDF" };

    [Fact]
    public void TheTimeColumns_HoldAValueOf59m59sWhole_AndShowItInTheirTooltips()
    {
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                var host = Host(control);
                var t = FiftyNineMinutes59Seconds;
                await control.LoadPlan(Plan(Statement(1, t, t, t), Statement(2, t, t, t)), "Stored Plan");
                LayOut(host);

                var grid = (DataGrid)control.FindName("StatementsGrid");
                var cut = new List<string>();
                foreach (var header in TimeHeaders)
                {
                    var cell = TimeCell(grid, header, 0);
                    Assert.Equal("59m 59s", cell.Text);
                    Assert.Equal("59m 59s", Assert.IsType<string>(cell.ToolTip));
                    if (WholeWidth(cell) > RoomFor(cell) + 0.5)
                        cut.Add($"{header} needs {WholeWidth(cell):F1} px for its text and its cell leaves {RoomFor(cell):F1} px");
                }

                Assert.True(cut.Count == 0, string.Join("; ", cut));
            }
            finally
            {
                control.Cleanup();
            }
        });
    }

    [Fact]
    public void ATimeLongerThanItsColumn_EndsInAnEllipsis_AndItsTooltipHoldsAllOfIt_WhileAnEmptyCellHasNone()
    {
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                var host = Host(control);
                var whole = MetricFormatter.FormatDuration(ALongTimeMs);
                var t = FiftyNineMinutes59Seconds;
                // The second statement has no UDF time, so its UDF cell is empty.
                await control.LoadPlan(Plan(Statement(1, ALongTimeMs, ALongTimeMs, ALongTimeMs), Statement(2, t, t, 0)), "Stored Plan");
                LayOut(host);

                var grid = (DataGrid)control.FindName("StatementsGrid");
                foreach (var header in TimeHeaders)
                {
                    var cell = TimeCell(grid, header, 0);
                    Assert.Equal(whole, cell.Text);
                    Assert.True(WholeWidth(cell) > RoomFor(cell), $"{header}: the value is meant to be too long for its cell ({WholeWidth(cell):F1} px of {RoomFor(cell):F1} px)");
                    Assert.Equal(TextTrimming.CharacterEllipsis, cell.TextTrimming);
                    Assert.Equal(whole, Assert.IsType<string>(cell.ToolTip));
                }

                var emptyUdf = TimeCell(grid, "UDF", 1);
                Assert.Equal("", emptyUdf.Text);
                Assert.Null(emptyUdf.ToolTip);
            }
            finally
            {
                control.Cleanup();
            }
        });
    }

    [Fact]
    public void TheWidestSetOfColumns_OpensWithNoSidewaysScrollBar()
    {
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                var host = Host(control);
                var t = FiftyNineMinutes59Seconds;
                // Enough statements for the grid to need its vertical scroll bar as well.
                var statements = Enumerable.Range(1, 60).Select(i => Statement(i, t, t, t)).ToArray();
                await control.LoadPlan(Plan(statements), "Stored Plan");
                LayOut(host);

                var grid = (DataGrid)control.FindName("StatementsGrid");
                var scroll = (ScrollViewer)grid.Template.FindName("DG_ScrollViewer", grid);
                Assert.Equal(Visibility.Visible, scroll.ComputedVerticalScrollBarVisibility);
                Assert.True(grid.Columns.Any(c => c.Header as string == "UDF"), "the plan has the UDF column too");
                Assert.True(scroll.ScrollableWidth <= 0.5,
                    $"the columns are {scroll.ExtentWidth:F0} px wide in a {scroll.ViewportWidth:F0} px viewport, in a panel {((FrameworkElement)control.FindName("StatementsPanel")).ActualWidth:F0} px wide");
                Assert.NotEqual(Visibility.Visible, scroll.ComputedHorizontalScrollBarVisibility);
            }
            finally
            {
                control.Cleanup();
            }
        });
    }

    /// <summary>The CI screen is 1024x768, so the size comes from an explicitly sized host on a Canvas, as the reload tests do.</summary>
    private static Border Host(PlanViewerControl control)
    {
        var host = new Border { Width = 1000, Height = 700, Child = control };
        var canvas = new Canvas();
        canvas.Children.Add(host);
        StaTestThread.Settle(new Window { Width = host.Width, Height = host.Height, WindowStyle = WindowStyle.None, ResizeMode = ResizeMode.NoResize, Content = canvas });
        LayOut(host);
        return host;
    }

    private static void LayOut(Border host)
    {
        host.Measure(new Size(host.Width, host.Height));
        host.Arrange(new Rect(0, 0, host.Width, host.Height));
        host.UpdateLayout();
        PumpDispatcher();
        host.Measure(new Size(host.Width, host.Height));
        host.Arrange(new Rect(0, 0, host.Width, host.Height));
        host.UpdateLayout();
    }

    private static void PumpDispatcher()
    {
        var frame = new System.Windows.Threading.DispatcherFrame();
        System.Windows.Threading.Dispatcher.CurrentDispatcher.BeginInvoke(System.Windows.Threading.DispatcherPriority.ContextIdle, new Action(() => frame.Continue = false));
        System.Windows.Threading.Dispatcher.PushFrame(frame);
    }

    /// <summary>The time cell of the named column in the row at <paramref name="row"/>.</summary>
    private static TextBlock TimeCell(DataGrid grid, string header, int row)
    {
        var column = grid.Columns.Single(c => c.Header as string == header);
        var container = (DataGridRow)grid.ItemContainerGenerator.ContainerFromIndex(row);
        return (TextBlock)column.GetCellContent(container);
    }

    private static DataGridCell CellOf(TextBlock text)
    {
        DependencyObject? current = VisualTreeHelper.GetParent(text);
        while (current is not null and not DataGridCell)
            current = VisualTreeHelper.GetParent(current);
        return (DataGridCell)current!;
    }

    /// <summary>The width, in px, the cell leaves its text: the cell less its padding and border and the text's own margin.</summary>
    private static double RoomFor(TextBlock text)
    {
        var cell = CellOf(text);
        return cell.ActualWidth - cell.Padding.Left - cell.Padding.Right - cell.BorderThickness.Left - cell.BorderThickness.Right
            - text.Margin.Left - text.Margin.Right;
    }

    /// <summary>The width, in px, the cell's whole text takes in the cell's own font.</summary>
    private static double WholeWidth(TextBlock text)
    {
        var whole = new TextBlock
        {
            Text = text.Text,
            FontFamily = text.FontFamily,
            FontSize = text.FontSize,
            FontStyle = text.FontStyle,
            FontWeight = text.FontWeight,
            FontStretch = text.FontStretch,
        };
        whole.Measure(new Size(double.PositiveInfinity, double.PositiveInfinity));
        return whole.DesiredSize.Width;
    }

    private static string Plan(params string[] statements) =>
        $"<ShowPlanXML xmlns=\"{Ns}\" Version=\"1.564\" Build=\"16.0.4000.1\"><BatchSequence><Batch><Statements>{string.Concat(statements)}</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>An actual-plan statement with the given query times in ms. A UDF time of 0 leaves the UDF cell empty.</summary>
    private static string Statement(int id, long cpuMs, long elapsedMs, long udfMs) =>
        $"<StmtSimple StatementText=\"SELECT {id} FROM dbo.t{id}\" StatementId=\"{id}\" StatementCompId=\"{id}\" StatementType=\"SELECT\" StatementSubTreeCost=\"0.0032\" StatementEstRows=\"1\" QueryHash=\"0x{id:X16}\" QueryPlanHash=\"0x{id:X16}\">"
        + $"<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"100\"><QueryTimeStats CpuTime=\"{cpuMs}\" ElapsedTime=\"{elapsedMs}\" UdfElapsedTime=\"{udfMs}\"/>{Scan(0)}</QueryPlan></StmtSimple>";

    private static string Scan(int nodeId) =>
        $"<RelOp NodeId=\"{nodeId}\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"1\" EstimateIO=\"0.003\" EstimateCPU=\"0.0001\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"0.0032\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + $"<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t{nodeId}]\" IndexKind=\"Heap\" Storage=\"RowStore\"/></TableScan></RelOp>";

    /// <summary>A plan viewer carrying the Viewer's Dark theme in its own resources, so its brushes and grid styles resolve without
    /// touching the application-scope theme.</summary>
    private static PlanViewerControl NewControl()
    {
        var control = new PlanViewerControl();
        control.Resources.MergedDictionaries.Add(new ResourceDictionary
        {
            Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
        });
        return control;
    }
}
