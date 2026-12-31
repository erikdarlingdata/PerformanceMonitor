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
using System.Windows.Input;
using System.Windows.Media;
using PerformanceMonitor.PlanAnalysis;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12746: the Properties panel says so when its filter matches nothing, and shows a statistics update time as a date and time on the
/// value's own clock. The control is loaded with a plan on the shared STA thread, the statement's root operator is clicked, and the
/// panel is read from the visual tree as laid out.
/// </summary>
public sealed class PlanViewerPropertiesFilterAndStatisticsTests
{
    private const string Ns = "http://schemas.microsoft.com/sqlserver/2004/07/showplan";
    private const string NoMatchMessage = "No properties match the filter.";

    [Fact]
    public void TheNoMatchMessage_ShowsWhileAFilterMatchesNothing_AndOnlyThen()
    {
        WithPanel("2019-09-26T15:03:34.27", (control, host) =>
        {
            Assert.DoesNotContain(NoMatchMessage, OnScreen(control));

            SetFilter(control, host, "zzzz");
            Assert.Contains(NoMatchMessage, OnScreen(control));

            SetFilter(control, host, "Statistics");
            Assert.DoesNotContain(NoMatchMessage, OnScreen(control));
            Assert.Contains(OnScreen(control), t => t.Contains("Updated:", StringComparison.Ordinal));

            SetFilter(control, host, "zzzz");
            Assert.Contains(NoMatchMessage, OnScreen(control));

            SetFilter(control, host, "");
            Assert.DoesNotContain(NoMatchMessage, OnScreen(control));

            SetFilter(control, host, "   ");
            Assert.DoesNotContain(NoMatchMessage, OnScreen(control));
        });
    }

    [Theory]
    [InlineData("2019-09-26T15:03:34.27", "2019-09-26 15:03")]
    [InlineData("2019-09-26T15:03:34.27+13:00", "2019-09-26 15:03")]
    [InlineData("2019-09-26T15:03:34.2700000Z", "2019-09-26 15:03")]
    [InlineData("not a date", "not a date")]
    public void TheStatisticsUpdateTime_IsShownAsADateAndTime_AndTextThatIsNoDateStaysAsItIs(string lastUpdate, string shown)
    {
        WithPanel(lastUpdate, (control, _) =>
        {
            var rows = OnScreen(control).Where(t => t.Contains("Updated:", StringComparison.Ordinal)).ToList();

            var row = Assert.Single(rows);
            Assert.EndsWith($"Updated: {shown}", row, StringComparison.Ordinal);
        });
    }

    /// <summary>#13740: a cached plan carries only the serial grant figures, and a figure it lacks is not a 0.</summary>
    [Fact]
    public void TheMemoryGrant_OfACachedPlan_ShowsTheSerialFigures_AndNoZeroForTheOthers()
    {
        static string PlanWith(string stated) => Plan("2019-09-26T15:03:34.27").Replace("<OptimizerStatsUsage>",
            "<MemoryGrantInfo SerialRequiredMemory=\"1024\" SerialDesiredMemory=\"173008\"" + stated + " /><OptimizerStatsUsage>", StringComparison.Ordinal);

        WithPanelOf(PlanWith(""), (control, _) =>
        {
            var shown = OnScreen(control);

            Assert.Contains("Serial Desired", shown);
            Assert.Contains($"{173008:N0} KB", shown);
            Assert.DoesNotContain("Desired", shown);
            Assert.DoesNotContain("Required", shown);
        });

        // A plan that states a 0 keeps it.
        WithPanelOf(PlanWith(" DesiredMemory=\"0\" RequiredMemory=\"0\""), (control, _) =>
        {
            var shown = OnScreen(control);

            Assert.Contains("Desired", shown);
            Assert.Contains("Required", shown);
            Assert.Equal(2, shown.Count(t => t == "0 KB"));
        });
    }

    /// <summary>Loads a one-statement plan whose statistics carry <paramref name="lastUpdate"/>, opens the statement's properties, and runs <paramref name="body"/>.</summary>
    private static void WithPanel(string lastUpdate, Action<PlanViewerControl, Border> body) => WithPanelOf(Plan(lastUpdate), body);

    private static void WithPanelOf(string planXml, Action<PlanViewerControl, Border> body) =>
        StaTestThread.Run(async () =>
        {
            var control = NewControl();
            try
            {
                var host = Host(control);
                await control.LoadPlan(planXml, "Stored Plan");
                LayOut(host);

                var root = OperatorBorders(control).First(b => ((PlanNode)b.Tag).Parent == null);
                root.RaiseEvent(new MouseButtonEventArgs(Mouse.PrimaryDevice, 0, MouseButton.Left) { RoutedEvent = UIElement.MouseLeftButtonUpEvent });
                LayOut(host);
                Assert.Equal(Visibility.Visible, ((UIElement)control.FindName("PropertiesPanel")).Visibility);

                body(control, host);
            }
            finally
            {
                control.Cleanup();
            }
        });

    private static void SetFilter(PlanViewerControl control, Border host, string text)
    {
        ((TextBox)control.FindName("PropertiesFilterBox")).Text = text;
        LayOut(host);
    }

    /// <summary>The text of every text block and text box the user can see in the control.</summary>
    private static List<string> OnScreen(PlanViewerControl control)
    {
        var shown = new List<string>();
        var pending = new Stack<DependencyObject>();
        pending.Push(control);
        while (pending.Count > 0)
        {
            var element = pending.Pop();
            switch (element)
            {
                case TextBlock { IsVisible: true } block:
                    shown.Add(block.Text);
                    break;
                case TextBox { IsVisible: true } box:
                    shown.Add(box.Text);
                    break;
            }

            for (var i = 0; i < VisualTreeHelper.GetChildrenCount(element); i++)
            {
                pending.Push(VisualTreeHelper.GetChild(element, i));
            }
        }

        return shown;
    }

    /// <summary>The CI screen is 1024x768, so the host is an explicitly sized border on a canvas in a shown window, which gives it the size asked for.</summary>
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
        var frame = new System.Windows.Threading.DispatcherFrame();
        System.Windows.Threading.Dispatcher.CurrentDispatcher.BeginInvoke(System.Windows.Threading.DispatcherPriority.ContextIdle, new Action(() => frame.Continue = false));
        System.Windows.Threading.Dispatcher.PushFrame(frame);
        host.Measure(new Size(host.Width, host.Height));
        host.Arrange(new Rect(0, 0, host.Width, host.Height));
        host.UpdateLayout();
    }

    /// <summary>The rendered operators: the canvas children that carry a plan node.</summary>
    private static Border[] OperatorBorders(PlanViewerControl control) =>
        ((Canvas)control.FindName("PlanCanvas")).Children.OfType<Border>().Where(b => b.Tag is PlanNode).ToArray();

    private static string Plan(string lastUpdate) =>
        $"<ShowPlanXML xmlns=\"{Ns}\" Version=\"1.564\" Build=\"16.0.4000.1\"><BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"SELECT 1 FROM dbo.t1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"0.0032\" StatementEstRows=\"1\" QueryHash=\"0x0000000000000001\" QueryPlanHash=\"0x0000000000000001\">"
        + "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"100\">"
        + $"<OptimizerStatsUsage><StatisticsInfo Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t1]\" Statistics=\"[IX_t1]\" ModificationCount=\"5\" SamplingPercent=\"100\" LastUpdate=\"{lastUpdate}\"/></OptimizerStatsUsage>"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"1\" EstimateIO=\"0.003\" EstimateCPU=\"0.0001\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"0.0032\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t1]\" IndexKind=\"Heap\" Storage=\"RowStore\"/></TableScan></RelOp>"
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>A plan viewer carrying the Viewer's Dark theme in its own resources, so its brushes resolve without touching the application-scope theme.</summary>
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
