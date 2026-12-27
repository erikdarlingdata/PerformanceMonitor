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
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13554: the PostgreSQL pages at 1280x800, their severity colours and how they print bytes.</summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerPostgresPageLayoutTests
{
    private const string ViewerPack = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/";
    private static readonly DateTime At = new(2026, 5, 4, 10, 0, 0, DateTimeKind.Utc);

    [Fact]
    public void BothReplicationGrids_HaveAHeight_At1280x800()
    {
        var (slots, replicas) = OnReplication((tab, _) =>
            (((DataGrid)tab.FindName("PgReplicationSlotsGrid")!).ActualHeight, ((DataGrid)tab.FindName("PgReplicationStatsGrid")!).ActualHeight));

        Assert.True(slots >= 150, $"the slots grid is {slots:0} px tall");
        Assert.True(replicas >= 150, $"the replicas grid is {replicas:0} px tall");
    }

    [Fact]
    public void ALostSlot_HasACellInTheCriticalColour()
    {
        var colored = OnReplication((tab, _) =>
        {
            var critical = SeverityBrushConverter.BrushFor(HealthSeverity.Critical).Color;
            return ClippedTextProbe.Descendants((DataGrid)tab.FindName("PgReplicationSlotsGrid")!).OfType<TextBlock>()
                .Count(b => b.Foreground is SolidColorBrush brush && brush.Color == critical);
        });

        Assert.True(colored > 0, "no cell of a lost slot has the critical colour");
    }

    [Fact]
    public void ALogEventsFreeText_HasTheWholeTextInAWrappingTooltip_AndAnEmptyCellHasNone()
    {
        var tips = OnReplication((tab, window) => ((DataGrid)tab.FindName("PgLogEventsGrid")!).Columns.OfType<DataGridTextColumn>()
            .Where(c => c.Header is "Message" or "Detail" or "Context")
            .Select(c =>
            {
                var cell = new TextBlock { Text = "whole text", Style = c.ElementStyle };
                var empty = new TextBlock { Text = "", Style = c.ElementStyle };
                if (cell.ToolTip is not ToolTip { Content: TextBlock content } tip)
                {
                    return ("no wrapping tooltip", false, false, empty.ToolTip is null);
                }

                tip.PlacementTarget = cell;
                ClippedTextProbe.Settle(window);
                return (content.Text, content.TextWrapping == TextWrapping.Wrap, double.IsFinite(tip.MaxWidth), empty.ToolTip is null);
            }).ToList());

        Assert.Equal(Enumerable.Repeat(("whole text", true, true, true), 3), tips);
    }

    [Fact]
    public void TheWalVolume_IsASize_AndTheNoteHasTheRawFigure()
    {
        var row = new DarlingPgWriteStatsReader.PgWriteStatsRow(
            At.AddHours(-1), At, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null, null,
            3m * 1024 * 1024 * 1024, null, null, null, null, null, false, false, null);

        var wal = Assert.Single(PgDisplay.WriteStatsRows(row), r => r.Group == "WAL" && r.Metric == "Bytes");

        Assert.Equal(PgDisplay.Bytes(3L * 1024 * 1024 * 1024), wal.Value);
        Assert.Contains(3221225472m.ToString("N0", System.Globalization.CultureInfo.CurrentCulture), wal.Note);
    }

    [Fact]
    public void ByteTicks_AreMultiplesOfAPowerOfTwo()
    {
        using var plot = new ScottPlot.Plot();
        plot.Axes.Left.TickGenerator = new ByteTickGenerator(v => PgDisplay.Bytes((long)v));
        plot.Axes.SetLimits(0, 1, 0, 100_000);
        using (plot.GetImage(800, 400)) { }

        var ticks = plot.Axes.Left.TickGenerator.Ticks.Where(t => t.Position > 0).ToList();
        Assert.True(ticks.Count >= 2, $"{ticks.Count} ticks above zero");
        Assert.All(ticks, t => Assert.Equal(0d, t.Position % 1024));
    }

    /// <summary>The Replication tab in a 1280x800 box, with the Patroni panel, its notes and every grid filled.</summary>
    private static T OnReplication<T>(Func<ViewerServerTab, Window, T> read) => StaTestThread.Run(() => WithTheme("DarkTheme", () =>
    {
        var tab = new ViewerServerTab(
            new ViewerDataService("Host=127.0.0.1;Port=1;Database=darling;Username=darling"),
            new DarlingServer(1, "pg-layout-test", "pg-layout-test", true, null, engineKind: "postgres"));
        var window = new Window { Content = new Border { Width = 1280, Height = 800, Child = tab }, SizeToContent = SizeToContent.WidthAndHeight };
        StaTestThread.ShowOffScreen(window);
        try
        {
            /* Switching tabs starts the tab's own database read on a thread-pool continuation; the viewer's own drill-down skips it the same way. */
            var suppress = typeof(ViewerServerTab).GetField("_suppressDrillDownAutoRefresh", BindingFlags.Instance | BindingFlags.NonPublic)!;
            suppress.SetValue(tab, true);
            ((TabControl)tab.FindName("InnerTabs")).SelectedItem = tab.FindName("PgReplicationTab");
            ((FrameworkElement)tab.FindName("PgPatroniPanel")!).Visibility = Visibility.Visible;

            var slot = PgDisplay.Slot(new DarlingPgSlotReader.PgSlotRow(
                "slot_a", At, "physical", null, null, false, "lost", 1024, -1, -1, -1, null, null, false, 1024, At.AddHours(-1)));
            foreach (var name in new[] { "PgPatroniGrid", "PgPatroniPromotionsGrid", "PgReplicationStatsGrid", "PgSubscriptionsGrid" })
            {
                ((DataGrid)tab.FindName(name)!).ItemsSource = Enumerable.Range(0, 20).Select(_ => new object()).ToList();
            }

            ((DataGrid)tab.FindName("PgReplicationSlotsGrid")!).ItemsSource = new[] { slot };
            foreach (var name in new[] { "PgPatroniNote", "PgPatroniPromotionsNote", "PgReplicationNote", "PgReplicationStatsNote", "PgSubscriptionsNote" })
            {
                var note = (TextBlock)tab.FindName(name)!;
                note.Text = "A note above the grid.";
                note.Visibility = Visibility.Visible;
            }

            ClippedTextProbe.Settle(window);
            return read(tab, window);
        }
        finally
        {
            window.Close();
        }
    }));

    private static T WithTheme<T>(string theme, Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var added = new List<ResourceDictionary>
        {
            new() { Source = new Uri(ViewerPack + theme + ".xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        };
        foreach (var dictionary in added)
        {
            app.Resources.MergedDictionaries.Add(dictionary);
        }

        try
        {
            return body();
        }
        finally
        {
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Remove(dictionary);
            }
        }
    }
}
