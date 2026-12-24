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
using System.Windows.Shapes;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8162: Lite's fleet card takes the Viewer's layout. The card is built as the Overview builds it (its own control, bound to a
/// <see cref="ServerSummaryItem"/>), shown in a window and read back from what it rendered: a 2 px border in the server's health band
/// colour, a severity dot on each metric row that has a band, the CPU detail column, and the name and rows in the shared text styles.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class LiteOverviewCardRenderTests
{
    private static readonly Uri LiteTheme = new("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml");
    private static readonly Uri Shared = new("pack://application:,,,/PerformanceMonitor.Ui;component/Themes/SharedStyles.xaml");

    private static string Hex(Brush? brush) =>
        brush is SolidColorBrush { Color: var c } ? $"#{c.R:X2}{c.G:X2}{c.B:X2}" : "(not a solid colour)";

    private static ServerSummaryItem Server(string name, int blocking, int deadlocks) => new()
    {
        DisplayName = name,
        ServerName = name,
        IsOnline = true,
        CpuPercent = 20,
        OtherProcessCpuPercent = 5,
        MemoryMb = 32768,
        BlockingCount = blocking,
        DeadlockCount = deadlocks,
        LastCollectionTime = DateTime.UtcNow,
        CollectionFreshness = ServerFreshness.Fresh,
    };

    [Fact]
    public void TheStatusLine_SaysHowManyRowsHaveAReading_WhenSomeDoNot()
    {
        var all = Server("db", blocking: 0, deadlocks: 0);
        var noCpu = Server("db", blocking: 0, deadlocks: 0);
        noCpu.CpuPercent = null;

        var neverCollected = Server("db", blocking: 0, deadlocks: 0);
        neverCollected.CpuPercent = null;
        neverCollected.CollectionFreshness = ServerFreshness.NeverCollected;

        Assert.Equal("Online", all.StatusLine);
        Assert.Equal("Online", neverCollected.StatusLine);
        Assert.Equal("Online, 3 of 4 measured", Shown(noCpu, card => Descendants<TextBlock>(card).Select(t => t.Text).First(t => t.StartsWith("Online", StringComparison.Ordinal))));
    }

    [Fact]
    public void TheDatabaseStateRow_ShowsADeviation_BandsACriticalOne_AndHidesWhenThereIsNone()
    {
        var healthy = Server("db", blocking: 0, deadlocks: 0);
        healthy.DatabaseStates = new DatabaseStateCardRead(true, []);
        var suspect = Server("db", blocking: 0, deadlocks: 0);
        suspect.DatabaseStates = new DatabaseStateCardRead(true, [new DatabaseStateInfo { DatabaseName = "Sales", StateDesc = "SUSPECT" }]);
        var failed = Server("db", blocking: 0, deadlocks: 0);
        failed.DatabaseStates = new DatabaseStateCardRead(false, [], "boom");

        static string[] Texts(ServerSummaryItem item) => Shown(item, card => Descendants<TextBlock>(card).Where(t => t.IsVisible).Select(t => t.Text).ToArray());

        Assert.DoesNotContain("Database state:", Texts(healthy));
        var shown = Texts(suspect);
        Assert.Contains("Database state:", shown);
        Assert.Contains("1 database", shown);
        Assert.Contains("--", Texts(failed));
        Assert.Equal(1, suspect.SeverityRank);
        Assert.Equal("#E57373", Hex(suspect.CardBorderBrush));
        Assert.Contains("Database state critical (Sales SUSPECT)", suspect.StatusReason);
        Assert.Equal(3, healthy.SeverityRank);

        suspect.IsOnline = false;
        Assert.False(suspect.ShowsDatabaseState);
    }

    private static T Shown<T>(ServerSummaryItem item, Func<FrameworkElement, T> body) =>
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var added = new List<ResourceDictionary> { new() { Source = LiteTheme }, new() { Source = Shared } };
            foreach (var dictionary in added)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }

            try
            {
                var type = typeof(ServerSummaryItem).Assembly.GetType("PerformanceMonitorLite.Controls.ServerOverviewCard");
                Assert.True(type is not null, "the Overview card is not its own control yet");
                var card = (FrameworkElement)Activator.CreateInstance(type!)!;
                card.DataContext = item;
                var window = new Window { Content = card, Width = 420, Height = 360, Left = 0, Top = 0, SizeToContent = SizeToContent.Manual };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    ClippedTextProbe.Settle(window);
                    return body(card);
                }
                finally
                {
                    window.Close();
                }
            }
            finally
            {
                foreach (var dictionary in added)
                {
                    app.Resources.MergedDictionaries.Remove(dictionary);
                }
            }
        });

    private static IEnumerable<T> Descendants<T>(DependencyObject root) where T : DependencyObject
    {
        for (var i = 0; i < VisualTreeHelper.GetChildrenCount(root); i++)
        {
            var child = VisualTreeHelper.GetChild(root, i);
            if (child is T match)
            {
                yield return match;
            }

            foreach (var deeper in Descendants<T>(child))
            {
                yield return deeper;
            }
        }
    }

    /// <summary>The fill of the dot on the metric row labelled <paramref name="label"/>, or null when that row has no dot.</summary>
    private static string? DotOf(FrameworkElement card, string label)
    {
        var labelBlock = Descendants<TextBlock>(card).First(t => t.Text == label);
        var row = Grid.GetRow(labelBlock);
        var dot = Descendants<Ellipse>(card).FirstOrDefault(e => e.Width == 9 && Grid.GetRow(e) == row && e.Parent == labelBlock.Parent);
        return dot is null ? null : Hex(dot.Fill);
    }

    [Theory]
    [InlineData(0, 0, "#3A3D45")]   // healthy: the Dark theme's neutral card border (#8221; Light and Cool Breeze have their own, see ThemeLeftoversRenderTests)
    [InlineData(3, 0, "#FFB74D")]   // blocking: amber
    [InlineData(0, 2, "#E57373")]   // a deadlock: red
    public void TheCardBorder_IsTwoPixels_InTheServersBandColour(int blocking, int deadlocks, string expected)
    {
        var (thickness, brush) = Shown(Server("band", blocking, deadlocks), card =>
        {
            var border = Descendants<Border>(card).Concat(card is Border b ? [b] : []).First(x => x.GetType().Name == "OverviewCardBorder");
            return (border.BorderThickness, Hex(border.BorderBrush));
        });

        Assert.Equal(new Thickness(2), thickness);
        Assert.Equal(expected, brush);
    }

    [Theory]
    [InlineData(0, 0, "#81C784", "#81C784")]
    [InlineData(3, 0, "#FFB74D", "#81C784")]
    [InlineData(0, 2, "#81C784", "#E57373")]
    public void EachMetricRowWithABand_HasItsDot_InThatBandsColour(int blocking, int deadlocks, string blockingDot, string deadlockDot)
    {
        var dots = Shown(Server("dots", blocking, deadlocks), card => new
        {
            Cpu = DotOf(card, "CPU:"),
            Blocking = DotOf(card, "Blocking:"),
            Deadlocks = DotOf(card, "Deadlocks:"),
            Memory = DotOf(card, "Memory:"),
        });

        Assert.Equal("#81C784", dots.Cpu);
        Assert.Equal(blockingDot, dots.Blocking);
        Assert.Equal(deadlockDot, dots.Deadlocks);
        // Lite keeps no memory band, so the row has no dot rather than an invented one.
        Assert.Null(dots.Memory);
    }
}
