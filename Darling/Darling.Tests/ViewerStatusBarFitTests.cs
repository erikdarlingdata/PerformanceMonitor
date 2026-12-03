/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10317, the Viewer's side: the status bar's message and its five fixed fields, laid out in the real main window, built on the
/// shared STA thread with the Dark theme. Lite's twin is in OfflineServerStatusTextTests.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerStatusBarFitTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";

    private static readonly string[] Fields = { "SeatText", "CollectorHealthText", "DatabaseSizeText", "CollectionStatusText", "ServerCountText" };

    /// <summary>
    /// At the 900x600 minimum, a message that measures wider than the fields leave it shows whole, at the bar's own font and one point
    /// larger. The fields give way, and the bar stays one line inside the window.
    /// </summary>
    [Theory]
    [InlineData(0.0)]
    [InlineData(1.0)]
    public void AMessageWiderThanThePartsLeave_ShowsWhole_At900x600(double pointsLarger)
    {
        const string message = "reporting-warehouse did not load: the store did not answer";
        var (natural, actual, needed, bar, lines, rightEdge, hostWidth) = InHostedWindow(900, 600, (w, host) =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = message;
            var parts = Fill(w);
            foreach (var t in parts.Append(status))
            {
                t.FontSize += pointsLarger * 96.0 / 72.0;
            }

            ClippedTextProbe.Settle(host);
            var row = (FrameworkElement)VisualTreeHelper.GetParent(status);
            var whole = parts.Sum(t => Measure(t, t.Text).WidthIncludingTrailingWhitespace + t.Margin.Left + t.Margin.Right);
            var servers = parts[^1];
            var right = servers.TransformToAncestor((Visual)host.Content).TransformBounds(new Rect(servers.RenderSize)).Right;
            return (Measure(status, status.Text).WidthIncludingTrailingWhitespace, status.ActualWidth, whole, row.ActualWidth,
                status.ActualHeight / Measure(status, "Xg").Height, right, ((FrameworkElement)host.Content).ActualWidth);
        });

        Assert.True(natural + needed > bar, $"the message ({natural:F0}) and the fields ({needed:F0}) fit the {bar:F0} wide bar side by side, so nothing has to give way");
        Assert.True(natural <= actual + 0.5, $"the message needs {natural:F0} but the status bar gives it {actual:F0} of {bar:F0} at 900x600, so it is cut");
        Assert.True(lines < 1.5, $"the status text is {lines:F1} lines high");
        Assert.True(rightEdge <= hostWidth + 0.5, $"the server count ends at {rightEdge:F0}, past the {hostWidth:F0} wide window");
    }

    /// <summary>
    /// #2479: the seat field is in the status bar and leads the fixed fields, right of the message, because it describes this connection
    /// rather than the fleet. No field stacks on its neighbour: each starts where the one before it ends, or later.
    /// </summary>
    [Fact]
    public void TheSeatField_LeadsTheFixedFields_AndNoFieldStacksOnItsNeighbour()
    {
        var spans = InHostedWindow(1000, 700, (w, host) =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = "overview: refreshed 18:33:05 UTC";
            Fill(w);
            ClippedTextProbe.Settle(host);
            var row = (Visual)VisualTreeHelper.GetParent(status);
            return new[] { "StatusText" }.Concat(Fields).Select(n =>
            {
                var t = (TextBlock)w.FindName(n);
                var r = t.TransformToAncestor(row).TransformBounds(new Rect(t.RenderSize));
                return (Name: n, InBar: ReferenceEquals(VisualTreeHelper.GetParent(t), row), Shown: t.IsVisible && t.ActualWidth > 0, r.Left, r.Right);
            }).ToArray();
        });

        foreach (var s in spans)
        {
            Assert.True(s.InBar, $"{s.Name} is not in the status bar's row");
            Assert.True(s.Shown, $"{s.Name} is not shown");
        }

        /* The spans are in the order the bar is read, the message then the seat then the fleet fields, so a field that starts at or
           after the end of the one before it is in that order on screen: the seat leads the fixed fields. */
        for (var i = 1; i < spans.Length; i++)
        {
            Assert.True(spans[i].Left >= spans[i - 1].Right - 0.5,
                $"{spans[i].Name} starts at {spans[i].Left:F0}, inside {spans[i - 1].Name}, which ends at {spans[i - 1].Right:F0}, so it stacks on its neighbour");
        }
    }

    /// <summary>
    /// #10317: a bar that holds the message and every field whole shows each of them whole at display scale 1 and at scales other than
    /// 1, each field in a slot of exactly its own desired width (margins included), with no room added to it. The main window's content
    /// is laid out in a root the test gives that scale, with the window's own layout options (the Viewer sets neither layout rounding nor
    /// Display text formatting).
    /// </summary>
    [Theory]
    [InlineData(1.0)]
    [InlineData(1.25)]
    [InlineData(1.5)]
    [InlineData(1.75)]
    public void TheMessageAndEveryField_ShowWhole_WhenTheBarHoldsThemAll_AtEachDisplayScale(double scale)
    {
        var (blocks, needed, bar, dpi) = StaTestThread.Run(() => WithTheme(() =>
        {
            var mode = ViewerTimeHelper.CurrentDisplayMode;
            MainWindow w;
            try
            {
                w = new MainWindow();
            }
            finally
            {
                ViewerTimeHelper.CurrentDisplayMode = mode;
            }

            var content = (UIElement)w.Content;
            w.Content = null;
            var root = new Border { Child = content, Width = 1200, Height = 700 };
            VisualTreeHelper.SetRootDpi(root, new DpiScale(scale, scale));
            /* The first layout selects the window's first tab, whose handler paints the message and the collector health, so the
               texts go on the bar after it and the bar is laid out again. */
            root.Measure(new Size(1200, 700));
            root.Arrange(new Rect(0, 0, 1200, 700));
            root.UpdateLayout();
            ((TextBlock)w.FindName("StatusText")).Text = "overview: refreshed 18:33:05 UTC";
            Fill(w);
            root.UpdateLayout();
            var all = new[] { "StatusText" }.Concat(Fields).Select(n => (TextBlock)w.FindName(n)).ToArray();
            var row = (FrameworkElement)VisualTreeHelper.GetParent(all[0]);
            return (all.Select(t => (t.Name, t.Text, Natural: Measure(t, t.Text).WidthIncludingTrailingWhitespace, t.ActualWidth,
                    Slot: LayoutInformation.GetLayoutSlot(t).Width, Desired: t.DesiredSize.Width)).ToArray(),
                all.Sum(t => Measure(t, t.Text).WidthIncludingTrailingWhitespace + t.Margin.Left + t.Margin.Right), row.ActualWidth,
                VisualTreeHelper.GetDpi(all[0]).DpiScaleX);
        }));

        var widths = string.Join("; ", blocks.Select(b => $"{b.Name} '{b.Text}' needs {b.Natural:F3}, has {b.ActualWidth:F3}, slot {b.Slot:F3}, desired {b.Desired:F3}"));
        Assert.True(Math.Abs(dpi - scale) < 1e-6, $"the bar lays out at scale {dpi}, not {scale}");
        Assert.True(blocks.All(b => b.Text.Length > 0), "a block has no text, so it is not under test: " + widths);
        Assert.True(needed + blocks.Length < bar, $"the message and the fields need {needed:F1} of the {bar:F0} wide bar, so they do not all fit whole");
        var trimmed = blocks.Where(b => b.Natural > b.ActualWidth + 0.01).ToList();
        Assert.True(trimmed.Count == 0, $"at scale {scale} trimmed although the bar holds every field whole: " + widths);
        /* A field the bar holds whole is given its desired width and nothing more, so no field takes room the message could have. */
        foreach (var b in blocks.Where(b => b.Name != "StatusText"))
        {
            Assert.True(Math.Abs(b.Slot - b.Desired) <= 0.01,
                $"at scale {scale} {b.Name} '{b.Text}' is given a {b.Slot:F3} slot for its {b.Desired:F3} desired width, so the bar adds room it does not need: " + widths);
        }
    }

    /// <summary>A store nothing listens on. The collector health read is answered from the service's own memo, primed below, so no
    /// read reaches it.</summary>
    private const string ClosedStore = "Host=127.0.0.1;Port=1;Database=darling;Username=darling;Timeout=5";

    private static readonly BindingFlags Instance = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

    /// <summary>
    /// #10317: the healthy collector count the window's collector health refresh paints shows its whole text as a tooltip while the bar
    /// trims it. The refresh runs on its own path: one enabled server in the fleet, the Overview selected (the fleet total), and the
    /// service's fleet health read answered with twelve healthy collectors from its memo.
    /// </summary>
    [Fact]
    public void AHealthyCollectorCount_ThatTheBarTrims_HasItsWholeTextAsItsTooltip()
    {
        string text = "", tipText = "";
        object? tip = null;
        double natural = 0, actual = 0;
        StaTestThread.Run(async () =>
        {
            await WithThemeAsync(async () =>
            {
                var w = Shell();
                var host = Host(w, 900, 600);
                try
                {
                    ClippedTextProbe.Settle(host);
                    var status = (TextBlock)w.FindName("StatusText");
                    status.Text = "reporting-warehouse did not load: the store did not answer, and the next refresh tries again in thirty seconds";
                    Fill(w);
                    var health = (TextBlock)w.FindName("CollectorHealthText");
                    health.Text = "";

                    var server = new DarlingServer(7, "srv-g", "srv-g", true, null);
                    ((FleetView)typeof(MainWindow).GetField("_fleet", Instance)!.GetValue(w)!).SetAll(new[] { server });
                    var service = new ViewerDataService(ClosedStore);
                    var now = DateTime.UtcNow;
                    var rows = Enumerable.Range(1, 12)
                        .Select(i => new CollectorHealthRow { CollectorName = $"collector_{i}", TotalRuns = 10, SuccessCount = 10, LastRunTime = now, LastSuccessTime = now })
                        .ToList();
                    /* The service's memo, with the production TTL and a clock held at the moment it is primed, so the primed rows answer
                       the refresh however long the thread takes to reach it, and the read never goes to the closed store. */
                    var memo = new SingleFlightTtlCache<Dictionary<int, List<CollectorHealthRow>>>(TimeSpan.FromSeconds(20), () => now);
                    typeof(ViewerDataService).GetField("_fleetHealthByServerCache", Instance)!.SetValue(service, memo);
                    await memo.GetOrStartAsync(() => Task.FromResult(new Dictionary<int, List<CollectorHealthRow>> { [server.ServerId] = rows }));
                    typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, service);

                    await (Task)typeof(MainWindow).GetMethod("UpdateCollectorHealthTextAsync", Instance)!.Invoke(w, null)!;
                    ClippedTextProbe.Settle(host);
                    text = health.Text;
                    tip = health.ToolTip;
                    tipText = tip?.ToString() ?? "";
                    natural = Measure(health, health.Text).WidthIncludingTrailingWhitespace;
                    actual = health.ActualWidth;
                }
                finally
                {
                    host.Close();
                }
            });
        });

        Assert.StartsWith("Collectors: 12", text, StringComparison.Ordinal);
        Assert.True(natural > actual + 0.5, $"'{text}' needs {natural:F0} and has {actual:F0}, so the bar does not trim it and nothing is under test");
        Assert.True(Equals(tip, text), $"the trimmed '{text}' has the tooltip '{tipText}', not its whole text");
    }

    /// <summary>The real main window, built on the STA thread. Its constructor seeds the process-wide display mode from the app
    /// settings, which is put back.</summary>
    private static MainWindow Shell()
    {
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        try
        {
            return new MainWindow();
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
        }
    }

    /// <summary>The main window's content moved into a shown host of the given size (a window that was never shown has no layout).</summary>
    private static Window Host(MainWindow w, double width, double height)
    {
        var root = (UIElement)w.Content;
        w.Content = null;
        var host = new Window { Content = root, Width = width, Height = height, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
        StaTestThread.ShowOffScreen(host);
        return host;
    }

    private static async Task WithThemeAsync(Func<Task> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("BackgroundLightBrush"))
        {
            added = new ResourceDictionary { Source = new Uri(ThemeUri) };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await body();
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    }

    /// <summary>Gives every fixed field a text the connect flow and the refreshes write, and returns the fields in order.</summary>
    private static TextBlock[] Fill(MainWindow w)
    {
        var texts = new[] { "Access: read-only", "Collectors: 40 erroring", "Database: 48.2 MB", "Collection: 32s ago", "Servers: 4" };
        var fields = Fields.Select(n => (TextBlock)w.FindName(n)).ToArray();
        for (var i = 0; i < fields.Length; i++)
        {
            fields[i].Text = texts[i];
        }

        return fields;
    }

    private static FormattedText Measure(TextBlock t, string text) =>
        new(text, CultureInfo.CurrentCulture, FlowDirection.LeftToRight, new Typeface(t.FontFamily, t.FontStyle, t.FontWeight, t.FontStretch),
            t.FontSize, Brushes.Black, VisualTreeHelper.GetDpi(t).PixelsPerDip);

    /// <summary>
    /// The main window's content moved into a shown host of the given size (a window that was never shown has no layout). Its
    /// constructor seeds the process-wide display mode from the app settings, which is put back.
    /// </summary>
    private static T InHostedWindow<T>(double width, double height, Func<MainWindow, Window, T> body) => StaTestThread.Run(() => WithTheme(() =>
    {
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        MainWindow w;
        try
        {
            w = new MainWindow();
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
        }

        var root = (UIElement)w.Content;
        w.Content = null;
        var host = new Window { Content = root, Width = width, Height = height, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
        StaTestThread.ShowOffScreen(host);
        try
        {
            ClippedTextProbe.Settle(host);
            return body(w, host);
        }
        finally
        {
            host.Close();
        }
    }));

    private static T WithTheme<T>(Func<T> body)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("BackgroundLightBrush"))
        {
            added = new ResourceDictionary { Source = new Uri(ThemeUri) };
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
    }
}
