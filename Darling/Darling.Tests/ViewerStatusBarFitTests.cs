/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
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
    /// #10317: the healthy collector count the status refresh paints shows its whole text as a tooltip while the bar trims it. The
    /// refresh paints the healthy count without a tooltip of its own, so the part's style gives it the whole text while it is trimmed.
    /// </summary>
    [Fact]
    public void AHealthyCollectorCount_ThatTheBarTrims_HasItsWholeTextAsItsTooltip()
    {
        var (text, tip, natural, actual) = InHostedWindow(900, 600, (w, host) =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = "reporting-warehouse did not load: the store did not answer, and the next refresh tries again in thirty seconds";
            Fill(w);
            var health = (TextBlock)w.FindName("CollectorHealthText");
            var now = DateTime.UtcNow;
            MainWindow.PaintCollectorHealth(health, Enumerable.Range(1, 12)
                .Select(i => new CollectorHealthRow { CollectorName = $"collector_{i}", TotalRuns = 10, SuccessCount = 10, LastRunTime = now, LastSuccessTime = now })
                .ToList());
            ClippedTextProbe.Settle(host);
            return (health.Text, health.ToolTip, Measure(health, health.Text).WidthIncludingTrailingWhitespace, health.ActualWidth);
        });

        Assert.True(natural > actual + 0.5, $"'{text}' needs {natural:F0} and has {actual:F0}, so the bar does not trim it and nothing is under test");
        Assert.True(Equals(tip, text), $"the trimmed '{text}' has the tooltip '{tip}', not its whole text");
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
