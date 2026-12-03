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
/// #10317, the Viewer's side: at the 900x600 minimum, a status message that measures wider than the five parts leave it shows
/// whole, at the bar's own font and one point larger. The parts give way, and the bar stays one line inside the window. The real
/// main window is built on the shared STA thread with the Dark theme. Lite's twin is in OfflineServerStatusTextTests.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerStatusBarFitTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";

    [Theory]
    [InlineData(0.0)]
    [InlineData(1.0)]
    public void AMessageWiderThanThePartsLeave_ShowsWhole_At900x600(double pointsLarger)
    {
        const string message = "srv-prod-east-01 did not load: the store did not answer";
        var (natural, actual, needed, bar, lines, rightEdge, hostWidth) = StaTestThread.Run(() => WithTheme(() =>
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
            var host = new Window { Content = root, Width = 900, Height = 600, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
            StaTestThread.ShowOffScreen(host);
            try
            {
                ClippedTextProbe.Settle(host);
                var status = (TextBlock)w.FindName("StatusText");
                status.Text = message;
                ((TextBlock)w.FindName("SeatText")).Text = "Access: read-only";
                ((TextBlock)w.FindName("CollectorHealthText")).Text = "Collectors: 40 erroring";
                ((TextBlock)w.FindName("DatabaseSizeText")).Text = "Database: 48.2 MB";
                ((TextBlock)w.FindName("CollectionStatusText")).Text = "Collection: 32s ago";
                ((TextBlock)w.FindName("ServerCountText")).Text = "Servers: 4";
                var parts = new[] { "SeatText", "CollectorHealthText", "DatabaseSizeText", "CollectionStatusText", "ServerCountText" }.Select(n => (TextBlock)w.FindName(n)).ToArray();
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
            }
            finally
            {
                host.Close();
            }
        }));

        Assert.True(natural + needed > bar, $"the message ({natural:F0}) and the parts ({needed:F0}) fit the {bar:F0} wide bar side by side, so nothing has to give way");
        Assert.True(natural <= actual + 0.5, $"the message needs {natural:F0} but the status bar gives it {actual:F0} of {bar:F0} at 900x600, so it is cut");
        Assert.True(lines < 1.5, $"the status text is {lines:F1} lines high");
        Assert.True(rightEdge <= hostWidth + 0.5, $"the server count ends at {rightEdge:F0}, past the {hostWidth:F0} wide window");
    }

    private static FormattedText Measure(TextBlock t, string text) =>
        new(text, CultureInfo.CurrentCulture, FlowDirection.LeftToRight, new Typeface(t.FontFamily, t.FontStyle, t.FontWeight, t.FontStretch),
            t.FontSize, Brushes.Black, VisualTreeHelper.GetDpi(t).PixelsPerDip);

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
