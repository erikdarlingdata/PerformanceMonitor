/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Controls.Primitives;
using System.Windows.Media;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8304: the status bar of a server tab whose server is offline. It said "Connected to X - Data loaded" beside "Collectors: N
/// erroring", and with the sidebar open at 900x600 only "Connected to <serv..." of it survived. The tab's wording for an unreachable
/// server says that the server is offline, in the register of the other status texts, is short enough to show whole at 900x600
/// with the sidebar open beside the four counters the bar always carries, and follows the connection check while the tab stays
/// selected: a server that goes down reads Offline on the next check, and one that comes back reads Connected again.
/// </summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class OfflineServerStatusTextTests
{
    [Fact]
    public void AnOfflineServersTab_SaysOffline_AndNotConnected()
    {
        var text = MainWindow.OfflineStatusText("SQL2022");

        Assert.Contains("SQL2022", text, StringComparison.Ordinal);
        Assert.Contains("offline", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Connected", text, StringComparison.Ordinal);
        Assert.DoesNotContain("Data loaded", text, StringComparison.Ordinal);
    }

    [Fact]
    public void AnOfflineServersStatus_ShowsWhole_At900x600_WithTheSidebarOpen()
    {
        var text = MainWindow.OfflineStatusText("SQL2022");
        var (natural, actual, trimming, lines, sidebar) = Run(w =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = text;
            ((TextBlock)w.FindName("CollectorHealthText")).Text = "Collectors: 40 erroring";
            ((TextBlock)w.FindName("DatabaseSizeText")).Text = "Database: 48.2 MB";
            ((TextBlock)w.FindName("CollectionStatusText")).Text = "Collection: 32s ago";
            ((TextBlock)w.FindName("ServerCountText")).Text = "Servers: 4";
            var host = HostOf(w);
            host.Width = 900;
            host.Height = 600;
            StaTestThread.WaitForIdle(host.Dispatcher, StaTestThread.IdleLimit);
            /* 900 wide opens on the rail; the person opens the sidebar. */
            var column = (ColumnDefinition)w.FindName("SidebarColumn");
            if (column.ActualWidth < 100)
            {
                ((Button)w.FindName("SidebarToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                host.UpdateLayout();
            }

            var one = Measure(status, "Xg");
            var full = Measure(status, status.Text);
            return (full.WidthIncludingTrailingWhitespace, status.ActualWidth, status.TextTrimming, status.ActualHeight / one.Height, column.ActualWidth);
        });

        Assert.True(sidebar >= 100, $"the sidebar is {sidebar:F0} wide, not open");
        Assert.True(natural <= actual + 0.5,
            $"\"{text}\" needs {natural:F0} but the status bar gives it {actual:F0} at 900x600 with the sidebar open ({trimming}), so it is cut");
        Assert.True(lines < 1.5, $"the status text is {lines:F1} lines high");
    }

    /// <summary>
    /// #10317: the status shows whole when its text and the four counters measure wider than the bar holds side by side, which is
    /// what a longer server name or larger text does at 900x600 with the sidebar open. The counters give way, and the bar stays one
    /// line inside the window.
    /// </summary>
    [Theory]
    [InlineData("SQL2022-REPORTING-EAST", 0.0)]
    [InlineData("SQL2022-REPORTING-EAST", 1.0)]
    public void AnOfflineServersStatus_ShowsWhole_WhenTheBarCannotHoldEveryPartWhole(string serverName, double pointsLarger)
    {
        var text = MainWindow.OfflineStatusText(serverName);
        var (natural, actual, needed, bar, lines, rightEdge, hostWidth, sidebar) = Run(w =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = text;
            ((TextBlock)w.FindName("CollectorHealthText")).Text = "Collectors: 40 erroring";
            ((TextBlock)w.FindName("DatabaseSizeText")).Text = "Database: 48.2 MB";
            ((TextBlock)w.FindName("CollectionStatusText")).Text = "Collection: 32s ago";
            ((TextBlock)w.FindName("ServerCountText")).Text = "Servers: 4";
            var parts = new[] { "CollectorHealthText", "DatabaseSizeText", "CollectionStatusText", "ServerCountText" }.Select(n => (TextBlock)w.FindName(n)).ToArray();
            foreach (var t in parts.Append(status))
            {
                t.FontSize += pointsLarger * 96.0 / 72.0;
            }

            var host = HostOf(w);
            host.Width = 900;
            host.Height = 600;
            StaTestThread.WaitForIdle(host.Dispatcher, StaTestThread.IdleLimit);
            var column = (ColumnDefinition)w.FindName("SidebarColumn");
            if (column.ActualWidth < 100)
            {
                ((Button)w.FindName("SidebarToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                host.UpdateLayout();
            }

            var row = (FrameworkElement)VisualTreeHelper.GetParent(status);
            var one = Measure(status, "Xg");
            var whole = parts.Sum(t => Measure(t, t.Text).WidthIncludingTrailingWhitespace + t.Margin.Left + t.Margin.Right);
            var servers = parts[^1];
            var right = servers.TransformToAncestor((Visual)host.Content).TransformBounds(new Rect(servers.RenderSize)).Right;
            return (Measure(status, status.Text).WidthIncludingTrailingWhitespace, status.ActualWidth, whole, row.ActualWidth,
                status.ActualHeight / one.Height, right, ((FrameworkElement)host.Content).ActualWidth, column.ActualWidth);
        });

        Assert.True(sidebar >= 100, $"the sidebar is {sidebar:F0} wide, not open");
        Assert.True(natural + needed > bar, $"\"{text}\" ({natural:F0}) and the counters ({needed:F0}) fit the {bar:F0} wide bar side by side, so nothing has to give way");
        Assert.True(natural <= actual + 0.5, $"\"{text}\" needs {natural:F0} but the status bar gives it {actual:F0} of {bar:F0} at 900x600 with the sidebar open, so it is cut");
        Assert.True(lines < 1.5, $"the status text is {lines:F1} lines high");
        Assert.True(rightEdge <= hostWidth + 0.5, $"the server count ends at {rightEdge:F0}, past the {hostWidth:F0} wide window");
    }

    /// <summary>
    /// #10317: with the window's own layout rounding and text formatting, a bar that holds the message and every part whole shows each
    /// of them whole. Layout rounding rounds a desired width to the nearest pixel, so a slot of exactly that width can sit below what
    /// its text needs and draw the text with an ellipsis.
    /// </summary>
    [Fact]
    public void TheMessageAndEveryPart_ShowWhole_WhenTheBarHoldsThemAll()
    {
        var (blocks, needed, bar) = Run(w =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = "Connected to SQL2022";
            FillParts(w);
            var host = HostOf(w);
            host.Width = 1200;
            host.Height = 700;
            ClippedTextProbe.Settle(host);
            var all = new[] { "StatusText" }.Concat(Parts).Select(n => (TextBlock)w.FindName(n)).ToArray();
            var row = (FrameworkElement)VisualTreeHelper.GetParent(status);
            return (all.Select(t => (t.Name, t.Text, Natural: Measure(t, t.Text).WidthIncludingTrailingWhitespace, t.ActualWidth)).ToArray(),
                all.Sum(t => Measure(t, t.Text).WidthIncludingTrailingWhitespace + t.Margin.Left + t.Margin.Right), row.ActualWidth);
        });

        Assert.True(needed + blocks.Length < bar, $"the message and the parts need {needed:F1} of the {bar:F0} wide bar, so they do not all fit whole");
        var trimmed = blocks.Where(b => b.Natural > b.ActualWidth + 0.01).Select(b => $"{b.Name} '{b.Text}' needs {b.Natural:F2} but has {b.ActualWidth:F2}").ToList();
        Assert.True(trimmed.Count == 0, "trimmed although the bar holds every part whole: " + string.Join("; ", trimmed));
    }

    /// <summary>
    /// #10317: the same bar at a display scale other than 1, where a device pixel is a fraction of a unit, so layout rounding and the
    /// window's Display text formatting snap each width to a fraction. The window's content is laid out in a root the test gives that
    /// scale, with the window's own text formatting and layout rounding.
    /// </summary>
    [Theory]
    [InlineData(1.25)]
    [InlineData(1.5)]
    [InlineData(1.75)]
    public void TheMessageAndEveryPart_ShowWhole_WhenTheBarHoldsThemAll_AtAScaleOtherThanOne(double scale)
    {
        var (blocks, needed, bar, dpi) = RunAtScale(scale, 1200, 700, w =>
        {
            ((TextBlock)w.FindName("StatusText")).Text = "Connected to SQL2022";
            FillParts(w);
        }, w =>
        {
            var all = new[] { "StatusText" }.Concat(Parts).Select(n => (TextBlock)w.FindName(n)).ToArray();
            var row = (FrameworkElement)VisualTreeHelper.GetParent(all[0]);
            return (all.Select(t => (t.Name, t.Text, Natural: Measure(t, t.Text).WidthIncludingTrailingWhitespace, t.ActualWidth)).ToArray(),
                all.Sum(t => Measure(t, t.Text).WidthIncludingTrailingWhitespace + t.Margin.Left + t.Margin.Right), row.ActualWidth,
                VisualTreeHelper.GetDpi(all[0]).DpiScaleX);
        });

        var widths = string.Join("; ", blocks.Select(b => $"{b.Name} '{b.Text}' needs {b.Natural:F3}, has {b.ActualWidth:F3}"));
        Assert.True(Math.Abs(dpi - scale) < 1e-6, $"the bar lays out at scale {dpi}, not {scale}");
        Assert.True(needed + blocks.Length < bar, $"the message and the parts need {needed:F1} of the {bar:F0} wide bar, so they do not all fit whole");
        var trimmed = blocks.Where(b => b.Natural > b.ActualWidth + 0.01).ToList();
        Assert.True(trimmed.Count == 0, $"at scale {scale} trimmed although the bar holds every part whole: " + widths);
    }

    /// <summary>
    /// The window built as <see cref="Run"/> builds it, its content laid out in a root of the given size at the given display scale
    /// (<see cref="VisualTreeHelper.SetRootDpi"/>), with the window's text formatting and layout rounding. <paramref name="fill"/> runs
    /// before the layout and <paramref name="read"/> after it.
    /// </summary>
    private static T RunAtScale<T>(double scale, double width, double height, Action<MainWindow> fill, Func<MainWindow, T> read) =>
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var saved = app.Resources.MergedDictionaries.ToList();
            app.Resources.MergedDictionaries.Clear();
            app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") });
            var dir = Path.Combine(Path.GetTempPath(), "OfflineStatusScale_" + Guid.NewGuid().ToString("N")[..8]);
            Directory.CreateDirectory(dir);
            try
            {
                using var paths = new AppPathsScope(dir);
                var w = new MainWindow();
                var content = (UIElement)w.Content;
                w.Content = null;
                var root = new Border { Child = content, Width = width, Height = height, UseLayoutRounding = true };
                TextOptions.SetTextFormattingMode(root, TextFormattingMode.Display);
                VisualTreeHelper.SetRootDpi(root, new DpiScale(scale, scale));
                fill(w);
                root.Measure(new Size(width, height));
                root.Arrange(new Rect(0, 0, width, height));
                root.UpdateLayout();
                return read(w);
            }
            finally
            {
                app.Resources.MergedDictionaries.Clear();
                foreach (var d in saved)
                {
                    app.Resources.MergedDictionaries.Add(d);
                }

                try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
            }
        });

    /// <summary>
    /// #10317: a part's whole text is its tooltip only while the bar trims it, so a bar that holds every part whole opens no tooltip on
    /// them. A tooltip the code sets (the collector health's list of failing collectors) stays whether the part is trimmed or not.
    /// </summary>
    [Fact]
    public void APartsTooltip_IsItsWholeText_OnlyWhileThePartIsTrimmed()
    {
        const string failing = "Failing: query_stats";
        var (wide, narrow) = Run(w =>
        {
            var status = (TextBlock)w.FindName("StatusText");
            status.Text = "Connected to SQL2022";
            FillParts(w);
            /* What the collector health's paint sets while collectors fail. */
            ((TextBlock)w.FindName("CollectorHealthText")).ToolTip = failing;
            var host = HostOf(w);
            host.Width = 1200;
            host.Height = 700;
            ClippedTextProbe.Settle(host);
            var atWide = Tips(w);

            status.Text = MainWindow.OfflineStatusText("SQL2022-REPORTING-EAST-WAREHOUSE-ARCHIVE");
            host.Width = 900;
            host.Height = 600;
            ClippedTextProbe.Settle(host);
            var column = (ColumnDefinition)w.FindName("SidebarColumn");
            if (column.ActualWidth < 100)
            {
                ((Button)w.FindName("SidebarToggleButton")).RaiseEvent(new RoutedEventArgs(ButtonBase.ClickEvent));
                ClippedTextProbe.Settle(host);
            }

            return (atWide, Tips(w));
        });

        foreach (var p in wide)
        {
            Assert.False(p.Trimmed, $"{p.Name} '{p.Text}' is trimmed at 1200 wide, so the wide case is not under test");
            Assert.True(p.Name == "CollectorHealthText" ? Equals(p.ToolTip, failing) : p.ToolTip is null,
                $"{p.Name} '{p.Text}' shows whole and has the tooltip '{p.ToolTip}'");
        }

        Assert.Contains(narrow, x => x.Trimmed && x.Name != "CollectorHealthText");
        foreach (var p in narrow.Where(x => x.Trimmed || x.Name == "CollectorHealthText"))
        {
            var expected = p.Name == "CollectorHealthText" ? failing : p.Text;
            Assert.True(Equals(p.ToolTip, expected), $"{p.Name} '{p.Text}' (trimmed: {p.Trimmed}) has the tooltip '{p.ToolTip}', not '{expected}'");
        }
    }

    private static readonly string[] Parts = { "CollectorHealthText", "DatabaseSizeText", "CollectionStatusText", "ServerCountText" };

    /// <summary>Gives the four counters the texts a running app shows.</summary>
    private static void FillParts(MainWindow w)
    {
        ((TextBlock)w.FindName("CollectorHealthText")).Text = "Collectors: 40 erroring";
        ((TextBlock)w.FindName("DatabaseSizeText")).Text = "Database: 48.2 MB";
        ((TextBlock)w.FindName("CollectionStatusText")).Text = "Collection: 32s ago";
        ((TextBlock)w.FindName("ServerCountText")).Text = "Servers: 4";
    }

    /// <summary>Each counter's text, its tooltip, and whether its text needs more than the width it shows in.</summary>
    private static (string Name, string Text, object? ToolTip, bool Trimmed)[] Tips(MainWindow w) =>
        Parts.Select(n => (TextBlock)w.FindName(n))
            .Select(t => (t.Name, t.Text, (object?)t.ToolTip, Measure(t, t.Text).WidthIncludingTrailingWhitespace > t.ActualWidth + 0.01))
            .ToArray();

    /// <summary>The text in <paramref name="t"/>'s font, in the text formatting mode the window lays it out in.</summary>
    private static FormattedText Measure(TextBlock t, string text) =>
        new(text, CultureInfo.CurrentCulture, FlowDirection.LeftToRight, new Typeface(t.FontFamily, t.FontStyle, t.FontWeight, t.FontStretch),
            t.FontSize, Brushes.Black, new NumberSubstitution(), TextOptions.GetTextFormattingMode(t), VisualTreeHelper.GetDpi(t).PixelsPerDip);

    /// <summary>
    /// The wiring: a server tab is selected, its cached connection status flips, and the connection check the 30-second timer
    /// runs re-words the status bar. The bar follows the check in both directions while the tab stays selected.
    /// </summary>
    [Fact]
    public void TheStatusBar_FollowsTheConnectionCheck_WhileATabStaysSelected()
    {
        var (selected, down, up) = WithHostedTab((w, server, status) =>
        {
            var afterSelect = status.Text;
            var cached = w.ServerManager.GetConnectionStatus(server.Id);
            cached.IsOnline = false;
            RunConnectionCheck(w);
            var afterDown = status.Text;

            cached.IsOnline = true;
            RunConnectionCheck(w);
            return (afterSelect, afterDown, status.Text);
        });

        Assert.Equal("Connected to wiring-test", selected);
        Assert.Equal(MainWindow.OfflineStatusText("wiring-test"), down);
        Assert.Equal("Connected to wiring-test", up);
    }

    /// <summary>
    /// A message another path put on the bar (a failed refresh, the server-removal report, the collecting line) stands through
    /// the connection check while the server's cached status is unchanged, and gives way the moment the status flips.
    /// </summary>
    [Fact]
    public void AnotherMessageOnTheBar_SurvivesTheCheck_UntilTheStatusChanges()
    {
        const string other = "Refresh failed: the store was busy";
        var (kept, flipped) = WithHostedTab((w, server, status) =>
        {
            status.Text = other;
            RunConnectionCheck(w);
            var afterUnchanged = status.Text;

            w.ServerManager.GetConnectionStatus(server.Id).IsOnline = false;
            RunConnectionCheck(w);
            return (afterUnchanged, status.Text);
        });

        Assert.Equal(other, kept);
        Assert.Equal(MainWindow.OfflineStatusText("wiring-test"), flipped);
    }

    /// <summary>The window with one server tab hosted and selected; the server is not registered, so the check raises no notices.</summary>
    private static T WithHostedTab<T>(Func<MainWindow, ServerConnection, TextBlock, T> body)
    {
        var dir = Path.Combine(Path.GetTempPath(), "OfflineStatusWiring_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            return Run(w =>
            {
                var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "wiring-test", DisplayName = "wiring-test", IsEnabled = true };
                var tab = new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null));
                typeof(ServerTab).GetField("_suppressActiveQueriesAutoRefresh", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(tab, true);
                ((UIElement)w.FindName("EmptyStatePanel")).Visibility = Visibility.Collapsed;
                var tabs = (TabControl)w.FindName("ServerTabControl");
                tabs.Visibility = Visibility.Visible;
                var item = new TabItem { Header = "wiring-test", Content = tab };
                tabs.Items.Add(item);
                tabs.SelectedItem = item;
                HostOf(w).UpdateLayout();
                return body(w, server, (TextBlock)w.FindName("StatusText"));
            });
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }

    /// <summary>The connection check the status timer runs.</summary>
    private static void RunConnectionCheck(MainWindow w) => w.RunConnectionCheck();

    /* The window is built the way the chrome tests build it: the app's three paths point at a folder of the test's own, and the
       window's content moves into a host window whose size the test sets, with the window's own text formatting and layout rounding. */
    private static readonly System.Runtime.CompilerServices.ConditionalWeakTable<MainWindow, Window> s_hosts = new();

    private static Window HostOf(MainWindow w) => s_hosts.TryGetValue(w, out var host) ? host : throw new InvalidOperationException("not hosted");

    private static T Run<T>(Func<MainWindow, T> body) =>
        StaTestThread.Run(() =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var saved = app.Resources.MergedDictionaries.ToList();
            app.Resources.MergedDictionaries.Clear();
            app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") });
            var dir = Path.Combine(Path.GetTempPath(), "OfflineStatus_" + Guid.NewGuid().ToString("N")[..8]);
            Directory.CreateDirectory(dir);
            try
            {
                /* The window reads these three paths when it is built; point them at a folder of the test's own, and put them back before the folder is deleted. */
                using var paths = new AppPathsScope(dir);

                var w = new MainWindow();
                var root = (UIElement)w.Content;
                w.Content = null;
                var host = new Window { Content = root, Width = 900, Height = 600, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
                /* The main window sets these on itself, and its content inherits them; the host stands in for the window, so it sets the same. */
                TextOptions.SetTextFormattingMode(host, TextFormattingMode.Display);
                host.UseLayoutRounding = true;
                s_hosts.Add(w, host);
                StaTestThread.ShowOffScreen(host);
                try
                {
                    ClippedTextProbe.Settle(host);
                    return body(w);
                }
                finally
                {
                    host.Close();
                }
            }
            finally
            {
                app.Resources.MergedDictionaries.Clear();
                foreach (var d in saved)
                {
                    app.Resources.MergedDictionaries.Add(d);
                }

                try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
            }
        });
}
