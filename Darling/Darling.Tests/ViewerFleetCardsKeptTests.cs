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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Media;
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13958: a server's card on the Overview is built once. New facts, another order, a search and a theme change reach the card that is there.
/// The shell is built and never shown, and its card list is laid out by itself.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerFleetCardsKeptTests
{
    [Fact]
    public void ACardStaysWithItsServer_ThroughNewFacts_AnotherOrder_AndASearch() => WithShell((shell, list) =>
    {
        shell.ShowOverviewCards([Card(1, "alpha", 11), Card(2, "beta", 12), Card(3, "gamma", 13)]);
        LayOut(list);
        var before = Containers(list);
        var gamma = (Border)VisualTreeHelper.GetChild(before[3], 0);
        Assert.NotNull(gamma.ContextMenu);

        /* gamma goes offline, so it moves to the front of the severity order. */
        var facts = new List<ServerSummaryItem> { Card(1, "alpha", 21), Card(2, "beta", 22), Card(3, "gamma", 23, online: false) };
        shell.ShowOverviewCards(facts);
        LayOut(list);
        Assert.Same(facts[2], list.Items[0]);
        AssertKept(before, list, facts);

        /* The card's menu finds its server through the card it was opened on. */
        Assert.Same(facts[2], gamma.DataContext);

        var search = (TextBox)shell.FindName("OverviewSearchBox");
        search.Text = "gamma";
        LayOut(list);
        Assert.Same(facts[2], Assert.Single(list.Items));
        AssertKept(before, list, [facts[2]]);

        search.Text = "";
        LayOut(list);
        Assert.Equal(3, list.Items.Count);
        Assert.Same(before[3], Containers(list)[3]);
    });

    [Fact]
    public void AFactStampedOnAShownCard_ShowsOnThatCard() => WithShell((shell, list) =>
    {
        var server = new DarlingServer(1, "alpha", "alpha", true, 16);
        var card = Card(1, "alpha", 11);
        var held = new TaskCompletionSource<Action<ServerSummaryItem>>();
        var reads = new FleetOverviewLoad.Reads(
            () => Task.FromResult(DeadlockRateThresholds.Default),
            () => Task.FromResult(BlockingBandThresholds.Default),
            (_, _, _) => Task.FromResult(new FleetOverviewLoad.FleetCards(new Dictionary<int, ServerSummaryItem> { [1] = card }, new HashSet<int>())),
            [new FleetOverviewLoad.ExtrasPart("late", _ => held.Task, _ => { }, "late")],
            (_, _, _) => Task.FromResult(card),
            () => Task.FromResult(new FleetTotals()));

        var load = FleetOverviewLoad.RunAsync([server], reads, false, null, shell.ShowOverviewCards, _ => { });
        StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
        LayOut(list);
        var before = Containers(list);
        Assert.DoesNotContain("4 items", Texts(before[1]));

        held.SetResult(c =>
        {
            c.DatabaseProtectionChipValue = "4 items";
            c.DatabaseProtectionOverdueCount = 4;
        });
        StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
        LayOut(list);

        Assert.True(load.IsCompletedSuccessfully, "the load did not end");
        AssertKept(before, list, [card]);
        Assert.Contains("4 items", Texts(before[1]));
    });

    /// <summary>#14125: the panel's band counts, totals and fleet size are those of one load, also while the next load's totals are still being read.</summary>
    [Fact]
    public void ThePanelKeepsItsLoad_UntilTheNextLoadsTotalsAnswer() => WithShell((shell, list) =>
    {
        ServerSummaryItem[] first = [Card(1, "alpha", 11), Card(2, "beta", 12), Card(3, "gamma", 13)];
        ServerSummaryItem[] second = [Card(1, "alpha", 21, online: false), Card(2, "beta", 22, online: false)];
        Load(shell, first, Task.FromResult<FleetTotals>(new FleetTotals { TotalBlockingEvents = 7, TotalDeadlocks = 5 }));
        AssertPanel(shell, servers: 3, offline: 0, blocking: 7, deadlocks: 5);

        var held = new TaskCompletionSource<FleetTotals>();
        Load(shell, second, held.Task);
        Assert.Equal(second.Select(c => c.ServerId), list.Items.Cast<ServerSummaryItem>().Select(c => c.ServerId).Order());
        Assert.All(list.Items.Cast<ServerSummaryItem>(), c => Assert.Contains(c, second));
        AssertPanel(shell, servers: 3, offline: 0, blocking: 7, deadlocks: 5);

        /* A search answers from the cards that are shown. Without it the panel is the first load's again. */
        var search = (TextBox)shell.FindName("OverviewSearchBox");
        search.Text = "beta";
        AssertPanel(shell, servers: 1, offline: 1, blocking: 0, deadlocks: 0);
        search.Text = "";
        AssertPanel(shell, servers: 3, offline: 0, blocking: 7, deadlocks: 5);

        held.SetResult(new FleetTotals { TotalBlockingEvents = 9, TotalDeadlocks = 8 });
        StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
        AssertPanel(shell, servers: 2, offline: 2, blocking: 9, deadlocks: 8);
    });

    [Fact]
    public void AFailedTotalsRead_ShowsUnavailable_NotTheLoadBefore() => WithShell((shell, _) =>
    {
        Load(shell, [Card(1, "alpha", 11)], Task.FromResult<FleetTotals>(new FleetTotals { TotalBlockingEvents = 7, TotalDeadlocks = 5 }));
        Assert.False(Panel(shell).TotalsUnavailable);

        Load(shell, [Card(1, "alpha", 21, online: false)], Task.FromException<FleetTotals>(new InvalidOperationException("the totals read failed")));

        Assert.True(Panel(shell).TotalsUnavailable);
        Assert.Equal(1, Panel(shell).OfflineCount);
    });

    [Fact]
    public void AThemeChange_ReachesTheCardThatIsShown() => WithShell((shell, list) =>
    {
        var card = Card(1, "alpha", 11);
        shell.ShowOverviewCards([card]);
        LayOut(list);
        var before = Containers(list);
        var border = (Border)VisualTreeHelper.GetChild(before[1], 0);
        var dark = ((SolidColorBrush)border.BorderBrush).Color;

        ThemeManager.Apply("Light");
        LayOut(list);

        AssertKept(before, list, [card]);
        Assert.NotEqual(dark, card.CardBorderBrush.Color);
        Assert.Equal(card.CardBorderBrush.Color, ((SolidColorBrush)border.BorderBrush).Color);
    });

    /// <summary>#14156: two servers with one display name show their addresses on the cards and in the Needs attention rows, also after a refresh,
    /// while a search hides one of them, and when the other one's card could not be read.</summary>
    [Fact]
    public void ServersWithOneName_ShowTheirAddresses_OnTheCardsAndInNeedsAttention() => WithShell((shell, list) =>
    {
        List<DarlingServer> fleet = [new(1, "host-a", "db", true, 16), new(2, "host-b", "db", true, 16), new(3, "host-c", "solo", true, 16)];
        ServerSummaryItem[] Read() => fleet.Select(s =>
        {
            var card = Card(s.ServerId, s.DisplayName, 11, online: false);
            card.ServerName = s.ServerName;
            return card;
        }).ToArray();
        void AssertNames(params string[] names)
        {
            var worst = (ItemsControl)shell.FindName("FleetWorstServersList");
            LayOut(list);
            LayOut(worst);
            string[] known = ["db", "db (host-a)", "db (host-b)", "solo"];
            Assert.Equal(names, Texts(list).Where(t => known.Contains(t)).Order(StringComparer.Ordinal));
            Assert.Equal(names, Texts(worst).Where(t => known.Contains(t)).Order(StringComparer.Ordinal));
        }

        var totals = Task.FromResult(new FleetTotals());
        Load(shell, Read(), totals, fleet);
        AssertNames("db (host-a)", "db (host-b)", "solo");
        Load(shell, Read(), totals, fleet);
        AssertNames("db (host-a)", "db (host-b)", "solo");

        var search = (TextBox)shell.FindName("OverviewSearchBox");
        search.Text = "host-b";
        AssertNames("db (host-b)");
        search.Text = "";

        Load(shell, Read()[1..], totals, fleet);
        AssertNames("db (host-b)", "solo");
    });

    /// <summary>Runs one refresh of the Overview with these cards, as far as <paramref name="totals"/> lets it go. A server of
    /// <paramref name="fleet"/> without a card is one whose read failed.</summary>
    private static void Load(MainWindow shell, ServerSummaryItem[] cards, Task<FleetTotals> totals, List<DarlingServer>? fleet = null)
    {
        var reads = new FleetOverviewLoad.Reads(
            () => Task.FromResult(DeadlockRateThresholds.Default),
            () => Task.FromResult(BlockingBandThresholds.Default),
            (_, _, _) => Task.FromResult(new FleetOverviewLoad.FleetCards(cards.ToDictionary(c => c.ServerId), new HashSet<int>())),
            [],
            (server, _, _) => Task.FromResult(cards.Single(c => c.ServerId == server.ServerId)),
            () => totals);
        var servers = fleet ?? cards.Select(c => new DarlingServer(c.ServerId, c.ServerName, c.DisplayName, true, 16)).ToList();
        _ = FleetOverviewLoad.RunAsync(servers, reads, false, null, shell.ShowOverviewCards, t => shell.ShowOverviewTotals(t, servers.Count));
        StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
    }

    private static FleetRollup Panel(MainWindow shell) =>
        Assert.IsType<FleetRollup>(((FrameworkElement)shell.FindName("FleetRollupContainer")).DataContext);

    private static void AssertPanel(MainWindow shell, int servers, int offline, long blocking, long deadlocks)
    {
        var panel = Panel(shell);
        Assert.Equal((servers, offline, blocking, deadlocks), (panel.TotalServers, panel.OfflineCount, panel.TotalBlockingEvents, panel.TotalDeadlocks));
    }

    private static ServerSummaryItem Card(int id, string name, int cpu, bool online = true) => new()
    {
        ServerId = id,
        ServerName = name,
        DisplayName = name,
        IsOnline = online,
        CpuPercent = cpu,
        OtherProcessCpuPercent = 3,
        MemoryMb = 32768,
        CollectorCount = 40,
        HealthyCollectorCount = 40,
        LastCollectionTime = DateTime.UtcNow.AddMinutes(-1),
    };

    private static void AssertKept(Dictionary<int, ContentPresenter> before, ItemsControl list, IReadOnlyList<ServerSummaryItem> items)
    {
        var now = Containers(list);
        Assert.Equal(items.Select(i => i.ServerId).Order(), now.Keys.Order());
        foreach (var item in items)
        {
            Assert.True(ReferenceEquals(before[item.ServerId], now[item.ServerId]), $"the card of {item.DisplayName} was built again");
            var texts = Texts(now[item.ServerId]);
            Assert.Contains(item.DisplayName, texts);
            Assert.Contains(item.CpuDisplay, texts);
        }
    }

    private static Dictionary<int, ContentPresenter> Containers(ItemsControl list) => list.Items.Cast<ServerSummaryItem>().ToDictionary(
        item => item.ServerId,
        item => Assert.IsType<ContentPresenter>(list.ItemContainerGenerator.ContainerFromItem(item)));

    private static List<string> Texts(DependencyObject card) =>
        ClippedTextProbe.Descendants(card).OfType<TextBlock>().Select(t => t.Text).ToList();

    private static void LayOut(ItemsControl list)
    {
        Dispatcher.CurrentDispatcher.Invoke(static () => { }, DispatcherPriority.DataBind);
        list.Measure(new Size(1000, 900));
        list.Arrange(new Rect(0, 0, 1000, 900));
        list.UpdateLayout();
    }

    /// <summary>Runs <paramref name="body"/> on a shell under the Dark theme. The theme and the time display the shell's constructor sets are put back.</summary>
    private static void WithShell(Action<MainWindow, ItemsControl> body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var dictionaries = app.Resources.MergedDictionaries.ToList();
        var theme = ThemeManager.CurrentTheme;
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        ThemeManager.ThemeUriProvider = name => new Uri($"pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/{name}Theme.xaml");
        try
        {
            ThemeManager.Apply("Dark");
            var shell = new MainWindow();
            var list = (ItemsControl)shell.FindName("OverviewItemsControl");
            body(shell, list);
            StaTestThread.UnloadTree(list);
        }
        finally
        {
            ViewerTimeHelper.CurrentDisplayMode = mode;
            ThemeManager.Apply(theme);
            app.Resources.MergedDictionaries.Clear();
            foreach (var dictionary in dictionaries)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }

            ThemeManager.ThemeUriProvider = ThemeManager.ThemeUri;
        }
    });
}
