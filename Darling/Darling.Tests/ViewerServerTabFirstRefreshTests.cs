/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10103: the first refresh of a server tab read the inner tab strip's selection before the strip had one (a TabControl reports -1 until
/// its template is applied) and indexed the strip's items with it, so the refresh threw "index ('-1') must be a non-negative value" and the
/// shell reported the failure under the tab header's type name. The strip now selects its landing tab when the tab is built, the lookup of
/// a tab's header never indexes past the strip, a failure that escapes a server tab's refresh is reported under the server's display name,
/// a client fault's log line names the method that threw it, and the Overview's lanes say they did not load when the refresh failed before
/// they read. The store here accepts a connection and closes it, so every read fails at once, or a scratch store for the refresh that must succeed.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerServerTabFirstRefreshTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";

    private static readonly BindingFlags Instance = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;

    private static readonly string[] LaneNames = ["SQL CPU", "Wait Stats", "Blocking", "Buffer Pool", "I/O Latency"];

    /// <summary>
    /// The settings the first refresh depends on, every pair: SQL Server or PostgreSQL tab, the inner strip's template applied (the tab is
    /// shown) or not (the tab was never laid out), and the tab's first refresh or a later one. Each reads the landing tab and raises nothing.
    /// </summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    public void TheRefresh_ReadsTheLandingTab_ForEveryEngine_TemplateState_AndWhichRefreshItIs(bool postgres, bool templateApplied, bool laterRefresh)
    {
        var reached = new List<int>();
        var selectedBefore = int.MinValue;
        Exception? escaped = null;
        RunThemed(async () =>
        {
            var tab = NewTab(postgres, "landing");
            tab.LoadStartHook = (index, _) =>
            {
                reached.Add(index);
                return Task.CompletedTask;
            };
            Window? window = null;
            if (templateApplied)
            {
                window = new Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
            }

            try
            {
                selectedBefore = StripOf(tab).SelectedIndex;
                try
                {
                    await tab.RefreshActiveInnerTabAsync();
                    if (laterRefresh)
                    {
                        await tab.RefreshActiveInnerTabAsync();
                    }
                }
                catch (Exception ex)
                {
                    escaped = ex;
                }
            }
            finally
            {
                window?.Close();
            }
        });

        var landing = postgres ? ViewerPostgresTabs.FirstInnerTabIndex : ViewerServerTab.OverviewInnerTabIndex;
        Assert.True(escaped is null, "the refresh raised: " + escaped);
        Assert.Equal(landing, selectedBefore);
        Assert.Equal(laterRefresh ? new[] { landing, landing } : new[] { landing }, reached.ToArray());
    }

    /// <summary>
    /// A strip with no selection (the state a tab was in before it had one) refreshes without raising: its header lookup stays inside the
    /// strip, and the load falls to the engine's landing read as it does for any index no tab owns.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStripWithNoSelection_RefreshesWithoutRaising(bool postgres)
    {
        var reached = new List<int>();
        Exception? escaped = null;
        RunThemed(async () =>
        {
            var tab = NewTab(postgres, "unselected");
            StripOf(tab).SelectedIndex = -1;
            tab.LoadStartHook = (index, _) =>
            {
                reached.Add(index);
                return Task.CompletedTask;
            };
            try
            {
                await tab.RefreshActiveInnerTabAsync();
            }
            catch (Exception ex)
            {
                escaped = ex;
            }
        });

        Assert.True(escaped is null, "the refresh raised: " + escaped);
        Assert.Equal(new[] { -1 }, reached.ToArray());
    }

    /// <summary>#13074: the metric box's first selection, raised while the tab is built, starts no chart update. A change the user makes draws the chart.</summary>
    [Fact]
    public void TheWaitStatsMetricBox_StartsAChartUpdate_OnlyOnceTheChartExists()
    {
        int runsWhenBuilt = -1, runsWhenChanged = -1;
        var redrawn = false;
        RunThemed(() =>
        {
            var tab = NewTab(postgres: false, "metric-box");
            var chart = (ScottPlot.WPF.WpfPlot)tab.FindName("WaitStatsChart");
            var runs = typeof(ViewerServerTab).GetField("_waitStatsPickerGen", Instance)!;
            runsWhenBuilt = (int)runs.GetValue(tab)!;
            var plotWhenBuilt = chart.Plot;
            ((ComboBox)tab.FindName("WaitStatsMetricCombo")).SelectedIndex = 1;
            runsWhenChanged = (int)runs.GetValue(tab)!;
            redrawn = !ReferenceEquals(plotWhenBuilt, chart.Plot) && chart.Plot.GetPlottables().Any();
            return Task.CompletedTask;
        });

        Assert.Equal((0, 1), (runsWhenBuilt, runsWhenChanged));
        /* An update starts the chart over on a new plot. */
        Assert.True(redrawn, "the change did not draw the chart");
    }

    /// <summary>The first refresh of a tab never laid out reads the store and stamps "refreshed" in the status line.</summary>
    [Fact]
    public async Task TheFirstRefresh_OfATabNeverLaidOut_ReadsTheStore_AndStampsRefreshed()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await QueryGridSeed.OpenScratchAsync(ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, 7103, "first-refresh-host", ct);
        }

        await using var service = new ViewerDataService(scratch.ConnectionString);
        var statuses = new List<string>();
        var selectedBefore = int.MinValue;
        RunThemed(async () =>
        {
            var tab = new ViewerServerTab(service, new DarlingServer(7103, "first-refresh-host", "first-refresh-alias", true, null))
            {
                SlowLoadSink = _ => { },
            };
            tab.StatusChanged += statuses.Add;
            selectedBefore = StripOf(tab).SelectedIndex;
            await tab.RefreshActiveInnerTabAsync();
        });

        Assert.Equal(ViewerServerTab.OverviewInnerTabIndex, selectedBefore);
        Assert.True(statuses.Count > 0 && statuses[^1].StartsWith("first-refresh-alias: refreshed ", StringComparison.Ordinal), string.Join(" / ", statuses));
    }

    /// <summary>
    /// A failure that escapes a server tab's refresh reaches the shell, which reports it under the server's display name: the status bar says
    /// "&lt;display name&gt; did not load", never the tab header's type name. The real main window is built on the shared STA thread, a server
    /// tab whose header is a panel (as the window builds it) is selected with no store, then the store arrives and the window's refresh runs
    /// the tab's refresh, which raises a client fault.
    /// </summary>
    [Fact]
    public void AFailureEscapingAServerTabsRefresh_IsReportedUnderTheServersDisplayName_NeverATypeName()
    {
        var status = "";
        RunThemed(async () =>
        {
            var w = Shell();
            var host = Host(w, 1000, 700);
            try
            {
                var tabs = (TabControl)w.FindName("MainTabs");
                var text = (TextBlock)w.FindName("StatusText");
                ((UIElement)w.FindName("EmptyStatePanel")).Visibility = Visibility.Collapsed;
                tabs.Visibility = Visibility.Visible;

                var serverTab = NewTab(false, "escaping-alias");
                serverTab.RefreshStartHook = () => throw new InvalidOperationException("client fault");
                var item = new TabItem { Header = new StackPanel(), Content = serverTab };
                tabs.Items.Add(item);
                tabs.SelectedItem = item;
                ClippedTextProbe.Settle(host);

                typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, new ViewerDataService(ClosingStore));
                await (Task)typeof(MainWindow).GetMethod("RefreshVisibleAsync", Instance)!.Invoke(w, null)!;
                ClippedTextProbe.Settle(host);

                status = text.Text;
            }
            finally
            {
                host.Close();
            }
        });

        Assert.Contains("escaping-alias", status);
        Assert.Contains("did not load", status);
        Assert.DoesNotContain("Exception", status);
        Assert.DoesNotContain("client fault", status);
    }

    /// <summary>#13806: a range is applied to all tabs while a tab with a comparison is hidden. The tab shows its comparison as loading the moment
    /// it is selected. The window has no store, so no load of its own can do that.</summary>
    [Fact]
    public void ATabShownAfterARangeWasAppliedToAll_DoesNotShowTheOldComparison() => RunThemed(async () =>
    {
        var w = Shell();
        var tab = NewTab(false, "applied-alias");
        ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.QueriesInnerTabIndex;
        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 3;
        tab.SetCompareSelectionWithoutReload(1);
        tab.BeginPickedComparison();
        var panel = (ComparisonPanel)typeof(ViewerServerTab).GetMethod("PanelOf", Instance)!.Invoke(tab, [tab.FindName("QueryStatsComparisonGrid")])!;
        panel.UpdateData(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }, "banner");
        Assert.False(panel.IsWaiting);

        var tabs = (TabControl)w.FindName("MainTabs");
        var item = new TabItem { Header = new StackPanel(), Content = tab };
        tabs.Items.Add(item);
        tab.ApplyExternalTimeRange(TimeRangePresets.Find("1w")!);
        Assert.False(panel.IsWaiting);

        tabs.SelectedItem = item;
        await Task.Yield();
        Assert.True(panel.IsWaiting);
    });

    /// <summary>#13885: the same for a grid. Selecting the tab again after that changes nothing, because the range is the same.</summary>
    [Fact]
    public void ATabShownAfterARangeWasAppliedToAll_SaysLoadingInPlaceOfItsRows() => RunThemed(async () =>
    {
        var w = Shell();
        var tab = NewTab(false, "applied-grid-alias");
        ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.QueriesInnerTabIndex;
        tab.ShowPickedChoice();
        var grid = (DataGrid)tab.FindName("QueryStatsGrid");
        grid.ItemsSource = new[] { "row" };
        tab.ShowPickedChoice();

        var tabs = (TabControl)w.FindName("MainTabs");
        var item = new TabItem { Header = new StackPanel(), Content = tab };
        tabs.Items.Add(item);
        tab.ApplyExternalTimeRange(TimeRangePresets.Find("1w")!);
        Assert.Single(grid.Items);

        tabs.SelectedItem = item;
        await Task.Yield();
        Assert.True(EmptyState.IsShowingLoading(grid));
        Assert.Empty(grid.Items);

        grid.ItemsSource = new[] { "newer row" };
        tab.ShowPickedChoice();
        Assert.Single(grid.Items);
    });

    /// <summary>A server list reload with no sidebar row (the search matches none) loads the FinOps or Recommendations tab on screen when its server is gone
    /// (#13688), and starts nothing when that server is still listed. The test holds the fleet lane, so a load asked for is one more pass of it.</summary>
    [Theory]
    [InlineData(true, 2, false)]
    [InlineData(false, 1, false)]
    [InlineData(true, 2, true)]
    [InlineData(false, 1, true)]
    public async Task AServerListReload_WithNoSidebarRow_LoadsTheTabOnlyWhenItsServerIsGone(bool gone, int passesExpected, bool recommendations)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await QueryGridSeed.OpenScratchAsync(ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, 7105, "reload-left-host", ct);
            if (!gone)
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, 7104, "reload-gone-host", ct);
            }
        }

        await using var service = new ViewerDataService(scratch.ConnectionString);
        var passes = 0;
        var picked = 0;
        RunThemed(async () =>
        {
            var w = Shell();
            var finOps = (FinOpsTab)w.FindName("FinOpsContent");
            finOps.Initialize(service, null);
            List<DarlingServer> servers = [new DarlingServer(7104, "reload-gone-host", "gone", true, 16), new DarlingServer(7105, "reload-left-host", "left", true, 16)];
            var picker = recommendations ? (ComboBox)w.FindName("RecommendationsServerSelector") : (ComboBox)finOps.FindName("ServerSelector");
            var cards = (ItemsControl)w.FindName("RecommendationsSectionsList");
            string[] old = ["a card of the server before"];
            if (recommendations)
            {
                picker.ItemsSource = servers;
                picker.SelectedItem = servers[0];
                cards.ItemsSource = old;
            }
            else
            {
                finOps.SetServers(servers, 7104, keepSelection: false);
            }

            ((TabControl)w.FindName("MainTabs")).SelectedItem = w.FindName(recommendations ? "RecommendationsTab" : "FinOpsTab");
            Field<FleetView>(w, "_fleet").SetSearch("matches no server");
            typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, service);

            var held = new TaskCompletionSource();
            var lane = Field<ViewerRefreshLanes>(w, "_refreshLanes").RunLaneAsync(() => false, () =>
            {
                passes++;
                return held.Task;
            });
            await (Task)typeof(MainWindow).GetMethod("LoadServersAsync", Instance)!.Invoke(w, [true])!;
            held.SetResult();
            await lane;
            picked = ((DarlingServer)picker.SelectedItem).ServerId;
            if (recommendations)
            {
                Assert.Equal(gone ? null : old, cards.ItemsSource);
            }
        });

        Assert.Equal((gone ? 7105 : 7104, passesExpected), (picked, passes));
    }

    /// <summary>#13676: another server is picked while the shell re-reads the server list for the FinOps tab. No load runs yet, so that server is read once.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void APickDuringTheServerListRead_ReadsThatServerOnce(bool bySidebar)
    {
        RunThemed(async () =>
        {
            /* A list read that fails keeps the picker. */
            using var store = new HeldStore { Failing = ViewerDataService.ServersSql };
            var service = new ViewerDataService(store.ConnectionString);
            var w = Shell();
            var finOps = (FinOpsTab)w.FindName("FinOpsContent");
            finOps.Initialize(service, null);
            finOps.SetServers([new DarlingServer(7106, "left", "left", true, 16), new DarlingServer(7107, "picked", "picked", true, 16)], 7106, keepSelection: false);
            ((TabControl)finOps.FindName("FinOpsSubTabControl")).SelectedIndex = 8;
            ((TabControl)w.FindName("MainTabs")).SelectedItem = w.FindName("FinOpsTab");
            typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, service);
            var status = new List<string>();
            var said = new TaskCompletionSource();
            finOps.StatusChanged += line =>
            {
                status.Add(line);
                said.TrySetResult();
            };
            Task Refresh() => (Task)typeof(MainWindow).GetMethod("RefreshVisibleAsync", Instance)!.Invoke(w, null)!;

            var held = store.Hold();
            var lane = Refresh();
            await held.Reached;
            if (bySidebar)
            {
                finOps.SelectServer(7107);
                await Refresh();
            }
            else
            {
                var picker = (ComboBox)finOps.FindName("ServerSelector");
                picker.SelectedItem = picker.Items[1];
            }

            store.LetThrough();
            held.Open();
            await lane;
            await said.Task;
            var running = typeof(FinOpsTab).GetField("_refreshInFlight", Instance)!;
            while ((bool)running.GetValue(finOps)!)
            {
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
            }

            Assert.StartsWith("picked: refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    /// <summary>#13891: hiding the window, as minimize to tray does, stops the page's load, and the window's return loads the page once without
    /// being asked. A return with nothing stopped loads nothing, and a tab switch during a load still loads once.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AWindowBackFromTheTray_LoadsAStoppedPageOnce(bool finOpsPage)
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            /* A list read that fails keeps the picker. The page's own read waits at the gate, not the shell's reads before it. */
            using var store = new HeldStore { Failing = ViewerDataService.ServersSql, Holding = ViewerDataService.ApplicationConnectionsSql };
            var service = new ViewerDataService(store.ConnectionString);
            var w = Shell();
            var host = Host(w, 1000, 700);
            try
            {
                var tabs = (TabControl)w.FindName("MainTabs");
                ((UIElement)w.FindName("EmptyStatePanel")).Visibility = Visibility.Collapsed;
                tabs.Visibility = Visibility.Visible;
                var other = new TabItem { Header = "other", Content = new Grid() };
                tabs.Items.Add(other);
                tabs.SelectedItem = other;
                typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, service);

                object page;
                Func<int> loads;
                Action hold;
                Func<Task> reached;
                Action release;
                if (finOpsPage)
                {
                    var finOps = (FinOpsTab)w.FindName("FinOpsContent");
                    finOps.Initialize(service, null);
                    finOps.SetServers([s_left, s_picked], s_left.ServerId, keepSelection: false);
                    ((TabControl)finOps.FindName("FinOpsSubTabControl")).SelectedIndex = 8;
                    tabs.SelectedItem = w.FindName("FinOpsTab");
                    HeldStoreGate? gate = null;
                    page = finOps;
                    loads = () => finOps.RefreshesBegun;
                    hold = () => gate = store.Hold();
                    reached = () => gate!.Reached;
                    release = store.LetThrough;
                }
                else
                {
                    var serverTab = (ViewerServerTab)typeof(MainWindow).GetMethod("OpenServerTab", Instance)!.Invoke(w, [s_left])!;
                    ((TabControl)serverTab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.CpuInnerTabIndex;
                    var begun = 0;
                    TaskCompletionSource? started = null;
                    serverTab.LoadStartHook = async (_, token) =>
                    {
                        begun++;
                        if (started is { } held)
                        {
                            held.TrySetResult();
                            await Task.Delay(System.Threading.Timeout.Infinite, token);
                        }
                    };
                    page = serverTab;
                    loads = () => begun;
                    hold = () => started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    reached = () => started!.Task;
                    release = () => started = null;
                }

                Task Idle() => IdleAsync(w, page);

                await Within(Idle());
                var before = loads();
                hold();
                var stopped = Refresh(w);
                await Within(reached());
                host.Hide();
                await Within(stopped);
                await Within(Idle());
                release();
                Assert.Equal(before + 1, loads());

                StaTestThread.ShowOffScreen(host);
                await Within(Idle());
                Assert.Equal(before + 2, loads());

                host.Hide();
                await Within(Idle());
                StaTestThread.ShowOffScreen(host);
                await Within(Idle());
                Assert.Equal(before + 2, loads());

                hold();
                stopped = Refresh(w);
                await Within(reached());
                var shown = tabs.SelectedItem;
                tabs.SelectedItem = other;
                await Within(stopped);
                await Within(Idle());
                release();
                tabs.SelectedItem = shown;
                await Within(Idle());
                Assert.Equal(before + 4, loads());
            }
            finally
            {
                store.LetThrough();
                host.Close();
            }
        });
    }

    /// <summary>#13891: the window goes to the tray while the page on screen still waits for its load: FinOps for the server list, a server tab for the
    /// shell's refresh of the tab before it. The load starts on the window's return, and not before.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AWindowHiddenBeforeThePagesLoad_LoadsItOnTheReturn(bool finOpsPage)
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            /* The list read waits at the gate, then fails, which keeps the picker. */
            using var store = new HeldStore { Failing = ViewerDataService.ServersSql, Holding = ViewerDataService.ServersSql };
            var service = new ViewerDataService(store.ConnectionString);
            var w = Shell();
            var host = Host(w, 1000, 700);
            try
            {
                var tabs = (TabControl)w.FindName("MainTabs");
                ((UIElement)w.FindName("EmptyStatePanel")).Visibility = Visibility.Collapsed;
                tabs.Visibility = Visibility.Visible;
                var other = new TabItem { Header = "other", Content = new Grid() };
                tabs.Items.Add(other);
                tabs.SelectedItem = other;
                typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, service);

                object page;
                Func<int> loads;
                Action release;
                if (finOpsPage)
                {
                    var finOps = (FinOpsTab)w.FindName("FinOpsContent");
                    finOps.Initialize(service, null);
                    finOps.SetServers([s_left, s_picked], s_left.ServerId, keepSelection: false);
                    ((TabControl)finOps.FindName("FinOpsSubTabControl")).SelectedIndex = 8;
                    page = finOps;
                    loads = () => finOps.RefreshesBegun;
                    var gate = store.Hold();
                    tabs.SelectedItem = w.FindName("FinOpsTab");
                    await Within(gate.Reached);
                    release = () =>
                    {
                        store.LetThrough();
                        gate.Open();
                    };
                }
                else
                {
                    ViewerServerTab Open(DarlingServer server) => (ViewerServerTab)typeof(MainWindow).GetMethod("OpenServerTab", Instance)!.Invoke(w, [server])!;
                    var first = Open(s_left);
                    var firstItem = tabs.SelectedItem;
                    var second = Open(s_picked);
                    var secondItem = tabs.SelectedItem;
                    await Within(IdleAsync(w, second));
                    tabs.SelectedItem = other;
                    await Within(IdleAsync(w, second));

                    var begun = 0;
                    second.LoadStartHook = (_, _) =>
                    {
                        begun++;
                        return Task.CompletedTask;
                    };
                    var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    first.RefreshStartHook = () =>
                    {
                        reached.TrySetResult();
                        return open.Task;
                    };
                    page = second;
                    loads = () => begun;
                    release = () => open.TrySetResult();
                    tabs.SelectedItem = firstItem;
                    await Within(reached.Task);
                    tabs.SelectedItem = secondItem;
                }

                /* The page is on screen after a layout pass, and only then can the reader hide it. */
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.ContextIdle);
                Assert.True(((UIElement)page).IsVisible);
                var before = loads();
                host.Hide();
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.ContextIdle);
                release();
                await Within(IdleAsync(w, page));
                Assert.Equal(before, loads());

                StaTestThread.ShowOffScreen(host);
                await Within(IdleAsync(w, page));
                Assert.Equal(before + 1, loads());
            }
            finally
            {
                store.LetThrough();
                host.Close();
            }
        });
    }

    /// <summary>Ends when neither the shell nor the page has a load running or asked for.</summary>
    private static async Task IdleAsync(MainWindow w, object page)
    {
        var lanes = Field<object>(w, "_refreshLanes");
        bool Busy(string lane)
        {
            var guard = lanes.GetType().GetField(lane, Instance)!.GetValue(lanes)!;
            return (bool)guard.GetType().GetField("_inFlight")!.GetValue(guard)!;
        }

        var running = page.GetType().GetField("_refreshInFlight", Instance);
        do
        {
            await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.ContextIdle);
        }
        while (Busy("_fleet") || Busy("_server") || running?.GetValue(page) is true);
    }

    /// <summary>#13688: a pick during any read of the Recommendations tab ends that read and starts the picked server's load, whichever control
    /// picked. From the pick on the tab says that it is loading, and the ended read says nothing, also when the driver reports a lost connection.</summary>
    [Theory]
    [InlineData(false, 0, false)]
    [InlineData(true, 0, false)]
    [InlineData(false, 1, false)]
    [InlineData(false, 2, true)]
    [InlineData(false, 3, false)]
    [InlineData(false, 4, true)]
    public void APickDuringARecommendationsRead_StartsThePickedServersLoad(bool bySidebar, int readsBefore, bool lostConnection)
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore { HangsUpOnCancel = lostConnection };
            var w = RecommendationsShell(store);
            var oneLoad = await OneLoad(w, store);
            var status = (TextBlock)w.FindName("StatusText");
            var note = (TextBlock)w.FindName("RecommendationsStatusText");
            var cards = (ItemsControl)w.FindName("RecommendationsSectionsList");

            var held = store.Hold();
            var lane = Refresh(w);
            await Within(held.Reached);
            for (var read = 0; read < readsBefore; read++)
            {
                var following = store.Hold();
                held.Open();
                await Within(following.Reached);
                held = following;
            }

            note.Text = "of the server before";
            cards.ItemsSource = new[] { "a card of the server before" };
            var before = store.Statements;
            var next = store.Hold();
            if (bySidebar)
            {
                typeof(MainWindow).GetMethod("SyncAggregateServerSelectors", Instance)!.Invoke(w, [s_picked]);
                await Refresh(w);
            }
            else
            {
                ((ComboBox)w.FindName("RecommendationsServerSelector")).SelectedItem = s_picked;
            }

            var atThePick = (note.Text, cards.ItemsSource, status.Text, ((UIElement)w.FindName("RecommendationsLoadingText")).Visibility);
            await Within(next.Reached);
            Assert.Equal(("", null, "", Visibility.Visible), atThePick);
            Assert.Equal("", status.Text);
            store.LetThrough();
            next.Open();
            await Within(lane);

            Assert.StartsWith("picked: refreshed", status.Text, StringComparison.Ordinal);
            Assert.Equal(before + oneLoad, store.Statements);
            Assert.Equal(Visibility.Collapsed, ((UIElement)w.FindName("RecommendationsLoadingText")).Visibility);
        });
    }

    /// <summary>#13688: ten picks while the first read is out leave one load, the last one, and a refresh of the same server cancels nothing.</summary>
    [Fact]
    public void FastRecommendationsPicks_LeaveOneLoad()
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var w = RecommendationsShell(store);
            var oneLoad = await OneLoad(w, store);
            var picker = (ComboBox)w.FindName("RecommendationsServerSelector");

            var held = store.Hold();
            var lane = Refresh(w);
            await Within(held.Reached);
            store.LetThrough();
            var before = store.Statements;
            for (var pick = 1; pick <= 10; pick++)
            {
                picker.SelectedItem = pick % 2 == 0 ? s_left : s_picked;
            }

            await Within(lane);
            Assert.Equal(before + oneLoad, store.Statements);
            Assert.StartsWith("left: refreshed", ((TextBlock)w.FindName("StatusText")).Text, StringComparison.Ordinal);

            before = store.Statements;
            held = store.Hold();
            lane = Refresh(w);
            await Within(held.Reached);
            await Refresh(w);
            store.LetThrough();
            held.Open();
            await Within(lane);
            Assert.Equal(before + 2 * oneLoad, store.Statements);
        });
    }

    /// <summary>#13688: "Generate now" that did not complete says so beside the buttons after the tab's reload, together with the status
    /// the reload writes there (#13998).</summary>
    [Fact]
    public void AGenerateNow_ThatDidNotComplete_KeepsItsNoteAfterTheReload()
    {
        RunThemed(async () =>
        {
            using var store = new HeldStore { CommandResult = (ViewerDataService.StatusFailed, "held result") };
            var w = RecommendationsShell(store);
            var offline = new DarlingServer(7110, "offline", "offline", true, 16) { IsOnline = false };
            var picker = (ComboBox)w.FindName("RecommendationsServerSelector");
            picker.ItemsSource = new List<DarlingServer> { offline };
            picker.SelectedItem = offline;
            var button = (Button)w.FindName("RecommendationsGenerateButton");
            typeof(MainWindow).GetMethod("RecommendationsGenerateNow_Click", Instance)!.Invoke(w, [button, new RoutedEventArgs()]);
            while (!button.IsEnabled)
            {
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
            }

            Assert.StartsWith("offline: refreshed", ((TextBlock)w.FindName("StatusText")).Text, StringComparison.Ordinal);
            var status = ((TextBlock)w.FindName("RecommendationsStatusText")).Text;
            Assert.Contains("held result", status, StringComparison.Ordinal);
            Assert.EndsWith(FleetRollup.OfflineNote, status, StringComparison.Ordinal);
        });
    }

    /// <summary>#13688: a failed read of the server's clock does not leave the Recommendations tab saying that it is loading.</summary>
    [Fact]
    public void AFailedClockRead_DoesNotLeaveTheRecommendationsTabLoading()
    {
        RunThemed(async () =>
        {
            using var store = new HeldStore { Failing = "utc_offset_minutes IS NOT NULL" };
            var w = RecommendationsShell(store);
            await Within(Refresh(w));

            Assert.Equal(Visibility.Collapsed, ((UIElement)w.FindName("RecommendationsLoadingText")).Visibility);
            Assert.StartsWith("left: refreshed", ((TextBlock)w.FindName("StatusText")).Text, StringComparison.Ordinal);
        });
    }

    /// <summary>#13998: a failed read of the cards does not leave the tab saying that it is loading.</summary>
    [Fact]
    public void AFailedFindingsRead_DoesNotLeaveTheRecommendationsTabLoading()
    {
        RunThemed(async () =>
        {
            using var store = new HeldStore { Failing = "analysis_findings" };
            var w = RecommendationsShell(store);
            await Within(Refresh(w));

            Assert.Equal(Visibility.Collapsed, ((UIElement)w.FindName("RecommendationsLoadingText")).Visibility);
            Assert.Equal(Visibility.Visible, ((UIElement)w.FindName("RecommendationsInsufficientText")).Visibility);
        });
    }

    /// <summary>#13998: a failed read of the cards after "Generate now" is reported as the read's failure, and the analysis keeps its own result.</summary>
    [Theory]
    [InlineData(ViewerDataService.StatusSucceeded)]
    [InlineData(ViewerDataService.StatusFailed)]
    public void AGenerateNow_WhoseReloadFails_KeepsTheResultOfTheAnalysis(string status)
    {
        RunThemed(async () =>
        {
            using var store = new HeldStore { Failing = "analysis_findings", CommandResult = (status, "held result") };
            var w = RecommendationsShell(store);
            await GenerateNow(w);

            var note = ((TextBlock)w.FindName("RecommendationsStatusText")).Text;
            Assert.DoesNotContain("held read refused", note, StringComparison.Ordinal);
            Assert.Equal(status == ViewerDataService.StatusFailed, note.Contains("held result", StringComparison.Ordinal));
            Assert.NotEqual(string.Empty, ((TextBlock)w.FindName("StatusText")).Text);
            Assert.Equal(Visibility.Visible, ((UIElement)w.FindName("RecommendationsInsufficientText")).Visibility);
        });
    }

    /// <summary>#13998: a refresh that fails after a newer load has drawn the page does not report its failure over the newer answer.</summary>
    [Fact]
    public void AnOlderRefresh_ThatFailsAfterANewerLoad_KeepsTheNewerStatus()
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore { Failing = "analysis_findings", CommandResult = (ViewerDataService.StatusSucceeded, "held result") };
            var w = RecommendationsShell(store);
            var held = store.Hold();
            var older = Refresh(w);
            await Within(held.Reached);
            store.Failing = null;
            store.LetThrough();
            await GenerateNow(w);
            var status = (TextBlock)w.FindName("StatusText");
            Assert.StartsWith("left: refreshed", status.Text, StringComparison.Ordinal);

            held.Open();
            await Within(older);
            Assert.StartsWith("left: refreshed", status.Text, StringComparison.Ordinal);
        });
    }

    private static async Task GenerateNow(MainWindow w)
    {
        var button = (Button)w.FindName("RecommendationsGenerateButton");
        typeof(MainWindow).GetMethod("RecommendationsGenerateNow_Click", Instance)!.Invoke(w, [button, new RoutedEventArgs()]);
        while (!button.IsEnabled)
        {
            await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
        }
    }

    /// <summary>#13998: leaving the Recommendations page, for the tray or for another tab, ends its running read. The return loads the page again
    /// and then shows the note of a "Generate now" that ended meanwhile, unless another server is picked.</summary>
    [Fact]
    public void LeavingTheRecommendationsPage_StopsItsRead_AndTheReturnLoadsIt()
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            /* Only the page's own read waits at the gate, not the status bar's reads after a tab switch. */
            using var store = new HeldStore { Holding = "analysis_findings", CommandResult = (ViewerDataService.StatusFailed, "held result") };
            var w = RecommendationsShell(store);
            var host = Host(w, 1000, 700);
            try
            {
                var tabs = (TabControl)w.FindName("MainTabs");
                ((UIElement)w.FindName("EmptyStatePanel")).Visibility = Visibility.Collapsed;
                tabs.Visibility = Visibility.Visible;
                var other = new TabItem { Header = "other", Content = new Grid() };
                tabs.Items.Add(other);
                var loading = (UIElement)w.FindName("RecommendationsLoadingText");
                await Within(IdleAsync(w, w));
                var oneLoad = await OneLoad(w, store);

                var held = store.Hold();
                var lane = Refresh(w);
                await Within(held.Reached);
                host.Hide();
                await Within(lane);
                store.LetThrough();
                var before = store.Statements;

                StaTestThread.ShowOffScreen(host);
                await Within(IdleAsync(w, w));
                Assert.Equal(before + oneLoad, store.Statements);
                Assert.Equal(Visibility.Collapsed, loading.Visibility);

                held = store.Hold();
                lane = Refresh(w);
                await Within(held.Reached);
                tabs.SelectedItem = other;
                await Within(lane);
                store.LetThrough();
                tabs.SelectedItem = w.FindName("RecommendationsTab");
                await Within(IdleAsync(w, w));
                Assert.Equal(Visibility.Collapsed, loading.Visibility);

                var button = (Button)w.FindName("RecommendationsGenerateButton");
                foreach (var pickAnother in new[] { false, true })
                {
                    host.Hide();
                    await Within(IdleAsync(w, w));
                    typeof(MainWindow).GetMethod("RecommendationsGenerateNow_Click", Instance)!.Invoke(w, [button, new RoutedEventArgs()]);
                    while (!button.IsEnabled)
                    {
                        await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
                    }

                    if (pickAnother)
                    {
                        typeof(MainWindow).GetMethod("SyncAggregateServerSelectors", Instance)!.Invoke(w, [s_picked]);
                    }

                    StaTestThread.ShowOffScreen(host);
                    await Within(IdleAsync(w, w));
                    Assert.Equal(!pickAnother, ((TextBlock)w.FindName("RecommendationsStatusText")).Text.Contains("held result", StringComparison.Ordinal));
                }
            }
            finally
            {
                store.LetThrough();
                host.Close();
            }
        });
    }

    /// <summary>#13688: "Generate now" that fails after another server was picked writes nothing on that server's page, whether the request itself
    /// failed or the pass did.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AGenerateNow_ThatEndsAfterAnotherPick_WritesNothing(bool passFailed)
    {
        RunThemed(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore
            {
                Failing = passFailed ? null : ViewerDataService.CommandPollSql,
                CommandResult = (ViewerDataService.StatusFailed, "held result"),
            };
            var w = RecommendationsShell(store);
            var note = (TextBlock)w.FindName("RecommendationsStatusText");
            var button = (Button)w.FindName("RecommendationsGenerateButton");

            var held = store.Hold();
            typeof(MainWindow).GetMethod("RecommendationsGenerateNow_Click", Instance)!.Invoke(w, [button, new RoutedEventArgs()]);
            await Within(held.Reached);
            store.LetThrough();
            typeof(MainWindow).GetMethod("SyncAggregateServerSelectors", Instance)!.Invoke(w, [s_picked]);
            await Within(Refresh(w));
            var (shown, before) = (note.Text, store.Statements);

            held.Open();
            while (!button.IsEnabled)
            {
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
            }

            Assert.DoesNotContain("Analyzing", shown, StringComparison.Ordinal);
            Assert.Equal(shown, note.Text);
            /* The one read of the request's result. */
            Assert.Equal(before + 1, store.Statements);
        });
    }

    private static readonly DarlingServer s_left = new(7108, "left", "left", true, 16);

    private static readonly DarlingServer s_picked = new(7109, "picked", "picked", true, 16);

    /// <summary>The main window with the Recommendations tab on screen, <see cref="s_left"/> picked and nothing read yet.</summary>
    private static MainWindow RecommendationsShell(HeldStore store)
    {
        var w = Shell();
        var picker = (ComboBox)w.FindName("RecommendationsServerSelector");
        picker.ItemsSource = new List<DarlingServer> { s_left, s_picked };
        picker.SelectedItem = s_left;
        ((TabControl)w.FindName("MainTabs")).SelectedItem = w.FindName("RecommendationsTab");
        typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, new ViewerDataService(store.ConnectionString));
        return w;
    }

    /// <summary>How many statements one load of the tab sends.</summary>
    private static async Task<int> OneLoad(MainWindow w, HeldStore store)
    {
        await Within(Refresh(w));
        var opened = store.Statements;
        await Within(Refresh(w));
        Assert.True(store.Statements > opened);
        return store.Statements - opened;
    }

    private static Task Refresh(MainWindow w) => (Task)typeof(MainWindow).GetMethod("RefreshVisibleAsync", Instance)!.Invoke(w, null)!;

    /// <summary>Reads that wait far longer than <see cref="Within"/>, so a held read ends by the pick and not by its own time limit.</summary>
    private static ViewerReadFanOut.Scope LongReads() => ViewerReadFanOut.Of(ViewerReadFanOut.MaxConcurrentReads);

    /// <summary>A guard against a wait that never ends. A test that passes does not come near it.</summary>
    private static Task Within(Task wait) => wait.WaitAsync(TimeSpan.FromSeconds(20));

    private static T Field<T>(MainWindow w, string name) => (T)typeof(MainWindow).GetField(name, Instance)!.GetValue(w)!;

    /// <summary>The name a failed tab load is reported under: a server tab's display name, any other tab's header text, "tab" for a header with no text.</summary>
    [Fact]
    public void TheFailedTabsName_IsTheServersDisplayName_ForAServerTab_AndTheHeaderText_ForAnyOther()
    {
        var names = new List<string>();
        RunThemed(() =>
        {
            var tab = NewTab(false, "named");
            names.Add(MainWindow.FailedTabName(new TabItem { Header = new StackPanel(), Content = tab }));
            names.Add(MainWindow.FailedTabName(new TabItem { Header = "Alert History", Content = new Grid() }));
            names.Add(MainWindow.FailedTabName(new TabItem { Header = new StackPanel(), Content = new Grid() }));
            names.Add(MainWindow.FailedTabName(null));
            return Task.CompletedTask;
        });

        Assert.Equal(new[] { "named", "Alert History", "tab", "tab" }, names);
    }

    /// <summary>
    /// The log line of a failure that is not the store's names the Viewer method that threw it, on the one line. A store, driver, transport,
    /// timeout or cancellation failure keeps the line it had, with no method. Each exception is raised inside the refresh and handed back
    /// across its await, so it carries the stack the shell sees.
    /// </summary>
    [Fact]
    public void ALogLine_NamesTheThrowingMethod_ForAClientFault_AndKeepsItsOwnWords_ForAStoreFault()
    {
        var client = Raise(new InvalidOperationException("client fault"));
        var wrapped = Raise(new InvalidOperationException("wrapper", new ArgumentOutOfRangeException("index", -1, "index ('-1') must be a non-negative value.")));
        var driver = Raise(new NpgsqlException("driver fault"));
        var transport = Raise(new InvalidOperationException("wrapper", new IOException("transport fault")));
        var timeout = Raise(new TimeoutException("timeout fault"));
        var cancelled = Raise(new OperationCanceledException("cancel fault"));
        var summary = Raise(new ViewerReadsFailedException("summary of failed reads"));

        var clientLine = ViewerRefreshFailure.LogLine("alias", null, 5, client);
        var wrappedLine = ViewerRefreshFailure.LogLine("alias", null, 5, wrapped);
        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. InvalidOperationException: client fault at ViewerServerTab.RefreshActiveInnerTabUnderDispatcherContextAsync", clientLine);
        Assert.EndsWith(" at ViewerServerTab.RefreshActiveInnerTabUnderDispatcherContextAsync", wrappedLine, StringComparison.Ordinal);
        Assert.DoesNotContain('\n', clientLine);
        Assert.DoesNotContain('\r', clientLine);
        /* An argument exception's message has a second line of its own, which the client fault's line joins onto the one line. */
        Assert.DoesNotContain('\n', wrappedLine);
        Assert.DoesNotContain('\r', wrappedLine);
        Assert.Contains("Actual value was -1. at ", wrappedLine, StringComparison.Ordinal);

        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. NpgsqlException: driver fault", ViewerRefreshFailure.LogLine("alias", null, 5, driver));
        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. InvalidOperationException: wrapper <- IOException: transport fault", ViewerRefreshFailure.LogLine("alias", null, 5, transport));
        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. TimeoutException: timeout fault", ViewerRefreshFailure.LogLine("alias", null, 5, timeout));
        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. OperationCanceledException: cancel fault", ViewerRefreshFailure.LogLine("alias", null, 5, cancelled));
        Assert.Equal("[alias] refresh failed: no single read ran 5 ms. ViewerReadsFailedException: summary of failed reads", ViewerRefreshFailure.LogLine("alias", null, 5, summary));
    }

    /// <summary>An exception that was never thrown has no stack, so its line is the line it always was.</summary>
    [Fact]
    public void ALogLine_OfAnExceptionNeverThrown_HasNoMethod()
    {
        var line = ViewerRefreshFailure.LogLine("alias", "grid read", 5, new InvalidOperationException("never thrown"));
        Assert.Contains("[alias]", line);
        Assert.Contains("grid read", line);
        Assert.Contains("5 ms", line);
        Assert.EndsWith("InvalidOperationException: never thrown", line);
    }

    /// <summary>
    /// The Overview's lanes, after the refresh failed before they read: each says it did not load, in place of its loading sentence. The
    /// failure is raised inside the load (the load's hook) or escapes it (the refresh's hook), and the lanes read the same either way.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AfterAFailedFirstRefresh_TheOverviewLanes_SayTheyDidNotLoad_NotThatTheyAreLoading(bool failureEscapes)
    {
        List<string> before = [];
        List<string> after = [];
        RunThemed(async () =>
        {
            var tab = NewTab(false, "lanes");
            if (failureEscapes)
            {
                tab.RefreshStartHook = () => throw new InvalidOperationException("client fault");
            }
            else
            {
                tab.LoadStartHook = (_, _) => throw new InvalidOperationException("client fault");
            }

            var lanes = (CorrelatedTimelineLanesControl)tab.FindName("OverviewLanes");
            before = LaneSentences(lanes);
            try
            {
                await tab.RefreshActiveInnerTabAsync();
            }
            catch (InvalidOperationException)
            {
                /* The escaping fault reaches the shell in the app, which reports it. */
            }

            after = LaneSentences(lanes);
        });

        Assert.Equal(LaneNames.Select(n => "text: " + CorrelatedTimelineLanesControl.LoadingSentence(n)).ToList(), before);
        Assert.Equal(LaneNames.Select(n => "note: " + CorrelatedTimelineLanesControl.NotLoadedSentence(n)).ToList(), after);
    }

    /// <summary>What each lane says: its notes (annotations) and its loading text, in the order the lanes are drawn.</summary>
    private static List<string> LaneSentences(CorrelatedTimelineLanesControl lanes) =>
        new[] { lanes.CpuChart, lanes.WaitStatsChart, lanes.BlockingChart, lanes.MemoryChart, lanes.FileIoChart }
            .Select(chart => string.Join(
                " | ",
                chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>().Select(a => "note: " + a.LabelText)
                    .Concat(chart.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => "text: " + t.LabelText))))
            .ToList();

    /// <summary>Runs the refresh of a tab whose first hook raises <paramref name="failure"/>, and answers what the refresh raised, stack and all.</summary>
    private static Exception Raise(Exception failure)
    {
        Exception? raised = null;
        RunThemed(async () =>
        {
            var tab = NewTab(false, "raise");
            tab.RefreshStartHook = () => throw failure;
            try
            {
                await tab.RefreshActiveInnerTabAsync();
            }
            catch (Exception ex)
            {
                raised = ex;
            }
        });

        return raised ?? throw new Xunit.Sdk.XunitException("the refresh swallowed the failure it was given");
    }

    private static readonly string ClosingStore = FastFailingStore.Endpoint + ";Database=darling;Username=darling;Timeout=5";

    private static TabControl StripOf(ViewerServerTab tab) => (TabControl)tab.FindName("InnerTabs");

    private static ViewerServerTab NewTab(bool postgres, string alias) =>
        new(
            new ViewerDataService(ClosingStore),
            postgres
                ? new DarlingServer(7101, alias + "-host.invalid", alias, true, null, engineKind: PerformanceMonitor.Collectors.MonitoredEngineKind.Postgres, postgresMajorVersion: 16)
                : new DarlingServer(7100, alias + "-host.invalid", alias, true, null))
        {
            SlowLoadSink = _ => { },
        };

    /// <summary>#13634: the server list draws the answer that comes first, and an older answer or failure never replaces a newer one.</summary>
    [Fact]
    public void TheServerList_KeepsTheNewestAnswerItHasShown()
    {
        var shown = new List<int>();
        var failed = new List<bool>();
        StaTestThread.Run(async () =>
        {
            var w = Shell();
            var reads = new List<TaskCompletionSource<List<DarlingServer>>>();
            typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, new ViewerDataService(ClosingStore));
            w.ReadServers = () =>
            {
                reads.Add(new());
                return reads[^1].Task;
            };
            var fleet = (FleetView)typeof(MainWindow).GetField("_fleet", Instance)!.GetValue(w)!;
            var loads = Enumerable.Range(0, 4)
                .Select(_ => (Task)typeof(MainWindow).GetMethod("LoadServersAsync", Instance)!.Invoke(w, [true])!)
                .ToList();
            async Task Ends(int load, int servers)
            {
                if (servers == 0)
                {
                    reads[load].SetException(new InvalidOperationException("held read"));
                }
                else
                {
                    reads[load].SetResult(Enumerable.Range(1, servers).Select(n => new DarlingServer(n, "s" + n, "S" + n, true, 16)).ToList());
                }

                await loads[load];
                shown.Add(fleet.All.Count);
                failed.Add((bool)typeof(MainWindow).GetField("_serverListReadFailed", Instance)!.GetValue(w)!);
            }

            try
            {
                await Ends(1, servers: 2);
                await Ends(0, servers: 1);
                await Ends(2, servers: 0);
                await Ends(3, servers: 3);
            }
            finally
            {
                w.Close();
            }
        });

        Assert.Equal(new List<int> { 2, 2, 2, 3 }, shown);
        Assert.DoesNotContain(true, failed);
    }

    /// <summary>The main window, built and never shown. Its XAML asks for theme styles by StaticResource, so the Dark theme sits in the application
    /// resources for the construction only. The constructor also seeds the process-wide display mode, which is put back.</summary>
    /// <summary>#14148: the Recommendations server box tells two servers with one name apart, in the item and in its tooltip.</summary>
    [Fact]
    public void TheRecommendationsPicker_ShowsTheAddressOfASharedName() => RunThemed(() =>
    {
        List<DarlingServer> servers =
        [
            new(1, "sql-a.example.com", "Sales Reporting", true, 16), new(2, "sql-b.example.com", "Sales Reporting", true, 16),
            new(3, "sql-c.example.com", "Billing", true, 16),
        ];
        DarlingServer.NameApart(servers);
        var picker = (ComboBox)Shell().FindName("RecommendationsServerSelector");
        var items = servers.Select(s =>
        {
            var item = (TextBlock)picker.ItemTemplate.LoadContent();
            item.DataContext = s;
            return item;
        }).ToList();
        StaTestThread.WaitForIdle(picker.Dispatcher, TimeSpan.FromSeconds(10));

        string[] expected = ["Sales Reporting (sql-a.example.com)", "Sales Reporting (sql-b.example.com)", "Billing"];
        Assert.Equal(expected, items.Select(i => i.Text));
        Assert.Equal(expected, items.Select(i => i.ToolTip as string));
        return Task.CompletedTask;
    });

    private static MainWindow Shell()
    {
        var mode = ViewerTimeHelper.CurrentDisplayMode;
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = Theme();
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            return new MainWindow();
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
            ViewerTimeHelper.CurrentDisplayMode = mode;
        }
    }

    /// <summary>A window that was never shown has no layout, so the main window's content is moved into a shown host of the given size.</summary>
    private static Window Host(MainWindow w, double width, double height)
    {
        var root = (UIElement)w.Content;
        w.Content = null;
        var host = new Window { Content = root, Width = width, Height = height, Left = 0, Top = 0, WindowStartupLocation = WindowStartupLocation.Manual, ShowInTaskbar = false };
        host.Resources.MergedDictionaries.Add(Theme());
        StaTestThread.ShowOffScreen(host);
        ClippedTextProbe.Settle(host);
        return host;
    }

    private static ResourceDictionary Theme() => new() { Source = new Uri(ThemeUri) };

    /// <summary>Runs <paramref name="body"/> on the STA thread with the Viewer's theme resources in the application, as the tabs' cell styles need them.</summary>
    private static void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = Theme();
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
    });
}
