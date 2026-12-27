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

    /// <summary>A server list reload with no sidebar row (the search matches none) loads the FinOps tab on screen when its server is gone, and
    /// starts nothing when that server is still listed. The test holds the fleet lane, so a load asked for is one more pass of it.</summary>
    [Theory]
    [InlineData(true, 2)]
    [InlineData(false, 1)]
    public async Task AServerListReload_WithNoSidebarRow_LoadsFinOpsOnlyWhenItsServerIsGone(bool gone, int passesExpected)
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
            finOps.SetServers(
                [new DarlingServer(7104, "reload-gone-host", "gone", true, 16), new DarlingServer(7105, "reload-left-host", "left", true, 16)], 7104, keepSelection: false);
            ((TabControl)w.FindName("MainTabs")).SelectedItem = w.FindName("FinOpsTab");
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
            picked = ((DarlingServer)((ComboBox)finOps.FindName("ServerSelector")).SelectedItem).ServerId;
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

    /// <summary>The sidebar search matches only the removed server, so the reload has no sidebar row to load for, and the
    /// Recommendations picker moves to the server that is left.</summary>
    [Fact]
    public void Recommendations_LoadsTheServerThePickerMovedTo_WhenNoSidebarRowIsLeft()
    {
        var picked = 0;
        var loaded = false;
        StaTestThread.Run(async () =>
        {
            var w = Shell();
            typeof(MainWindow).GetField("_dataService", Instance)!.SetValue(w, new ViewerDataService(ClosingStore));
            var servers = new List<DarlingServer> { new(1, "alpha", "alpha", true, 16), new(2, "beta", "beta", true, 16) };
            w.ReadServers = () => Task.FromResult(servers.ToList());
            var order = (PerformanceMonitor.Ui.ReloadOrder)typeof(MainWindow).GetField("_recommendationsOrder", Instance)!.GetValue(w)!;
            var fleet = (FleetView)typeof(MainWindow).GetField("_fleet", Instance)!.GetValue(w)!;
            Task Reload() => (Task)typeof(MainWindow).GetMethod("LoadServersAsync", Instance)!.Invoke(w, [true])!;
            try
            {
                await Reload();
                w.RecommendationsServerSelector.SelectedItem = w.RecommendationsServerSelector.Items[0];
                fleet.SetSearch("alpha");
                var opened = order.Begin();
                w.MainTabs.SelectedItem = w.RecommendationsTab;
                await Within(() => !order.IsNewest(opened));
                servers.RemoveAt(0);
                var before = order.Begin();
                await Reload();

                /* The load waits its turn behind the one that opening the tab started. */
                loaded = await Within(() => !order.IsNewest(before));
                picked = (w.RecommendationsServerSelector.SelectedItem as DarlingServer)?.ServerId ?? 0;
            }
            finally
            {
                w.Close();
            }
        });

        Assert.Equal((2, true), (picked, loaded));

        static async Task<bool> Within(Func<bool> done)
        {
            for (var i = 0; i < 1000 && !done(); i++)
            {
                await Task.Delay(20);
            }

            return done();
        }
    }

    /// <summary>The main window, built and never shown. Its XAML asks for theme styles by StaticResource, so the Dark theme sits in the application
    /// resources for the construction only. The constructor also seeds the process-wide display mode, which is put back.</summary>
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
