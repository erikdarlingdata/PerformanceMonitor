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
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13605: only the newest answer for what is picked writes to a FinOps panel. The reads go to a store that answers every
/// statement with no rows, or an error, and only when the test lets it. #13676: a switch of the server cancels the reads of the server that was left.</summary>
[Collection("application-theme")]
public sealed class ViewerFinOpsNewestAnswerTests
{
    private const BindingFlags Hidden = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly DarlingServer First = new(9501, "first", "first", true, 16);
    private static readonly DarlingServer Second = new(9502, "second", "second", true, 16);

    public enum Meanwhile
    {
        Nothing,
        AnotherServer,
        ANewerLoad,
    }

    public static TheoryData<int, int, string, Meanwhile> Panels()
    {
        (int SubTab, int Level, string Grids)[] panels =
        [
            (0, 0, "FinOpsTopTotalGrid,FinOpsTopAvgGrid,FinOpsProvisioningTrendGrid"),
            (1, 0, "FinOpsDatabaseResourcesDataGrid"),
            (2, 0, "FinOpsStorageGrowthDataGrid"),
            (2, 1, "FinOpsObjectGrowthDetailGrid"),
            (2, 2, "FinOpsObjectIndexDetailGrid"),
            (3, 0, "FinOpsIndexLockingDataGrid,FinOpsLockingDbSelector"),
            (4, 0, "FinOpsDatabaseSizesDataGrid,FinOpsTableSizesDataGrid,FinOpsFixedDrivesDataGrid"),
            (5, 0, "FinOpsPvsStatsDataGrid"),
            (6, 0, "FinOpsIdleDatabasesDataGrid,FinOpsTempdbPressureDataGrid,FinOpsWaitCategorySummaryDataGrid,FinOpsExpensiveQueriesDataGrid,FinOpsMemoryGrantEfficiencyDataGrid"),
            (7, 0, "FinOpsHighImpactDataGrid"),
            (8, 0, "FinOpsApplicationConnectionsDataGrid"),
            (10, 0, "FinOpsIndexAnalysisDetailGrid"),
            (11, 0, "FinOpsRecommendationsDataGrid"),
        ];
        var data = new TheoryData<int, int, string, Meanwhile>();
        foreach (var (subTab, level, grids) in panels)
        {
            foreach (var meanwhile in Enum.GetValues<Meanwhile>())
            {
                data.Add(subTab, level, grids, meanwhile);
            }
        }

        return data;
    }

    /// <summary>An answer binds when nothing changed while it was read, and changes nothing once its server is not picked or a newer load began.</summary>
    [Theory]
    [MemberData(nameof(Panels))]
    public void AnAnswer_BindsOnlyWhileItIsTheNewestForThePickedServer(int subTab, int level, string gridNames, Meanwhile meanwhile)
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, subTab);
            SetDrill(tab, level);
            var grids = gridNames.Split(',').Select(n => (ItemsControl)tab.FindName(n)).ToList();
            var status = new List<string>();
            tab.StatusChanged += status.Add;
            var older = store.Hold();
            var rows = Plant(grids);

            /* A database picked before the load does not keep the load from showing its answer. */
            ((ComboBox)tab.FindName("FinOpsLockingDbSelector")).SelectedIndex = subTab == 3 ? 1 : -1;
            var load = Load(tab);
            await older.Reached;

            if (meanwhile == Meanwhile.AnotherServer)
            {
                tab.SetServers([First, Second], Second.ServerId, keepSelection: false);
                rows = Plant(grids);
            }
            else if (meanwhile == Meanwhile.ANewerLoad)
            {
                store.LetThrough();
                await Load(tab);
                Assert.All(grids, g => Assert.NotSame(rows, g.ItemsSource));
                rows = Plant(grids);
            }

            older.Open();
            await load;

            foreach (var grid in grids)
            {
                Assert.True(ReferenceEquals(rows, grid.ItemsSource) == (meanwhile != Meanwhile.Nothing), $"{grid.Name}: {meanwhile}");
            }

            /* Only a load that showed something says that the tab was refreshed. */
            Assert.Equal(meanwhile == Meanwhile.AnotherServer ? 0 : 1, status.Count);
        });
    }

    /// <summary>#13957: the first load of Utilization says "Loading" in the panels it has not bound, and so does the load after an answer without a
    /// utilization row, which reads none of them.</summary>
    [Fact]
    public void AFirstUtilizationLoad_SaysLoadingInItsListsAndTrend()
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, 0);
            var messages = new[] { "FinOpsTopTotalMessage", "FinOpsTopAvgMessage", "FinOpsProvisioningTrendMessage" }.Select(n => (TextBlock)tab.FindName(n)).ToList();
            for (var i = 0; i < 2; i++)
            {
                var held = store.Hold();
                var load = Load(tab);
                await held.Reached;
                Assert.All(messages, m => Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (m.Visibility, m.Text)));

                store.LetThrough();
                held.Open();
                await load;
                Assert.All(messages, m => Assert.Equal(Visibility.Collapsed, m.Visibility));
            }
        });
    }

    /// <summary>A failure marks the panels its load began for, not the sub-tab picked since, and marks nothing once another server is picked. A read
    /// that failed before the switch, while the read beside it was still out, says nothing afterwards either (#13676).</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ALateFailure_MarksThePanelsOfItsOwnLoad(bool serverChanged, bool failedBefore)
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore { Failing = failedBefore ? "v_database_size_stats" : "SELECT", FailsAtOnce = failedBefore };
            var tab = NewTab(store, 4);
            var sizes = (DataGrid)tab.FindName("FinOpsDatabaseSizesDataGrid");
            var versionStore = (DataGrid)tab.FindName("FinOpsPvsStatsDataGrid");
            var rows = Plant([sizes, versionStore]);
            tab.MarkShown(sizes, Second);
            tab.MarkShown(versionStore, Second);
            var status = new List<string>();
            tab.StatusChanged += status.Add;

            var held = store.Hold();
            var load = Load(tab);
            await held.Reached;
            while (failedBefore && ReferenceEquals(rows, sizes.ItemsSource))
            {
                await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);
            }

            ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = 5;
            if (serverChanged)
            {
                tab.SetServers([First, Second], Second.ServerId, keepSelection: false);
                rows = Plant([sizes, versionStore]);
            }

            held.Open();
            await load;

            Assert.Same(rows, versionStore.ItemsSource);
            Assert.Equal(serverChanged, ReferenceEquals(rows, sizes.ItemsSource));
            Assert.Equal(serverChanged ? 0 : 1, status.Count);
        });
    }

    /// <summary>Of two reads that start together, the one that fails keeps its panel and the other one still binds.</summary>
    [Theory]
    [InlineData(4, "v_database_size_stats", "FinOpsDatabaseSizesDataGrid", "FinOpsTableSizesDataGrid", "FinOpsNoTableSizesMessage", Visibility.Visible)]
    [InlineData(5, "current_aborted_transaction_count", "FinOpsPvsStatsDataGrid", "FinOpsPvsTrendChart", "FinOpsPvsTrendChart", Visibility.Collapsed)]
    [InlineData(3, "COALESCE(ios.row_lock_count", "FinOpsIndexLockingDataGrid", "FinOpsOptimizedLockingNote", "FinOpsOptimizedLockingNote", Visibility.Collapsed)]
    public void AFailedRead_DoesNotHideTheAnswerReadBesideIt(int subTab, string failing, string failedGrid, string besidePanel, string other, Visibility afterItsAnswer)
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore { Failing = failing };
            var tab = NewTab(store, subTab);
            var grid = (DataGrid)tab.FindName(failedGrid);
            var rows = Plant([grid]);
            tab.MarkShown(grid, First);
            var beside = (FrameworkElement)tab.FindName(other);
            tab.MarkShown((FrameworkElement)tab.FindName(besidePanel), First);
            beside.Visibility = afterItsAnswer == Visibility.Visible ? Visibility.Collapsed : Visibility.Visible;
            var status = new List<string>();
            tab.StatusChanged += status.Add;

            await Load(tab);

            Assert.Same(rows, grid.ItemsSource);
            Assert.Equal(afterItsAnswer, beside.Visibility);
            Assert.DoesNotContain("refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    /// <summary>#13934: a panel that follows the database filter says "Loading" for the first read and for a read of another filter. The same one keeps its rows.</summary>
    [Theory]
    [InlineData(2, "FinOpsStorageGrowthDataGrid", "FinOpsNoStorageGrowthMessage")]
    [InlineData(3, "FinOpsIndexLockingDataGrid", "FinOpsNoIndexLockingMessage")]
    [InlineData(4, "FinOpsDatabaseSizesDataGrid", "FinOpsNoDbSizesMessage")]
    [InlineData(4, "FinOpsTableSizesDataGrid", "FinOpsNoTableSizesMessage")]
    [InlineData(5, "FinOpsPvsStatsDataGrid", "FinOpsNoPvsStatsMessage")]
    public void AReadOfAnotherDatabaseFilter_ShowsLoading_NotTheOldRows(int subTab, string gridName, string messageName)
    {
        var path = Path.Combine(Path.GetTempPath(), $"finops-filter-{Guid.NewGuid():N}.json");
        try
        {
            StaTestThread.Run(async () =>
            {
                using var patience = LongReads();
                using var store = new HeldStore();
                var servers = new ViewerServerStore(path);
                var tab = NewTab(store, subTab, servers);
                var grid = (DataGrid)tab.FindName(gridName);
                var message = (TextBlock)tab.FindName(messageName);

                async Task WhileReadingAsync(Action look)
                {
                    var held = store.Hold();
                    var load = Load(tab);
                    await Within(held.Reached);
                    look();
                    store.LetThrough();
                    held.Open();
                    await Within(load);
                }

                void SaysLoading()
                {
                    Assert.Empty(grid.Items);
                    Assert.Equal((Visibility.Visible, PerformanceMonitor.Ui.ReadPart.LoadingText), (message.Visibility, message.Text));
                }

                await WhileReadingAsync(SaysLoading);
                var rows = Plant([grid]);
                await WhileReadingAsync(() => Assert.Same(rows, grid.ItemsSource));
                Plant([grid]);
                servers.SetViewFilterDatabases(First.ServerName, ["another"]);
                await WhileReadingAsync(SaysLoading);
            });
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>The Utilization page of a failed or empty first read holds its text and no card beside it.</summary>
    [Theory]
    [InlineData("SELECT")]
    [InlineData(null)]
    public void AUtilizationPageWithoutFigures_ShowsNoTrendCardUnderItsText(string? failing)
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore { Failing = failing };
            var tab = NewTab(store, 0);

            await Load(tab);

            Assert.Equal(Visibility.Visible, ((FrameworkElement)tab.FindName("FinOpsNoUtilizationMessage")).Visibility);
            Assert.Equal(Visibility.Collapsed, ((FrameworkElement)tab.FindName("FinOpsProvisioningTrendCard")).Visibility);
        });
    }

    /// <summary>A sidebar click during a load drops that load's answer. The shell then asks for the picked server, which is read once.</summary>
    [Fact]
    public void ASidebarSwitchDuringALoad_ReadsTheNewServerOnce()
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 8);
            var grid = (DataGrid)tab.FindName("FinOpsApplicationConnectionsDataGrid");
            /* The first load can also ask what the store holds, so the second one is counted. */
            await tab.RefreshActiveSubTabAsync();
            var opened = store.Statements;
            await tab.RefreshActiveSubTabAsync();
            var oneLoad = store.Statements - opened;

            var held = store.Hold();
            var refresh = tab.RefreshActiveSubTabAsync();
            await held.Reached;
            tab.SelectServer(Second.ServerId);
            var rows = Plant([grid]);
            store.LetThrough();
            await Within(refresh);
            Assert.Same(rows, grid.ItemsSource);

            await tab.RefreshActiveSubTabAsync();
            Assert.NotSame(rows, grid.ItemsSource);
            Assert.True(oneLoad > 0);
            /* The cancelled load got as far as its first statement. */
            Assert.Equal(opened + 2 * oneLoad + 1, store.Statements);
        });
    }

    /// <summary>The new server's read starts while the old one's answer is still out, whichever control switched and whichever started the old
    /// load, and the cancelled read says nothing, also when the driver reports it as a lost connection.</summary>
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    public void ASwitchDuringALoad_StartsTheNewServersRead(bool bySidebar, bool byRefreshButton, bool lostConnection)
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore { HangsUpOnCancel = lostConnection };
            var tab = NewTab(store, 8);
            await tab.RefreshActiveSubTabAsync();
            var status = new List<string>();
            var said = new TaskCompletionSource();
            tab.StatusChanged += line =>
            {
                status.Add(line);
                said.TrySetResult();
            };

            var held = store.Hold();
            var refresh = Task.CompletedTask;
            if (byRefreshButton)
            {
                typeof(FinOpsTab).GetMethod("FinOpsRefreshApplicationConnections_Click", Hidden)!.Invoke(tab, [tab, new RoutedEventArgs()]);
            }
            else
            {
                refresh = tab.RefreshActiveSubTabAsync();
            }

            await held.Reached;
            var next = store.Hold();
            if (bySidebar)
            {
                /* The shell's lane waits for the running refresh and then asks again. */
                tab.SelectServer(Second.ServerId);
                await Within(refresh);
                refresh = tab.RefreshActiveSubTabAsync();
            }
            else
            {
                ((ComboBox)tab.FindName("ServerSelector")).SelectedItem = Second;
            }

            await Within(next.Reached);
            Assert.Empty(status);
            store.LetThrough();
            next.Open();
            await Within(said.Task);
            await Within(refresh);

            Assert.StartsWith(Second.DisplayName + ": refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    /// <summary>#13891: Back from the index level shows the objects of the picked window after their read was stopped, also when it comes before the index
    /// level was read again, and while the objects are read again behind it.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BackAfterAStoppedObjectGrowthRead_ShowsItsAnswer(bool duringTheReRead)
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 2);
            var window = new Window { Content = tab, Width = 1000, Height = 700, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                await Within(Drill(tab, "DrillFinOpsToObjectsAsync", "shown"));
                var objects = (DataGrid)tab.FindName("FinOpsObjectGrowthDetailGrid");
                var rows = Plant([objects]);
                var held = store.Hold();
                var objectRead = Drill(tab, "DrillFinOpsToObjectsAsync", "shown");
                await Within(held.Reached);
                var indexRead = Drill(tab, "DrillFinOpsToIndexesAsync", "shown", "dbo", "orders");
                window.Content = null;
                await Within(Task.WhenAll(objectRead, indexRead));
                store.LetThrough();
                window.Content = tab;

                if (duringTheReRead)
                {
                    store.Holding = DarlingFinOpsStorageGrowthReader.ObjectGrowthBoundsSql;
                    held = store.Hold();
                    var again = tab.RefreshActiveSubTabAsync();
                    await Within(held.Reached);
                    Back();
                    held.Open();
                    await Within(again);
                }
                else
                {
                    Back();
                    await Within(Bound());
                }

                Assert.NotSame(rows, objects.ItemsSource);

                void Back() => typeof(FinOpsTab).GetMethod("FinOpsStorageGrowthBack_Click", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, [tab, new RoutedEventArgs()]);

                async Task Bound()
                {
                    while (ReferenceEquals(rows, objects.ItemsSource))
                    {
                        await Task.Delay(10);
                    }
                }
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#13891: an object growth read stopped behind the open index level is read again with it.</summary>
    [Fact]
    public void AnObjectGrowthReadStoppedBehindTheIndexes_IsReadAgainOnTheReturn()
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 2);
            var window = new Window { Content = tab, Width = 1000, Height = 700, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                await Within(Drill(tab, "DrillFinOpsToObjectsAsync", "shown"));
                var objects = (DataGrid)tab.FindName("FinOpsObjectGrowthDetailGrid");
                var rows = Plant([objects]);
                var held = store.Hold();
                var objectRead = Drill(tab, "DrillFinOpsToObjectsAsync", "shown");
                await Within(held.Reached);
                var indexRead = Drill(tab, "DrillFinOpsToIndexesAsync", "shown", "dbo", "orders");

                window.Content = null;
                await Within(Task.WhenAll(objectRead, indexRead));
                Assert.Same(rows, objects.ItemsSource);

                store.LetThrough();
                window.Content = tab;
                await Within(tab.RefreshActiveSubTabAsync());
                Assert.NotSame(rows, objects.ItemsSource);

                rows = Plant([objects]);
                await Within(tab.RefreshActiveSubTabAsync());
                Assert.Same(rows, objects.ItemsSource);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#13891: leaving the page ends its running read, of one server or of the whole fleet, with no line and no rows. The load the shell
    /// asks for when the page is shown again reads once.</summary>
    [Theory]
    [InlineData(8, "FinOpsApplicationConnectionsDataGrid", false)]
    [InlineData(8, "FinOpsApplicationConnectionsDataGrid", true)]
    [InlineData(9, "FinOpsServerInventoryDataGrid", false)]
    public void LeavingThePage_EndsItsRead(int subTab, string gridName, bool lostConnection)
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore { HangsUpOnCancel = lostConnection };
            var tab = NewTab(store, subTab);
            var window = new Window { Content = tab, Width = 1000, Height = 700, Left = 0, Top = 0 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                await Within(tab.RefreshActiveSubTabAsync());
                var grid = (DataGrid)tab.FindName(gridName);
                var rows = Plant([grid]);
                var status = new List<string>();
                tab.StatusChanged += status.Add;
                var held = store.Hold();
                var refresh = tab.RefreshActiveSubTabAsync();
                await Within(held.Reached);

                window.Content = null;
                await Within(refresh);
                Assert.Same(rows, grid.ItemsSource);
                Assert.Empty(status);

                store.LetThrough();
                window.Content = tab;
                var begun = tab.RefreshesBegun;
                await Within(tab.RefreshActiveSubTabAsync());
                Assert.Equal(begun + 1, tab.RefreshesBegun);
                Assert.NotSame(rows, grid.ItemsSource);
                Assert.Contains("refreshed", Assert.Single(status), StringComparison.Ordinal);
            }
            finally
            {
                window.Close();
            }
        });
    }

    /// <summary>#13998: before the first read the page has no answer, so it shows no "No Data" badge and no empty cards.</summary>
    [Fact]
    public void BeforeTheFirstRead_TheUtilizationPageShowsNoAnswer()
    {
        StaTestThread.Run(() =>
        {
            using var store = new HeldStore();
            NewTab(store, 0); // loads the theme
            var tab = new FinOpsTab();
            string[] names = ["FinOpsProvisioningStatusBorder", "FinOpsUtilizationContent", "FinOpsSummaryContent", "FinOpsProvisioningTrendCard"];
            Assert.All(names, n => Assert.Equal(Visibility.Collapsed, ((FrameworkElement)tab.FindName(n)).Visibility));
        });
    }

    /// <summary>A switch empties every panel, on screen or not, and one read later the panel has its own empty text again.</summary>
    [Fact]
    public void ASwitch_LeavesNoPanelWithRowsOfTheServerBefore()
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, 4);
            var grids = Panels().SelectMany(row => row.Data.Item3.Split(',')).Distinct().Append("FinOpsDbSizeChart").Select(n => (ItemsControl)tab.FindName(n)).ToList();
            var rows = Plant(grids);
            var summary = (FrameworkElement)tab.FindName("FinOpsSummaryContent");
            summary.Visibility = Visibility.Visible;
            var message = (TextBlock)tab.FindName("FinOpsNoDbSizesMessage");
            var own = message.Text;
            message.Visibility = Visibility.Collapsed;
            string[] counts = ["FinOpsDbSizeCountIndicator", "FinOpsTableSizesNote", "FinOpsStorageGrowthCountIndicator", "FinOpsHighImpactCountIndicator"];
            foreach (var count in counts)
            {
                ((TextBlock)tab.FindName(count)).Text = "12 of the server before";
            }

            tab.SelectServer(Second.ServerId);

            Assert.All(grids, g => Assert.NotSame(rows, g.ItemsSource));
            Assert.Equal(Visibility.Collapsed, summary.Visibility);
            Assert.All(counts, c => Assert.Equal("", ((TextBlock)tab.FindName(c)).Text));
            Assert.Equal(Visibility.Visible, message.Visibility);
            Assert.NotEqual(own, message.Text);

            await tab.RefreshActiveSubTabAsync();
            Assert.Equal(own, message.Text);
        });
    }

    /// <summary>While the new server is read, no grid says that there is no data: nothing was read yet.</summary>
    [Theory]
    [InlineData(10)]
    [InlineData(11)]
    public void WhileTheNewServerIsRead_NoGridSaysThatItHasNoData(int subTab)
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, subTab);
            var held = store.Hold();

            tab.SelectServer(Second.ServerId);
            var refresh = tab.RefreshActiveSubTabAsync();
            await Within(held.Reached);
            await System.Windows.Threading.Dispatcher.Yield(System.Windows.Threading.DispatcherPriority.Background);

            Assert.DoesNotContain(TextsIn(tab), t => t.Visibility == Visibility.Visible && t.Text == PerformanceMonitor.Ui.EmptyState.DefaultGridText);

            store.LetThrough();
            held.Open();
            await Within(refresh);
        });
    }

    private static IEnumerable<TextBlock> TextsIn(DependencyObject parent) =>
        LogicalTreeHelper.GetChildren(parent).OfType<DependencyObject>().SelectMany(c => c is TextBlock text ? [text] : TextsIn(c));

    /// <summary>Ten switches while the first read is out leave one load, the last one, also when it is of the server the first read was for.</summary>
    [Fact]
    public void FastSwitches_LeaveOneLoad()
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 8);
            await tab.RefreshActiveSubTabAsync();
            var opened = store.Statements;
            await tab.RefreshActiveSubTabAsync();
            var oneLoad = store.Statements - opened;
            var status = new List<string>();
            tab.StatusChanged += status.Add;

            var held = store.Hold();
            var refresh = tab.RefreshActiveSubTabAsync();
            await held.Reached;
            store.LetThrough();
            var before = store.Statements;
            var picker = (ComboBox)tab.FindName("ServerSelector");
            for (var click = 1; click <= 10; click++)
            {
                picker.SelectedItem = click % 2 == 0 ? First : Second;
            }

            await Within(refresh);

            Assert.Equal(before + oneLoad, store.Statements);
            Assert.StartsWith(First.DisplayName + ": refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    /// <summary>The picked server is removed during its load: the refresh ends, and the next one loads.</summary>
    [Fact]
    public void ARefresh_LoadsAgain_AfterItsServerWasRemovedDuringALoad()
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 8);
            var held = store.Hold();
            var refresh = tab.RefreshActiveSubTabAsync();
            await held.Reached;
            tab.SetServers([], null);
            await Within(refresh);
            Assert.Equal(PerformanceMonitor.Ui.ReadPart.NoServerText, ((TextBlock)tab.FindName("FinOpsNoAppConnectionsMessage")).Text);

            store.LetThrough();
            tab.SetServers([Second], Second.ServerId);
            var status = new List<string>();
            tab.StatusChanged += status.Add;
            await Within(tab.RefreshActiveSubTabAsync());

            Assert.StartsWith(Second.DisplayName + ": refreshed", Assert.Single(status), StringComparison.Ordinal);
        });
    }

    /// <summary>Reads that wait far longer than <see cref="Within"/>, so a held read ends by the switch and not by its own time limit.</summary>
    internal static ViewerReadFanOut.Scope LongReads() => ViewerReadFanOut.Of(ViewerReadFanOut.MaxConcurrentReads);

    /// <summary>A guard against a wait that never ends. A test that passes does not come near it.</summary>
    internal static Task Within(Task wait) => wait.WaitAsync(TimeSpan.FromSeconds(20));

    /// <summary>An object answer that arrives after Back changes neither the object rows nor the count over the databases.</summary>
    [Fact]
    public void ADrillAnswer_ThatArrivesAfterBack_ChangesNothing()
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, 2);
            var count = (TextBlock)tab.FindName("FinOpsStorageGrowthCountIndicator");
            count.Text = "12 databases";
            var objects = (DataGrid)tab.FindName("FinOpsObjectGrowthDetailGrid");
            var held = store.Hold();

            var drill = (Task)typeof(FinOpsTab).GetMethod("DrillFinOpsToObjectsAsync", Hidden)!.Invoke(tab, ["drilldb"])!;
            await held.Reached;
            typeof(FinOpsTab).GetMethod("FinOpsStorageGrowthBack_Click", Hidden)!.Invoke(tab, [tab, new RoutedEventArgs()]);
            var rows = Plant([objects]);
            held.Open();
            await drill;

            Assert.Same(rows, objects.ItemsSource);
            Assert.Equal("12 databases", count.Text);
        });
    }

    /// <summary>#13830: a drill into another database or table shows nothing of the one before while it is read, and a failed one says so.
    /// A refresh keeps its rows, and an answer of an older drill draws nothing.</summary>
    [Theory]
    [InlineData("DrillFinOpsToObjectsAsync", "FinOpsObjectGrowthDetailGrid", "FinOpsObjectGrowthNoDataMessage")]
    [InlineData("DrillFinOpsToIndexesAsync", "FinOpsObjectIndexDetailGrid", "FinOpsObjectIndexNoDataMessage")]
    public void ADrillIntoAnother_ShowsNothingOfTheOneBefore(string method, string gridName, string messageName)
    {
        StaTestThread.Run(async () =>
        {
            using var patience = LongReads();
            using var store = new HeldStore();
            var tab = NewTab(store, 2);
            var grid = (DataGrid)tab.FindName(gridName);
            var message = (TextBlock)tab.FindName(messageName);
            var count = (TextBlock)tab.FindName("FinOpsStorageGrowthCountIndicator");
            var title = ((ScottPlot.WPF.WpfPlot)tab.FindName("FinOpsObjectGrowthHeatmapChart")).Plot.Axes.Title.Label;
            var own = message.Text;
            var objects = method == "DrillFinOpsToObjectsAsync";
            Task Open(string name) => objects ? Drill(tab, method, name) : Drill(tab, method, "db", "dbo", name);
            List<object> ShowRows()
            {
                message.Visibility = Visibility.Collapsed;
                count.Text = "2 rows";
                return Plant([grid]);
            }

            void HoldsNothing(string says)
            {
                Assert.Empty(grid.Items);
                Assert.Equal("", count.Text);
                Assert.Equal("", title.Text);
                Assert.Equal(Visibility.Visible, message.Visibility);
                Assert.Equal(says, message.Text);
            }

            await Open("first");
            Assert.Equal(objects, title.Text.Contains("first", StringComparison.Ordinal));
            ShowRows();

            var older = store.Hold();
            var olderRead = Open("older");
            await Within(older.Reached);
            typeof(FinOpsTab).GetMethod("FinOpsStorageGrowthBack_Click", Hidden)!.Invoke(tab, [tab, new RoutedEventArgs()]);
            var newer = store.Hold();
            var newerRead = Open("newer");
            await Within(newer.Reached);
            HoldsNothing(PerformanceMonitor.Ui.ReadPart.LoadingText);
            store.LetThrough();
            older.Open();
            await Within(olderRead);
            HoldsNothing(PerformanceMonitor.Ui.ReadPart.LoadingText);
            newer.Open();
            await Within(newerRead);
            Assert.Equal(own, message.Text);
            Assert.Equal(Visibility.Visible, message.Visibility);

            var rows = ShowRows();
            var refresh = store.Hold();
            var refreshed = Load(tab);
            await Within(refresh.Reached);
            Assert.Same(rows, grid.ItemsSource);
            Assert.Equal("2 rows", count.Text);
            Assert.Equal(Visibility.Collapsed, message.Visibility);
            store.LetThrough();
            refresh.Open();
            await Within(refreshed);

            ShowRows();
            store.Failing = "SELECT";
            await Within(Open("third"));
            HoldsNothing(PerformanceMonitor.Ui.ShownServer.EmptiedText);
        });
    }

    /// <summary>An index list opened while its database is refreshed: a failed index read leaves the object rows behind it.</summary>
    [Fact]
    public void AFailedIndexRead_KeepsTheObjectRowsItWasOpenedFrom()
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, 2);
            var objects = (DataGrid)tab.FindName("FinOpsObjectGrowthDetailGrid");
            await Drill(tab, "DrillFinOpsToObjectsAsync", "shown");
            var rows = Plant([objects]);

            var held = store.Hold();
            var refresh = Drill(tab, "DrillFinOpsToObjectsAsync", "shown");
            await held.Reached;
            store.LetThrough();
            store.Failing = "SELECT";
            await Drill(tab, "DrillFinOpsToIndexesAsync", "shown", "dbo", "orders");
            Assert.Same(rows, objects.ItemsSource);
            store.Failing = null;
            held.Open();
            await refresh;
        });
    }

    private static Task Drill(FinOpsTab tab, string method, params object[] arguments) =>
        (Task)typeof(FinOpsTab).GetMethod(method, Hidden)!.Invoke(tab, arguments)!;

    /// <summary>#13309: the drives with no database files show under the files, and a server with none shows no section.</summary>
    [Fact]
    public void TheFixedDrivesSection_ShowsOnlyForAServerThatHasSuchDrives()
    {
        StaTestThread.Run(() =>
        {
            using var store = new HeldStore();
            var tab = NewTab(store, 4);
            var panel = (FrameworkElement)tab.FindName("FinOpsFixedDrivesPanel");
            var grid = (DataGrid)tab.FindName("FinOpsFixedDrivesDataGrid");
            var bind = typeof(FinOpsTab).GetMethod("BindFinOpsFixedDrives", Hidden)!;

            bind.Invoke(tab, [new List<FixedDriveRow> { new("E:\\", 1234.5m, new DateTime(2026, 5, 1, 0, 0, 0, DateTimeKind.Utc)) }]);
            Assert.Equal(Visibility.Visible, panel.Visibility);
            Assert.Equal("E:\\", Assert.IsType<FixedDriveRow>(Assert.Single(grid.Items)).DrivePath);

            bind.Invoke(tab, [new List<FixedDriveRow>()]);
            Assert.Equal(Visibility.Collapsed, panel.Visibility);
            return Task.CompletedTask;
        });
    }

    private static Task Load(FinOpsTab tab) => tab.LoadActiveSubTabGuardedAsync(new ViewerLoadTimer(), logSlowLoad: false);

    private static List<object> Plant(IEnumerable<ItemsControl> grids)
    {
        var rows = new List<object> { "All databases", "planted" };
        foreach (var grid in grids)
        {
            grid.ItemsSource = rows;
        }

        return rows;
    }

    private static void SetDrill(FinOpsTab tab, int level)
    {
        var levelField = typeof(FinOpsTab).GetField("_finopsStorageLevel", Hidden)!;
        levelField.SetValue(tab, Enum.ToObject(levelField.FieldType, level));
        typeof(FinOpsTab).GetField("_finopsObjDrillDb", Hidden)!.SetValue(tab, "drilldb");
        typeof(FinOpsTab).GetField("_finopsObjDrillSchema", Hidden)!.SetValue(tab, "dbo");
        typeof(FinOpsTab).GetField("_finopsObjDrillTable", Hidden)!.SetValue(tab, "drilltable");
    }

    internal static FinOpsTab NewTab(HeldStore store, int subTab, ViewerServerStore? servers = null)
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        if (!app.Resources.Contains("NumericCell"))
        {
            app.Resources.MergedDictionaries.Add(new ResourceDictionary
            {
                Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
            });
        }

        var tab = new FinOpsTab();
        tab.Initialize(new ViewerDataService(store.ConnectionString), servers);
        tab.SetServers([First, Second], First.ServerId, keepSelection: false);
        ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = subTab;
        return tab;
    }
}
