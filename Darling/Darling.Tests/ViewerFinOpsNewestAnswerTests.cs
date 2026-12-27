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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13605: only the newest answer for what is picked writes to a FinOps panel. The reads go to a store that answers every
/// statement with no rows, or an error, and only when the test lets it.</summary>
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
            (4, 0, "FinOpsDatabaseSizesDataGrid,FinOpsTableSizesDataGrid"),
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

    /// <summary>A failure marks the panels its load began for, not the sub-tab picked since, and marks nothing once another server is picked.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ALateFailure_MarksThePanelsOfItsOwnLoad(bool serverChanged)
    {
        StaTestThread.Run(async () =>
        {
            using var store = new HeldStore { Failing = "SELECT" };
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
            held.Open();
            await refresh;
            Assert.Same(rows, grid.ItemsSource);

            await tab.RefreshActiveSubTabAsync();
            Assert.NotSame(rows, grid.ItemsSource);
            Assert.True(oneLoad > 0);
            Assert.Equal(opened + 3 * oneLoad, store.Statements);
        });
    }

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

    /// <summary>A row of the database on screen, opened while another database is read: a failed index read leaves the object rows behind it.</summary>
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
            var another = Drill(tab, "DrillFinOpsToObjectsAsync", "another");
            await held.Reached;
            store.LetThrough();
            store.Failing = "SELECT";
            await Drill(tab, "DrillFinOpsToIndexesAsync", "shown", "dbo", "orders");
            store.Failing = null;
            held.Open();
            await another;

            Assert.Same(rows, objects.ItemsSource);
        });
    }

    private static Task Drill(FinOpsTab tab, string method, params object[] arguments) =>
        (Task)typeof(FinOpsTab).GetMethod(method, Hidden)!.Invoke(tab, arguments)!;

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

    private static FinOpsTab NewTab(HeldStore store, int subTab)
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
        tab.Initialize(new ViewerDataService(store.ConnectionString), null);
        tab.SetServers([First, Second], First.ServerId, keepSelection: false);
        ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = subTab;
        return tab;
    }
}
