/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13501: a failed read never leaves another server's figures under the picked server's name.</summary>
[Collection("application-theme")]
public sealed class ViewerFailedReadAfterServerChangeTests
{
    private static readonly DarlingServer First = new(9401, "first", "first", true, null);
    private static readonly DarlingServer Second = new(9402, "second", "second", true, null);

    private static ViewerDataService FailingStore() =>
        new(FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false");

    [Theory]
    [InlineData(typeof(DatabaseProtectionTab), "LoadAsync", "DatabasesDataGrid", typeof(ViewerDatabaseProtectionRow))]
    [InlineData(typeof(AgentAlertsTab), "LoadAlertsAsync", "AlertsDataGrid", typeof(ViewerAgentAlertRow))]
    [InlineData(typeof(IdentityCapacityTab), "LoadCapacityAsync", "ColumnsDataGrid", typeof(ViewerIdentityColumnRow))]
    public void AFailedRead_EmptiesAnotherServersRows_AndKeepsTheSameServers(Type tabType, string load, string gridName, Type rowType)
    {
        StaTestThread.Run(async () =>
        {
            foreach (var picked in new[] { First, Second })
            {
                var tab = (UserControl)Activator.CreateInstance(tabType)!;
                tabType.GetMethod("Initialize")!.Invoke(tab, [FailingStore()]);
                var shown = (ShownServer)tabType.GetProperty("Shown", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tab)!;
                var grid = (DataGrid)tab.FindName(gridName);
                var refreshed = (TextBlock)tab.FindName("LastRefreshedIndicator");
                grid.ItemsSource = OneRow(rowType);
                refreshed.Text = "Last refreshed 10:00";
                shown.Read(First.ServerId);

                var picker = (ComboBox)tab.FindName("ServerComboBox");
                picker.ItemsSource = new[] { First, Second };
                picker.SelectedItem = picked;
                var method = tabType.GetMethod(load, BindingFlags.Instance | BindingFlags.NonPublic)!;
                await (Task)method.Invoke(tab, method.GetParameters().Select(_ => (object?)null).ToArray())!;

                var same = picked == First;
                Assert.Equal(same ? 1 : 0, grid.Items.Count);
                Assert.Equal(same, refreshed.Text.Contains("10:00", StringComparison.Ordinal));
                Assert.Equal(same, refreshed.Text.Contains("failed", StringComparison.Ordinal));
                Assert.Equal(!same, ((TextBlock)tab.FindName("StatusLine")).Text.Contains("failed", StringComparison.Ordinal));
            }
        });
    }

    [Theory]
    [InlineData(1, "FinOpsDatabaseResourcesDataGrid", "FinOpsNoDatabaseResourcesMessage", "_finopsDbResourcesFilterMgr")]
    [InlineData(4, "FinOpsDatabaseSizesDataGrid", "FinOpsNoDbSizesMessage", "_finopsDbSizesFilterMgr")]
    [InlineData(6, "FinOpsTempdbPressureDataGrid", "FinOpsTempdbPressureNoDataMessage", "_finopsTempdbFilterMgr")]
    [InlineData(7, "FinOpsHighImpactDataGrid", "FinOpsHighImpactNoDataMessage", "_finopsHighImpactFilterMgr")]
    [InlineData(11, "FinOpsRecommendationsDataGrid", "FinOpsRecommendationsNoDataMessage", "_finopsRecommendationsFilterMgr")]
    public void AFailedFinOpsRead_EmptiesAnotherServersRows_AndKeepsTheSameServers(int subTab, string gridName, string messageName, string managerName)
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            DarlingServer[] servers = [First, Second];
            foreach (var picked in new[] { First, Second })
            {
                var tab = new FinOpsTab();
                tab.Initialize(FailingStore(), null);
                tab.SetServers(servers, First.ServerId, keepSelection: false);
                ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = subTab;
                var grid = (DataGrid)tab.FindName(gridName);
                var message = (TextBlock)tab.FindName(messageName);
                message.Visibility = Visibility.Collapsed;
                var own = message.Text;

                var manager = typeof(FinOpsTab).GetField(managerName, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tab)!;
                manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [OneRow(manager.GetType().GetGenericArguments()[0])]);
                tab.MarkShown(grid, First);

                tab.SetServers(servers, picked.ServerId, keepSelection: false);
                await tab.RefreshActiveSubTabAsync();

                var same = picked == First;
                Assert.Equal(same ? 1 : 0, grid.Items.Count);
                Assert.Equal(!same, message.Visibility == Visibility.Visible && message.Text.Contains("failed", StringComparison.Ordinal));

                /* The next good read has its own empty sentence back. */
                tab.MarkShown(grid, picked);
                Assert.Equal(own, message.Text);
            }
        });
    }

    /// <summary>#14353: while the count says that Recommendations is loading, the sentence of the read before is not shown under it.
    /// Rows stay.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Recommendations_HidesTheOldSentenceWhenALoadStarts_AndKeepsTheRows(bool asFirstLoad)
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            const BindingFlags hidden = BindingFlags.Instance | BindingFlags.NonPublic;
            var tab = new FinOpsTab();
            tab.Initialize(FailingStore(), null);
            tab.SetServers([First, Second], First.ServerId, keepSelection: false);
            var grid = (DataGrid)tab.FindName("FinOpsRecommendationsDataGrid");
            var message = (TextBlock)tab.FindName("FinOpsRecommendationsNoDataMessage");
            var count = (TextBlock)tab.FindName("FinOpsRecommendationsCountIndicator");
            var manager = typeof(FinOpsTab).GetField("_finopsRecommendationsFilterMgr", hidden)!.GetValue(tab)!;
            var oneRow = OneRow(manager.GetType().GetGenericArguments()[0]);
            void Bind(IList rows) => manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [rows]);
            Bind((IList)Activator.CreateInstance(oneRow.GetType())!);
            tab.MarkShown(grid, First);
            message.Visibility = Visibility.Visible;
            count.Text = "";

            Task Start()
            {
                if (!asFirstLoad)
                {
                    return (Task)typeof(FinOpsTab).GetMethod("LoadFinOpsRecommendationsAsync", hidden, Type.EmptyTypes)!.Invoke(tab, null)!;
                }

                typeof(FinOpsTab).GetMethod("SayFirstLoad", hidden)!.Invoke(tab, [First, 11]);
                return Task.CompletedTask;
            }

            var load = Start();
            Assert.Equal(FinOpsRecommendationsCountText.Loading, count.Text);
            Assert.Equal(Visibility.Collapsed, message.Visibility);
            Assert.DoesNotContain(((Grid)grid.Parent).Children.OfType<TextBlock>(), t => t.Visibility == Visibility.Visible && t.Text.Length > 0);
            await Record.ExceptionAsync(() => load);

            Bind(oneRow);
            load = Start();
            Assert.Single(grid.Items);
            await Record.ExceptionAsync(() => load);
        });
    }

    /// <summary>#13906: Server Inventory says it is loading while it has never been filled. A failure replaces that, and a reload keeps the rows.</summary>
    [Fact]
    public void ServerInventory_SaysLoadingUntilItsFirstAnswer_AndAReloadKeepsTheRows()
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            var tab = new FinOpsTab();
            tab.Initialize(FailingStore(), null);
            var message = (TextBlock)tab.FindName("FinOpsNoServerInventoryMessage");
            const BindingFlags Hidden = BindingFlags.Instance | BindingFlags.NonPublic;
            Task Load() => (Task)typeof(FinOpsTab).GetMethod("LoadFinOpsServerInventoryAsync", Hidden, Type.EmptyTypes)!.Invoke(tab, null)!;

            var first = Load();
            Assert.Equal(ReadPart.LoadingText, message.Text);
            Assert.Equal(Visibility.Visible, message.Visibility);
            await Assert.ThrowsAnyAsync<Exception>(() => first);
            Assert.Contains("failed", message.Text, StringComparison.Ordinal);

            var manager = typeof(FinOpsTab).GetField("_finopsServerInventoryFilterMgr", Hidden)!.GetValue(tab)!;
            manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [OneRow(typeof(ServerPropertyRow))]);
            typeof(FinOpsTab).GetField("_finopsInventoryShown", Hidden)!.SetValue(tab, false);
            message.Visibility = Visibility.Collapsed;
            var reload = Load();
            Assert.Equal(Visibility.Collapsed, message.Visibility);
            await Assert.ThrowsAnyAsync<Exception>(() => reload);
            Assert.Single(((DataGrid)tab.FindName("FinOpsServerInventoryDataGrid")).Items);
        });
    }

    /// <summary>#14283: the list and the metrics of Server Inventory start together, and a failed load leaves neither read running.</summary>
    [Fact]
    public void ServerInventory_StartsBothReadsTogether_AndAFailureEndsBoth()
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            var tab = new FinOpsTab();
            tab.Initialize(FailingStore(), null);
            var timer = new ViewerLoadTimer(0);
            var load = (Task)typeof(FinOpsTab)
                .GetMethod("LoadFinOpsServerInventoryAsync", BindingFlags.Instance | BindingFlags.NonPublic, [typeof(ViewerLoadTimer)])!
                .Invoke(tab, [timer])!;

            await Assert.ThrowsAnyAsync<Exception>(() => load);
            Assert.Equal(2, timer.TrackedNames.Count);
            var line = timer.Finish("Server Inventory");
            Assert.Contains("server inventory read ", line, StringComparison.Ordinal);
            Assert.Contains("server metrics read ", line, StringComparison.Ordinal);
        });
    }

    /// <summary>Each storage level has its own count, and only the count of the level on screen shows.</summary>
    [Theory]
    [InlineData(0, "FinOpsStorageGrowthDataGrid", "12 databases")]
    [InlineData(1, "FinOpsObjectGrowthDetailGrid", "5 objects")]
    public void AFailedStorageRefresh_KeepsTheCountOfTheLevelOnScreen(int level, string gridName, string shownCount)
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            const BindingFlags hidden = BindingFlags.Instance | BindingFlags.NonPublic;
            DarlingServer[] servers = [First, Second];
            foreach (var picked in servers)
            {
                var tab = new FinOpsTab();
                tab.Initialize(FailingStore(), null);
                tab.SetServers(servers, First.ServerId, keepSelection: false);
                ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = 2;
                tab.SetServers(servers, picked.ServerId, keepSelection: false);

                typeof(FinOpsTab).GetField("_finopsObjDrillDb", hidden)!.SetValue(tab, "drilldb");
                ShowStorageLevel(tab, level);
                var count = (TextBlock)tab.FindName("FinOpsStorageGrowthCountIndicator");
                count.Text = shownCount;
                tab.MarkShown((DataGrid)tab.FindName(gridName), First);

                await tab.RefreshActiveSubTabAsync();

                var same = picked == First;
                Assert.Equal(same, count.Text.Contains(shownCount, StringComparison.Ordinal));
                Assert.Equal(same, count.Text.Contains("failed", StringComparison.Ordinal));
            }
        });
    }

    /// <summary>The object rows of the server before are emptied behind the Databases level, and the count of that level stays.</summary>
    [Fact]
    public void AFailedStorageRefresh_EmptiesAHiddenLevelOfAnotherServer_AndKeepsTheCount()
    {
        StaTestThread.Run(async () =>
        {
            LoadTheme();
            var tab = new FinOpsTab();
            tab.Initialize(FailingStore(), null);
            tab.SetServers([First, Second], Second.ServerId, keepSelection: false);
            ((TabControl)tab.FindName("FinOpsSubTabControl")).SelectedIndex = 2;
            var objects = (DataGrid)tab.FindName("FinOpsObjectGrowthDetailGrid");
            objects.ItemsSource = OneRow(typeof(ObjectSizeGrowthRow));
            tab.MarkShown(objects, First);
            var count = (TextBlock)tab.FindName("FinOpsStorageGrowthCountIndicator");
            count.Text = "12 databases";
            tab.MarkShown((DataGrid)tab.FindName("FinOpsStorageGrowthDataGrid"), Second);

            await tab.RefreshActiveSubTabAsync();

            Assert.Empty(objects.Items);
            Assert.Contains("12 databases", count.Text, StringComparison.Ordinal);
        });
    }

    /// <summary>Back shows the count of the level it returns to, and a server change leaves none of the server before.</summary>
    [Fact]
    public void EachStorageLevel_KeepsItsOwnCount_UntilTheServerChanges()
    {
        StaTestThread.Run(() =>
        {
            LoadTheme();
            var tab = new FinOpsTab();
            tab.Initialize(FailingStore(), null);
            tab.SetServers([First, Second], First.ServerId, keepSelection: false);
            var count = (TextBlock)tab.FindName("FinOpsStorageGrowthCountIndicator");
            count.Text = "12 databases";
            ShowStorageLevel(tab, 1);
            count.Text = "5 objects";
            ShowStorageLevel(tab, 2);
            count.Text = "3 indexes";

            Back(tab);
            Assert.Equal("5 objects", count.Text);
            Back(tab);
            Assert.Equal("12 databases", count.Text);

            tab.SetServers([First, Second], Second.ServerId, keepSelection: false);
            Assert.Equal("", count.Text);
            ShowStorageLevel(tab, 1);
            Assert.Equal("", count.Text);
            return Task.CompletedTask;
        });
    }

    private static void Back(FinOpsTab tab) =>
        typeof(FinOpsTab).GetMethod("FinOpsStorageGrowthBack_Click", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(tab, [tab, new RoutedEventArgs()]);

    private static void ShowStorageLevel(FinOpsTab tab, int level)
    {
        var show = typeof(FinOpsTab).GetMethod("ShowFinOpsStorageView", BindingFlags.Instance | BindingFlags.NonPublic)!;
        show.Invoke(tab, [Enum.ToObject(show.GetParameters()[0].ParameterType, level)]);
    }

    private static void LoadTheme()
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        if (!app.Resources.Contains("NumericCell"))
        {
            app.Resources.MergedDictionaries.Add(new ResourceDictionary
            {
                Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
            });
        }
    }

    private static IList OneRow(Type rowType)
    {
        var rows = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(rowType))!;
        rows.Add(System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(rowType));
        return rows;
    }
}
