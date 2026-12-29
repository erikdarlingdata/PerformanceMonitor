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
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Darling.Tests;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>#13501: a failed FinOps read never leaves another server's figures under the picked server's name.</summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class FinOpsFailedReadTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private const int First = 1;
    private const int Second = 2;

    [Theory]
    [InlineData("LoadDatabaseResourcesAsync", "DatabaseResourcesDataGrid", "NoDatabaseResourcesMessage", "_dbResourcesFilterMgr", "DbResourcesCountIndicator")]
    [InlineData("LoadIndexLockingGridAsync", "IndexLockingDataGrid", "NoIndexLockingMessage", "_indexLockingFilterMgr", "IndexLockingCountIndicator")]
    [InlineData("LoadDatabaseSizesAsync", "DatabaseSizesDataGrid", "NoDbSizesMessage", "_dbSizesFilterMgr", "DbSizeCountIndicator")]
    public void AFailedRead_EmptiesAnotherServersRows_AndKeepsTheSameServers(
        string load, string gridName, string messageName, string managerName, string countName) => WithTab(async tab =>
    {
        var grid = (DataGrid)tab.FindName(gridName);
        var message = (TextBlock)tab.FindName(messageName);
        var count = (TextBlock)tab.FindName(countName);
        message.Visibility = Visibility.Collapsed;
        var own = message.Text;
        ShowOneRow(tab, managerName);
        count.Text = "1 row";
        tab.MarkShown(grid, First, 0);

        await LoadAsync(tab, load, First);
        Assert.Single(grid.Items);
        Assert.Contains("failed", count.Text, StringComparison.Ordinal);
        Assert.Equal(Visibility.Collapsed, message.Visibility);

        /* A newer load of the same panel is under way, so this one's failure touches nothing. */
        var superseded = LoadAsync(tab, load, Second);
        (int, string, string, Visibility) Shown() => (grid.Items.Count, count.Text, message.Text, message.Visibility);
        var during = Shown();
        var loads = typeof(FinOpsTab).GetField("_loads", Private)!.GetValue(tab)!;
        loads.GetType().GetMethod("Claim", Private | BindingFlags.Public, [typeof(string)])!.Invoke(loads, [load]);
        await superseded;
        Assert.Equal(during, Shown());
        Assert.DoesNotContain("failed", message.Text, StringComparison.Ordinal);

        await LoadAsync(tab, load, Second);
        Assert.Empty(grid.Items);
        Assert.Equal("", count.Text);
        Assert.Equal(Visibility.Visible, message.Visibility);
        Assert.Contains("failed", message.Text, StringComparison.Ordinal);

        /* The next good read has its own empty sentence back. */
        tab.MarkShown(grid, Second, 9);
        Assert.Equal(own, message.Text);
    });

    /// <summary>#13998: before the first read the page has no answer, so it shows no "No Data" badge and no empty cards.</summary>
    [Fact]
    public void BeforeTheFirstRead_TheUtilizationPageShowsNoAnswer() => WithTab(tab =>
    {
        string[] names = ["ProvisioningStatusBorder", "UtilizationContent", "SummaryContent", "ProvisioningTrendCard", "NoUtilizationMessage"];
        Assert.All(names, n => Assert.Equal(Visibility.Collapsed, ((FrameworkElement)tab.FindName(n)).Visibility));

        /* An answer without a row says so. */
        Call(tab, "UpdateUtilizationSummary", [null!]);
        Assert.Equal(Visibility.Visible, ((FrameworkElement)tab.FindName("ProvisioningStatusBorder")).Visibility);
        return Task.CompletedTask;
    });

    [Fact]
    public void AFailedUtilizationRead_HidesAnotherServersSummary() => WithTab(async tab =>
    {
        var summary = (FrameworkElement)tab.FindName("SummaryContent");
        var consumers = (DataGrid)tab.FindName("TopTotalGrid");
        summary.Visibility = Visibility.Visible;
        consumers.ItemsSource = new[] { "row" };
        tab.MarkShown(summary, First, 0);

        var update = typeof(FinOpsTab).GetMethod("UpdateUtilizationSummary", Private)!;
        FrameworkElement[] figures = [.. new[] { "HealthScoreBorder", "ComputeCostCard", "TotalCostCard", "ProvisioningTrendCard" }.Select(n => (FrameworkElement)tab.FindName(n))];
        var read = new UtilizationEfficiencyRow { MonthlyCost = 100m };
        update.Invoke(tab, [read]);

        await LoadAsync(tab, "LoadUtilizationAsync", First);
        Assert.Equal(Visibility.Visible, summary.Visibility);
        Assert.All(figures, f => Assert.Equal(Visibility.Visible, f.Visibility));

        await LoadAsync(tab, "LoadUtilizationAsync", Second);
        Assert.All(figures, f => Assert.Equal(Visibility.Collapsed, f.Visibility));
        Assert.Equal(Visibility.Collapsed, summary.Visibility);
        Assert.Null(consumers.ItemsSource);
        Assert.Equal(Visibility.Visible, ((TextBlock)tab.FindName("NoUtilizationMessage")).Visibility);

        /* The next good read shows them again. */
        update.Invoke(tab, [read]);
        Assert.All(figures, f => Assert.Equal(Visibility.Visible, f.Visibility));
    });

    /// <summary>Each storage level has its own count: a read that fails after its level was left does not touch the count on screen.</summary>
    [Fact]
    public void AFailedReadOfAStorageLevelThatWasLeft_KeepsTheCountOnScreen() => WithTab(async tab =>
    {
        var count = (TextBlock)tab.FindName("StorageGrowthCountIndicator");
        count.Text = "12 databases";
        tab.MarkShown((DataGrid)tab.FindName("StorageGrowthDataGrid"), First, 0);

        await LoadAsync(tab, "LoadObjectGrowthAsync", First);
        Assert.Equal("12 databases", count.Text);

        await LoadAsync(tab, "LoadStorageGrowthAsync", First);
        Assert.Contains("12 databases", count.Text, StringComparison.Ordinal);
        Assert.Contains("failed", count.Text, StringComparison.Ordinal);
    });

    /// <summary>#13957: another growth range takes the rows of the one before off the screen while it is read. The same range keeps them.</summary>
    [Fact]
    public void AnotherGrowthRange_ShowsLoading_NotTheOldRows() => WithTab(async tab =>
    {
        var picker = (TimeRangePicker)tab.FindName("ObjectHeatmapWindowPicker");
        var grid = (DataGrid)tab.FindName("ObjectGrowthDetailGrid");
        var message = (TextBlock)tab.FindName("ObjectGrowthNoDataMessage");
        await CallAsync(tab, "LoadObjectGrowthAsync", First, "a");
        grid.ItemsSource = new[] { new object() };
        tab.MarkShown(grid, First, 9);

        var again = CallAsync(tab, "LoadObjectGrowthAsync", First, "a");
        Assert.NotNull(grid.ItemsSource);
        await again;

        picker.Value = TimeRangePresets.Find("1w")!;
        var read = CallAsync(tab, "LoadObjectGrowthAsync", First, "a");
        Assert.Null(grid.ItemsSource);
        Assert.Equal(ReadPart.LoadingText, message.Text);
        await read;
    });

    /// <summary>Each storage level has its own count and title: Back shows the level it returns to, and a drill is named after the row it began on.</summary>
    [Fact]
    public void BackInStorageGrowth_ShowsTheCountAndTitleOfTheLevelItReturnsTo() => WithTab(async tab =>
    {
        var servers = (ComboBox)tab.FindName("ServerSelector");
        servers.ItemsSource = new[] { new ServerConnection { ServerName = "first", DisplayName = "first" } };
        servers.SelectedIndex = 0;
        tab.IsShown = () => true;
        OpenPageOf(tab, "ObjectGrowthDetailGrid");
        var count = (TextBlock)tab.FindName("StorageGrowthCountIndicator");
        var title = (TextBlock)tab.FindName("StorageBreadcrumb");
        count.Text = "12 databases";

        await CallAsync(tab, "DrillToObjectsAsync", "older");
        Assert.NotEqual("12 databases", count.Text);
        count.Text = "3 objects";
        await CallAsync(tab, "DrillToIndexesAsync", "newer", "a.b", "orders");
        Assert.Contains("newer", title.Text, StringComparison.Ordinal);
        Assert.EndsWith("[a.b].orders", title.Text, StringComparison.Ordinal); // #13856
        Assert.DoesNotContain("older", title.Text, StringComparison.Ordinal);

        Back(tab);
        Assert.Equal("3 objects", count.Text);
        Back(tab);
        Assert.Equal("12 databases", count.Text);
        Assert.Equal("Storage Growth", title.Text);
    });

    /// <summary>The count of an object answer that arrives after Back does not replace the count of the databases.</summary>
    [Fact]
    public async Task AnObjectAnswerAfterBack_KeepsTheCountOfTheDatabases()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            var servers = (ComboBox)tab.FindName("ServerSelector");
            servers.ItemsSource = new[] { new ServerConnection { ServerName = "first", DisplayName = "first" } };
            servers.SelectedIndex = 0;
            tab.IsShown = () => true;
            OpenPageOf(tab, "ObjectGrowthDetailGrid");
            var objects = (DataGrid)tab.FindName("ObjectGrowthDetailGrid");
            var count = (TextBlock)tab.FindName("StorageGrowthCountIndicator");
            count.Text = "12 databases";

            /* The answer needs this thread, so Back comes first. */
            var drill = CallAsync(tab, "DrillToObjectsAsync", "drilldb");
            Back(tab);
            await drill;
            Assert.Equal("12 databases", count.Text);
            Assert.Null(objects.ItemsSource);

            await CallAsync(tab, "DrillToObjectsAsync", "drilldb");
            Assert.NotNull(objects.ItemsSource);
        }, db.DuckDb);
    }

    /// <summary>#13830: a drill into another database or table shows nothing of the one before while it is read, and a failed one says so.
    /// A refresh keeps its rows.</summary>
    [Theory]
    [InlineData("DrillToObjectsAsync", "ObjectGrowthDetailGrid", "ObjectGrowthNoDataMessage")]
    [InlineData("DrillToIndexesAsync", "ObjectIndexDetailGrid", "ObjectIndexNoDataMessage")]
    public async Task ADrillIntoAnother_ShowsNothingOfTheOneBefore(string drill, string gridName, string messageName)
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            PickFirstOfTwo(tab);
            tab.IsShown = () => true;
            OpenPageOf(tab, gridName);
            var grid = (DataGrid)tab.FindName(gridName);
            var message = (TextBlock)tab.FindName(messageName);
            var count = (TextBlock)tab.FindName("StorageGrowthCountIndicator");
            var axes = ((ScottPlot.WPF.WpfPlot)tab.FindName("ObjectGrowthHeatmapChart")).Plot.Axes;
            var title = axes.Title.Label;
            var own = message.Text;
            var objects = drill == "DrillToObjectsAsync";
            Task Drill(string name) => objects ? CallAsync(tab, drill, name) : CallAsync(tab, drill, "db", "dbo", name);
            object[] ShowRows(string name)
            {
                object[] rows = ["row"];
                grid.ItemsSource = rows;
                message.Visibility = Visibility.Collapsed;
                count.Text = "1 row";
                if (objects)
                {
                    Call(tab, "RenderObjectHeatmap", name, new List<string> { "dbo.orders" },
                        new List<FinOpsObjectDaySample> { new("dbo.orders", new DateTime(2026, 5, 1), 10d) });
                    Assert.Contains(name, title.Text, StringComparison.Ordinal);
                    Assert.IsType<HeatmapLabelTicks>(axes.Left.TickGenerator);
                }

                return rows;
            }

            void HoldsNothing(string says)
            {
                Assert.Empty(grid.Items);
                Assert.Equal("", count.Text);
                Assert.Equal("", title.Text);
                Assert.IsNotType<HeatmapLabelTicks>(axes.Bottom.TickGenerator);
                Assert.IsNotType<HeatmapLabelTicks>(axes.Left.TickGenerator);
                Assert.Null(typeof(FinOpsTab).GetField("_objHeatmapPlottable", Private)!.GetValue(tab));
                Assert.Equal(Visibility.Visible, message.Visibility);
                Assert.Equal(says, message.Text);
            }

            await Drill("older");
            ShowRows("older");
            Back(tab);

            /* The answer needs this thread, so the read is still out here. */
            var read = Drill("newer");
            HoldsNothing(ReadPart.LoadingText);
            await read;
            Assert.Equal(own, message.Text);
            Assert.Equal(Visibility.Visible, message.Visibility);

            var rows = ShowRows("newer");
            read = Drill("newer");
            Assert.Same(rows, grid.ItemsSource);
            Assert.Equal("1 row", count.Text);
            Assert.Equal(Visibility.Collapsed, message.Visibility);
            await read;

            ShowRows("newer");
            using var failing = StoreWithNoTables();
            typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, new LocalDataService(failing));
            await Drill("third");
            HoldsNothing(ShownServer.EmptiedText);
        }, db.DuckDb);
    }

    /// <summary>#13689: no grid, count, card, note or message of the server before stays after a pick of another one.</summary>
    [Fact]
    public void APickOfAnotherServer_LeavesNoPartOfTheServerBefore() => WithTab(async tab =>
    {
        var servers = PickFirstOfTwo(tab);
        string[] managers =
        [
            "_dbResourcesFilterMgr", "_storageGrowthFilterMgr", "_dbSizesFilterMgr", "_pvsStatsFilterMgr", "_indexSummaryFilterMgr",
            "_indexDetailFilterMgr", "_appConnectionsFilterMgr", "_highImpactFilterMgr", "_idleDbsFilterMgr", "_tempdbFilterMgr",
            "_waitCategoryFilterMgr", "_expensiveQueriesFilterMgr", "_memoryGrantFilterMgr", "_indexLockingFilterMgr",
            "_recommendationsFilterMgr",
        ];
        foreach (var manager in managers)
        {
            ShowOneRow(tab, manager);
        }

        TextBlock[] counts = [.. new[]
        {
            "DbResourcesCountIndicator", "RecommendationsCountIndicator", "IndexLockingCountIndicator", "DbSizeCountIndicator",
            "PvsCountIndicator", "IdleDatabasesCountIndicator", "ExpensiveQueriesCountIndicator", "HighImpactCountIndicator",
            "AppConnectionsCountIndicator", "StorageGrowthCountIndicator", "IndexAnalysisStatusText",
        }.Select(n => (TextBlock)tab.FindName(n))];
        foreach (var count in counts)
        {
            count.Text = "7 of the server before";
        }

        TextBlock[] messages = [.. new[]
        {
            "NoUtilizationMessage", "NoDatabaseResourcesMessage", "NoStorageGrowthMessage", "ObjectGrowthNoDataMessage",
            "ObjectIndexNoDataMessage", "NoIndexLockingMessage", "NoDbSizesMessage", "NoPvsStatsMessage",
            "IndexAnalysisNotInstalledMessage", "RecommendationsNoDataMessage", "IdleDatabasesNoDataMessage",
            "TempdbPressureNoDataMessage", "WaitCategorySummaryNoDataMessage", "ExpensiveQueriesNoDataMessage",
            "MemoryGrantEfficiencyNoDataMessage", "HighImpactNoDataMessage", "NoAppConnectionsMessage",
        }.Select(n => (TextBlock)tab.FindName(n))];
        Call(tab, "UpdateUtilizationSummary", new UtilizationEfficiencyRow { MonthlyCost = 100m });
        FrameworkElement[] parts = [.. new[]
        {
            "SummaryContent", "UtilizationContent", "ProvisioningStatusBorder", "HealthScoreBorder", "ComputeCostCard",
            "TotalCostCard", "DbSizeChartGroup", "DbSizeChartCaption", "PvsTrendCard", "PvsSecondaryNoteText",
            "RecommendationsNoCostNote", "RecommendationsSecondaryNoteText", "LockingSeparatelyMonitoredNoteText",
            "OptimizedLockingNoteText", "LockingDetailView", "ProvisioningTrendCard",
        }.Select(n => (FrameworkElement)tab.FindName(n))];
        foreach (var part in parts.Concat(messages))
        {
            part.Visibility = Visibility.Visible;
        }

        ItemsControl[] lists = [.. new[]
        {
            "TopTotalGrid", "TopAvgGrid", "DbSizeChart", "ProvisioningTrendGrid", "ObjectGrowthDetailGrid", "ObjectIndexDetailGrid",
        }.Select(n => (ItemsControl)tab.FindName(n))];
        foreach (var list in lists)
        {
            list.ItemsSource = new[] { "row" };
        }

        var inventory = (TextBlock)tab.FindName("ServerInventoryCountIndicator");
        inventory.Text = "2 servers";
        var run = (Button)tab.FindName("RunIndexAnalysisButton");
        run.IsEnabled = false;
        var loads = typeof(FinOpsTab).GetField("_loads", Private)!.GetValue(tab)!;
        var claim = loads.GetType().GetMethod("Claim", Private | BindingFlags.Public, [typeof(string)])!;
        var running = (int)claim.Invoke(loads, ["RunIndexAnalysis_Click"])!;

        /* The tab is hidden, so no new load starts: what is left is what the switch itself left. */
        servers.SelectedIndex = 1;

        Assert.All(counts, c => Assert.Equal("", c.Text));
        Assert.All(parts, p => Assert.NotEqual(Visibility.Visible, p.Visibility));
        Assert.All(messages, m => Assert.NotEqual(Visibility.Visible, m.Visibility));
        Assert.All(lists, l => Assert.Empty(l.Items));
        Assert.All(managers, m => Assert.Empty(GridOf(tab, m).Items));
        Assert.DoesNotContain(Descendants(tab).OfType<TextBlock>(),
            t => t.Name.StartsWith(EmptyState.ElementName, StringComparison.Ordinal) && t.Visibility == Visibility.Visible);
        Assert.Equal(Visibility.Visible, ((TextBlock)tab.FindName("IndexAnalysisNoDataMessage")).Visibility);
        Assert.Equal("2 servers", inventory.Text);
        Assert.True(run.IsEnabled);
        Assert.NotEqual(running + 1, (int)claim.Invoke(loads, ["RunIndexAnalysis_Click"])!);
    });

    /// <summary>#13689: the Locking load of a server that was left reads no grid under the picked one.</summary>
    [Fact]
    public void ALockingLoadOfAServerThatWasLeft_ReadsNoGrid() => WithTab(async tab =>
    {
        var servers = PickFirstOfTwo(tab);
        var first = RemoteCollectorService.GetDeterministicHashCode(
            RemoteCollectorService.GetServerNameForStorage((ServerConnection)servers.SelectedItem));

        /* The list read needs this thread to resume, so the pick comes first. */
        var load = CallAsync(tab, "LoadIndexLockingAsync", first);
        servers.SelectedIndex = 1;
        await load;

        Assert.NotEqual(Visibility.Visible, ((TextBlock)tab.FindName("NoIndexLockingMessage")).Visibility);
    });

    /// <summary>#13689: the picked database stays over a refresh, when the new list still has it.</summary>
    [Fact]
    public void TheLockingList_KeepsThePickedDatabaseItStillHas() => WithTab(tab =>
    {
        var box = (ComboBox)tab.FindName("LockingDbSelector");
        Call(tab, "BindLockingDbSelector", new List<string> { "a", "b" });
        box.SelectedItem = "b";

        Call(tab, "BindLockingDbSelector", new List<string> { "b", "c" });
        Assert.Equal("b", box.SelectedItem);

        Call(tab, "BindLockingDbSelector", new List<string> { "c" });
        Assert.Equal("All databases", box.SelectedItem);
        return Task.CompletedTask;
    });

    /// <summary>#13856: a pick of another database takes the rows of the one before off the Locking grid while its read runs.</summary>
    [Fact]
    public void APickOfAnotherLockingDatabase_SaysLoading_WhileItReads() => WithTab(async tab =>
    {
        var box = (ComboBox)tab.FindName("LockingDbSelector");
        var grid = (DataGrid)tab.FindName("IndexLockingDataGrid");
        Call(tab, "BindLockingDbSelector", new List<string> { "a", "b" });
        box.SelectedItem = "a";
        await LoadAsync(tab, "LoadIndexLockingGridAsync", First);
        ShowOneRow(tab, "_indexLockingFilterMgr");
        tab.MarkShown(grid, First, 9);

        /* The read needs this thread to resume, so what it shows before its answer is seen here. */
        var again = LoadAsync(tab, "LoadIndexLockingGridAsync", First);
        Assert.Single(grid.Items);
        await again;

        box.SelectedItem = "b";
        var read = LoadAsync(tab, "LoadIndexLockingGridAsync", First);
        Assert.Empty(grid.Items);
        Assert.Equal(ReadPart.LoadingText, ((TextBlock)tab.FindName("NoIndexLockingMessage")).Text);
        await read;
    });

    /// <summary>#13689: a pick of another server cancels the analysis that runs on the server before.</summary>
    [Fact]
    public void APickOfAnotherServer_CancelsTheRunningIndexAnalysis() => WithTab(async tab =>
    {
        var directory = Directory.CreateTempSubdirectory("finops-cancel-").FullName;
        try
        {
            var servers = PickFirstOfTwo(tab);
            var serverManager = new ServerManager(directory);
            typeof(FinOpsTab).GetField("_serverManager", Private)!.SetValue(tab, serverManager);
            /* The manager's own resolver refuses a server that nobody confirmed. */
            typeof(FinOpsTab).GetField("_credentialResolver", Private)!.SetValue(tab, new CredentialResolver(new CredentialService(), null));
            /* No store: the run reads no server properties and reaches the held call without a yield. */
            typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, null);

            var held = new TaskCompletionSource<(List<IndexCleanupResultRow>, List<IndexCleanupSummaryRow>)>();
            var running = CancellationToken.None;
            tab.SpIndexCleanupExists = (_, _) => Task.FromResult(true);
            tab.IndexAnalysisRun = (_, _, _, token) =>
            {
                running = token;
                return held.Task;
            };
            var status = (TextBlock)tab.FindName("IndexAnalysisStatusText");

            Call(tab, "RunIndexAnalysis_Click", tab, new RoutedEventArgs());
            Assert.Equal("Running analysis...", status.Text);
            Assert.False(running.IsCancellationRequested);

            servers.SelectedIndex = 1;
            Assert.True(running.IsCancellationRequested);

            /* The cancelled run ends as SqlClient can end it, and writes nothing. */
            held.SetException(new InvalidOperationException("Operation cancelled by user."));
            await Task.Yield();
            Assert.Equal("", status.Text);
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    });

    private static ComboBox PickFirstOfTwo(FinOpsTab tab)
    {
        var servers = (ComboBox)tab.FindName("ServerSelector");
        servers.ItemsSource = new[]
        {
            new ServerConnection { ServerName = "first", DisplayName = "first" },
            new ServerConnection { ServerName = "second", DisplayName = "second" },
        };
        servers.SelectedIndex = 0;
        return servers;
    }

    private static DataGrid GridOf(FinOpsTab tab, string managerName)
    {
        var manager = typeof(FinOpsTab).GetField(managerName, Private)!.GetValue(tab)!;
        return (DataGrid)manager.GetType().GetField("_dataGrid", Private)!.GetValue(manager)!;
    }

    private static IEnumerable<DependencyObject> Descendants(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().SelectMany(c => Descendants(c).Prepend(c));

    private static Task CallAsync(FinOpsTab tab, string method, params object[] arguments) =>
        (Task)typeof(FinOpsTab).GetMethod(method, Private)!.Invoke(tab, arguments)!;

    private static void Back(FinOpsTab tab) =>
        typeof(FinOpsTab).GetMethod("StorageGrowthBack_Click", Private)!.Invoke(tab, [tab, new RoutedEventArgs()]);

    /// <summary>Back shows the count of the level it returns to. A failed read of another server empties the text of its own level.</summary>
    [Fact]
    public void EachStorageLevel_KeepsItsOwnCount() => WithTab(async tab =>
    {
        var count = (TextBlock)tab.FindName("StorageGrowthCountIndicator");
        count.Text = "12 databases";
        tab.MarkShown((DataGrid)tab.FindName("StorageGrowthDataGrid"), First, 0);
        ShowStorageLevel(tab, 1);
        count.Text = "5 objects";
        tab.MarkShown((DataGrid)tab.FindName("ObjectGrowthDetailGrid"), First, 0);
        ShowStorageLevel(tab, 2);
        count.Text = "3 indexes";

        Call(tab, "StorageGrowthBack_Click", tab, new RoutedEventArgs());
        Assert.Equal("5 objects", count.Text);
        Call(tab, "StorageGrowthBack_Click", tab, new RoutedEventArgs());
        Assert.Equal("12 databases", count.Text);

        await LoadAsync(tab, "LoadObjectGrowthAsync", Second);
        Assert.Equal("12 databases", count.Text);
        ShowStorageLevel(tab, 1);
        Assert.Equal("", count.Text);

        Call(tab, "ResetStorageDrill");
        Assert.Equal("", count.Text);
    });

    private static void Call(FinOpsTab tab, string method, params object[] arguments) =>
        typeof(FinOpsTab).GetMethod(method, Private)!.Invoke(tab, arguments);

    private static void ShowStorageLevel(FinOpsTab tab, int level) =>
        Call(tab, "ShowStorageView", Enum.ToObject(typeof(FinOpsTab).GetMethod("ShowStorageView", Private)!.GetParameters()[0].ParameterType, level));

    /// <summary>A switch empties the grids, so going back to the first server finds no rows of it to keep.</summary>
    [Fact]
    public void AFailedReadAfterTheGridsWereEmptied_SaysSo() => WithTab(async tab =>
    {
        var grid = (DataGrid)tab.FindName("TempdbPressureDataGrid");
        var message = (TextBlock)tab.FindName("TempdbPressureNoDataMessage");
        message.Visibility = Visibility.Collapsed;
        ShowOneRow(tab, "_tempdbFilterMgr");
        tab.MarkShown(grid, First, 0);

        typeof(FinOpsTab).GetMethod("ClearPerServerGrids", Private)!.Invoke(tab, null);
        await LoadAsync(tab, "LoadTempdbSummaryAsync", First);

        Assert.Equal(Visibility.Visible, message.Visibility);
        Assert.Contains("failed", message.Text, StringComparison.Ordinal);
    });

    /// <summary>#13934: a panel that follows the database filter says "Loading" for the first read and for a read of another filter. The same one keeps its rows.</summary>
    [Theory]
    [InlineData("LoadStorageGrowthAsync", "_storageGrowthFilterMgr", "NoStorageGrowthMessage")]
    [InlineData("LoadDatabaseSizesAsync", "_dbSizesFilterMgr", "NoDbSizesMessage")]
    [InlineData("LoadIndexLockingGridAsync", "_indexLockingFilterMgr", "NoIndexLockingMessage")]
    public void AReadOfAnotherDatabaseFilter_ShowsLoading_NotTheOldRows(string load, string managerName, string messageName) => WithTab(async tab =>
    {
        var server = (ServerConnection)PickFirstOfTwo(tab).SelectedItem;
        server.ViewFilterDatabases = ["a", "b"];
        var grid = GridOf(tab, managerName);
        var message = (TextBlock)tab.FindName(messageName);
        void SaysLoading()
        {
            Assert.Empty(grid.Items);
            Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (message.Visibility, message.Text));
        }

        /* Every read fails, but only after the panel said what it is doing. */
        var read = LoadAsync(tab, load, First);
        SaysLoading();
        await read;

        ShowOneRow(tab, managerName);
        message.Visibility = Visibility.Collapsed;
        tab.MarkShown(grid, First, 0);
        read = LoadAsync(tab, load, First);
        Assert.Single(grid.Items);
        await read;
        Assert.Single(grid.Items);

        server.ViewFilterDatabases = ["a\nb"]; // one database, not the two
        read = LoadAsync(tab, load, First);
        SaysLoading();
        await read;
    });

    /// <summary>#13957: a list that a database filter leaves empty names the database, and does not say "yet".</summary>
    [Fact]
    public async Task AnEmptyLockingListUnderAFilter_NamesTheDatabase()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            var server = (ServerConnection)PickFirstOfTwo(tab).SelectedItem;
            server.ViewFilterDatabases = ["sales"];
            var serverId = (int)typeof(FinOpsTab).GetMethod("GetSelectedServerId", Private)!.Invoke(tab, null)!;

            await LoadAsync(tab, "LoadIndexLockingGridAsync", serverId);

            var message = (TextBlock)tab.FindName("NoIndexLockingMessage");
            Assert.Equal(Visibility.Visible, message.Visibility);
            Assert.Contains("'sales'", message.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("yet", message.Text, StringComparison.Ordinal);
        }, db.DuckDb);
    }

    /// <summary>#13934: a grid read of the old filter that ends while the new filter's database list is read binds nothing.</summary>
    [Fact]
    public async Task ALockingReadOfTheOldFilter_DoesNotAnswerForTheNewOne()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            var server = (ServerConnection)PickFirstOfTwo(tab).SelectedItem;
            var serverId = (int)typeof(FinOpsTab).GetMethod("GetSelectedServerId", Private)!.Invoke(tab, null)!;
            var message = (TextBlock)tab.FindName("NoIndexLockingMessage");
            var service = (LocalDataService)typeof(FinOpsTab).GetField("_dataService", Private)!.GetValue(tab)!;
            using var oldRead = new ManualResetEventSlim();
            using var newList = new ManualResetEventSlim();
            var opened = 0;
            var reached = new[] { new TaskCompletionSource(), new TaskCompletionSource() };
            service.ConnectionOpened = _ =>
            {
                var at = Interlocked.Increment(ref opened);
                if (at > 2) return;
                reached[at - 1].SetResult();
                (at == 1 ? oldRead : newList).Wait(TimeSpan.FromSeconds(60));
            };
            try
            {
                var old = LoadAsync(tab, "LoadIndexLockingGridAsync", serverId);
                await reached[0].Task.WaitAsync(TimeSpan.FromSeconds(60));
                server.ViewFilterDatabases = ["another"];
                var whole = LoadAsync(tab, "LoadIndexLockingAsync", serverId);
                await reached[1].Task.WaitAsync(TimeSpan.FromSeconds(60));

                oldRead.Set();
                await old;
                Assert.Equal((Visibility.Visible, ReadPart.LoadingText), (message.Visibility, message.Text));

                newList.Set();
                await whole;
                Assert.NotEqual(ReadPart.LoadingText, message.Text);
            }
            finally
            {
                oldRead.Set();
                newList.Set();
            }
        }, db.DuckDb);
    }

    /// <summary>#13934: the filter is picked on the server tab, so FinOps reads again on its next show however new its last read is.</summary>
    [Fact]
    public void AShowAfterAnotherDatabaseFilter_ReadsAgain() => WithTab(async tab =>
    {
        var server = (ServerConnection)PickFirstOfTwo(tab).SelectedItem;
        var lastLoad = typeof(FinOpsTab).GetField("_lastPerServerLoadUtc", Private)!;
        var window = new Window { Content = tab, Width = 1200, Height = 800 };
        try
        {
            StaTestThread.ShowOffScreen(window);
            await CallAsync(tab, "LoadPerServerDataAsync");
            var recent = DateTime.UtcNow.AddSeconds(-5);
            bool ReadsOnShow()
            {
                lastLoad.SetValue(tab, recent);
                window.Hide();
                StaTestThread.ShowOffScreen(window);
                return !Equals(recent, lastLoad.GetValue(tab));
            }

            Assert.False(ReadsOnShow());
            server.ViewFilterDatabases = ["another"];
            Assert.True(ReadsOnShow());
            Assert.False(ReadsOnShow());
            await CallAsync(tab, "LoadPerServerDataAsync");
        }
        finally
        {
            window.Close();
        }
    });

    /// <summary>#13891: leaving the page stops a drill that still reads. It leaves no loading text and no rows, and the next show reads it once.</summary>
    [Fact]
    public async Task ADrillStoppedByLeavingThePage_ReadsOnceWhenThePageIsShownAgain()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            PickFirstOfTwo(tab);
            Set(tab, "_firstShowPending", false);
            Set(tab, "_inventoryFirstShowPending", false);
            Set(tab, "_lastPerServerLoadUtc", DateTime.UtcNow);
            OpenPageOf(tab, "ObjectGrowthDetailGrid");
            var objects = (DataGrid)tab.FindName("ObjectGrowthDetailGrid");
            var message = (TextBlock)tab.FindName("ObjectGrowthNoDataMessage");
            var service = (LocalDataService)typeof(FinOpsTab).GetField("_dataService", Private)!.GetValue(tab)!;
            using var release = new ManualResetEventSlim();
            var opened = 0;
            var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var window = new Window { Content = tab, Width = 1000, Height = 700, WindowStyle = WindowStyle.None };
            StaTestThread.ShowOffScreen(window);
            try
            {
                /* The first read is held on its open connection. */
                service.ConnectionOpened = _ =>
                {
                    if (Interlocked.Increment(ref opened) != 1) return;
                    reached.SetResult();
                    release.Wait(TimeSpan.FromSeconds(60));
                };
                var drill = CallAsync(tab, "DrillToObjectsAsync", "drilldb");
                Assert.Equal(ReadPart.LoadingText, message.Text);
                await reached.Task.WaitAsync(TimeSpan.FromSeconds(60));

                await SetVisibilityAsync(tab, Visibility.Collapsed);
                Assert.NotEqual(ReadPart.LoadingText, message.Text);
                Assert.Equal(Visibility.Collapsed, message.Visibility);
                release.Set();
                await drill;
                Assert.Null(objects.ItemsSource);
                Assert.Equal(1, opened);

                await SetVisibilityAsync(tab, Visibility.Visible);
                var binds = new TaskCompletionSource();
                System.ComponentModel.DependencyPropertyDescriptor.FromProperty(ItemsControl.ItemsSourceProperty, typeof(DataGrid))
                    .AddValueChanged(objects, (_, _) => binds.TrySetResult());
                if (objects.ItemsSource is null) await binds.Task.WaitAsync(TimeSpan.FromSeconds(60));
                /* The rows bind before the read has ended, and a page left in between owes it. */
                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.ContextIdle);

                /* The drill has its rows, so another round trip reads nothing. */
                var read = Volatile.Read(ref opened);
                await SetVisibilityAsync(tab, Visibility.Collapsed);
                await SetVisibilityAsync(tab, Visibility.Visible);
                Assert.Equal(read, Volatile.Read(ref opened));
            }
            finally
            {
                release.Set();
                window.Close();
            }
        }, db.DuckDb);
    }

    /// <summary>#13891: a Locking refresh that was stopped runs again on the return, and the index detail opened since stays open.</summary>
    [Fact]
    public async Task ALockingRefreshStoppedByLeavingThePage_KeepsTheDetailOpenedSince()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            PickFirstOfTwo(tab);
            Set(tab, "_firstShowPending", false);
            Set(tab, "_inventoryFirstShowPending", false);
            Set(tab, "_lastPerServerLoadUtc", DateTime.UtcNow);
            OpenPageOf(tab, "IndexLockingDataGrid");
            var grid = (DataGrid)tab.FindName("IndexLockingDataGrid");
            var detail = (UIElement)tab.FindName("LockingDetailView");
            var service = (LocalDataService)typeof(FinOpsTab).GetField("_dataService", Private)!.GetValue(tab)!;
            using var release = new ManualResetEventSlim();
            var opened = 0;
            var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var window = new Window { Content = tab, Width = 1000, Height = 700, WindowStyle = WindowStyle.None };
            StaTestThread.ShowOffScreen(window);
            try
            {
                service.ConnectionOpened = _ =>
                {
                    if (Interlocked.Increment(ref opened) != 1) return;
                    reached.SetResult();
                    release.Wait(TimeSpan.FromSeconds(60));
                };
                Call(tab, "RefreshIndexLocking_Click", tab, new RoutedEventArgs());
                await reached.Task.WaitAsync(TimeSpan.FromSeconds(60));
                Call(tab, "ShowLockingDetail", new IndexLockingRow());
                await SetVisibilityAsync(tab, Visibility.Collapsed);

                var binds = new TaskCompletionSource();
                System.ComponentModel.DependencyPropertyDescriptor.FromProperty(ItemsControl.ItemsSourceProperty, typeof(DataGrid))
                    .AddValueChanged(grid, (_, _) => binds.TrySetResult());
                release.Set();
                await SetVisibilityAsync(tab, Visibility.Visible);
                await binds.Task.WaitAsync(TimeSpan.FromSeconds(60));
                Assert.Equal(Visibility.Visible, detail.Visibility);
            }
            finally
            {
                release.Set();
                window.Close();
            }
        }, db.DuckDb);
    }

    /// <summary>#13973: a server pick starts the open page's loads and no other's. Another page loads when it is opened, once for each pick.</summary>
    [Fact]
    public async Task AServerPick_LoadsTheOpenPage_AndEveryOtherPageWhenItIsOpened()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            var servers = PickFirstOfTwo(tab);
            tab.IsShown = () => true;
            OpenPageOf(tab, "IndexLockingDataGrid");

            /* A read needs this thread to resume, so each panel that reads still says so here. */
            servers.SelectedIndex = 1;
            Assert.Equal(["NoIndexLockingMessage"], PanelsThatLoad(tab));
            await ReadsEndAsync(tab);
            Assert.Empty(PanelsThatLoad(tab));

            OpenPageOf(tab, "IdleDatabasesDataGrid");
            Assert.Equal(
                ["ExpensiveQueriesNoDataMessage", "IdleDatabasesNoDataMessage", "MemoryGrantEfficiencyNoDataMessage", "TempdbPressureNoDataMessage", "WaitCategorySummaryNoDataMessage"],
                PanelsThatLoad(tab));
            await ReadsEndAsync(tab);

            var loads = LoadsStarted(tab);
            OpenPageOf(tab, "IndexLockingDataGrid");
            OpenPageOf(tab, "IdleDatabasesDataGrid");
            OpenPageOf(tab, "IndexLockingDataGrid");
            Assert.Equal(loads, LoadsStarted(tab));

            servers.SelectedIndex = 0;
            Assert.Equal(["NoIndexLockingMessage"], PanelsThatLoad(tab));
            await ReadsEndAsync(tab);
            OpenPageOf(tab, "IdleDatabasesDataGrid");
            Assert.Equal(5, PanelsThatLoad(tab).Length);
            await ReadsEndAsync(tab);
        }, db.DuckDb);
    }

    /// <summary>#13973: a page left while it reads stops, so the opened page does not wait behind it, and reads again when it is opened again.</summary>
    [Fact]
    public async Task APageLeftWhileItReads_Stops_AndReadsAgainWhenItIsOpenedAgain()
    {
        await using var db = new SharedDuckDbFixture();
        await db.InitializeAsync();
        WithTab(async tab =>
        {
            var servers = PickFirstOfTwo(tab);
            tab.IsShown = () => true;
            OpenPageOf(tab, "HighImpactDataGrid");
            servers.SelectedIndex = 1;
            Assert.Equal(["HighImpactNoDataMessage"], PanelsThatLoad(tab));

            OpenPageOf(tab, "ApplicationConnectionsDataGrid");
            Assert.Equal(["NoAppConnectionsMessage"], PanelsThatLoad(tab));
            await ReadsEndAsync(tab);

            OpenPageOf(tab, "HighImpactDataGrid");
            Assert.Equal(["HighImpactNoDataMessage"], PanelsThatLoad(tab));
            await ReadsEndAsync(tab);
            Assert.NotEqual(ReadPart.LoadingText, ((TextBlock)tab.FindName("HighImpactNoDataMessage")).Text);
        }, db.DuckDb);
    }

    /// <summary>#13973: a page whose read failed reads again when it is opened again. A selection inside the page opens nothing.</summary>
    [Fact]
    public void APageWhoseReadFailed_ReadsAgainWhenItIsOpenedAgain() => WithTab(async tab =>
    {
        var servers = PickFirstOfTwo(tab);
        tab.IsShown = () => true;
        OpenPageOf(tab, "HighImpactDataGrid");
        servers.SelectedIndex = 1;
        await ReadsEndAsync(tab);
        var failed = LoadsStarted(tab)["LoadHighImpactQueriesAsync"];

        ((DataGrid)tab.FindName("HighImpactDataGrid")).RaiseEvent(
            new SelectionChangedEventArgs(System.Windows.Controls.Primitives.Selector.SelectionChangedEvent, Array.Empty<object>(), Array.Empty<object>()));
        Assert.Equal(failed, LoadsStarted(tab)["LoadHighImpactQueriesAsync"]);

        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        await ReadsEndAsync(tab);
        OpenPageOf(tab, "HighImpactDataGrid");
        Assert.Equal(failed + 1, LoadsStarted(tab)["LoadHighImpactQueriesAsync"]);
        await ReadsEndAsync(tab);
    });

    /// <summary>#13973: the first show asks for the Server Inventory's collected figures, which read the whole fleet. They wait until
    /// that page is opened, also when the server list is filled again meanwhile, and are read once.</summary>
    [Fact]
    public void TheServerInventoryOverlay_ReadsWhenItsPageIsOpened() => WithTab(async tab =>
    {
        var servers = PickFirstOfTwo(tab);
        tab.IsShown = () => true;
        Set(tab, "_serverInventoryCache", new List<ServerPropertyRow>());
        Set(tab, "_firstShowPending", false);
        Set(tab, "_lastPerServerLoadUtc", DateTime.UtcNow);
        object? OverlayReadAt() => typeof(FinOpsTab).GetField("_inventoryOverlayReadStartedUtc", Private)!.GetValue(tab);

        Call(tab, "OnShownOrHidden");
        Assert.Null(OverlayReadAt());

        var directory = Directory.CreateTempSubdirectory("finops-list-").FullName;
        try
        {
            var serverManager = new ServerManager(directory);
            serverManager.AddServer((ServerConnection)servers.SelectedItem);
            Set(tab, "_serverManager", serverManager);
            tab.RefreshServerList();
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }

        OpenPageOf(tab, "ServerInventoryDataGrid");
        var read = OverlayReadAt();
        Assert.NotNull(read);
        await ReadsEndAsync(tab);

        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(read, OverlayReadAt());
        await ReadsEndAsync(tab);
    });

    /// <summary>#13996: the open Server Inventory follows the server list with one whole load per new server or connection. A removal, a name,
    /// a cost or a favorite is no reason to connect to every server.</summary>
    [Fact]
    public Task AChangedServerList_ReloadsTheOpenInventory_OncePerNewConnection() => WithInventoryAsync(async (tab, manager, servers) =>
    {
        OpenPageOf(tab, "ServerInventoryDataGrid");
        await StartUpInventoryLoad(tab);
        await ReadsEndAsync(tab);
        Assert.Equal(["one", "two"], InventoryNames(tab));
        var loads = InventoryLoads(tab);

        var renamed = servers[1].CopyForEdit();
        renamed.DisplayName = "two renamed";
        renamed.MonthlyCostUsd = 40m;
        manager.UpdateServer(renamed);
        manager.ToggleFavorite(renamed.Id);
        tab.RefreshServerList();
        Assert.Equal(["one", "two renamed"], InventoryNames(tab));
        Assert.Equal(40m, InventoryRows(tab).Single(r => r.ServerName == "two renamed").MonthlyCost);
        Assert.Equal(loads, InventoryLoads(tab));

        manager.DeleteServer(servers[0].Id);
        tab.RefreshServerList();
        Assert.Equal(["two renamed"], InventoryNames(tab));
        Assert.Equal(loads, InventoryLoads(tab));

        /* The second change comes while the load of the first one runs, and one save can report itself twice. */
        manager.AddServer(servers[2]);
        tab.RefreshServerList();
        tab.RefreshServerList();
        Assert.Equal(loads + 1, InventoryLoads(tab));
        var moved = servers[2].CopyForEdit();
        moved.EncryptMode = "Strict";
        manager.UpdateServer(moved);
        tab.RefreshServerList();
        Assert.Equal(loads + 2, InventoryLoads(tab));
        await ReadsEndAsync(tab);
        Assert.Equal(["three", "two renamed"], InventoryNames(tab));

        /* A removed server that comes back needs a load, although an earlier one had it. */
        manager.AddServer(servers[0]);
        tab.RefreshServerList();
        Assert.Equal(loads + 3, InventoryLoads(tab));
        await ReadsEndAsync(tab);
        Assert.Equal(["one", "three", "two renamed"], InventoryNames(tab));
    });

    /// <summary>#13996: when the last row goes, after the load or while it runs, and the servers that are left have none, the empty grid says
    /// that they could not be reached.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task WithOnlyUnreachableServersLeft_TheEmptyInventorySaysSo(bool whileLoading) => WithInventoryAsync(async (tab, manager, servers) =>
    {
        OpenPageOf(tab, "ServerInventoryDataGrid");
        manager.DeleteServer(servers[1].Id);
        manager.AddServer(new ServerConnection { ServerName = "127.0.0.1,9", DisplayName = "never collected" });
        var startUp = StartUpInventoryLoad(tab);
        if (!whileLoading)
        {
            await startUp;
            await ReadsEndAsync(tab);
            Assert.Equal(["one"], InventoryNames(tab));
        }

        manager.DeleteServer(servers[0].Id);
        tab.RefreshServerList();
        await startUp;
        await ReadsEndAsync(tab);
        Assert.Empty(InventoryNames(tab));
        Assert.Equal(FinOpsServerInventory.EmptyText(1, 0), ((TextBlock)tab.FindName("NoServerInventoryMessage")).Text);
    });

    /// <summary>#13996: a closed inventory page owes the load. It runs once when the page opens, and a load that is left, or that fails, is owed again.</summary>
    [Fact]
    public Task AServerListChangedWhileTheInventoryIsClosed_LoadsOnceWhenItOpens() => WithInventoryAsync(async (tab, manager, servers) =>
    {
        await StartUpInventoryLoad(tab);
        await ReadsEndAsync(tab);
        var loads = InventoryLoads(tab);

        manager.DeleteServer(servers[0].Id);
        tab.RefreshServerList();
        manager.AddServer(servers[2]);
        tab.RefreshServerList();
        Assert.Equal(["two"], InventoryNames(tab));
        Assert.Equal(loads, InventoryLoads(tab));

        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(loads + 1, InventoryLoads(tab));
        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        await ReadsEndAsync(tab);
        Assert.Equal(["two"], InventoryNames(tab));

        Func<int, ServerClock?> fail = _ => throw new InvalidOperationException("a load that fails");
        Set(tab, "_openTabClock", fail);
        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(loads + 2, InventoryLoads(tab));
        await ReadsEndAsync(tab);
        Func<int, ServerClock?> none = _ => null;
        Set(tab, "_openTabClock", none);

        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(loads + 3, InventoryLoads(tab));
        await ReadsEndAsync(tab);
        Assert.Equal(["three", "two"], InventoryNames(tab));

        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(loads + 3, InventoryLoads(tab));
        await ReadsEndAsync(tab);
    });

    /// <summary>#13996: the answer of a load that began before a server was removed does not list that server, whether its page is open or not.
    /// Nor does it list a server whose host changed meanwhile: the row is the old host's.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AServerRemovedWhileTheInventoryLoads_IsNotListedByItsAnswer(bool open) => WithInventoryAsync(async (tab, manager, servers) =>
    {
        if (open) OpenPageOf(tab, "ServerInventoryDataGrid");
        var startUp = StartUpInventoryLoad(tab);
        manager.DeleteServer(servers[0].Id);
        tab.RefreshServerList();
        await startUp;
        await ReadsEndAsync(tab);
        Assert.Equal(["two"], InventoryNames(tab));
        Assert.Equal("1 server", ((TextBlock)tab.FindName("ServerInventoryCountIndicator")).Text);
        if (open) return;

        var refresh = StartUpInventoryLoad(tab, forceRefresh: true);
        var moved = servers[1].CopyForEdit();
        moved.ServerName = servers[2].ServerName;
        manager.UpdateServer(moved);
        tab.RefreshServerList();
        await refresh;
        await ReadsEndAsync(tab);
        Assert.Empty(InventoryNames(tab));

        OpenPageOf(tab, "ServerInventoryDataGrid");
        await ReadsEndAsync(tab);
        Assert.Equal(["two"], InventoryNames(tab));
    });

    /// <summary>#13996: with the last server removed the inventory is empty at once and says that nothing is collected.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task WithTheLastServerRemoved_TheInventoryIsEmpty_AndSaysSo(bool open) => WithInventoryAsync(async (tab, manager, servers) =>
    {
        if (open) OpenPageOf(tab, "ServerInventoryDataGrid");
        await StartUpInventoryLoad(tab);
        await ReadsEndAsync(tab);

        manager.DeleteServer(servers[0].Id);
        manager.DeleteServer(servers[1].Id);
        tab.RefreshServerList();
        await ReadsEndAsync(tab);
        Assert.Empty(InventoryNames(tab));
        var message = (TextBlock)tab.FindName("NoServerInventoryMessage");
        Assert.Equal(Visibility.Visible, message.Visibility);
        Assert.Equal(FinOpsServerInventory.EmptyText(0, 0), message.Text);
        Assert.Equal("", ((TextBlock)tab.FindName("ServerInventoryCountIndicator")).Text);
    });

    /// <summary>#14010: a load over rows says so in the count line until it ends: with an answer, stopped, failed, or with an answer that a newer
    /// load makes void. A repaint from the cache starts no load, so it neither adds the word nor takes it from a load that runs.</summary>
    [Fact]
    public Task ALoadOverRows_SaysSoInTheCountLine_UntilItEnds() => WithInventoryAsync(async (tab, manager, servers) =>
    {
        const string Rest = "2 servers";
        const string Running = "2 servers, refreshing\u2026";
        var count = (TextBlock)tab.FindName("ServerInventoryCountIndicator");
        OpenPageOf(tab, "ServerInventoryDataGrid");
        var first = StartUpInventoryLoad(tab);
        Assert.Equal("", count.Text);
        await first;
        Assert.Equal(Rest, count.Text);

        var refresh = StartUpInventoryLoad(tab, forceRefresh: true);
        Assert.Equal(Running, count.Text);
        await StartUpInventoryLoad(tab);
        Assert.Equal(Running, count.Text);
        await refresh;
        Assert.Equal(Rest, count.Text);
        await StartUpInventoryLoad(tab);
        Assert.Equal(Rest, count.Text);

        /* The page is left, and the return loads again. */
        var stopped = (Task)typeof(FinOpsTab).GetMethod("RefreshServerInventoryAsync", Private)!.Invoke(tab, null)!;
        Assert.Equal(Running, count.Text);
        OpenPageOf(tab, "ApplicationConnectionsDataGrid");
        await stopped;
        Assert.Equal(Rest, count.Text);
        OpenPageOf(tab, "ServerInventoryDataGrid");
        Assert.Equal(Running, count.Text);
        await ReadsEndAsync(tab);
        Assert.Equal(Rest, count.Text);

        /* A newer load began, so the older one's end leaves the word. Then the newest one fails. */
        var older = StartUpInventoryLoad(tab, forceRefresh: true);
        var loads = typeof(FinOpsTab).GetField("_loads", Private)!.GetValue(tab)!;
        loads.GetType().GetMethod("Claim", Private | BindingFlags.Public, [typeof(string)])!.Invoke(loads, ["LoadServerInventoryAsync"]);
        await older;
        Assert.Equal(Running, count.Text);
        Func<int, ServerClock?> fail = _ => throw new InvalidOperationException("a load that fails");
        Set(tab, "_openTabClock", fail);
        await StartUpInventoryLoad(tab, forceRefresh: true);
        Assert.Equal(Rest, count.Text);
        Assert.Equal(["one", "two"], InventoryNames(tab));
    });

    /// <summary>#14010: a server list that changes during a load changes the count, and the line still says that the load runs. No row, no line.</summary>
    [Fact]
    public Task AServerListChangedDuringALoad_KeepsTheWordInTheCountLine() => WithInventoryAsync(async (tab, manager, servers) =>
    {
        var count = (TextBlock)tab.FindName("ServerInventoryCountIndicator");
        OpenPageOf(tab, "ServerInventoryDataGrid");
        await StartUpInventoryLoad(tab);

        var refresh = StartUpInventoryLoad(tab, forceRefresh: true);
        var renamed = servers[1].CopyForEdit();
        renamed.DisplayName = "two renamed";
        manager.UpdateServer(renamed);
        tab.RefreshServerList();
        Assert.Equal(["one", "two renamed"], InventoryNames(tab));
        Assert.Equal("2 servers, refreshing\u2026", count.Text);
        manager.DeleteServer(servers[0].Id);
        tab.RefreshServerList();
        Assert.Equal("1 server, refreshing\u2026", count.Text);
        await refresh;
        await ReadsEndAsync(tab);
        Assert.Equal("1 server", count.Text);

        refresh = StartUpInventoryLoad(tab, forceRefresh: true);
        Assert.Equal("1 server, refreshing\u2026", count.Text);
        manager.DeleteServer(servers[1].Id);
        tab.RefreshServerList();
        Assert.Equal("", count.Text);
        await refresh;
        await ReadsEndAsync(tab);
        Assert.Equal("", count.Text);
    });

    private static Task StartUpInventoryLoad(FinOpsTab tab, bool forceRefresh = false) =>
        (Task)typeof(FinOpsTab).GetMethod("LoadServerInventoryAsync", Private)!.Invoke(tab, [forceRefresh])!;

    private static int InventoryLoads(FinOpsTab tab) => LoadsStarted(tab)["LoadServerInventoryAsync"];

    private static List<ServerPropertyRow> InventoryRows(FinOpsTab tab) => [.. ((DataGrid)tab.FindName("ServerInventoryDataGrid")).Items.OfType<ServerPropertyRow>()];

    private static string[] InventoryNames(FinOpsTab tab) => [.. InventoryRows(tab).Select(r => r.ServerName).Order(StringComparer.Ordinal)];

    /// <summary>A shown tab that lists the first two of three servers. No live read connects: the resolver knows no confirmed host and refuses
    /// each one, so a row comes from the properties the store holds for its server.</summary>
    private static async Task WithInventoryAsync(Func<FinOpsTab, ServerManager, ServerConnection[], Task> body)
    {
        var directory = Directory.CreateTempSubdirectory("finops-inventory-").FullName;
        try
        {
            ServerConnection[] servers = [.. new[] { "one", "two", "three" }.Select((name, i) => new ServerConnection { ServerName = $"127.0.0.1,{i + 1}", DisplayName = name })];
            var path = Path.Combine(directory, "inventory.duckdb");
            using var store = new DuckDbInitializer(path);
            await store.InitializeFromTemplateAsync();
            using (var connection = new DuckDBConnection($"Data Source={path}"))
            {
                await connection.OpenAsync(TestContext.Current.CancellationToken);
                for (var i = 0; i < servers.Length; i++)
                {
                    using var insert = connection.CreateCommand();
                    insert.CommandText = @"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name,
                                             edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, socket_count, cores_per_socket)
                                           VALUES ($1, $2, $3, $4, 'Developer Edition', '16.0.4150.1', 'RTM', 3, 4, 2, 8192, 1, 4)";
                    insert.Parameters.Add(new DuckDBParameter { Value = (long)-1 - i });
                    insert.Parameters.Add(new DuckDBParameter { Value = new DateTime(2026, 11, 7, 9, 30, 0, DateTimeKind.Utc) });
                    insert.Parameters.Add(new DuckDBParameter { Value = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(servers[i])) });
                    insert.Parameters.Add(new DuckDBParameter { Value = servers[i].ServerName });
                    await insert.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
                }
            }

            WithTab(async tab =>
            {
                var manager = new ServerManager(directory);
                manager.AddServer(servers[0]);
                manager.AddServer(servers[1]);
                Set(tab, "_serverManager", manager);
                Set(tab, "_credentialResolver", new CredentialResolver(new CredentialService(), null, new ServerHostBindings(Path.Combine(directory, "no-hosts.json"))));
                tab.IsShown = () => true;
                await body(tab, manager, servers);
            }, store);
        }
        finally
        {
            /* A stopped read can hold the store's file a moment longer. */
            try { Directory.Delete(directory, recursive: true); } catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
        }
    }

    /// <summary>Opens the FinOps page that holds <paramref name="panel"/>, as a click on its header does.</summary>
    private static void OpenPageOf(FinOpsTab tab, string panel)
    {
        var page = (FrameworkElement)tab.FindName(panel);
        while (page is not TabItem) page = (FrameworkElement)page.Parent;
        ((TabControl)page.Parent).SelectedItem = page;
    }

    private static string[] PanelsThatLoad(FinOpsTab tab) =>
        [.. Descendants(tab).OfType<TextBlock>().Where(t => t.Text == ReadPart.LoadingText && t.Visibility == Visibility.Visible).Select(t => t.Name).Order(StringComparer.Ordinal)];

    /// <summary>How often each load began or was superseded.</summary>
    private static Dictionary<string, int> LoadsStarted(FinOpsTab tab)
    {
        var loads = typeof(FinOpsTab).GetField("_loads", Private)!.GetValue(tab)!;
        return new((Dictionary<string, int>)loads.GetType().GetField("_generations", Private)!.GetValue(loads)!);
    }

    private static Task ReadsEndAsync(FinOpsTab tab)
    {
        var reads = typeof(FinOpsTab).GetField("_pageReads", Private)!.GetValue(tab)!;
        var running = (ICollection)reads.GetType().GetField("_running", Private)!.GetValue(reads)!;
        return TestWait.UntilAsync(() => running.Count == 0, "the page's reads to end", TimeSpan.FromSeconds(60), TestContext.Current.CancellationToken);
    }

    private static async Task SetVisibilityAsync(FinOpsTab tab, Visibility visibility)
    {
        tab.Visibility = visibility;
        /* The page looks again at the end of the turn, for a move that only hides it for a moment. */
        await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.ContextIdle);
    }

    private static void Set(FinOpsTab tab, string field, object value) => typeof(FinOpsTab).GetField(field, Private)!.SetValue(tab, value);

    /// <summary>#13891: a recommendations read that was stopped ends as a stop. It is no read whose checks all failed.</summary>
    [Fact]
    public async Task AStoppedRecommendationsRead_IsNoFailedRead()
    {
        using var store = StoreWithNoTables();
        using var stop = new CancellationTokenSource();
        var opened = 0;
        /* The first connection reads the database list, the second one is a check's. */
        var service = new LocalDataService(store)
        {
            ConnectionOpened = _ =>
            {
                if (++opened == 2) stop.Cancel();
            },
        };
        ReadScope.Enter(stop.Token);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => service.GetRecommendationsWithNoteAsync(First, "", "", 0m));
        Assert.Equal(2, opened);
    }

    [Fact]
    public async Task Recommendations_AreAFailedRead_WhenNoCheckCouldBeRead()
    {
        using var store = StoreWithNoTables();
        await Assert.ThrowsAsync<InvalidOperationException>(
            () => new LocalDataService(store).GetRecommendationsWithNoteAsync(First, "", "", 0m));
    }

    private static void WithTab(Func<FinOpsTab, Task> body)
    {
        using var store = StoreWithNoTables();
        WithTab(body, store);
    }

    private static void WithTab(Func<FinOpsTab, Task> body, DuckDbInitializer store)
    {
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            try
            {
                var tab = new FinOpsTab();
                typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, new LocalDataService(store));
                await body(tab);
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

    /* Every read throws. */
    private static DuckDbInitializer StoreWithNoTables() =>
        new(Path.Combine(Path.GetTempPath(), $"finops-failed-{Guid.NewGuid():N}.duckdb"));

    private static Task LoadAsync(FinOpsTab tab, string load, int serverId)
    {
        var method = typeof(FinOpsTab).GetMethod(load, Private)!;
        return (Task)method.Invoke(tab, method.GetParameters().Select((_, i) => i == 0 ? (object?)serverId : null).ToArray())!;
    }

    private static void ShowOneRow(FinOpsTab tab, string managerName)
    {
        var manager = typeof(FinOpsTab).GetField(managerName, Private)!.GetValue(tab)!;
        var row = manager.GetType().GetGenericArguments()[0];
        var rows = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(row))!;
        rows.Add(Activator.CreateInstance(row));
        manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [rows]);
    }
}
