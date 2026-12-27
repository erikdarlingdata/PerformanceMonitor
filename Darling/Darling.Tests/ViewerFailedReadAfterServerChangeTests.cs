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
using PerformanceMonitor.Collectors;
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

    /* A SQL Server target's recommendation checks each swallow their own failure, so only the AWS read of a PostgreSQL target fails the load. */
    private static DarlingServer Aurora(DarlingServer server) =>
        new(server.ServerId, server.ServerName, server.ServerName, true, null, engineKind: MonitoredEngineKind.AuroraPostgres);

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
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            if (!app.Resources.Contains("NumericCell"))
            {
                app.Resources.MergedDictionaries.Add(new ResourceDictionary
                {
                    Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
                });
            }

            DarlingServer[] servers = gridName == "FinOpsRecommendationsDataGrid" ? [Aurora(First), Aurora(Second)] : [First, Second];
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

    private static IList OneRow(Type rowType)
    {
        var rows = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(rowType))!;
        rows.Add(System.Runtime.CompilerServices.RuntimeHelpers.GetUninitializedObject(rowType));
        return rows;
    }
}
