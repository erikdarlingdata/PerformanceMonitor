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
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13510: what FinOps shows for a server does not depend on the server shown before it. The real tab is built on the STA thread, and the
/// server is changed the way the sidebar changes it.
/// </summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerFinOpsServerSwitchTests
{
    private static readonly BindingFlags Any = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

    [Fact]
    public void AColumnFilter_IsCleared_WhenTheSidebarSelectsAnotherServer()
    {
        var (before, after) = WithTab(tab =>
        {
            tab.SetServers([Server(1), Server(2)], 1);
            var managers = (Dictionary<DataGrid, IDataGridFilterManager>)Member(typeof(FinOpsTab).GetField("_filterManagers", Any)).GetValue(tab)!;
            var manager = managers[(DataGrid)tab.FindName("FinOpsDatabaseSizesDataGrid")];
            manager.SetFilter(new ColumnFilterState { ColumnName = "DatabaseName", Value = "only_on_server_1" });
            var set = manager.Filters.Count;
            tab.SelectServer(2);
            return (set, manager.Filters.Count);
        });

        Assert.Equal(1, before);
        Assert.Equal(0, after);
    }

    [Fact]
    public void AUtilizationBar_ComesBack_AfterAServerWithNoData()
    {
        var width = WithTab(tab =>
        {
            var bar = (Border)tab.FindName("FinOpsAvgCpuBar");
            bar.Width = 0; // what a load with no data does
            Member(typeof(FinOpsTab).GetMethod("SetBar", Any)).Invoke(null,
                [bar, tab.FindName("FinOpsAvgCpuFilled"), tab.FindName("FinOpsAvgCpuEmpty"), 40.0, true]);
            return bar.Width;
        });

        Assert.True(double.IsNaN(width), $"the bar keeps a fixed width of {width}, so it does not fill its column");
    }

    private static DarlingServer Server(int id) => new(id, $"finops-switch-{id}", $"finops-switch-{id}", true, 16);

    private static T Member<T>(T? member) where T : MemberInfo
    {
        Assert.True(member is not null, "a FinOpsTab member this test reaches by name has moved");
        return member!;
    }

    private static T WithTab<T>(Func<FinOpsTab, T> body) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var before = app.Resources.MergedDictionaries.ToList();
        app.Resources.MergedDictionaries.Clear();
        app.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") });
        try
        {
            return body(new FinOpsTab());
        }
        finally
        {
            app.Resources.MergedDictionaries.Clear();
            foreach (var dictionary in before)
            {
                app.Resources.MergedDictionaries.Add(dictionary);
            }
        }
    });
}
