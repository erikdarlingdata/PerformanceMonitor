/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Windows;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>The column filter popup of Lite's history and drill-down windows lists a column's values and clears every filter at once.</summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class WindowFilterPopupTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml";

    [Theory]
    [InlineData(nameof(ProcedureHistoryWindow))]
    [InlineData(nameof(QueryStatsHistoryWindow))]
    [InlineData(nameof(QueryStoreHistoryWindow))]
    [InlineData(nameof(WaitDrillDownWindow))]
    public void TheWindowsFilterPopup_ListsTheValues_AndClearAllShowsEveryRow(string windowName) => StaTestThread.Run(() =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri(ThemeUri) };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            /* No data service: the window's own load fails into its summary line, and the test gives the grid its rows. */
            switch (windowName)
            {
                case nameof(ProcedureHistoryWindow):
                    WindowFilterPopupProbe.Check(
                        new ProcedureHistoryWindow(null!, 1, "S", "Db", "dbo", "usp_Order", 24, null, () => TimeZoneInfo.Utc, () => ServerClock.Utc),
                        "HistoryDataGrid", "ObjectType", "DeltaExecutions", (text, number) => new ProcedureStatsHistoryRow { ObjectType = text, DeltaExecutions = number });
                    break;
                case nameof(QueryStatsHistoryWindow):
                    WindowFilterPopupProbe.Check(
                        new QueryStatsHistoryWindow(null!, 1, "S", "Db", "0x11", 24, null, null, () => TimeZoneInfo.Utc, () => ServerClock.Utc),
                        "HistoryDataGrid", "QueryHash", "DeltaExecutions", (text, number) => new QueryStatsHistoryRow { QueryHash = text, DeltaExecutions = number });
                    break;
                case nameof(QueryStoreHistoryWindow):
                    WindowFilterPopupProbe.Check(
                        new QueryStoreHistoryWindow(null!, 1, "S", "Db", 11, 22, "SELECT 1", 24, null, () => TimeZoneInfo.Utc),
                        "HistoryDataGrid", "ExecutionTypeDesc", "ExecutionCount", (text, number) => new QueryStoreHistoryRow { ExecutionTypeDesc = text, ExecutionCount = number });
                    break;
                case nameof(WaitDrillDownWindow):
                    WindowFilterPopupProbe.Check(
                        new WaitDrillDownWindow(null!, 1, "S", "SOS_SCHEDULER_YIELD", 24, TimeZoneInfo.Utc),
                        "ResultsDataGrid", "DatabaseName", "CpuTimeMs", (text, number) => new QuerySnapshotRow { DatabaseName = text, CpuTimeMs = number });
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(windowName));
            }
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });
}
