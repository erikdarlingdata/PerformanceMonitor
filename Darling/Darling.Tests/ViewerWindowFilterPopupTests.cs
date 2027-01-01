/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.Windows;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>The column filter popup of the Viewer's history and drill-down windows, and of its Alert History and Job History tabs, lists a column's values and clears every filter at once.</summary>
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerWindowFilterPopupTests
{
    private const string ThemeUri = "pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml";
    private const string NoStore = "Host=127.0.0.1;Port=1;Username=x;Password=x;Database=x";

    [Theory]
    [InlineData(nameof(ProcedureHistoryWindow))]
    [InlineData(nameof(QueryStatsHistoryWindow))]
    [InlineData(nameof(QueryStoreHistoryWindow))]
    [InlineData(nameof(WaitDrillDownWindow))]
    [InlineData(nameof(AlertsHistoryTab))]
    [InlineData(nameof(JobHistoryTab))]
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
                        new ProcedureHistoryWindow(null!, 1, "Db", "dbo", "usp_Order", DateTime.UtcNow.AddHours(-1), DateTime.UtcNow),
                        "HistoryDataGrid", "ObjectType", "DeltaExecutions", (text, number) => new ViewerProcedureStatsHistoryRow { ObjectType = text, DeltaExecutions = number });
                    break;
                case nameof(QueryStatsHistoryWindow):
                    WindowFilterPopupProbe.Check(
                        new QueryStatsHistoryWindow(null!, 1, "S", "Db", "0x11", "SELECT 1", DateTime.UtcNow.AddHours(-1), DateTime.UtcNow),
                        "HistoryDataGrid", "QueryHash", "DeltaExecutions", (text, number) => new ViewerQueryStatsHistoryRow { QueryHash = text, DeltaExecutions = number });
                    break;
                case nameof(QueryStoreHistoryWindow):
                    WindowFilterPopupProbe.Check(
                        new QueryStoreHistoryWindow(null!, 1, "S", "Db", 11, 22, "SELECT 1", DateTime.UtcNow.AddHours(-1), DateTime.UtcNow),
                        "HistoryDataGrid", "ExecutionTypeDesc", "ExecutionCount", (text, number) => new ViewerQueryStoreHistoryRow { ExecutionTypeDesc = text, ExecutionCount = number });
                    break;
                case nameof(WaitDrillDownWindow):
                    WindowFilterPopupProbe.Check(
                        new WaitDrillDownWindow(null!, 1, "S", "SOS_SCHEDULER_YIELD", DateTime.UtcNow.AddHours(-1), DateTime.UtcNow),
                        "ResultsDataGrid", "DatabaseName", "CpuTimeMs", (text, number) => new ViewerQuerySnapshotRow { DatabaseName = text, CpuTimeMs = number });
                    break;
                case nameof(AlertsHistoryTab):
                    var alerts = new AlertsHistoryTab();
                    alerts.Initialize(new ViewerDataService(NoStore));
                    WindowFilterPopupProbe.Check<ViewerAlertRow>(
                        new Window { Content = alerts, Width = 1000, Height = 600 },
                        "AlertsDataGrid", "MetricName", "CurrentValueDisplay", (text, number) => new ViewerAlertRow
                        {
                            AlertTime = DateTime.UtcNow, MetricName = text, CurrentValue = number, ThresholdValue = 0, AlertSent = true,
                            NotificationType = "email", Muted = false,
                        },
                        rows => alerts.ShowAlerts(rows), ("AlertCountIndicator", "NoAlertsMessage"));
                    break;
                case nameof(JobHistoryTab):
                    var jobs = new JobHistoryTab();
                    jobs.Initialize(new ViewerDataService(NoStore));
                    WindowFilterPopupProbe.Check<ViewerJobHistoryRow>(
                        new Window { Content = jobs, Width = 1000, Height = 600 },
                        "JobHistoryDataGrid", "JobName", "RetriesDisplay", (text, number) => new ViewerJobHistoryRow { JobName = text, RetriesAttempted = (int)number },
                        rows =>
                        {
                            jobs.BindRows(rows);
                            /* What a finished load records: the count text needs both. */
                            Set(jobs, "_lastReadRowCount", rows.Count);
                            Set(jobs, "_lastRefreshed", DateTime.UtcNow);
                        }, ("JobCountIndicator", "NoJobsMessage"));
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

    private static void Set(JobHistoryTab tab, string field, object value) =>
        typeof(JobHistoryTab).GetField(field, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(tab, value);
}
