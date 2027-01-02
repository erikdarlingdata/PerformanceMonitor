/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using Darling.Tests;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using ScottPlot.Plottables;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>The CPU Total line, the Plan Cache line and the system_health Entries grid (#12805).</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class PanelGapChartTests
{
    private const BindingFlags Instance = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public void TheCharts_DrawTotalCpuAndPlanCache()
    {
        OnTab(tab =>
        {
            var start = new DateTime(2026, 1, 1, 12, 0, 0);
            var cpu = new List<CpuUtilizationRow>
            {
                new() { SampleTime = start, SampleTimeUtc = start, SqlServerCpu = 30, OtherProcessCpu = 10, TotalCpu = 40 },
                new() { SampleTime = start.AddMinutes(1), SampleTimeUtc = start.AddMinutes(1), SqlServerCpu = 20 },
            };
            Invoke(tab, "UpdateCpuChart", cpu, 1, start, start.AddHours(1));
            var total = Line(tab, "CpuChart", "Total");
            Assert.Equal(40, total[0]);
            Assert.True(double.IsNaN(total[1]));

            Invoke(tab, "UpdateCpuChart", cpu.Skip(1).ToList(), 1, start, start.AddHours(1));
            Assert.DoesNotContain("Total", Lines(tab, "CpuChart").Select(l => l.LegendText));

            var memory = new List<MemoryTrendPoint> { new() { CollectionTime = start, PlanCacheMb = 2048 } };
            Invoke(tab, "UpdateMemoryChart", memory, new List<MemoryTrendPoint>(), 1, start, start.AddHours(1));
            Assert.Equal(2, Line(tab, "MemoryChart", "Plan Cache")[0]);
        });
    }

    [Fact]
    public void TheEntriesGrid_ListsNewestFirst_AndSaysWhenTheReadFailed()
    {
        OnTab(tab =>
        {
            var older = new DateTime(2026, 1, 1, 12, 0, 0);
            tab.ShowSystemHealthEntries(SystemHealthEntryRow.NewestFirst(new[]
            {
                new SystemHealthRecord { EventTime = older, SqlCpuUtilization = 1 },
                new SystemHealthRecord { EventTime = older.AddMinutes(5), SqlCpuUtilization = 2 },
            }, SystemEventRowFormat.Local));
            var grid = (DataGrid)tab.FindName("SystemHealthEntriesGrid");
            Assert.Equal(new long?[] { 2, 1 }, grid.Items.OfType<SystemHealthEntryRow>().Select(r => r.SqlCpuUtilization));

            tab.ShowSystemHealthEntriesReadFailed();
            var message = (TextBlock)tab.FindName("SystemHealthEntriesNoDataMessage");
            Assert.Empty(grid.Items);
            Assert.Equal(Visibility.Visible, message.Visibility);
            Assert.Equal(ServerTab.SystemHealthEntriesFailedText, message.Text);
        });
    }

    private static Scatter[] Lines(ServerTab tab, string chart) =>
        ((WpfPlot)tab.FindName(chart)).Plot.GetPlottables<Scatter>().ToArray();

    private static double[] Line(ServerTab tab, string chart, string legend) =>
        Lines(tab, chart).Single(l => l.LegendText == legend).Data.GetScatterPoints().Select(p => p.Y).ToArray();

    private static void Invoke(ServerTab tab, string method, params object?[] args) =>
        typeof(ServerTab).GetMethod(method, Instance)!.Invoke(tab, args);

    private static void OnTab(Action<ServerTab> assert)
    {
        var dir = Path.Combine(Path.GetTempPath(), "PanelGaps_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(dir);
        try
        {
            using var duckDb = new DuckDbInitializer(Path.Combine(dir, "test.duckdb"));
            StaTestThread.Run(() =>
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
                    var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "panel-gaps", DisplayName = "panel-gaps", IsEnabled = true };
                    assert(new ServerTab(server, duckDb, new CredentialResolver(new CredentialService(), null)));
                }
                finally
                {
                    if (added is not null)
                    {
                        app.Resources.MergedDictionaries.Remove(added);
                    }
                }
                return true;
            });
        }
        finally
        {
            try { Directory.Delete(dir, recursive: true); } catch { /* best-effort cleanup */ }
        }
    }
}
