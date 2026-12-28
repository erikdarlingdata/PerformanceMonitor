/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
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
using Darling.Tests;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4766: a chart's X is the sample's naive-UTC instant, as stored, and only the text drawn on it (ticks, hover,
/// crosshair, summary) is in the tab's display zone, here the monitored server's own clock. The "Compare to" lines
/// are the same wall-clock hours on that server's clock, put back on the current axis by the same rule. A chart that
/// plots a display-time X, follows another tab's clock or reads another window is wrong by hours and nothing on the
/// screen says so. The tabs and windows here are never shown: their own loads run over seeded DuckDB rows.
/// </summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class ChartUtcFrameBehaviourTests : IClassFixture<SharedDuckDbFixture>
{
    private const int OffsetMinutes = -420;
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static readonly string[] Lanes = ["CpuChart", "WaitStatsChart", "BlockingChart", "MemoryChart", "FileIoChart"];

    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 4766000;

    public ChartUtcFrameBehaviourTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    [Fact]
    public void TheOverviewLanesAndTheCpuChart_PlotTheStoredInstant_AndWordItOnTheTabsOwnClock()
    {
        var at = Recent();

        WithTab(async (tab, serverId) =>
        {
            await SeedSampleAsync(serverId, at, at.AddMinutes(OffsetMinutes));
            /* The clock of whichever tab is selected. This tab's charts must not take it. */
            ServerTimeHelper.ActiveServerClock = ServerClock.Utc;

            await Call(tab, "RefreshOverviewAsync", 4, null, null);
            await Call(tab, "RefreshCpuAsync", 4, null, null);

            var lanes = (CorrelatedTimelineLanesControl)tab.FindName("CorrelatedLanes");
            var wrong = new List<string>();
            foreach (var lane in Lanes)
            {
                Check(wrong, "Overview " + lane, (WpfPlot)lanes.FindName(lane), at);
            }

            Check(wrong, "CPU tab chart", (WpfPlot)tab.FindName("CpuChart"), at);
            CheckZone(wrong, "CPU tab hover", Field(Field(tab, "_cpuHover")!, "_displayZone"));
            var crosshair = Field(lanes, "_crosshairManager")!;
            CheckZone(wrong, "Overview crosshair", crosshair.GetType().GetProperty("DisplayZoneProvider")!.GetValue(crosshair));
            Assert.True(wrong.Count == 0, string.Join("\n", wrong));
        });
    }

    /// <summary>
    /// 8 March 2026 is the day a US Eastern clock springs forward. 16:00 to 18:00 UTC is 12:00 to 14:00 there, and
    /// the same hours yesterday, still on winter time, are 17:00 to 19:00 UTC: 23 real hours earlier. A sample from
    /// 17:30 UTC on 7 March (12:30) belongs under 16:30 UTC on 8 March (12:30), on every lane.
    /// </summary>
    [Fact]
    public void TheComparisonLines_ShowTheSameWallHoursOnTheTabsOwnClock_AcrossAClockChange()
    {
        var from = new DateTime(2026, 3, 8, 16, 0, 0, DateTimeKind.Unspecified);
        var to = from.AddHours(2);

        WithTab(async (tab, serverId) =>
        {
            await SeedSampleAsync(serverId, from.AddMinutes(45), from.AddMinutes(45).AddHours(-4));
            foreach (var baseline in new[] { new DateTime(2026, 3, 7, 17, 30, 0), new DateTime(2026, 3, 7, 18, 30, 0) })
            {
                await SeedSampleAsync(serverId, baseline, baseline.AddHours(-5));
            }

            typeof(ServerTab).GetField("_serverClock", Private)!.SetValue(tab, ServerClock.Resolve("Eastern Standard Time", -300));
            ServerTimeHelper.ActiveServerClock = ServerClock.Utc;
            typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
            ((ComboBox)tab.FindName("CompareToCombo")).SelectedIndex = 1; // Yesterday

            await Call(tab, "RefreshOverviewAsync", 4, from, to);

            var lanes = (FrameworkElement)tab.FindName("CorrelatedLanes");
            var missing = new List<string>();
            foreach (var lane in Lanes)
            {
                var drawn = Xs((WpfPlot)lanes.FindName(lane));
                foreach (var expected in new[] { from.AddMinutes(30), from.AddMinutes(90) })
                {
                    if (!drawn.Any(x => Near(x, expected)))
                    {
                        missing.Add($"{lane}: no comparison point at {expected:HH:mm}, it drew {Words(drawn)}");
                    }
                }
            }

            Assert.True(missing.Count == 0, string.Join("\n", missing));
        });
    }

    /// <summary>The three History windows, opened from a grid of a server 7 hours behind UTC: the chart plots the
    /// collection time as stored, and its axis, hover and summary are worded in the zone the window was given.</summary>
    [Fact]
    public void TheHistoryWindows_PlotTheCollectionTimeAsTheInstant_AndWordItInTheirZone()
    {
        var at = Recent();
        var clock = ServerClock.FixedOffset(OffsetMinutes);
        Func<TimeZoneInfo> zone = () => clock.AsTimeZone();

        WithTab(async (_, serverId) =>
        {
            await SeedHistoryAsync(serverId, at);
            var data = new LocalDataService(_duckDb);
            var wrong = new List<string>();
            foreach (var window in new Window[]
            {
                new QueryStatsHistoryWindow(data, serverId, "S", "Db", "0x11", 24, null, null, zone, () => clock),
                new ProcedureHistoryWindow(data, serverId, "S", "Db", "dbo", "usp_Frame", 24, null, zone, () => clock),
                new QueryStoreHistoryWindow(data, serverId, "S", "Db", 11, 22, "SELECT 1", 24, null, zone),
            })
            {
                var name = window.GetType().Name;
                await (Task)window.GetType().GetMethod("LoadHistoryAsync", Private)!.Invoke(window, [])!;

                var summary = ((TextBlock)window.FindName("SummaryText")).Text;
                if (!summary.Contains(at.AddMinutes(OffsetMinutes).ToString("MM/dd HH:mm"), StringComparison.Ordinal))
                {
                    wrong.Add($"{name}: its summary does not word the sample on the window's clock: {summary}");
                }

                Check(wrong, name, (WpfPlot)window.FindName("HistoryChart"), at);
                if (Field(window, "_chartHover") is { } hover)
                {
                    CheckZone(wrong, name + " hover", Field(hover, "_displayZone"));
                }
                else
                {
                    wrong.Add($"{name}: no chart was drawn");
                }
            }

            Assert.True(wrong.Count == 0, string.Join("\n", wrong));
        });
    }

    private static DateTime Recent()
    {
        var recent = DateTime.UtcNow.AddMinutes(-20);
        return new DateTime(recent.Year, recent.Month, recent.Day, recent.Hour, recent.Minute, 0, DateTimeKind.Unspecified);
    }

    /// <summary>A tab on a server 7 hours behind UTC, in Server Time display, never shown.</summary>
    private void WithTab(Func<ServerTab, int, Task> body)
    {
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = "chart-frame-tab-test", DisplayName = "chart-frame-tab-test", IsEnabled = true,
        };
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            var clockBefore = ServerTimeHelper.ActiveServerClock;
            var modeBefore = ServerTimeHelper.CurrentDisplayMode;
            ServerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null), utcOffsetMinutes: OffsetMinutes);
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                await body(tab, serverId);
            }
            finally
            {
                tab.StopRefresh();
                ServerTimeHelper.ActiveServerClock = clockBefore;
                ServerTimeHelper.CurrentDisplayMode = modeBefore;
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });
    }

    private static Task Call(ServerTab tab, string method, params object?[] args) =>
        (Task)typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args)!;

    private static object? Field(object owner, string name) => owner.GetType().GetField(name, Private)!.GetValue(owner);

    private static List<double> Xs(WpfPlot chart) =>
        chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>().SelectMany(s => s.Data.GetScatterPoints()).Select(p => p.X)
            .Concat(chart.Plot.GetPlottables<ScottPlot.Plottables.BarPlot>().SelectMany(b => b.Bars).Select(b => b.Position))
            .ToList();

    private static bool Near(double x, DateTime expected) => Math.Abs(x - expected.ToOADate()) < 1.0 / 86400;

    private static string Words(List<double> drawn) =>
        string.Join(", ", drawn.Where(x => x > 0).Take(6).Select(x => DateTime.FromOADate(x).ToString("MM-dd HH:mm")));

    private static void Check(List<string> wrong, string name, WpfPlot chart, DateTime at)
    {
        var drawn = Xs(chart);
        if (!drawn.Any(x => Near(x, at)))
        {
            wrong.Add($"{name}: no point at {at:HH:mm} UTC, it drew {Words(drawn)}");
        }

        CheckZone(wrong, name + " axis",
            chart.Plot.Axes.Bottom.TickGenerator is DisplayZoneTickGenerator ticks ? Field(ticks, "_zone") : null);
    }

    private static void CheckZone(List<string> wrong, string name, object? zone)
    {
        if (zone is not Func<TimeZoneInfo> provider || (int)provider().BaseUtcOffset.TotalMinutes != OffsetMinutes)
        {
            wrong.Add($"{name}: not on the server's clock");
        }
    }

    /// <summary>One CPU, wait, memory, file I/O and blocking sample collected at <paramref name="at"/> (UTC);
    /// <paramref name="serverLocal"/> is the same instant on the server's own clock, as sys.dm_os_ring_buffers gives it.</summary>
    private Task SeedSampleAsync(int serverId, DateTime at, DateTime serverLocal)
    {
        var time = $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'";
        var local = $"TIMESTAMP '{serverLocal:yyyy-MM-dd HH:mm:ss}'";
        return ExecuteAsync(
            $@"INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc,
                   sqlserver_cpu_utilization, other_process_cpu_utilization)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', {local}, {time}, 40, 5)",
            $@"INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms,
                   signal_wait_time_ms, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms, sample_interval_seconds)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'PAGEIOLATCH_SH', 10, 6000, 10, 5, 3000, 5, 60)",
            $@"INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb,
                   available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 65536, 1000, 60000, 50000, 40000)",
            $@"INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, file_type,
                   physical_name, size_mb, delta_reads, delta_writes, delta_read_bytes, delta_write_bytes, delta_stall_read_ms,
                   delta_stall_write_ms, sample_interval_seconds)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', 'db_data', 'ROWS', 'db.mdf', 100, 100, 100, 8192, 8192, 500, 500, 60)",
            $@"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, wait_time_ms)
               VALUES ({++_nextId}, {time}, {time}, {serverId}, 'S', 1000)");
    }

    /// <summary>One query, procedure and Query Store interval collected at <paramref name="at"/> (UTC).</summary>
    private Task SeedHistoryAsync(int serverId, DateTime at)
    {
        var time = $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'";
        var began = $"TIMESTAMP '{at.AddMinutes(-10):yyyy-MM-dd HH:mm:ss}'";
        return ExecuteAsync(
            $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                   last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', '0x11', '0x11', {time}, 10, 100, 200, 1, 'SELECT 1')",
            $@"INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
                   object_type, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', 'dbo', 'usp_Frame', 'SQL_STORED_PROCEDURE', {time}, 10, 100, 200)",
            $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
                   execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
                   avg_duration_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, runtime_stats_interval_id, interval_start_time_utc)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', 11, 22, 'Regular', {began}, {time}, 'SELECT 1', '0x0000000000000011',
                   10, 100, 200, 1, 1, 1, {at.Ticks / TimeSpan.TicksPerHour}, {began})");
    }

    private async Task ExecuteAsync(params string[] statements)
    {
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        foreach (var sql in statements)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
    }
}
