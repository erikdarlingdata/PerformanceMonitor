/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using System.Windows;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own scratch database through ScratchPostgres. */
/// <summary>
/// #4766: a viewer chart's X value is the naive-UTC instant. The display mode applies to TEXT only: the axis ticks and the
/// hover and crosshair labels are worded in the display zone, here the monitored server's own clock. A chart that plots a
/// display-time X, or words its axis or hover in another zone, is wrong by the server's offset and nothing on the screen
/// says so.
/// </summary>
[Collection("application-theme")]
public sealed class ViewerChartUtcFrameTests
{
    private const int ServerId = -973114;
    private const string ServerName = "viewer-chart-frame";
    private const int OffsetMinutes = -420;

    [Fact]
    public async Task TheServerTabsCharts_PlotTheStoredInstant_AndWordItOnTheServersClock()
    {
        var store = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(store), "Set DARLING_TEST_PG to run the live viewer chart test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(store!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var recent = DateTime.UtcNow.AddMinutes(-20);
        var at = new DateTime(recent.Year, recent.Month, recent.Day, recent.Hour, recent.Minute, 0, DateTimeKind.Unspecified);
        Task Seed(string sql, params object[] more) => DarlingMcpTestData.ExecAsync(connection, ct, sql,
            new object[] { CollectionIdGenerator.Next(), at, ServerId, ServerName }.Concat(more).ToArray());

        await Seed("INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $5, 40, 5)",
            at.AddMinutes(OffsetMinutes));
        await Seed("INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb) VALUES ($1, $2, $3, $4, 65536, 50000, 60000, 40000)");
        await Seed("INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_waiting_requests_count, delta_wait_time_ms, delta_max_wait_time_ms, sample_interval_seconds) VALUES ($1, $2, $3, $4, 'BUFFER', 10, 2000, 5, 5, 1000, 1, 60)");
        await Seed("INSERT INTO session_stats (collection_id, collection_time, server_id, server_name, program_name, connection_count, running_count, sleeping_count, dormant_count) VALUES ($1, $2, $3, $4, 'App1', 7, 1, 6, 0)");
        await Seed("INSERT INTO cpu_scheduler_stats (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count, total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, total_active_request_count, total_queued_request_count, total_blocked_task_count, total_active_parallel_thread_count, runnable_percent, worker_thread_exhaustion_warning, runnable_tasks_warning, blocked_tasks_warning, queued_requests_warning, total_physical_memory_kb, available_physical_memory_kb, physical_memory_pressure_warning, total_node_count, nodes_online_count, offline_cpu_count, offline_cpu_warning) VALUES ($1, $2, $3, $4, 512, 8, 8, 60, 5, 100, 7.5, 40, 12, 2, 20, 12.5, false, true, false, true, 65536000, 32768000, false, 1, 1, 0, false)");
        var fixture = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "sp_server_diagnostics_system.xml"));
        var xml = Regex.Replace(fixture, "timestamp=\"[^\"]*\"", "timestamp=\"" + at.ToString("yyyy-MM-ddTHH:mm:ss.000'Z'", CultureInfo.InvariantCulture) + "\"");
        await Seed("INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml) VALUES ($1, $2, $3, $4, $2, $5, $6)",
            SystemHealthParser.SpServerDiagnosticsEvent, xml);

        InTheme(async () =>
        {
            var modeBefore = ViewerTimeHelper.CurrentDisplayMode;
            var clockBefore = ViewerTimeHelper.ActiveServerClock;
            var tab = new ViewerServerTab(viewer, new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16));
            try
            {
                ViewerTimeHelper.CurrentDisplayMode = TimeDisplayMode.ServerTime;
                ViewerTimeHelper.ActiveServerClock = ServerClock.FixedOffset(OffsetMinutes);
                foreach (var load in new[]
                {
                    "LoadOverviewChartsAsync", "LoadCpuAsync", "LoadMemoryAsync", "LoadLatchSpinlockAsync", "LoadSessionStatsAsync", "LoadSystemEventsAsync",
                })
                {
                    await Load(tab, load, new object?[] { null });
                }

                var lanes = (FrameworkElement)tab.FindName("OverviewLanes");
                var wrong = new List<string>();
                foreach (var (host, name) in new (FrameworkElement Host, string Name)[]
                {
                    (lanes, "CpuChart"), (lanes, "MemoryChart"), (tab, "CpuChart"), (tab, "CpuSchedulerChart"), (tab, "MemoryChart"),
                    (tab, "LatchStatsChart"), (tab, "SessionStatsChart"), (tab, "CpuComparisonChart"),
                })
                {
                    var chart = (WpfPlot)host.FindName(name);
                    var label = (host == lanes ? "Overview lane " : "") + name;
                    var drawn = chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>()
                        .SelectMany(s => s.Data.GetScatterPoints()).Select(p => p.X).ToList();
                    if (!drawn.Any(x => Math.Abs(x - at.ToOADate()) < 1.0 / 86400))
                    {
                        wrong.Add($"{label}: no point at {at:HH:mm} UTC, it drew {string.Join(", ", drawn.Where(x => x > 0).Take(4).Select(x => DateTime.FromOADate(x).ToString("HH:mm", CultureInfo.InvariantCulture)))}");
                    }

                    if (chart.Plot.Axes.Bottom.TickGenerator is not DisplayZoneTickGenerator ticks || OffsetOf(Field(ticks, "_zone")) != OffsetMinutes)
                    {
                        wrong.Add($"{label}: its axis is not on the server's clock");
                    }
                }

                var hovers = typeof(ViewerServerTab).GetFields(BindingFlags.Instance | BindingFlags.NonPublic)
                    .Where(f => f.FieldType.Name == "ChartHoverHelper")
                    .Select(f => (f.Name, Hover: f.GetValue(tab)))
                    .Where(h => h.Hover is not null)
                    .ToList();
                Assert.True(hovers.Count >= 35, $"only {hovers.Count} hover helpers were found on the tab");
                wrong.AddRange(hovers.Where(h => OffsetOf(Field(h.Hover!, "_displayZone")) != OffsetMinutes)
                    .Select(h => $"{h.Name}: its hover is not on the server's clock"));

                var crosshair = Field(lanes, "_crosshairManager")!;
                if (OffsetOf(crosshair.GetType().GetProperty("DisplayZoneProvider")!.GetValue(crosshair)) != OffsetMinutes)
                {
                    wrong.Add("Overview lanes: the crosshair is not on the server's clock");
                }

                Assert.True(wrong.Count == 0, string.Join("\n", wrong));
            }
            finally
            {
                tab.Dispose();
                ViewerTimeHelper.CurrentDisplayMode = modeBefore;
                ViewerTimeHelper.ActiveServerClock = clockBefore;
            }
        });
    }

    private static object? Field(object owner, string name) =>
        owner.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(owner);

    /// <summary>The offset from UTC, in minutes, of the zone a chart's text is worded in. Null when it was given none.</summary>
    private static int? OffsetOf(object? zone) =>
        zone is Func<TimeZoneInfo> provider ? (int)provider().BaseUtcOffset.TotalMinutes : null;

    private static Task Load(object tab, string method, object?[] args) =>
        (Task)tab.GetType().GetMethods(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(m => m.Name == method && m.GetParameters().Length == args.Length)
            .Invoke(tab, args)!;

    private static void InTheme(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary[] theme =
        [
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        ];
        foreach (var dictionary in theme)
        {
            app.Resources.MergedDictionaries.Add(dictionary);
        }

        try
        {
            await body();
        }
        finally
        {
            foreach (var dictionary in theme)
            {
                app.Resources.MergedDictionaries.Remove(dictionary);
            }
        }
    });
}
