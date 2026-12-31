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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
/// <summary>
/// The viewer tabs' own loads, run unshown against a seeded store: the rows a number on screen is computed from are the ones the
/// picked range and filters name, and a count cut at the read's cap says so.
/// </summary>
[Collection("application-theme")]
public sealed class ViewerTabScopeLiveTests
{
    private const int ServerId = -973101;
    private const string ServerName = "viewer-tab-scope";

    private static string? Connection => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheBlockingStatsCharts_DrawOnlyTheSavedFilterDatabase()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Connection), "Set DARLING_TEST_PG to run the live viewer tab tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Connection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        var at = Naive(DateTime.UtcNow.AddMinutes(-20));
        foreach (var (database, waitMs) in new[] { ("DeskA", 1000L), ("DeskB", 9000L) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms) VALUES ($1, $2, $3, $4, $2, $5, 55, 60, $6)",
                CollectionIdGenerator.Next(), at, ServerId, ServerName, database, waitMs);
        }

        var store = new ViewerServerStore(Path.Combine(Path.GetTempPath(), "TabScope_" + Guid.NewGuid().ToString("N") + ".json"));
        store.SetViewFilterDatabases(ServerName, ["DeskA"]);

        InTheme(async () =>
        {
            var tab = new ViewerServerTab(viewer, new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16), serverStore: store);
            try
            {
                Named<TabControl>(tab, "BlockingSubTabs").SelectedIndex = 1;
                await Load(tab, "LoadBlockingAsync", new object?[] { null });

                Assert.Equal(1000, Highest(tab, "BlockingDurationChart"));
                Assert.Equal(1000, Highest(tab, "BlockingTotalDurationChart"));
            }
            finally
            {
                tab.Dispose();
            }
        });
    }

    /// <summary>#13662: two databases of a case-sensitive server are two picks, saved and new, and one of them alone is not "All".</summary>
    [Fact]
    public async Task TheDatabasePicker_KeepsTwoNamesThatDifferOnlyByCase()
    {
        await using var viewer = new ViewerDataService("Host=127.0.0.1;Port=1;Username=none;Database=none");
        var store = new ViewerServerStore(Path.Combine(Path.GetTempPath(), "TabScope_" + Guid.NewGuid().ToString("N") + ".json"));
        store.SetViewFilterDatabases(ServerName, ["SALES", "Sales"]);

        InTheme(() =>
        {
            const BindingFlags hidden = BindingFlags.Instance | BindingFlags.NonPublic;
            var tab = new ViewerServerTab(viewer, new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16), serverStore: store);
            try
            {
                var picked = (HashSet<string>)typeof(ViewerServerTab).GetField("_selectedDatabases", hidden)!.GetValue(tab)!;
                Assert.Equal(new[] { "SALES", "Sales" }, picked.Order(StringComparer.Ordinal));

                void Pick(params (string Name, bool Ticked)[] boxes)
                {
                    typeof(ViewerServerTab).GetField("_databaseFilterItems", hidden)!.SetValue(tab,
                        boxes.Select(b => new SelectableItem { DisplayName = b.Name, IsSelected = b.Ticked }).ToList());
                    typeof(ViewerServerTab).GetField("_databaseFilterCollectedNames", hidden)!.SetValue(tab, boxes.Select(b => b.Name).ToList());
                    typeof(ViewerServerTab).GetMethod("SyncSelectedDatabasesFromItems", hidden)!.Invoke(tab, null);
                }

                Pick(("Orders", false), ("SALES", true), ("Sales", true));
                Assert.Equal(new[] { "SALES", "Sales" }, picked.Order(StringComparer.Ordinal));

                Pick(("SALES", true), ("Sales", false));
                Assert.Equal(new[] { "SALES" }, picked);
            }
            finally
            {
                tab.Dispose();
            }

            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task TheJobHistoryTab_ReadsThePickedRangeAndStatus()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Connection), "Set DARLING_TEST_PG to run the live viewer tab tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Connection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        var now = DateTime.UtcNow;
        foreach (var (minutesAgo, job, status) in new[]
        {
            (300, "before-the-range", 0), (120, "failed-inside", 0), (110, "succeeded-inside", 1), (10, "after-the-range", 0),
        })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, step_id, run_status, run_datetime, run_duration_seconds, retries_attempted) VALUES ($1, $2, $3, $4, $1, $5, $5, true, 0, $6, $2, 5, 0)",
                CollectionIdGenerator.Next(), Naive(now.AddMinutes(-minutesAgo)), ServerId, ServerName, job, status);
        }

        InTheme(async () =>
        {
            var tab = new JobHistoryTab();
            tab.Initialize(viewer);
            Named<ComboBox>(tab, "StatusFilterComboBox").SelectedIndex = 1;   // Failed
            Named<TimeRangePicker>(tab, "TimeRangePickerControl").Value = TimeRangeSpec.FixedRange(now.AddHours(-3), now.AddHours(-1));
            await tab.RefreshJobsAsync();

            Assert.Equal(new[] { "failed-inside" }, Named<DataGrid>(tab, "JobHistoryDataGrid").Items.OfType<ViewerJobHistoryRow>().Select(r => r.JobName));
        });
    }

    [Fact]
    public async Task TheJobHistoryCount_KeepsTheNewestLabel_OnACutRead_AfterAColumnFilterToo()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Connection), "Set DARLING_TEST_PG to run the live viewer tab tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Connection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO job_history (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, step_id, run_status, run_datetime, run_duration_seconds, retries_attempted) " +
            "SELECT g, $1 - g * INTERVAL '1 second', $2, $3, g, 'job', CASE WHEN g <= 7 THEN 'seven' ELSE 'rest' END, true, 0, 1, $1 - g * INTERVAL '1 second', 5, 0 FROM generate_series(1, 2001) AS g",
            Naive(DateTime.UtcNow.AddMinutes(-5)), ServerId, ServerName);

        InTheme(async () =>
        {
            var tab = new JobHistoryTab();
            tab.Initialize(viewer);
            await tab.RefreshJobsAsync();
            var count = Named<TextBlock>(tab, "JobCountIndicator");
            Assert.Equal("2,000 runs (showing the newest 2,000)", count.Text);

            var filter = new FilterAppliedEventArgs
            {
                FilterState = new ColumnFilterState { ColumnName = "JobName", Operator = FilterOperator.Equals, Value = "seven" },
            };
            typeof(JobHistoryTab).GetMethod("FilterPopup_FilterApplied", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(tab, [null, filter]);
            Assert.Equal("7 runs (showing the newest 2,000)", count.Text);
        });
    }

    [Fact]
    public void EveryFinOpsPicker_OffersOnlyRollingRangesItsReadCanTake()
    {
        InTheme(() =>
        {
            var tab = new FinOpsTab();
            foreach (var (name, unit) in new[]
            {
                ("FinOpsResourceUsageTimeRangeCombo", RollingUnitRule.Hour), ("FinOpsWaitStatsTimeRangeCombo", RollingUnitRule.Hour),
                ("FinOpsExpensiveQueriesTimeRangeCombo", RollingUnitRule.Hour), ("FinOpsHighImpactTimeRangeCombo", RollingUnitRule.Hour),
                ("FinOpsObjectHeatmapWindowCombo", RollingUnitRule.Day),
            })
            {
                var picker = Named<TimeRangePicker>(tab, name);
                Assert.True(picker.Compact, name);
                Assert.Equal(unit, picker.RollingUnit);
                Assert.True(RollingUnitRule.Admits(picker.Value, unit), name);
            }

            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task TheUtilizationCards_ShowDashes_ForAServerWithNoCpuSample()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Connection), "Set DARLING_TEST_PG to run the live viewer tab tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Connection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        /* The utilization read returns no row without a memory sample. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, available_physical_memory_mb, target_server_memory_mb, total_server_memory_mb, buffer_pool_mb) VALUES ($1, $2, $3, $4, 16000, 8000, 12000, 12000, 8000)",
            CollectionIdGenerator.Next(), Naive(DateTime.UtcNow.AddMinutes(-5)), ServerId, ServerName);
        var store = new ViewerServerStore(Path.Combine(Path.GetTempPath(), "TabScope_" + Guid.NewGuid().ToString("N") + ".json"));

        InTheme(async () =>
        {
            var tab = new FinOpsTab();
            tab.Initialize(viewer, store);
            tab.SetServers([new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16)], ServerId);
            await Load(tab, "LoadFinOpsUtilizationAsync", [null]);

            foreach (var name in new[] { "FinOpsAvgCpuText", "FinOpsP95CpuText", "FinOpsMaxCpuText" })
            {
                Assert.Equal("-", Named<TextBlock>(tab, name).Text);
            }

            Assert.Equal(Visibility.Collapsed, Named<FrameworkElement>(tab, "FinOpsDbSizeChartGroup").Visibility);
        });
    }

    [Fact]
    public async Task TheManageServersList_StampsEachRowWithItsOwnServersClock()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Connection), "Set DARLING_TEST_PG to run the live viewer tab tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(Connection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = await OpenAsync(scratch.ConnectionString, ct);
        var now = DateTime.UtcNow;
        foreach (var (serverId, offsetMinutes) in new[] { (9401, 330), (9402, -420) })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO config_monitored_servers (server_id, name, host, is_enabled) VALUES ($1, $2, $2, TRUE)",
                serverId, "clock-" + serverId.ToString(CultureInfo.InvariantCulture));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES ($1, $2, $1, 'row-clock', 'Enterprise Edition', '16.0.4085.2', 'RTM', 3, $3)",
                serverId, Naive(now.AddHours(-1)), offsetMinutes);
        }

        var store = new ViewerServerStore(Path.Combine(Path.GetTempPath(), "TabScope_" + Guid.NewGuid().ToString("N") + ".json"));
        var profiles = new ViewerProfileStore(store, Path.Combine(Path.GetTempPath(), "TabScope_" + Guid.NewGuid().ToString("N") + ".json"));

        InTheme(async () =>
        {
            var window = new ManageServersWindow(store, profiles, viewer);
            await Load(window, "RefreshGridAsync", []);

            Assert.Equal(
                new[] { 330, -420 },
                Named<DataGrid>(window, "ServersGrid").Items.OfType<ManagedServerListItem>()
                    .OrderBy(i => i.Row.ServerId).Select(i => i.Clock!.OffsetMinutesAt(now)));
        });
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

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

    private static Task Load(object tab, string method, object?[] args) =>
        (Task)tab.GetType().GetMethods(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(m => m.Name == method && m.GetParameters().Length == args.Length)
            .Invoke(tab, args)!;

    private static T Named<T>(FrameworkElement tab, string name) => (T)tab.FindName(name);

    private static double Highest(FrameworkElement tab, string chart) =>
        Named<WpfPlot>(tab, chart).Plot.GetPlottables<ScottPlot.Plottables.Scatter>()
            .SelectMany(s => s.Data.GetScatterPoints()).Max(p => p.Y);
}
