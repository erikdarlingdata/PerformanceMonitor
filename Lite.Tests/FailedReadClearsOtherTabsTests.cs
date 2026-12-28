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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13806: on the tabs from Perfmon to Long Queries a failed read leaves none of the earlier figures, says why in their place and is
/// returned for the status line, until a read answers again.
/// </summary>
[Collection("server-time-helper")]
[InMemoryCredentials]
public sealed class FailedReadClearsOtherTabsTests : IDisposable
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly DateTime Day = new(2026, 11, 1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly DuckDbInitializer _noTables; // every read of it throws

    public FailedReadClearsOtherTabsTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "FailedReadClears_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _noTables = new DuckDbInitializer(Path.Combine(_tempDir, "empty.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        _noTables.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    [Theory]
    [InlineData(9, "RefreshPerfmonAsync", "PerfmonChart", null)]
    [InlineData(10, "RefreshRunningJobsAsync", "RunningJobsGrid", "RunningJobsNoDataMessage")]
    [InlineData(11, "RefreshConfigurationAsync", "ServerConfigGrid", "ServerConfigNoDataMessage")]
    [InlineData(12, "RefreshDailySummaryAsync", "DailyCalendar", null)]
    [InlineData(13, "RefreshLatchSpinlockAsync", "LatchStatsChart", null)]
    [InlineData(14, "RefreshSessionStatsAsync", "SessionStatsChart", null)]
    [InlineData(15, "RefreshCollectionHealthAsync", "CollectionLogGrid", null)]
    [InlineData(16, "RefreshSystemEventsAsync", "SchedulerIssuesGrid", "SchedulerIssuesNoDataMessage")]
    [InlineData(17, "RefreshConfigChangesAsync", "ServerConfigChangesGrid", "ServerConfigChangesNoDataMessage")]
    [InlineData(18, "RefreshLongQueriesAsync", "LongQueryCompletionsGrid", null)]
    public Task AFailedRead_ClearsTheTab_AndSaysWhy_UntilTheNextGoodRead(int tabIndex, string method, string surface, string? message) => WithTabAsync(async (tab, id) =>
    {
        Seed(id);
        typeof(ServerTab).GetField("_isLongQueryTraceEnabled", Private)!.SetValue(tab, (Func<bool>)(() => true));
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = tabIndex;
        if (tabIndex == 16) ((TabControl)tab.FindName("SystemEventsSubTabControl")).SelectedIndex = 2;
        var failing = false;
        if (tabIndex is 12 or 16)
        {
            tab.StripReadsOverride = (what, _) => failing ? Task.FromException<object>(new InvalidOperationException("no answer"))
                : Task.FromResult<object>(what == "DailyCalendar"
                    ? new List<DailySummaryRow> { new() { SummaryDate = Day } }
                    : new List<SchedulerIssueRow> { new(new SchedulerIssueRecord { EventTime = Day }) });
        }

        Task<string?> Load() => FailureOfAsync((Task)Call(tab, method, tabIndex == 15
            ? [24, Day, Day.AddDays(1), CancellationToken.None]
            : [24, Day, Day.AddDays(1)])!);

        Assert.Null(await Load());
        Assert.True(Figures(tab, surface) > 0, "the good read drew nothing");
        var before = Said(tab, surface, message);

        failing = true;
        var data = SwapData(tab, new LocalDataService(_noTables));
        var failure = await Load();
        Assert.Equal(0, Figures(tab, surface));
        var said = Said(tab, surface, message);
        Assert.False(string.IsNullOrWhiteSpace(said), "nothing stands in place of the figures");
        Assert.NotEqual(before, said);
        Assert.False(string.IsNullOrWhiteSpace(failure), "the load did not report the failure");

        failing = false;
        SwapData(tab, data);
        Assert.Null(await Load());
        Assert.True(Figures(tab, surface) > 0, "the good read after the failed one drew nothing");
        Assert.Equal(before, Said(tab, surface, message));
    });

    /// <summary>The failure of every tab reaches the pass, which keeps "Last refresh" from being written.</summary>
    [Fact]
    public Task EveryTabsFailure_ReachesTheRefreshPass() => WithTabAsync(async (tab, id) =>
    {
        SwapData(tab, new LocalDataService(_noTables));
        var silent = new List<int>();
        for (var tabIndex = 9; tabIndex <= 18; tabIndex++)
        {
            ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = tabIndex;
            var failure = await FailureOfAsync((Task)Call(tab, "RefreshVisibleTabAsync", 24, Day, Day.AddDays(1), CancellationToken.None)!);
            if (string.IsNullOrWhiteSpace(failure)) silent.Add(tabIndex);
        }

        Assert.Empty(silent);
    });

    /// <summary>A chart read of the earlier range that ends after the counter list failed draws nothing over the failure.</summary>
    [Fact]
    public Task AnOlderPerfmonChartRead_DoesNotDrawOverAFailedCounterList() => WithTabAsync(async (tab, id) =>
    {
        Seed(id);
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 9;
        await FailureOfAsync((Task)Call(tab, "RefreshPerfmonAsync", 24, Day, Day.AddDays(1))!);

        var held = new TaskCompletionSource();
        LocalDataService? data = null;
        tab.StripReadsOverride = async (_, _) =>
        {
            await held.Task;
            return await Task.Run(() => data!.GetPerfmonTrendsByCountersAsync(id, ["Batch Requests/sec"], 24, Day, Day.AddDays(1)));
        };
        var older = (Task)Call(tab, "UpdatePerfmonChartFromPickerAsync")!;
        data = SwapData(tab, new LocalDataService(_noTables));
        var failure = await FailureOfAsync((Task)Call(tab, "RefreshPerfmonAsync", 24, Day.AddDays(2), Day.AddDays(3))!);
        held.SetResult();
        await older;

        Assert.False(string.IsNullOrWhiteSpace(failure));
        Assert.Equal(0, Figures(tab, "PerfmonChart"));
        Assert.False(string.IsNullOrWhiteSpace(Said(tab, "PerfmonChart", null)));
    });

    private static int Figures(ServerTab tab, string surface) => tab.FindName(surface) switch
    {
        DataGrid grid => grid.Items.Count,
        ScottPlot.WPF.WpfPlot chart => chart.Plot.GetPlottables().Count(),
        PerformanceCalendar calendar => calendar.Days?.Count() ?? 0,
        _ => throw new InvalidOperationException(surface),
    };

    /// <summary>What stands in place of the figures. A panel's own message counts only while it shows.</summary>
    private static string Said(ServerTab tab, string surface, string? message)
    {
        if (message is not null)
        {
            var text = (TextBlock)tab.FindName(message);
            return text.Visibility == Visibility.Visible ? text.Text : "";
        }

        return tab.FindName(surface) switch
        {
            DataGrid grid => EmptyState.GetText(grid) ?? "",
            ScottPlot.WPF.WpfPlot chart => ((ChartPanel)chart.Parent).EmptyText ?? "",
            /* By reflection, so the test compiles where the calendar has no such text. */
            PerformanceCalendar calendar => typeof(PerformanceCalendar).GetProperty("ReadFailure")?.GetValue(calendar) as string ?? "",
            _ => throw new InvalidOperationException(surface),
        };
    }

    private void Seed(int id)
    {
        static string At(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";
        var sql = new List<string>
        {
            $"INSERT INTO running_jobs (collection_time, server_id, server_name, job_name, job_id, job_enabled, start_time, current_duration_seconds, avg_duration_seconds, p95_duration_seconds, successful_run_count, is_running_long, percent_of_average) VALUES ({At(DateTime.UtcNow)}, {id}, 'S', 'nightly', 'nightly-id', true, {At(DateTime.UtcNow)}, 600, 60, 90, 20, false, 1000.0)",
            $"INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, statement_text, duration_microseconds) VALUES (1, {At(Day.AddHours(6))}, {id}, 'S', {At(Day.AddHours(6))}, 'rpc_completed', 'Db', 'SELECT 1', 5000000)",
            $"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES (1, {id}, 'S', 'wait_stats', {At(Day.AddHours(6))}, 'SUCCESS')",
        };
        for (var i = 0; i < 3; i++)
        {
            var at = At(Day.AddHours(6).AddMinutes(i));
            sql.Add($"INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, cntr_value, delta_cntr_value, sample_interval_seconds) VALUES ({i + 1}, {at}, {id}, 'S', 'SQLServer:SQL Statistics', 'Batch Requests/sec', {1000 * i}, 1000, 60)");
            sql.Add($"INSERT INTO latch_stats (collection_id, collection_time, server_id, server_name, latch_class, waiting_requests_count, wait_time_ms, max_wait_time_ms, delta_wait_time_ms) VALUES ({i + 1}, {at}, {id}, 'S', 'ACCESS_METHODS_DATASET_PARENT', {i}, {i * 1000}, 1, 1000)");
            sql.Add($"INSERT INTO session_summary_stats (collection_id, collection_time, server_id, server_name, total_sessions, running_sessions, sleeping_sessions, background_sessions, dormant_sessions, idle_sessions_over_30min, sessions_waiting_for_memory, databases_with_connections, top_application_name, top_application_connections, top_host_name, top_host_connections) VALUES ({i + 1}, {at}, {id}, 'S', 10, 2, 8, 0, 0, 0, 0, 1, 'App', 5, 'Host', 5)");
        }

        for (var i = 0; i < 2; i++)
        {
            sql.Add($"INSERT INTO server_config (config_id, capture_time, server_id, server_name, configuration_name, value_configured, value_in_use, is_dynamic, is_advanced) VALUES ({i + 1}, {At(Day.AddHours(3 + i))}, {id}, 'S', 'max degree of parallelism', {4 + i}, {4 + i}, true, true)");
        }

        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            using var insert = connection.CreateCommand();
            foreach (var statement in sql)
            {
                insert.CommandText = statement;
                insert.ExecuteNonQuery();
            }
        }
    }

    private static LocalDataService SwapData(ServerTab tab, LocalDataService data)
    {
        var field = typeof(ServerTab).GetField("_dataService", Private)!;
        var old = (LocalDataService)field.GetValue(tab)!;
        field.SetValue(tab, data);
        return old;
    }

    private static async Task<string?> FailureOfAsync(Task load)
    {
        await load;
        return load is Task<string?> named ? await named : null;
    }

    private static object? Call(ServerTab tab, string method, params object?[] args) => typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args);

    private async Task WithTabAsync(Func<ServerTab, int, Task> body)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "FailedReadServer", DisplayName = "FailedReadServer", IsEnabled = true, CreatedDate = Day };
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            var clockBefore = ServerTimeHelper.ActiveServerClock; // the tab sets it
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
                typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [Day, Day.AddDays(1)]);
                await body(tab, (int)typeof(ServerTab).GetField("_serverId", Private)!.GetValue(tab)!);
            }
            finally
            {
                tab.StopRefresh();
                ServerTimeHelper.ActiveServerClock = clockBefore;
                if (added is not null) app.Resources.MergedDictionaries.Remove(added);
            }
        });
    }
}
