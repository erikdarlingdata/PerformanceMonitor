/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Analysis.Recommendations;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #12948: an empty answer on Lite's screens and single tools says so when its range was not watched to the end. Each surface is asked over
/// the same runs: held to the end (the text of an all-clear), stopped partway, and every run failed.
/// </summary>
[Collection("server-time-helper")]
[InMemoryCredentials]
public sealed class WatchedRangeLiteSurfaceTests : IDisposable
{
    private const string ServerName = "WatchedSurfaceServer";
    private const string Held = "held", Stopped = "stopped", Failed = "failed";

    private readonly int _serverId;
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly PendingSeedSession _seed;
    private readonly ServerManager _serverManager;
    private readonly DateTime _end;
    private long _nextId = 1;

    public WatchedRangeLiteSurfaceTests()
    {
        var now = DateTime.UtcNow;
        _end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        _tempDir = Path.Combine(Path.GetTempPath(), "WatchedSurface_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _seed = new PendingSeedSession(_duckDb);
        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seed.Dispose();
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    private static DateTime Naive(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private LocalDataService Service()
    {
        _seed.Flush();
        return new(_duckDb);
    }

    /// <summary>Runs every five minutes from an hour before the range, stopped at its middle, or all failed.</summary>
    private async Task SeedRunsAsync(string shape, int hours, params string[] collectors)
    {
        foreach (var collector in collectors)
        {
            for (var t = _end.AddHours(-hours - 1); t <= (shape == Stopped ? _end.AddMinutes(-hours * 30) : _end); t = t.AddMinutes(5))
            {
                await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, $6, 0)",
                    _nextId++, _serverId, ServerName, collector, Naive(t), shape == Failed ? "ERROR" : "SUCCESS");
            }
        }
    }

    private Task SeedDeadlockAsync(DateTime at) => _seed.ExecuteAsync(
        "INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, deadlock_graph_xml) VALUES ($1, $2, $3, $4, $2, $5)",
        _nextId, Naive(at), _serverId, ServerName, $"<deadlock id=\"{_nextId++}\"/>");

    /// <summary>#13447: the Blocked Process Reports grid also lists DMV snapshots, so a report collector that never ran
    /// does not speak over a snapshot collector that watched the range. One that was refused is named (#13645), and so is a range nobody watched.</summary>
    [Theory]
    [InlineData("PERMISSIONS", true, true)]
    [InlineData(null, true, false)]
    [InlineData(null, false, true)]
    public async Task TheBlockedProcessGridNote_IsSilent_OnlyWhenTheSnapshotCollectorWatched_AndTheReportsWereNotRefused(
        string? reportRuns, bool snapshotsWatched, bool says)
    {
        await _duckDb.InitializeAsync();
        await SeedRunsAsync(snapshotsWatched ? Held : Failed, 24, "dmv_blocking_snapshot");
        if (reportRuns is not null)
        {
            await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'blocked_process_report', $4, 12, $5, 0)",
                _nextId++, _serverId, ServerName, Naive(_end.AddHours(-2)), reportRuns);
        }

        var data = Service();
        var (from, to) = (_end.AddHours(-24), _end);

        var note = await ServerTab.BlockedProcessGridNoteAsync(data, _serverId, ServerName,
            () => ServerTab.ReadGridNoteAsync(data, _serverId, ServerName, false, "blocked_process_report",
                PerformanceMonitor.Collectors.AwsRdsKind.None, 0, PerformanceMonitor.Collectors.CollectorEngineCapability.UnknownEngineEdition, (from, to)),
            from, to, TimeZoneInfo.Utc, PerformanceMonitor.Collectors.AwsRdsKind.None, 0);

        Assert.Equal(says, note is not null);
        Assert.Equal(reportRuns is not null, await ServerTab.BlockedProcessRefusalAsync(data, _serverId, ServerName, from, to) is { } refusal
            && refusal.Contains("blocked_process_report", StringComparison.Ordinal));
    }

    /// <summary>#13901: the empty Blocked Process Reports sub-tab says that reports are off, in the sentence that stays on screen.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheEmptyBlockedProcessReports_NameTheThreshold_OnlyAtZero(bool off)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "blocked_process_report", "dmv_blocking_snapshot");
        await _seed.ExecuteAsync("UPDATE collection_log SET error_message = $1 WHERE collector_name = 'blocked_process_report'",
            off ? BlockedProcessThresholdOffNote.Label + "=1" : "events_read=0");

        WithTab(async tab =>
        {
            const string own = "No blocked process reports in this window.";
            var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
            ((System.Windows.Controls.TabControl)tab.FindName("BlockingSubTabControl")).SelectedIndex = 2;
            await Call(tab, "RefreshBlockingAsync", 24, from, to);

            var expected = off ? BlockedProcessThresholdOffNote.EmptyText(own, _end, isCloudSql: false) : own;
            Assert.Equal(expected, PerformanceMonitor.Ui.EmptyState.GetText((System.Windows.Controls.DataGrid)tab.FindName("BlockedProcessReportGrid")));
            Assert.Equal(expected, ((TimeRangeSlicerControl)tab.FindName("BlockingSlicer")).EmptyText);
            Assert.Equal(off, PerformanceMonitor.Ui.EmptyState.ShownText(expected).Contains("reports are off", StringComparison.Ordinal));
        });
    }

    /// <summary>#13645: a refused run that the good ones of a past range outweigh leaves the answer to today's run, whose time is not quoted.</summary>
    [Fact]
    public async Task APastRange_WithAnOutweighedRefusal_QuotesNoRunTimeOfToday()
    {
        await _duckDb.InitializeAsync();
        async Task RunAsync(DateTime at, string status) => await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'query_store', $4, 12, $5, 0)", _nextId++, _serverId, ServerName, Naive(at), status);
        var end = _end.AddDays(-3);
        for (var minutes = 25 * 60; minutes >= 5; minutes -= 5)
        {
            await RunAsync(end.AddMinutes(-minutes), minutes <= 240 ? "PERMISSIONS" : "SUCCESS");
        }

        await RunAsync(_end, "SUCCESS");

        var answer = await McpRuntimePrecondition.HealthyEmptyAsync(Service(), _serverId, ServerName, "query_store", "queries", (end.AddHours(-24), end));

        Assert.NotNull(answer);
        Assert.DoesNotContain(_end.ToString("yyyy-MM-dd HH:mm", System.Globalization.CultureInfo.InvariantCulture), answer.Message, StringComparison.Ordinal);
    }

    /// <summary>#13253: a comparison baseline with no rows says why, and only one that was watched and is held lets a row be NEW.</summary>
    [Theory]
    [InlineData("query_stats", "query_stats", "query_hash", "delta_execution_count", QueryWindowRelation.QueryStats)]
    [InlineData("procedure_stats", "procedure_stats", "object_name", "delta_execution_count", QueryWindowRelation.ProcedureStats)]
    [InlineData("query_store", "query_store_stats", "query_id, plan_id, query_hash", "execution_count", QueryWindowRelation.QueryStoreStats)]
    public async Task AnEmptyBaseline_SaysWhy_AndLetsARowBeNewOnlyWhenWatchedAndHeld(string collector, string table, string key, string count, QueryWindowRelation relation)
    {
        await _duckDb.InitializeAsync();
        /* Runs that stored rows over one day, an older run that starts the history, and failed runs over another day. */
        async Task RunAsync(DateTime at, string status, int rows) => await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, $6, $7)", _nextId++, _serverId, ServerName, collector, Naive(at), status, rows);
        await RunAsync(_end.AddDays(-20), "SUCCESS", 0);
        for (var minutes = 0; minutes <= 25 * 60; minutes += 15)
        {
            await RunAsync(_end.AddDays(-1).AddMinutes(-minutes), "SUCCESS", 5);
            await RunAsync(_end.AddDays(-5).AddMinutes(-minutes), "ERROR", 0);
        }

        DateTime? added = null;
        async Task CheckAsync(int daysBack, string says, bool collectedNothing, bool isNew)
        {
            var service = Service();
            service.RegisteredAtUtcLookup = _ => added;
            var verdict = await service.JudgeWatchedRangeAsync(_serverId, collector, Naive(_end.AddDays(-daysBack - 1)), Naive(_end.AddDays(-daysBack)), needsGridRow: true);
            var text = PerformanceMonitor.Ui.ComparisonBaselineNote.EmptyBaseline(verdict, null);
            Assert.Contains(says, text, StringComparison.Ordinal);
            Assert.Equal((collectedNothing, isNew), (text.Contains("no data was collected", StringComparison.Ordinal), PerformanceMonitor.Ui.ComparisonBaselineNote.NewStands(verdict, null)));
        }

        await CheckAsync(1, "no longer stored", collectedNothing: false, isNew: false);
        await CheckAsync(5, "no run succeeded", collectedNothing: true, isNew: false);
        await CheckAsync(10, "did not run", collectedNothing: true, isNew: false);
        await CheckAsync(30, "run history no longer covers", collectedNothing: false, isNew: false);
        added = _end.AddDays(-9);
        await CheckAsync(10, "was added on", collectedNothing: true, isNew: false);

        Task RowAsync(DateTime at) => _seed.ExecuteAsync($"INSERT INTO {table} (collection_id, collection_time, server_id, server_name, database_name, {key}, {count}) VALUES ($1, $2, $3, $4, 'db', {(collector == "query_store" ? "1, 1, " : "")}'k', 1)",
            _nextId++, Naive(at), _serverId, ServerName);
        async Task<DateTime?> StartAsync()
        {
            var service = Service();
            var (from, to) = (Naive(_end.AddDays(-2)), Naive(_end.AddDays(-1)));
            var verdict = await service.JudgeWatchedRangeAsync(_serverId, collector, from, to, needsGridRow: true);
            var floor = await service.GetQueryWindowFloorAsync(relation, _serverId, from, to);
            return PerformanceMonitor.Ui.ComparisonBaselineNote.StoredFrom(verdict, (from, to), await service.GetEmptyBaselineStartAsync(relation, _serverId, verdict, to, floor));
        }

        /* #13313: the runs of the day are still logged, and its rows are gone. The start is the first row after it. */
        Assert.Null(await StartAsync());
        await RowAsync(_end.AddHours(-6));
        Assert.Equal(Naive(_end.AddHours(-6)), await StartAsync());

        /* The day still holds a row, of another database than the comparison asks for. */
        await RowAsync(_end.AddDays(-1).AddHours(-6));
        await CheckAsync(1, "was watched", collectedNothing: false, isNew: true);
        Assert.Null(await StartAsync());
    }

    private static void AssertSentence(string shape, string text)
    {
        var expected = shape == Stopped ? "was watched" : "no run succeeded";
        Assert.Contains(expected, text, StringComparison.Ordinal);
    }

    private const System.Reflection.BindingFlags Private = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;

    private static Task Call(ServerTab tab, string method, params object?[] args) =>
        (Task)typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args)!;

    /// <summary>Begins and reads a comparison as a load of its sub-tab does.</summary>
    private static Task CompareAsync(ServerTab tab, int subTab, string name, DateTime from, DateTime to)
    {
        var begun = typeof(ServerTab).GetMethod("BeginComparison", Private, [typeof(int), typeof(DateTime), typeof(DateTime), typeof(PerformanceMonitor.Ui.ComparisonStart)])!
            .Invoke(tab, [subTab, from, to, PerformanceMonitor.Ui.ComparisonStart.Load]);
        return Call(tab, "Refresh" + name + "ComparisonAsync", begun, from, to);
    }

    /// <summary>A real ServerTab over this store, with no live connection and no refresh of its own.</summary>
    private void WithTab(Func<ServerTab, Task> body)
    {
        _seed.Flush();
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, DisplayName = ServerName, IsEnabled = true, CreatedDate = DateTime.Now.AddDays(-7) };
        StaTestThread.Run(async () =>
        {
            var app = System.Windows.Application.Current ?? new System.Windows.Application { ShutdownMode = System.Windows.ShutdownMode.OnExplicitShutdown };
            System.Windows.ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new System.Windows.ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            var clockBefore = ServerTimeHelper.ActiveServerClock;   // the tab sets it
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
                typeof(ServerTab).GetField("_suppressActiveQueriesAutoRefresh", Private)!.SetValue(tab, true);
                await body(tab);
            }
            finally
            {
                tab.StopRefresh();
                ServerTimeHelper.ActiveServerClock = clockBefore;
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });
    }

    /// <summary>#13018: the calendar's day panel says which part of the day was watched, in the tab's display zone, and nothing over a whole day.</summary>
    [Fact]
    public async Task DailyCalendarDayPanel_SaysWhichPartWasWatched()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var whole = _end.Date.AddDays(-4); // over a day before the other, or its first run catches up from here
        var part = _end.Date.AddDays(-1);
        foreach (var collector in new[] { "blocked_process_report", "deadlocks" })
        {
            foreach (var at in new[] { whole, whole.AddMinutes(1435), part.AddHours(9), part.AddHours(9).AddMinutes(10) })
            {
                await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0)", _nextId++, _serverId, ServerName, collector, Naive(at));
            }
        }

        WithTab(async tab =>
        {
            var zone = (TimeZoneInfo)typeof(ServerTab).GetMethod("GetPickerZone", Private)!.Invoke(tab, null)!;
            var calendar = (PerformanceMonitor.Ui.PerformanceCalendar)tab.FindName("DailyCalendar");
            var reasons = (System.Windows.Controls.ItemsControl)calendar.FindName("DayDetailReasons");

            var note = (System.Windows.Controls.TextBlock)calendar.FindName("DayDetailNote");

            async Task<string[]> SaidAsync(DateTime day)
            {
                calendar.DisplayMonth = new DateTime(day.Year, day.Month, 1);
                await Call(tab, "LoadCalendarMonthAsync", calendar.DisplayMonth);
                calendar.SelectedDate = Naive(day);
                return System.Linq.Enumerable.ToArray(System.Linq.Enumerable.Cast<string>(reasons.ItemsSource));
            }

            Assert.Equal(["No issues detected."], await SaidAsync(whole));
            Assert.Equal(System.Windows.Visibility.Collapsed, note.Visibility);
            var said = await SaidAsync(part);
            Assert.Single(said);
            Assert.StartsWith("Too little of this day was watched", said[0], StringComparison.Ordinal);
            var from = PerformanceMonitor.Ui.DisplayZone.Format(part.AddHours(9), zone, "yyyy-MM-dd HH:mm:ss");
            /* #12805: a short line on screen, the watched part in its tooltip. */
            Assert.Equal(System.Windows.Visibility.Visible, note.Visibility);
            Assert.Contains("only part of this day", note.Text, StringComparison.Ordinal);
            Assert.DoesNotContain(from, note.Text, StringComparison.Ordinal);
            Assert.Contains("Only " + from + " to ", System.Windows.Automation.AutomationProperties.GetHelpText(note), StringComparison.Ordinal);
        });
    }

    /// <summary>#13074: the metric box's first selection, raised while the tab is built, starts no chart update. A change the user makes draws the chart.</summary>
    [Fact]
    public async Task WaitStatsMetricBox_StartsAChartUpdate_OnlyOnceTheChartExists()
    {
        await _duckDb.InitializeFromTemplateAsync();
        WithTab(tab =>
        {
            var chart = (ScottPlot.WPF.WpfPlot)tab.FindName("WaitStatsChart");
            var runs = typeof(ServerTab).GetField("_waitStatsPickerGen", Private)!;
            Assert.Equal(0, (int)runs.GetValue(tab)!);
            var plotWhenBuilt = chart.Plot;

            ((System.Windows.Controls.ComboBox)tab.FindName("WaitStatsMetricCombo")).SelectedIndex = 1;

            Assert.Equal(1, (int)runs.GetValue(tab)!);
            /* An update starts the chart over on a new plot. */
            Assert.NotSame(plotWhenBuilt, chart.Plot);
            Assert.NotEmpty(chart.Plot.GetPlottables());
            return Task.CompletedTask;
        });
    }

    /// <summary>#13813: a ticked wait type or counter seen once is named under its picker, and a finished Select All or a new
    /// counter list drops the last "not ticked" number.</summary>
    [Fact]
    public async Task Pickers_NameTheTickedItemsWithoutALine_AndDropAStaleLeftOutCount()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var at = _end.AddMinutes(-30);
        /* Interval 0 is a first sighting: WRITELOG and Seen Once/sec have no rate yet. */
        Task WaitAsync(string type, DateTime time, int seconds) => _seed.ExecuteAsync(
            "INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms, sample_interval_seconds) VALUES ($1, $2, $3, $4, $5, 10, 100, 10, 5, 50, 5, $6)",
            _nextId++, Naive(time), _serverId, ServerName, type, seconds);
        Task CounterAsync(string counter, DateTime time, int seconds) => _seed.ExecuteAsync(
            "INSERT INTO perfmon_stats (collection_id, collection_time, server_id, server_name, object_name, counter_name, instance_name, cntr_value, delta_cntr_value, sample_interval_seconds) VALUES ($1, $2, $3, $4, 'SQLServer:Test', $5, '', 100, 60, $6)",
            _nextId++, Naive(time), _serverId, ServerName, counter, seconds);
        await WaitAsync("CXPACKET", at, 60);
        await WaitAsync("CXPACKET", at.AddMinutes(1), 60);
        await WaitAsync("WRITELOG", at.AddMinutes(1), 0);
        await CounterAsync("Steady/sec", at, 60);
        await CounterAsync("Steady/sec", at.AddMinutes(1), 60);
        await CounterAsync("Seen Once/sec", at.AddMinutes(1), 0);

        WithTab(async tab =>
        {
            void Invoke(string method, params object?[] args) => typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args);
            T Find<T>(string name) where T : class => tab.FindName(name) as T ?? throw new Xunit.Sdk.XunitException(name + " is not on the tab");
            System.Collections.Generic.List<PerformanceMonitor.Ui.SelectableItem> Items(string list) =>
                System.Linq.Enumerable.ToList((System.Collections.Generic.IEnumerable<PerformanceMonitor.Ui.SelectableItem>)Find<System.Windows.Controls.ListBox>(list).ItemsSource);
            var service = Service();

            /* The count line first: a pack of 14 ticks 12, then a Select All under a search leaves nothing out. */
            var pack = System.Linq.Enumerable.ToList(PerformanceMonitor.Ui.PerfmonPacks.Packs["Memory Pressure"]);
            var combo = Find<System.Windows.Controls.ComboBox>("PerfmonPackCombo");
            var count = Find<System.Windows.Controls.TextBlock>("PerfmonCountText");
            Invoke("PopulatePerfmonPicker", pack);
            combo.SelectedItem = "Memory Pressure";
            Invoke("RefreshPerfmonListOrder");
            Invoke("PopulatePerfmonPicker", System.Linq.Enumerable.ToList(pack));
            Assert.Contains("2 more", count.Text, StringComparison.Ordinal);
            Find<System.Windows.Controls.TextBox>("PerfmonSearchBox").Text = Items("PerfmonCountersList")[0].DisplayName;
            Invoke("PerfmonSelectAll_Click", tab, new System.Windows.RoutedEventArgs());
            Assert.DoesNotContain("more", count.Text, StringComparison.Ordinal);

            /* The same ticks on a list that holds only them. */
            combo.SelectedItem = "General Throughput";
            combo.SelectedItem = "Memory Pressure";
            Assert.Contains("2 more", count.Text, StringComparison.Ordinal);
            var ticked = System.Linq.Enumerable.Where(Items("PerfmonCountersList"), i => i.IsSelected);
            Invoke("PopulatePerfmonPicker", System.Linq.Enumerable.ToList(System.Linq.Enumerable.Select(ticked, i => i.DisplayName)));
            Assert.DoesNotContain("more", count.Text, StringComparison.Ordinal);

            Invoke("PopulateWaitTypePicker", await service.GetDistinctWaitTypesAsync(_serverId, 24));
            foreach (var item in Items("WaitTypesList")) item.IsSelected = true;
            await Call(tab, "UpdateWaitStatsChartFromPickerAsync");
            var waitNote = Find<System.Windows.Controls.TextBlock>("WaitTypeNoteText");
            Assert.Equal(System.Windows.Visibility.Visible, waitNote.Visibility);
            Assert.Contains("WRITELOG", waitNote.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("CXPACKET", waitNote.Text, StringComparison.Ordinal);

            Find<System.Windows.Controls.TextBox>("PerfmonSearchBox").Text = "";
            Invoke("PopulatePerfmonPicker", await service.GetDistinctPerfmonCountersAsync(_serverId, 24));
            foreach (var item in Items("PerfmonCountersList")) item.IsSelected = true;
            await Call(tab, "UpdatePerfmonChartFromPickerAsync");
            var counterNote = Find<System.Windows.Controls.TextBlock>("PerfmonNoteText");
            Assert.Contains("Seen Once/sec", counterNote.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("Steady/sec", counterNote.Text, StringComparison.Ordinal);
        });
    }

    /// <summary>#13021: the Overview lanes and the Wait Stats chart, both with no type to pick and with a picked type that has no row.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task OverviewLanesAndWaitStatsChart_Empty_SayWhatWasWatched_Once(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "cpu_utilization", "wait_stats", "memory_stats", "file_io_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks");
        var from = Naive(_end.AddHours(-24));

        WithTab(async tab =>
        {
            var problems = new System.Collections.Generic.List<string>();
            var lanes = (CorrelatedTimelineLanesControl)tab.FindName("CorrelatedLanes");
            var clock = (ServerClock)typeof(ServerTab).GetField("_serverClock", Private)!.GetValue(tab)!;
            var expected = shape == Stopped ? "was watched" : "no run succeeded";
            var waitChart = (ScottPlot.WPF.WpfPlot)tab.FindName("WaitStatsChart");
            var waitCard = (PerformanceMonitor.Ui.ChartPanel)waitChart.Parent;

            async Task CheckAsync(DateTime to, bool watched)
            {
                await lanes.RefreshAsync(24, from, to, clock, null);
                foreach (var name in new[] { "CpuChart", "WaitStatsChart", "BlockingChart", "MemoryChart", "FileIoChart" })
                {
                    var chart = (ScottPlot.WPF.WpfPlot)lanes.FindName(name);
                    var said = System.Linq.Enumerable.ToList(System.Linq.Enumerable.Select(chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>(), a => a.LabelText.Replace('\n', ' ')));
                    if (said.Count != 1 || (watched ? !said[0].EndsWith("data in this window", StringComparison.Ordinal) : !said[0].Contains(expected, StringComparison.Ordinal)))
                    {
                        problems.Add($"{name} to {to:HH:mm} said: {string.Join(" | ", said)}");
                    }
                }

                var banner = (System.Windows.Controls.TextBlock)lanes.FindName("BlockingLaneDataStartBanner");
                if (banner.Visibility == System.Windows.Visibility.Visible && banner.Text.Contains(expected, StringComparison.Ordinal))
                {
                    problems.Add("the blocking banner repeats: " + banner.Text);
                }

                typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
                await Call(tab, "RefreshWaitStatsAsync", 24, from, to);
                CheckWaits("no type to pick");
                typeof(ServerTab).GetMethod("PopulateWaitTypePicker", Private)!.Invoke(tab, [new System.Collections.Generic.List<string> { "LCK_M_X" }]);
                await Call(tab, "UpdateWaitStatsChartFromPickerAsync");
                CheckWaits("a picked type with no row");

                void CheckWaits(string what)
                {
                    if (waitCard.IsEmpty == watched || (!watched && !waitCard.EmptyText.Contains(expected, StringComparison.Ordinal)))
                    {
                        problems.Add($"Wait Stats, {what}, to {to:HH:mm} said: {waitCard.EmptyText}");
                    }
                }
            }

            await CheckAsync(Naive(_end), shape == Held);
            if (shape == Stopped)
            {
                await CheckAsync(from.AddHours(12), watched: true);
            }

            Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
        });
    }

    /// <summary>#14176: the empty Overview Blocking lane says that events were lost, whichever of its two capture sessions lost them, also when
    /// the other session's lost-events read fails. A failed read without a known loss is no plain all-clear (#14235).</summary>
    [Theory]
    [InlineData("", "", false)]
    [InlineData("deadlocks", "", true)]
    [InlineData("blocked_process_report,deadlocks", "", true)]
    [InlineData("blocked_process_report", "deadlocks", true)]
    [InlineData("deadlocks", "blocked_process_report", true)]
    [InlineData("", "deadlocks", false)]
    public async Task TheEmptyBlockingLane_SaysTheLoss_OnlyWhenEventsWereLost(string lossy, string failing, bool saysLoss)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "blocked_process_report", "dmv_blocking_snapshot", "deadlocks");
        foreach (var collector in lossy.Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            await _seed.ExecuteAsync("UPDATE collection_log SET error_message = 'ring_buffer_evicted=12 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000' WHERE collector_name = $1 AND collection_time = $2",
                collector, Naive(_end.AddHours(-20)));
        }

        if (failing.Length > 0)
        {
            /* Reading a note of this collector through the view is a bad cast. The watched-range reads take no note from the view. */
            await _seed.ExecuteAsync($"CREATE OR REPLACE VIEW v_collection_log AS SELECT * REPLACE (CASE WHEN collector_name = '{failing}' THEN CAST(CAST(collector_name AS INTEGER) AS VARCHAR) ELSE error_message END AS error_message) FROM collection_log");
        }

        WithTab(async tab =>
        {
            if (failing.Length > 0)
            {
                Assert.True((await Service().GetLossRunsInWindowAsync(_serverId, failing, Naive(_end.AddHours(-24)), Naive(_end)))!.Value.NotRead);
            }

            var lanes = (CorrelatedTimelineLanesControl)tab.FindName("CorrelatedLanes");
            var clock = (ServerClock)typeof(ServerTab).GetField("_serverClock", Private)!.GetValue(tab)!;
            await lanes.RefreshAsync(24, Naive(_end.AddHours(-24)), Naive(_end), clock, null);
            var chart = (ScottPlot.WPF.WpfPlot)lanes.FindName("BlockingChart");
            var said = Assert.Single(chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>()).LabelText.Replace('\n', ' ');
            Assert.Equal(saysLoss, said.Contains("lost events", StringComparison.Ordinal));
            Assert.Equal(!saysLoss && failing.Length == 0, said.EndsWith("data in this window", StringComparison.Ordinal));
            Assert.Equal(saysLoss ? 2 : 1, said.Split("lost events").Length);
        });
    }

    /// <summary>#13313: the banner of a comparison whose baseline rows are gone names the first stored row, and no time when none is stored.</summary>
    [Fact]
    public async Task AComparisonWhoseBaselineIsGone_NamesTheFirstStoredRow()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var from = Naive(_end.AddHours(-24));
        foreach (var collector in new[] { "query_stats", "procedure_stats", "query_store" })
        {
            for (var minutes = -24 * 60; minutes <= 24 * 60; minutes += 15)
            {
                await _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 5)", _nextId++, _serverId, ServerName, collector, from.AddMinutes(-minutes));
            }
        }

        _seed.Flush();
        WithTab(async tab =>
        {
            var zone = (TimeZoneInfo)typeof(ServerTab).GetMethod("GetPickerZone", Private)!.Invoke(tab, null)!;
            var first = PerformanceMonitor.Ui.DisplayZone.Format(from.AddHours(3), zone, "yyyy-MM-dd HH:mm:ss");
            foreach (var (subTab, name, table, key, count, value) in new[]
            {
                (2, "QueryStats", "query_stats", "query_hash", "delta_execution_count", "'k'"),
                (3, "ProcStats", "procedure_stats", "object_name", "delta_execution_count", "'k'"),
                (4, "QueryStore", "query_store_stats", "query_id, plan_id, query_hash", "execution_count", "1, 1, 'k'"),
            })
            {
                ((System.Windows.Controls.TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = subTab;
                ((System.Windows.Controls.ComboBox)tab.FindName("CompareToCombo")).SelectedIndex = 1;
                var banner = (System.Windows.Controls.TextBlock)tab.FindName(name + "ComparisonBanner");
                await CompareAsync(tab, subTab, name, from, Naive(_end));
                Check("no longer stored", true);
                Check(table == "query_store_stats" ? "query_store" : table, false);
                Check(first, false);

                await _seed.ExecuteAsync($"INSERT INTO {table} (collection_id, collection_time, server_id, server_name, database_name, {key}, {count}) VALUES ($1, $2, $3, $4, 'db', {value}, 1)",
                    _nextId++, from.AddHours(3), _serverId, ServerName);
                _seed.Flush();
                await CompareAsync(tab, subTab, name, from, Naive(_end));
                Check(first, true);

                void Check(string text, bool shown) => Assert.True(shown == banner.Text.Contains(text, StringComparison.Ordinal),
                    $"{name}: the banner {(shown ? "lacks" : "has")} \"{text}\": {banner.Text}");
            }
        });
    }

    /// <summary>
    /// Every empty strip, grid and panel of the server tab gives its all-clear only for a range watched to its end. A watched range read
    /// after a stopped one gets the surface's own text back, and no banner repeats the sentence.
    /// </summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task ServerTab_EmptySurfaces_SayWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "deadlocks", "blocked_process_report", "dmv_blocking_snapshot", "query_snapshots", "query_stats", "procedure_stats", "query_store",
            "long_query_completions", "plan_correction", "system_health_events", "default_trace_events", "server_config", "database_config", "trace_flags");
        var from = Naive(_end.AddHours(-24));

        WithTab(async tab =>
        {
            var problems = new System.Collections.Generic.List<string>();
            T Find<T>(string name) where T : class => tab.FindName(name) as T ?? throw new Xunit.Sdk.XunitException(name + " is not on the tab");

            async Task CheckAsync(string name, Func<DateTime, Task> load, Func<string?> text, string own, string banner)
            {
                async Task OneAsync(DateTime to, bool watched)
                {
                    typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
                    await load(to);
                    var said = text() ?? "(none)";
                    var ok = watched ? said == own : said.Contains(shape == Stopped ? "was watched" : "no run succeeded", StringComparison.Ordinal);
                    if (!ok)
                    {
                        problems.Add($"{name} to {to:HH:mm} said: {said}");
                    }

                    if (Find<System.Windows.Controls.TextBlock>(banner) is { Visibility: System.Windows.Visibility.Visible } shown)
                    {
                        problems.Add($"{name} to {to:HH:mm} repeats in its banner: {shown.Text}");
                    }
                }

                await OneAsync(Naive(_end), shape == Held);
                if (shape == Stopped)
                {
                    await OneAsync(from.AddHours(12), watched: true);
                }
            }

            Task Strip(string slicer, string own, string banner, Func<DateTime, Task> load) =>
                CheckAsync(slicer, load, () => Find<TimeRangeSlicerControl>(slicer).EmptyText, own, banner);
            Task Panel(string name, string load) =>
                CheckAsync(name, to => Call(tab, load, 24, from, to),
                    () => Find<System.Windows.Controls.TextBlock>(name + "NoDataMessage") is { Visibility: System.Windows.Visibility.Visible } m ? m.Text : null,
                    Find<System.Windows.Controls.TextBlock>(name + "NoDataMessage").Text, name + "WindowTruncatedBanner");
            Task Grid(string grid, string own, string banner, Func<DateTime, Task> load) =>
                CheckAsync(grid, load, () => PerformanceMonitor.Ui.EmptyState.GetText(Find<System.Windows.Controls.DataGrid>(grid)), own, banner);

            var blockingTabs = Find<System.Windows.Controls.TabControl>("BlockingSubTabControl");
            blockingTabs.SelectedIndex = 3;
            await Strip("DeadlockSlicer", "No deadlocks in this window.", "DeadlocksWindowTruncatedBanner", to => Call(tab, "RefreshBlockingAsync", 24, from, to));
            blockingTabs.SelectedIndex = 2;
            await Strip("BlockingSlicer", "No blocked process reports in this window.", "BlockedProcessReportsWindowTruncatedBanner", to => Call(tab, "RefreshBlockingAsync", 24, from, to));
            await Strip("ActiveQueriesSlicer", "No active query samples in this window.", "ActiveQueriesWindowTruncatedBanner", _ => Call(tab, "LoadActiveQueriesSlicerAsync", null, null));
            await Strip("QueryStatsSlicer", "No query statistics in this window.", "QueryStatsWindowTruncatedBanner", to => Call(tab, "LoadQueryStatsSlicerAsync", from, to, null, null));
            await Strip("ProcStatsSlicer", "No procedure statistics in this window.", "ProcStatsWindowTruncatedBanner", _ => Call(tab, "LoadProcStatsSlicerAsync", null, null));
            await Strip("QueryStoreSlicer", ServerTab.QueryStoreEmptyWindowText, "QueryStoreWindowTruncatedBanner", _ => Call(tab, "LoadQueryStoreSlicerAsync", null, null));

            await Grid("LongQueryCompletionsGrid", PerformanceMonitor.Ui.LongQueriesEmptyText.Text(traceEnabled: true), "LongQueriesWindowTruncatedBanner", to => Call(tab, "RefreshLongQueriesAsync", 24, from, to));
            /* #13021: a comparison with no row in either period. One text is drawn, and Compare off gives the cell back to the strip's. */
            var compare = Find<System.Windows.Controls.ComboBox>("CompareToCombo");
            foreach (var (subTab, name, table, key, count) in new[]
            {
                (2, "QueryStats", "query_stats", "query_hash", "delta_execution_count"),
                (3, "ProcStats", "procedure_stats", "object_name", "delta_execution_count"),
                (4, "QueryStore", "query_store_stats", "query_id, plan_id, query_hash", "execution_count"),
            })
            {
                Find<System.Windows.Controls.TabControl>("QueriesSubTabControl").SelectedIndex = subTab;
                compare.SelectedIndex = 1;
                var (message, stripMessage) = (Find<System.Windows.Controls.TextBlock>(name + "ComparisonEmptyText"), Find<System.Windows.Controls.TextBlock>(name + "EmptyMessage"));
                await CheckAsync(name + " comparison", to => CompareAsync(tab, subTab, name, from, to),
                    () => message.Visibility == System.Windows.Visibility.Visible && stripMessage.Opacity == 0 ? message.Text : null,
                    PerformanceMonitor.Ui.ComparisonBaselineNote.NoRowsInEither, name + "WindowTruncatedBanner");
                Assert.Equal(System.Windows.Visibility.Visible, Find<System.Windows.Controls.TextBlock>(name + "ComparisonBanner").Visibility);

                /* One row in the baseline period only: the strip's sentence moves above the comparison rows. */
                await _seed.ExecuteAsync($"INSERT INTO {table} (collection_id, collection_time, server_id, server_name, database_name, {key}, {count}) VALUES ($1, $2, $3, $4, 'db', {(name == "QueryStore" ? "1, 1, " : "")}'k', 1)",
                    _nextId++, from.AddHours(-18), _serverId, ServerName);
                _seed.Flush();
                await CompareAsync(tab, subTab, name, from, Naive(_end));
                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded); // the bindings land
                var note = Find<System.Windows.Controls.Border>(name + "ComparisonStripNote");
                var noteText = (System.Windows.Controls.TextBlock)note.Child;
                if (name == "QueryStore" && shape == Failed)
                {
                    /* #13342: the newest row is from before the range, so no finished interval is stored for it, and nothing is compared. */
                    Assert.Equal((System.Windows.Visibility.Visible, 0.0, System.Windows.Visibility.Collapsed), (message.Visibility, stripMessage.Opacity, note.Visibility));
                    Assert.Contains("no run succeeded", message.Text, StringComparison.Ordinal);
                    Assert.Equal(PerformanceMonitor.Common.QueryStoreFinishedIntervals.NoInterval, Find<System.Windows.Controls.TextBlock>(name + "ComparisonBanner").Text);
                    compare.SelectedIndex = 0;
                    await CompareAsync(tab, subTab, name, from, Naive(_end));
                    Assert.Equal((System.Windows.Visibility.Collapsed, 1.0, System.Windows.Visibility.Collapsed), (message.Visibility, stripMessage.Opacity, note.Visibility));
                    continue;
                }

                Assert.Equal((System.Windows.Visibility.Collapsed, 0.0, System.Windows.Visibility.Visible), (message.Visibility, stripMessage.Opacity, note.Visibility));
                Assert.NotEqual("", stripMessage.Text);
                Assert.Equal((stripMessage.Text, System.Windows.Visibility.Visible), (noteText.Text, noteText.Visibility));
                /* #13522: the row of the baseline alone is GONE only when the range was watched as a whole. Else the banner names the range. */
                var alone = Assert.IsAssignableFrom<PerformanceMonitor.Ui.ComparisonItemBase>(
                    Assert.Single(Find<System.Windows.Controls.DataGrid>(name + "ComparisonGrid").ItemsSource.Cast<object>()));
                Assert.Equal(shape == Held ? ("GONE", -100.0) : ("", (double?)null), (alone.StatusBadge, alone.ExecutionDeltaPct));
                Assert.Equal(shape != Held, Find<System.Windows.Controls.TextBlock>(name + "ComparisonBanner").Text.Contains("current range: ", StringComparison.Ordinal));

                /* #13253: one row in the window only, against a day that was not watched to its start: the banner says why, and the row is not NEW. */
                await _seed.ExecuteAsync($"UPDATE {table} SET collection_time = $1 WHERE server_id = $2", from.AddHours(1), _serverId);
                _seed.Flush();
                await CompareAsync(tab, subTab, name, from, Naive(_end));
                var row = Assert.IsAssignableFrom<PerformanceMonitor.Ui.ComparisonItemBase>(
                    Assert.Single(Find<System.Windows.Controls.DataGrid>(name + "ComparisonGrid").ItemsSource.Cast<object>()));
                Assert.Equal("", row.StatusBadge);
                /* #13313: the range has a row, so the strip's sentence about an empty range is not above it. */
                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded);
                Assert.Equal(System.Windows.Visibility.Collapsed, note.Visibility);
                Assert.Contains("Baseline period: ", Find<System.Windows.Controls.TextBlock>(name + "ComparisonBanner").Text, StringComparison.Ordinal);
                await _seed.ExecuteAsync($"UPDATE {table} SET collection_time = $1 WHERE server_id = $2", from.AddHours(-18), _serverId);
                _seed.Flush();

                compare.SelectedIndex = 0;
                await CompareAsync(tab, subTab, name, from, Naive(_end));
                Assert.Equal((System.Windows.Visibility.Collapsed, 1.0, System.Windows.Visibility.Collapsed), (message.Visibility, stripMessage.Opacity, note.Visibility));
            }

            Find<System.Windows.Controls.TabControl>("QueriesSubTabControl").SelectedIndex = 5;
            await Grid("PlanCorrectionGrid", ServerTab.PlanCorrectionsQuietWindowText, "PlanCorrectionsWindowTruncatedBanner", to => Call(tab, "RefreshQueriesAsync", 24, from, to));

            foreach (var panel in new[] { "SchedulerIssues", "SevereErrors", "MemoryConditions", "MemoryBroker", "MemoryNodeOom", "SignificantWaits", "CpuTasks", "IoIssues", "ServerConfigChanges", "DatabaseConfigChanges", "TraceFlagChanges" })
            {
                /* These two collect at connect only, so a range with no later run is not a stopped one. */
                if (shape == Stopped && panel is ("DatabaseConfigChanges" or "TraceFlagChanges"))
                {
                    continue;
                }

                await Panel(panel, "Load" + panel + "Async");
            }

            await Panel("DefaultTrace", "LoadDefaultTraceEventsAsync");

            /* #13043: these two sub-tabs hold charts and no banner. A watched range keeps the charts, any other gives them up to the message. */
            foreach (var name in new[] { "CorruptionEvents", "ContentionEvents" })
            {
                var message = Find<System.Windows.Controls.TextBlock>(name + "NoDataMessage");
                var charts = Find<System.Windows.Controls.Grid>(name + "Charts");
                await CheckAsync(name, to => Call(tab, "RefreshSystemHealthChartsAsync", 24, from, to),
                    () => message.Visibility == System.Windows.Visibility.Visible ? message.Text : charts.Visibility.ToString(),
                    nameof(System.Windows.Visibility.Visible), "DefaultTraceWindowTruncatedBanner");
                Assert.NotEqual(message.Visibility, charts.Visibility);
            }

            Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
        });
    }

    /// <summary>
    /// #13066: an empty Blocking or Long Query surface over a watched range says that events were lost, and the summary counts stay zeros.
    /// Over a stopped range it gives only the watched-range sentence.
    /// </summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    public async Task ServerTab_EmptyCaptureSurfaces_SayTheLoss_OnlyOverAWatchedRange(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "deadlocks", "blocked_process_report", "dmv_blocking_snapshot", "wait_stats", "long_query_completions");
        await _seed.ExecuteAsync("UPDATE collection_log SET error_message = 'ring_buffer_evicted=12 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000' WHERE collection_time = $1",
            Naive(_end.AddHours(-20)));
        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            var problems = new System.Collections.Generic.List<string>();
            T Find<T>(string name) where T : class => tab.FindName(name) as T ?? throw new Xunit.Sdk.XunitException(name + " is not on the tab");
            void Check(string name, string? said, string own)
            {
                var ok = shape == Held
                    ? said?.StartsWith(own, StringComparison.Ordinal) == true && said.Contains("lost events", StringComparison.Ordinal)
                    : said?.Contains("was watched", StringComparison.Ordinal) == true && !said.Contains("lost events", StringComparison.Ordinal);
                if (!ok)
                {
                    problems.Add($"{name} said: {said}");
                }
            }

            string Card(string chart) => ((PerformanceMonitor.Ui.ChartPanel)Find<ScottPlot.WPF.WpfPlot>(chart).Parent).EmptyText;
            const string noReports = "No blocked process reports";
            const string noDeadlocks = "No deadlocks";
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
            var tabs = Find<System.Windows.Controls.TabControl>("BlockingSubTabControl");
            for (var index = 0; index <= 4; index++)
            {
                tabs.SelectedIndex = index;
                await Call(tab, "RefreshBlockingAsync", 24, from, to);
            }

            Check("BlockingSlicer", Find<TimeRangeSlicerControl>("BlockingSlicer").EmptyText, noReports);
            Check("DeadlockSlicer", Find<TimeRangeSlicerControl>("DeadlockSlicer").EmptyText, noDeadlocks);
            foreach (var chart in new[] { "BlockingTrendChart", "BlockingDurationChart", "BlockingTotalDurationChart" })
            {
                Check(chart, Card(chart), noReports);
            }

            foreach (var chart in new[] { "DeadlockTrendChart", "DeadlockWaitChart", "DeadlockTotalWaitChart" })
            {
                Check(chart, Card(chart), noDeadlocks);
            }

            foreach (var count in new[] { "BlockingStatsEventCountText", "BlockingStatsDeadlockCountText", "BlockingStatsDeadlockVictimsText" })
            {
                Assert.Equal(shape == Held ? "0" : "--", Find<System.Windows.Controls.TextBlock>(count).Text);
            }

            /* The trace switch decides whether the grid asks for the loss. */
            var trace = typeof(ServerTab).GetField("_isLongQueryTraceEnabled", Private)!;
            const string own = "No long-running query completions";
            var grid = Find<System.Windows.Controls.DataGrid>("LongQueryCompletionsGrid");
            trace.SetValue(tab, (Func<bool>)(() => true));
            await Call(tab, "RefreshLongQueriesAsync", 24, from, to);
            Check("LongQueryCompletionsGrid", PerformanceMonitor.Ui.EmptyState.GetText(grid), own);
            if (shape == Held)
            {
                trace.SetValue(tab, (Func<bool>)(() => false));
                await Call(tab, "RefreshLongQueriesAsync", 24, from, to);
                Assert.DoesNotContain("lost events", PerformanceMonitor.Ui.EmptyState.GetText(grid) ?? "", StringComparison.Ordinal);
            }

            Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
        });
    }

    /// <summary>
    /// #14230: an empty System Events grid or chart over a watched range says that a run read a cut-off ring buffer. Without such a run it
    /// keeps its own state, and a stopped range gives only the watched-range sentence.
    /// </summary>
    [Theory]
    [InlineData(Held, false)]
    [InlineData(Held, true)]
    [InlineData(Stopped, true)]
    public async Task ServerTab_EmptySystemEvents_SayTheRingBufferWasCutOff_OnlyOverAWatchedRange(string shape, bool cutOff)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "system_health_events");
        if (cutOff)
        {
            await _seed.ExecuteAsync("UPDATE collection_log SET error_message = 'ring_buffer_truncated=1 ring_buffer_events_hidden=40 newest_visible_event_age_s=600' WHERE collection_time = $1",
                Naive(_end.AddHours(-20)));
        }

        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            var plain = shape == Held && !cutOff;
            foreach (var (name, load) in new[]
            {
                ("SevereErrors", "LoadSevereErrorsAsync"), ("SystemHealthEntries", "LoadSystemHealthEntriesAsync"), ("CorruptionEvents", "RefreshSystemHealthChartsAsync"),
            })
            {
                var message = (System.Windows.Controls.TextBlock)tab.FindName(name + "NoDataMessage");
                var chart = name == "CorruptionEvents";
                var own = name == "SevereErrors" ? message.Text : ServerTab.SystemHealthEntriesEmptyText;
                /* The second pass finds the first one's sentence in the element. */
                for (var pass = 0; pass < 2; pass++)
                {
                    await Call(tab, load, 24, from, to);

                    var at = $"{name} said: {message.Text}";
                    Assert.True(message.Visibility == (chart && plain ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible), at);
                    Assert.True(message.Text.Contains("cut off", StringComparison.Ordinal) == (shape == Held && cutOff), at);
                    Assert.True(chart || message.Text == own == plain, at);
                }
            }
        });
    }

    /// <summary>#13508: a read that failed says so. It never gives the text of a quiet period, and a chart among several is named.</summary>
    [Fact]
    public async Task ServerTab_AFailedRead_SaysSo_NotThatNothingHappened()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "deadlocks", "long_query_completions", "system_health_events");
        foreach (var table in new[] { "long_query_completions", "system_health_events", "deadlocks" })
        {
            await _seed.ExecuteAsync($"DROP VIEW v_{table}");
            await _seed.ExecuteAsync($"DROP TABLE {table}");
        }

        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            T Find<T>(string name) where T : class => tab.FindName(name) as T ?? throw new Xunit.Sdk.XunitException(name + " is not on the tab");
            typeof(ServerTab).GetField("_isLongQueryTraceEnabled", Private)!.SetValue(tab, (Func<bool>)(() => true));
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);

            await Call(tab, "RefreshLongQueriesAsync", 24, from, to);
            Assert.Contains("failed", PerformanceMonitor.Ui.EmptyState.GetText(Find<System.Windows.Controls.DataGrid>("LongQueryCompletionsGrid")), StringComparison.Ordinal);

            await Call(tab, "RefreshSystemHealthChartsAsync", 24, from, to);
            foreach (var name in new[] { "CorruptionEvents", "ContentionEvents" })
            {
                Assert.Contains("failed", Find<System.Windows.Controls.TextBlock>(name + "NoDataMessage").Text, StringComparison.Ordinal);
                Assert.Equal(System.Windows.Visibility.Collapsed, Find<System.Windows.Controls.Grid>(name + "Charts").Visibility);
            }

            Find<System.Windows.Controls.TabControl>("BlockingSubTabControl").SelectedIndex = 0;
            await Call(tab, "RefreshBlockingAsync", 24, from, to);
            var card = (PerformanceMonitor.Ui.ChartPanel)Find<ScottPlot.WPF.WpfPlot>("DeadlockTrendChart").Parent;
            Assert.Contains("deadlock trend failed", card.EmptyText, StringComparison.Ordinal);

            /* The snapshot and summary reads beside the two trends fail with them, and say so too. */
            foreach (var view in new[] { "v_cpu_scheduler_stats", "v_plan_cache_stats" })
            {
                await _seed.ExecuteAsync($"DROP VIEW {view}");
                _seed.Flush();
            }

            await Call(tab, "RefreshCpuSchedulerAsync", 24, from, to);
            Assert.Contains("snapshot failed", Find<System.Windows.Controls.TextBlock>("CpuSchedulerNoDataMessage").Text, StringComparison.Ordinal);
            await Call(tab, "RefreshPlanCacheAsync", 24, from, to);
            Assert.Contains("summary failed", Find<System.Windows.Controls.TextBlock>("PlanCacheRecommendationText").Text, StringComparison.Ordinal);

            /* The audit reads its settings through the analysis service, and a failure there is no clean audit. */
            await _seed.ExecuteAsync("DROP VIEW v_server_config");
            _seed.Flush();
            await Call(tab, "RefreshConfigurationAsync", 24, from, to);
            Assert.Contains("configuration audit failed", Find<System.Windows.Controls.TextBlock>("ConfigAuditNoDataMessage").Text, StringComparison.Ordinal);
        });
    }

    /// <summary>#13508: the failed line goes away with the next read that answers.</summary>
    [Fact]
    public async Task ServerTab_AGoodReadAfterAFailedOne_TakesTheFailedLineAway()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "long_query_completions");
        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            T Find<T>(string name) where T : class => tab.FindName(name) as T ?? throw new Xunit.Sdk.XunitException(name + " is not on the tab");
            async Task RenameAsync(string view, string to_)
            {
                await _seed.ExecuteAsync($"ALTER VIEW {view} RENAME TO {to_}");
                _seed.Flush();
            }

            string Said(string grid) => PerformanceMonitor.Ui.EmptyState.GetText(Find<System.Windows.Controls.DataGrid>(grid)) ?? "";
            typeof(ServerTab).GetField("_isLongQueryTraceEnabled", Private)!.SetValue(tab, (Func<bool>)(() => true));

            /* Long Queries words its own grid; the Collection Log goes through the shared grid step. */
            foreach (var (view, grid, load) in new (string, string, Func<Task>)[]
                     {
                         ("v_long_query_completions", "LongQueryCompletionsGrid", () => Call(tab, "RefreshLongQueriesAsync", 24, from, to)),
                         ("v_collection_log", "CollectionLogGrid", () => Call(tab, "RefreshCollectionHealthAsync", 24, from, to, System.Threading.CancellationToken.None)),
                     })
            {
                await RenameAsync(view, view + "_off");
                await load();
                Assert.Contains("failed", Said(grid), StringComparison.Ordinal);

                await RenameAsync(view + "_off", view);
                await load();
                Assert.DoesNotContain("failed", Said(grid), StringComparison.Ordinal);
            }
        });
    }

    /// <summary>#13508: after a failed read, rows that a column filter hides are not called "no data".</summary>
    [Fact]
    public async Task ServerTab_AGoodReadAfterAFailedOne_WithEveryRowFilteredOut_LeavesTheFilterText()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "wait_stats");
        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            var grid = tab.FindName("CollectionLogGrid") as System.Windows.Controls.DataGrid ?? throw new Xunit.Sdk.XunitException("CollectionLogGrid is not on the tab");
            var filters = (PerformanceMonitor.Ui.DataGridFilterManager<CollectionLogRow>)typeof(ServerTab).GetField("_collectionLogFilterMgr", Private)!.GetValue(tab)!;
            filters.SetFilter(new PerformanceMonitor.Common.ColumnFilterState
            {
                ColumnName = nameof(CollectionLogRow.CollectorName),
                Operator = PerformanceMonitor.Common.FilterOperator.Equals,
                Value = "no such collector",
            });

            await _seed.ExecuteAsync("ALTER VIEW v_collection_log RENAME TO v_collection_log_off");
            _seed.Flush();
            await Call(tab, "RefreshCollectionHealthAsync", 24, from, to, System.Threading.CancellationToken.None);
            await _seed.ExecuteAsync("ALTER VIEW v_collection_log_off RENAME TO v_collection_log");
            _seed.Flush();
            await Call(tab, "RefreshCollectionHealthAsync", 24, from, to, System.Threading.CancellationToken.None);

            Assert.True(filters.UnfilteredRows is { Count: > 0 }, "the second read returned no rows, so the test shows nothing");
            Assert.True(grid.Items.IsEmpty, "the grid shows rows");
            var cell = (System.Windows.Controls.Grid)grid.Parent;
            Assert.DoesNotContain(cell.Children.OfType<System.Windows.Controls.TextBlock>(),
                text => text.Visibility == System.Windows.Visibility.Visible
                    && text.Name == PerformanceMonitor.Ui.EmptyState.ElementName + "_CollectionLogGrid");
        });
    }

    /// <summary>#13507: a jump from a chart or the heatmap reads the databases picked in the toolbar.</summary>
    [Theory]
    [InlineData("OnActiveQueriesDrillDown")]
    [InlineData("OnHeatmapDrillDown")]
    [InlineData("OnBlockingDrillDown")]
    public async Task ServerTab_AJumpFromAChart_KeepsThePickedDatabases(string handler)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var at = Naive(_end.AddHours(-2));
        foreach (var (session, database) in new[] { (61, "db_a"), (62, "db_b") })
        {
            await _seed.ExecuteAsync(
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, total_elapsed_time_ms, request_id) VALUES ($1, $2, $3, $4, $5, $6, 'SELECT 1', 'running', 0, 1, 1, 0)",
                _nextId++, at, _serverId, ServerName, session, database);
            await _seed.ExecuteAsync(
                "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, database_name, blocked_spid, wait_time_ms) VALUES ($1, $2, $2, $3, $4, $5, $6, 1000)",
                _nextId++, at, _serverId, ServerName, database, session);
        }

        WithTab(async tab =>
        {
            ((System.Collections.Generic.ICollection<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("db_a");
            var blocking = handler == "OnBlockingDrillDown";
            var grid = (System.Windows.Controls.DataGrid)tab.FindName(blocking ? "BlockedProcessReportGrid" : "QuerySnapshotsGrid");
            typeof(ServerTab).GetMethod(handler, Private)!.Invoke(tab, [at]);
            for (var i = 0; i < 1500 && grid.Items.Count == 0; i++)
            {
                await Task.Delay(20);
            }

            Assert.Equal(new[] { 61 }, grid.Items.Cast<object>()
                .Select(r => r is BlockedProcessReportRow b ? b.BlockedSpid : ((QuerySnapshotRow)r).SessionId).ToArray());
        });
    }

    /// <summary>A grid with a row keeps the banner over it, and the strip shows its bars.</summary>
    [Fact]
    public async Task ServerTab_DeadlockInAStoppedRange_KeepsTheBanner()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Stopped, 24, "deadlocks");
        await SeedDeadlockAsync(_end.AddHours(-20));
        var (from, to) = (Naive(_end.AddHours(-24)), Naive(_end));

        WithTab(async tab =>
        {
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
            ((System.Windows.Controls.TabControl)tab.FindName("BlockingSubTabControl")).SelectedIndex = 3;
            await Call(tab, "RefreshBlockingAsync", 24, from, to);

            Assert.Null(((TimeRangeSlicerControl)tab.FindName("DeadlockSlicer")).EmptyText);
            var banner = (System.Windows.Controls.TextBlock)tab.FindName("DeadlocksWindowTruncatedBanner");
            Assert.Equal(System.Windows.Visibility.Visible, banner.Visibility);
            AssertSentence(Stopped, banner.Text);
        });
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task JobHistory_EmptyGrid_SaysWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "job_history");
        var verdict = await ServerTab.JudgeRelationAsync(Service(), _serverId, QueryWindowRelation.JobHistory, _end.AddHours(-24), _end, TimeZoneInfo.Utc, overRows: false);

        StaTestThread.Run(() =>
        {
            var (message, banner) = (new System.Windows.Controls.TextBlock(), new System.Windows.Controls.TextBlock());
            JobHistoryTab.ShowNoJobsWatched(message, banner, 0, verdict);
            Assert.Equal(shape == Held, banner.Visibility == System.Windows.Visibility.Visible);
            if (shape == Held)
            {
                Assert.Equal(JobHistoryTab.NoJobsText, message.Text);
            }
            else
            {
                AssertSentence(shape, message.Text);
            }

            JobHistoryTab.ShowNoJobsWatched(message, banner, 1, verdict);
            Assert.Equal(JobHistoryTab.NoJobsText, message.Text);
        });
    }

    [Theory]
    [InlineData(Held, 24)]
    [InlineData(Stopped, 24)]
    [InlineData(Failed, 24)]
    [InlineData(Held, 1)]
    [InlineData(Failed, 1)]
    public async Task Banner_OverAnEmptyGrid_SaysWhatWasWatched(string shape, int hours)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, hours, "deadlocks", "blocked_process_report");
        var service = Service();
        var start = _end.AddHours(-hours);

        var floor = await ServerTab.ProbeWindowFloorOrNullAsync(
            () => service.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, _serverId, start, _end), "test", start, _end);
        var grid = await ServerTab.JudgeRelationAsync(service, _serverId, QueryWindowRelation.Deadlocks, start, _end, TimeZoneInfo.Utc);
        var lane = await LiteBlockingLaneDataStart.JudgeAsync(service, _serverId, start, _end, TimeZoneInfo.Utc);

        foreach (var verdict in new[] { grid, lane })
        {
            var (visible, text) = StaTestThread.Run(() =>
            {
                var banner = new System.Windows.Controls.TextBlock();
                ServerTab.ApplyWindowFloorToBanner(banner, floor, start, TimeZoneInfo.Utc, verdict, _end);
                return (banner.Visibility == System.Windows.Visibility.Visible, banner.Text);
            });

            Assert.Equal(shape != Held, visible);
            if (shape == Held)
            {
                Assert.Equal("", text);
            }
            else
            {
                AssertSentence(shape, text);
                Assert.DoesNotContain("nothing was found", text, StringComparison.Ordinal);
            }
        }
    }

    /// <summary>A range that only started late and was watched to its end keeps "Showing since".</summary>
    [Fact]
    public async Task Banner_LateStartWatchedToTheEnd_KeepsShowingSince()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 5, "deadlocks");
        var service = Service();
        var start = _end.AddHours(-24);
        var floor = await service.GetQueryWindowFloorAsync(QueryWindowRelation.Deadlocks, _serverId, start, _end);
        var verdict = await ServerTab.JudgeRelationAsync(service, _serverId, QueryWindowRelation.Deadlocks, start, _end, TimeZoneInfo.Utc);

        var text = StaTestThread.Run(() =>
        {
            var banner = new System.Windows.Controls.TextBlock();
            ServerTab.ApplyWindowFloorToBanner(banner, floor, start, TimeZoneInfo.Utc, verdict, _end);
            return banner.Text;
        });

        Assert.Equal($"Showing since {_end.AddHours(-6):yyyy-MM-dd HH:mm:ss}", text);
    }

    /// <summary>#13971: a range that starts two hours late still counts as whole for an hourly collector, and its banner names the hole after the start.</summary>
    [Fact]
    public void Banner_LateStartWithAHoleAfterIt_NamesTheHoleToo()
    {
        var start = _end.AddHours(-24);
        var range = new WatchedRange("index_object_stats", start, _end, 60, false, FirstOkUtc: start.AddHours(2), LastOkUtc: _end, OkRuns: 18, TypicalMinutes: 60,
            HeldFromUtc: start.AddHours(2), RowsStored: 5, HoleCount: 1, HoleFromUtc: start.AddHours(8), HoleToUtc: start.AddHours(12));

        var text = StaTestThread.Run(() =>
        {
            var banner = new System.Windows.Controls.TextBlock();
            ServerTab.ApplyWindowFloorToBanner(banner, start.AddHours(2), start, TimeZoneInfo.Utc, range.Judge(overRows: true), _end);
            return banner.Text;
        });

        Assert.StartsWith($"Showing since {start.AddHours(2):yyyy-MM-dd HH:mm:ss}", text, StringComparison.Ordinal);
        Assert.Contains($"{WatchedRange.DefaultTime(start.AddHours(8))} to {WatchedRange.DefaultTime(start.AddHours(12))}", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(Held, Held)]
    [InlineData(Held, Stopped)]
    [InlineData(Held, Failed)]
    [InlineData(Failed, Held)]
    [InlineData(Failed, Stopped)]
    public async Task GetBlockingStats_NeedsBothSeriesWatched(string blocking, string deadlocks)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(blocking, 24, "dmv_blocking_snapshot");
        await SeedRunsAsync(deadlocks, 24, "deadlocks");
        /* Another collector succeeds at the end, so the server is not offline. */
        await SeedRunsAsync(Held, 1, "wait_stats");

        var root = Root(await McpHealthTools.GetBlockingStats(Service(), _serverManager, ServerName, 24, _end.ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal(blocking == Failed || deadlocks == Failed ? "unavailable" : "empty", root.GetProperty("status").GetString());
        var message = root.GetProperty("message").GetString()!;
        var windows = root.GetProperty("hints").GetProperty("windows");
        Assert.Equal(State(blocking), windows.GetProperty("blocking").GetProperty("state").GetString());
        Assert.Equal(State(deadlocks), windows.GetProperty("deadlocks").GetProperty("state").GetString());
        if (blocking == Held && deadlocks == Held)
        {
            Assert.EndsWith("so there was no blocking or deadlock in this window.", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("there was no blocking or deadlock", message, StringComparison.Ordinal);
            AssertSentence(deadlocks == Held ? blocking : deadlocks, message);
        }

        /* #13036: a half that was watched keeps its zero beside the half that was not, and only that half. */
        Assert.Equal(blocking != Failed, message.StartsWith("No blocking", StringComparison.Ordinal));
        Assert.Equal(blocking == Failed && deadlocks != Failed, message.StartsWith("No deadlocks recorded for", StringComparison.Ordinal));
    }

    private static string State(string shape) => shape switch { Held => "all_clear", Stopped => "partly_watched", _ => "every_run_failed" };

    /// <summary>With rows in one series the other's empty list still says whether it was watched.</summary>
    [Fact]
    public async Task GetBlockingStats_WithDeadlockRows_NamesTheUnwatchedBlockingSeries()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 24, "deadlocks");
        await SeedRunsAsync(Failed, 24, "blocked_process_report", "dmv_blocking_snapshot");
        await _seed.ExecuteAsync(
            "INSERT INTO blocked_process_reports (blocked_report_id, collection_time, event_time, server_id, server_name, wait_time_ms) VALUES ($1, $2, $2, $3, $4, 12000)",
            _nextId++, Naive(_end.AddHours(-2)), _serverId, ServerName);

        var root = Root(await McpHealthTools.GetBlockingStats(Service(), _serverManager, ServerName, 24, _end.ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal(1, root.GetProperty("blocking_duration").GetArrayLength());
        Assert.Equal("every_run_failed", root.GetProperty("windows").GetProperty("blocking").GetProperty("state").GetString());
        Assert.Equal("all_clear", root.GetProperty("windows").GetProperty("deadlocks").GetProperty("state").GetString());
    }

    [Fact]
    public async Task GetCollectionLog_FleetWindowWithNoRun_IsNotCalledQuiet()
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 1, "wait_stats");

        var root = Root(await McpHealthTools.GetCollectionLog(Service(), _serverManager, "*", 24, as_of: _end.AddDays(-3).ToString("yyyy-MM-ddTHH:mm:ssZ")));

        Assert.Equal("unavailable", root.GetProperty("status").GetString());
        Assert.DoesNotContain("genuinely quiet", root.GetProperty("message").GetString(), StringComparison.Ordinal);
        Assert.Equal("not_held", root.GetProperty("hints").GetProperty("window_state").GetString());
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task HealthParser_TypeNeverCaptured_IsAMeasurementOnlyWhereWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        /* The failed runs start late, so the row floor calls the window cut as well. */
        await SeedRunsAsync(shape, shape == Failed ? 5 : 24, "system_health_events");
        await SeedRunsAsync(Held, 1, "wait_stats"); /* the server itself is not offline */
        await _seed.ExecuteAsync(@"
INSERT INTO system_health_events (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $2, 'wait_info', '<event name=""wait_info""/>')",
            _nextId++, Naive(_end.AddHours(-20)), _serverId, ServerName);

        var message = Root(await McpHealthParserTools.GetSevereErrors(Service(), _serverManager, ServerName, 24, as_of: _end.ToString("yyyy-MM-ddTHH:mm:ssZ")))
            .GetProperty("message").GetString()!;

        Assert.DoesNotContain("at any time", message, StringComparison.Ordinal);
        if (shape == Held)
        {
            Assert.EndsWith("the engine did not record one in this window. Not a blind spot.", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("Not a blind spot", message, StringComparison.Ordinal);
            AssertSentence(shape, message);
        }
    }

    /// <summary>A server added within the hour is judged from the moment it was added.</summary>
    [Fact]
    public async Task OverviewCard_ServerAddedWithinTheHour_IsMeasuredFromThere()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var added = _end.AddMinutes(-25);
        foreach (var collector in new[] { "deadlocks", "blocked_process_report" })
        {
            for (var t = added; t <= _end; t = t.AddMinutes(5))
            {
                await SeedRunAsync(collector, t);
            }
        }

        var card = (await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: added))!;

        Assert.True(card.DeadlocksWatched);
        Assert.True(card.BlockingWatched);
        Assert.False((await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: _end.AddDays(-3)))!.DeadlocksWatched);
    }

    private Task SeedRunAsync(string collector, DateTime at) => _seed.ExecuteAsync(@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, $4, $5, 12, 'SUCCESS', 0)",
        _nextId++, _serverId, ServerName, collector, Naive(at));

    /// <summary>
    /// An archive that holds only older runs is not opened (the file is unreadable by then), its oldest run still says where the log
    /// starts, and runs that are in the archive alone are found.
    /// </summary>
    [Fact]
    public async Task TheRunHistory_IsReadFromTheArchive_OnlyWhenTheRangeReachesIt()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var oldest = _end.AddDays(-20);
        await SeedRunAsync("deadlocks", oldest);
        _seed.Flush();
        var file = await ArchiveLogAsync("202001");
        await SeedRunsAsync(Held, 24, "deadlocks");
        var service = Service();
        var start = _end.AddHours(-24);
        var hot = (await service.GetWatchedRangeAsync(_serverId, "deadlocks", start, _end))!;
        Assert.Equal(oldest, hot.LogFromUtc);
        Assert.True(hot.Judge().IsAllClear);

        await File.WriteAllTextAsync(file, "not a parquet file", TestContext.Current.CancellationToken);
        Assert.Equal(hot, await service.GetWatchedRangeAsync(_serverId, "deadlocks", start, _end));

        File.Delete(file);
        await ArchiveLogAsync("202002");
        var archived = (await Service().GetWatchedRangeAsync(_serverId, "deadlocks", start, _end))!;
        Assert.Equal(hot.OkRuns, archived.OkRuns);
        Assert.True(archived.Judge().IsAllClear);
    }

    /// <summary>Moves every logged run to one monthly archive file and leaves the hot table empty.</summary>
    private async Task<string> ArchiveLogAsync(string month)
    {
        Directory.CreateDirectory(_duckDb.ArchivePath);
        var file = Path.Combine(_duckDb.ArchivePath, month + "_collection_log.parquet");
        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var command = connection.CreateCommand();
            command.CommandText = $"COPY (SELECT * FROM collection_log) TO '{file.Replace('\\', '/')}' (FORMAT PARQUET)";
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            command.CommandText = "DELETE FROM collection_log";
            await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await _duckDb.CreateArchiveViewsAsync();
        return file;
    }

    [Theory]
    [InlineData(Held, 0, "0", true)]
    [InlineData(Stopped, 0, "--", false)]
    [InlineData(Failed, 0, "--", false)]
    [InlineData(Failed, 2, "2", true)]
    public async Task OverviewCard_ZeroShowsOnlyWhereTheHourWasWatched(string shape, int deadlocks, string shown, bool measured)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(Held, 1, "wait_stats");
        /* Two hours of range puts the stop one hour back, before the card's hour. */
        await SeedRunsAsync(shape, 2, "deadlocks", "blocked_process_report");
        for (var i = 0; i < deadlocks; i++)
        {
            await SeedDeadlockAsync(_end.AddMinutes(-10 - i));
        }

        var card = (await Service().GetServerSummaryAsync(_serverId, ServerName, registeredAtUtc: null))!;
        card.IsOnline = true;

        Assert.Equal(shown, card.DeadlockDisplay);
        Assert.Equal(shape == Held ? "0" : "--", card.BlockingDisplay);
        var grey = new ServerSummaryItem { IsOnline = true, DeadlocksWatched = false }.DeadlockBrush.Color;
        var calm = new ServerSummaryItem { IsOnline = true }.DeadlockBrush.Color;
        Assert.NotEqual(calm, grey);
        Assert.Equal(!measured, card.DeadlockBrush.Color == grey);
        Assert.Equal(shape == Held ? calm : grey, card.BlockingBrush.Color);

        var payload = Root(McpHealthTools.ServerSummaryPayload(ServerName, card));
        Assert.Equal(deadlocks, payload.GetProperty("deadlock_count").GetInt32());
        Assert.Equal(measured, payload.GetProperty("deadlocks_measured").GetBoolean());
        Assert.Equal(shape == Held, payload.GetProperty("blocking_measured").GetBoolean());
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task HighImpact_EmptyText_SaysWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "query_stats");

        var text = await FinOpsTab.EmptyRangeTextAsync(Service(), _serverId, "query_stats", FinOpsTab.HighImpactNoneFound, 24, TimeZoneInfo.Utc);

        if (shape == Held)
        {
            Assert.Equal(FinOpsTab.HighImpactNoneFound, text);
        }
        else
        {
            AssertSentence(shape, text);
        }
    }

    /// <summary>#13021: the Expensive queries and Wait categories panels, loaded as the tab loads them.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task FinOpsPanels_Empty_SayWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "query_stats", "wait_stats");

        WithTab(async _ =>
        {
            var tab = new FinOpsTab();
            typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, new LocalDataService(_duckDb));
            foreach (var (load, name, own) in new[]
            {
                ("LoadExpensiveQueriesAsync", "ExpensiveQueriesNoDataMessage", FinOpsTab.ExpensiveQueriesNoneFound),
                ("LoadWaitCategorySummaryAsync", "WaitCategorySummaryNoDataMessage", FinOpsTab.WaitCategoriesNoneFound),
            })
            {
                await (Task)typeof(FinOpsTab).GetMethod(load, Private)!.Invoke(tab, [_serverId, System.Threading.CancellationToken.None])!;
                var message = (System.Windows.Controls.TextBlock)tab.FindName(name);
                Assert.Equal(System.Windows.Visibility.Visible, message.Visibility);
                if (shape == Held)
                {
                    Assert.Equal(own, message.Text);
                }
                else
                {
                    AssertSentence(shape, message.Text);
                }
            }
        });
    }

    /// <summary>
    /// #13021: the four Performance Trends charts. A watched range read after a stopped one gets its own look back. The procedure chart draws
    /// a measured zero at each logged run, so a range its collector ran in for a while keeps that line.
    /// </summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task PerformanceTrends_Empty_SayWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "query_stats", "procedure_stats", "query_store");
        var from = Naive(_end.AddHours(-24));

        WithTab(async tab =>
        {
            var problems = new System.Collections.Generic.List<string>();
            ((System.Windows.Controls.TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 0;

            async Task CheckAsync(DateTime to, bool watched)
            {
                typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
                await Call(tab, "RefreshQueriesAsync", 24, from, to);
                foreach (var name in new[] { "QueryDurationTrendChart", "ProcDurationTrendChart", "QueryStoreDurationTrendChart", "ExecutionCountTrendChart" })
                {
                    var chart = (ScottPlot.WPF.WpfPlot)tab.FindName(name);
                    var card = (PerformanceMonitor.Ui.ChartPanel)chart.Parent;
                    var drawn = System.Linq.Enumerable.Any(chart.Plot.GetPlottables());
                    var line = watched || (name == "ProcDurationTrendChart" && shape == Stopped);
                    if (card.IsEmpty == line || drawn != line
                        || (!line && !card.EmptyText.Contains(shape == Stopped ? "was watched" : "no run succeeded", StringComparison.Ordinal)))
                    {
                        problems.Add($"{name} to {to:HH:mm}, drawn {drawn}, said: {card.EmptyText}");
                    }
                }
            }

            await CheckAsync(Naive(_end), shape == Held);
            if (shape == Stopped)
            {
                await CheckAsync(from.AddHours(12), watched: true);
            }

            /* #13950: a point without a rate is no empty window, and the next range gets its own look. */
            var queryStore = (ScottPlot.WPF.WpfPlot)tab.FindName("QueryStoreDurationTrendChart");
            foreach (var partial in new[] { 1, 0 })
            {
                var points = new System.Collections.Generic.List<QueryTrendPoint>();
                if (partial > 0)
                {
                    points.Add(new QueryTrendPoint { CollectionTime = from, IntervalEnd = from.AddHours(1), PartialCoveredSeconds = 30 });
                }

                typeof(ServerTab).GetMethod("UpdateQueryStoreDurationTrendChart", Private)!.Invoke(
                    tab, [points, 24, from, Naive(_end), Array.Empty<PerformanceMonitor.Collectors.BaselineDiscontinuity>()]);
                var middle = string.Join(" | ", queryStore.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText.Replace('\n', ' ')));
                var note = ((PerformanceMonitor.Ui.ChartPanel)queryStore.Parent).Subtitle;
                if (middle != (partial > 0 ? "No point has a rate in this window" : "No Query Store Duration data in this window") || note != QueryStorePartialPoints.ShortNote(partial))
                {
                    problems.Add($"Query Store trend with {partial} partial said: '{middle}', note '{note}'");
                }
            }

            /* #13975: the drawn point that was read only in part has a ring. */
            var drawnPoints = Enumerable.Range(0, 3).Select(i => new QueryTrendPoint
            {
                CollectionTime = from.AddHours(i), IntervalEnd = from.AddHours(i + 1), Value = i + 1, PartialCoveredSeconds = i == 1 ? 1800 : null,
            }).ToList();
            typeof(ServerTab).GetMethod("UpdateQueryStoreDurationTrendChart", Private)!.Invoke(
                tab, [drawnPoints, 24, from, Naive(_end), Array.Empty<PerformanceMonitor.Collectors.BaselineDiscontinuity>()]);
            var rings = queryStore.Plot.GetPlottables<ScottPlot.Plottables.Scatter>().Where(s => s.MarkerShape == ScottPlot.MarkerShape.OpenCircle)
                .SelectMany(s => s.Data.GetScatterPoints()).Select(p => p.X).ToList();
            if (!rings.SequenceEqual([from.AddHours(1).ToOADate()]))
            {
                problems.Add($"Query Store trend: {rings.Count} rings, not one on the partial point");
            }

            Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
        });
    }

    /// <summary>#13021: the Lock Wait, latch and spinlock trends and the two snapshot grids. A watched range read after a stopped one gets its own look back.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task LockWaitLatchAndSpinlock_Empty_SayWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "wait_stats", "latch_stats", "spinlock_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks");
        var from = Naive(_end.AddHours(-24));

        WithTab(async tab =>
        {
            var problems = new System.Collections.Generic.List<string>();
            var expected = shape == Stopped ? "was watched" : "no run succeeded";
            ((System.Windows.Controls.TabControl)tab.FindName("BlockingSubTabControl")).SelectedIndex = 0;

            async Task CheckAsync(DateTime to, bool watched)
            {
                typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, to]);
                await Call(tab, "RefreshBlockingAsync", 24, from, to);
                await Call(tab, "RefreshLatchSpinlockAsync", 24, from, to);

                foreach (var (name, bannerName) in new[]
                {
                    ("LockWaitTrendChart", "LockWaitTrendTruncationBanner"),
                    ("LatchStatsChart", "LatchStatsWindowTruncatedBanner"),
                    ("SpinlockStatsChart", "SpinlockStatsWindowTruncatedBanner"),
                })
                {
                    var chart = (ScottPlot.WPF.WpfPlot)tab.FindName(name);
                    var card = (PerformanceMonitor.Ui.ChartPanel)chart.Parent;
                    var drawn = System.Linq.Enumerable.Any(chart.Plot.GetPlottables());
                    if (card.IsEmpty == watched || drawn != watched || (!watched && !card.EmptyText.Contains(expected, StringComparison.Ordinal)))
                    {
                        problems.Add($"{name} to {to:HH:mm}, drawn {drawn}, said: {card.EmptyText}");
                    }

                    if (tab.FindName(bannerName) is System.Windows.Controls.TextBlock { Visibility: System.Windows.Visibility.Visible } banner)
                    {
                        problems.Add($"{name} to {to:HH:mm} has a banner: {banner.Text}");
                    }
                }

                foreach (var name in new[] { "LatchStatsGrid", "SpinlockStatsGrid" })
                {
                    var cell = (System.Windows.Controls.Grid)((System.Windows.Controls.DataGrid)tab.FindName(name)).Parent;
                    var said = string.Join(" | ", System.Linq.Enumerable.Select(System.Linq.Enumerable.Where(
                        System.Linq.Enumerable.OfType<System.Windows.Controls.TextBlock>(cell.Children), t => t.Visibility == System.Windows.Visibility.Visible), t => t.Text));
                    if (watched ? said != PerformanceMonitor.Ui.EmptyState.DefaultGridText : !said.Contains(expected, StringComparison.Ordinal))
                    {
                        problems.Add($"{name} to {to:HH:mm} said: {said}");
                    }
                }
            }

            await CheckAsync(Naive(_end), shape == Held);
            if (shape == Stopped)
            {
                await CheckAsync(from.AddHours(12), watched: true);

                /* #13934: an empty answer for another range after a failed read says nothing until it is judged. */
                var grid = (System.Windows.Controls.DataGrid)tab.FindName("LatchStatsGrid");
                void Read(int? rows) => typeof(ServerTab).GetMethod("ShowGridReadFailure", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Static)!.Invoke(null, [grid, rows, "The read failed."]);
                Read(null);
                typeof(ServerTab).GetMethod("BlankUntilJudged", Private)!.Invoke(tab, [grid, 0, (24, (DateTime?)from.AddHours(-24), (DateTime?)from)]);
                Read(0);
                Assert.True(string.IsNullOrWhiteSpace(PerformanceMonitor.Ui.EmptyState.GetText(grid) ?? PerformanceMonitor.Ui.EmptyState.DefaultGridText));
            }

            Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
        });
    }

    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    public async Task WaitTrend_ForAWaitWithNoRows_SaysNothingWaitedOnlyWhereWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 24, "wait_stats");
        await SeedRunsAsync(Held, 1, "cpu_utilization"); /* the server itself is not offline */
        await _seed.ExecuteAsync(@"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, delta_signal_wait_time_ms)
VALUES ($1, $2, $3, $4, 'PAGEIOLATCH_SH', 10, 5000, 100)",
            _nextId++, Naive(_end.AddHours(-20)), _serverId, ServerName);

        var message = Root(await McpWaitTools.GetWaitTrend(Service(), _serverManager, "CXPACKET", ServerName, 24, as_of: _end.ToString("yyyy-MM-ddTHH:mm:ssZ")))
            .GetProperty("message").GetString()!;

        if (shape == Held)
        {
            Assert.Contains("so there was no waiting on it in this window", message, StringComparison.Ordinal);
        }
        else
        {
            Assert.DoesNotContain("no waiting on it", message, StringComparison.Ordinal);
            AssertSentence(shape, message);
        }
    }

    /// <summary>A reload with no stored card is "All clear" only when the hours the last pass covered were watched.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task RecommendationsReload_WithNoCard_SaysWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 4, "wait_stats");

        var note = await RecommendationsTab.UnwatchedNoteAsync(Service(), _serverId, ServerClock.Utc);
        var vm = LiteRecommendationsViewModel.FromGenerated([], ServerClock.Utc, note, replicaNote: null);

        if (shape == Held)
        {
            Assert.Equal(LiteRecommendationsState.Empty, vm.State);
        }
        else
        {
            Assert.Equal(LiteRecommendationsState.WindowEmpty, vm.State);
            AssertSentence(shape, vm.WindowEmptyMessage);
        }
    }

    /// <summary>#13021: the drill-down and history windows and the Block Chain message.</summary>
    [Theory]
    [InlineData(Held)]
    [InlineData(Stopped)]
    [InlineData(Failed)]
    public async Task TheQueryWindows_AndTheBlockChainMessage_SayWhatWasWatched(string shape)
    {
        await _duckDb.InitializeFromTemplateAsync();
        await SeedRunsAsync(shape, 4, "query_snapshots", "query_stats", "procedure_stats", "query_store", "blocked_process_report", "dmv_blocking_snapshot");

        WithTab(async _ =>
        {
            var data = Service();
            foreach (var (window, load, own) in new (System.Windows.Window, string, string)[]
            {
                (new WaitDrillDownWindow(data, _serverId, "S", "LCK_M_X", 4, TimeZoneInfo.Utc), "LoadDataAsync", "No query-level data found for LCK_M_X in this window."),
                (new WaitDrillDownWindow(data, _serverId, "S", "SOS_SCHEDULER_YIELD", 4, TimeZoneInfo.Utc), "LoadDataAsync", "No query snapshots found in this window."),
                (new ProcedureHistoryWindow(data, _serverId, "S", "Db", "dbo", "p", 4, null, () => TimeZoneInfo.Utc, () => ServerClock.Utc), "LoadHistoryAsync", "No history data found for this procedure in this window."),
                (new QueryStatsHistoryWindow(data, _serverId, "S", "Db", "0x11", 4, null, null, () => TimeZoneInfo.Utc, () => ServerClock.Utc), "LoadHistoryAsync", "No history data found for this query in this window."),
                (new QueryStoreHistoryWindow(data, _serverId, "S", "Db", 11, 22, "SELECT 1", 4, null, () => TimeZoneInfo.Utc), "LoadHistoryAsync", "No history data found for this query in this window."),
            })
            {
                await (Task)window.GetType().GetMethod(load, Private)!.Invoke(window, [])!;
                var text = ((System.Windows.Controls.TextBlock)window.FindName("SummaryText")).Text;
                window.Close();
                if (shape == Held)
                {
                    Assert.Equal(own, text);
                }
                else
                {
                    AssertSentence(shape, text);
                    Assert.DoesNotContain(own, text, StringComparison.Ordinal);
                }
            }

            const string OwnChain = "The session may not have been blocked";
            var chain = await data.NoBlockChainTextAsync(_serverId, 57, pairRows: 0, _end.AddHours(-4), _end, TimeZoneInfo.Utc);
            Assert.Equal(shape == Held, chain.Contains(OwnChain, StringComparison.Ordinal));
            if (shape != Held)
            {
                AssertSentence(shape, chain);
            }

            Assert.Contains(OwnChain, await data.NoBlockChainTextAsync(_serverId, 57, pairRows: 2, _end.AddHours(-4), _end, TimeZoneInfo.Utc), StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData(1.0, LiteRecommendationsState.Empty)]
    [InlineData(0.4, LiteRecommendationsState.WindowEmpty)]
    public void Generate_OverAPartlyCoveredWindow_IsNotAllClear(double observed, LiteRecommendationsState state)
    {
        var coverage = new WindowCoverage { NominalMs = 14_400_000, ObservedMs = 14_400_000 * observed, SampleCount = 10 };

        var vm = LiteRecommendationsViewModel.FromGenerated([], null, WindowCoverage.NotAllClearNote(coverage, null), replicaNote: null);

        Assert.Equal(state, vm.State);
        Assert.Equal(state == LiteRecommendationsState.WindowEmpty, vm.WindowEmptyMessage.StartsWith("PARTIAL COVERAGE: ", StringComparison.Ordinal));
    }
}
