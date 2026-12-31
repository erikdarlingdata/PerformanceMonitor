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
using System.Threading.Tasks;
using System.Windows;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/// <summary>#13021: an empty Overview lane, Performance Trends chart or Wait Stats chart claims an empty window only for a range its collector watched.</summary>
/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres. */
[Collection("application-theme")] // #8395: changes the application-scope theme
public sealed class ViewerUnwatchedChartsLiveTests
{
    private const int Watched = 9401;
    private const int Failed = 9402;
    private const string NoRun = "no run succeeded";
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly string[] s_lanes = ["CpuChart", "WaitStatsChart", "BlockingChart", "MemoryChart", "FileIoChart"];

    private static List<string> Said(WpfPlot chart) =>
        chart.Plot.GetPlottables<ScottPlot.Plottables.Annotation>().Select(a => a.LabelText.Replace('\n', ' ')).ToList();

    private static object? Call(object target, string method, params object?[] args) =>
        target.GetType().GetMethod(method, Private)!.Invoke(target, args);

    [Fact]
    public async Task EmptyCharts_SayWhatWasWatched_Once()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Viewer empty-chart cases.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var seed = new NpgsqlCommand($"""
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, now() AT TIME ZONE 'utc' - INTERVAL '30 days', now() AT TIME ZONE 'utc'
                FROM unnest(ARRAY[{Watched}, {Failed}]) AS id;
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT row_number() OVER (), id, 's' || id, c, now() AT TIME ZONE 'utc' - make_interval(mins => m), 10, CASE id WHEN {Watched} THEN 'SUCCESS' ELSE 'ERROR' END, 0
                FROM unnest(ARRAY[{Watched}, {Failed}]) AS id,
                     unnest(ARRAY['cpu_utilization', 'wait_stats', 'memory_stats', 'file_io_stats', 'blocked_process_report', 'dmv_blocking_snapshot', 'deadlocks',
                                  'query_stats', 'procedure_stats', 'query_store', 'latch_stats', 'spinlock_stats']) AS c,
                     generate_series(0, 1560, 5) AS m;
                """, connection);
            await seed.ExecuteNonQueryAsync(ct);
        }

        List<string> problems = [];
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(theme);
            try
            {
                foreach (var id in new[] { Watched, Failed })
                {
                    await using var data = new ViewerDataService(scratch.ConnectionString);
                    await CheckLanesAsync(data, id, problems);
                    await CheckTabAsync(data, id, problems);
                    await CheckQueriesAsync(data, id, problems);
                    await CheckFinOpsAsync(data, id, problems);
                }
            }
            finally
            {
                app.Resources.MergedDictionaries.Remove(theme);
            }
        });

        Assert.True(problems.Count == 0, string.Join(Environment.NewLine, problems));
    }

    private static async Task CheckLanesAsync(ViewerDataService data, int id, List<string> problems)
    {
        var lanes = new CorrelatedTimelineLanesControl();
        lanes.Initialize(data, id);
        for (var pass = 1; pass <= 2; pass++)
        {
            await lanes.RefreshAsync(24, null, null);
            foreach (var name in s_lanes)
            {
                var said = Said((WpfPlot)lanes.FindName(name));
                if (said.Count != 1 || (id == Watched ? !said[0].EndsWith("data in this window", StringComparison.Ordinal) : !said[0].Contains(NoRun, StringComparison.Ordinal)))
                {
                    problems.Add($"{id} {name} pass {pass} said: {string.Join(" | ", said)}");
                }
            }
        }

        if (id == Failed)
        {
            /* A failure note replaces the sentence, and a refresh with rows clears it. */
            var wait = (WpfPlot)lanes.FindName("WaitStatsChart");
            Call(lanes, "MarkFailed", wait);
            var memory = (WpfPlot)lanes.FindName("MemoryChart");
            var now = DateTime.UtcNow;
            lanes.UpdateLane(memory, "Buffer Pool MB", [(now.AddMinutes(-5).ToOADate(), 1), (now.ToOADate(), 2)], "#CE93D8");
            if (!Said(wait).SequenceEqual(["read failed"]) || Said(memory).Count > 0)
            {
                problems.Add($"after a failure: {string.Join(" | ", Said(wait))}; after rows: {string.Join(" | ", Said(memory))}");
            }
        }
    }

    private static async Task CheckTabAsync(ViewerDataService data, int id, List<string> problems)
    {
        var tab = new ViewerServerTab(data, new DarlingServer(id, "s" + id, "s" + id, true, null));
        void Check(string chart, string what, bool unwatched)
        {
            var card = (ChartPanel)((WpfPlot)tab.FindName(chart)).Parent;
            if (card.IsEmpty != unwatched || (unwatched && !card.EmptyText.Contains(NoRun, StringComparison.Ordinal)))
            {
                problems.Add($"{id} {chart}, {what}, said: '{card.EmptyText}'");
            }
        }

        var end = DateTime.UtcNow;
        await (Task)Call(tab, "LoadPerformanceTrendsAsync", end.AddHours(-24), end, null, null)!;
        foreach (var chart in new[] { "QueryDurationTrendChart", "ExecutionCountTrendChart", "ProcDurationTrendChart", "QueryStoreDurationTrendChart" })
        {
            Check(chart, "no rows", id == Failed);
        }

        /* #13950: a point without a rate is no empty window. The chart names no start of the data, because it draws none, and the next range gets its own look. */
        var queryStore = (WpfPlot)tab.FindName("QueryStoreDurationTrendChart");
        foreach (var partial in new[] { 1, 0 })
        {
            var series = new QueryStoreTrendSeries([], PerformanceMonitor.Darling.Storage.QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly, end.AddHours(-24), end.AddHours(-20), PartialPoints: partial);
            Call(tab, "UpdateQueryStoreDurationTrendChart", series, end.AddHours(-24), end, Array.Empty<PerformanceMonitor.Collectors.BaselineDiscontinuity>());
            var middle = string.Join(" | ", queryStore.Plot.GetPlottables<ScottPlot.Plottables.Text>().Select(t => t.LabelText.Replace('\n', ' ')));
            var title = queryStore.Plot.Axes.Title;
            var shown = title.IsVisible ? title.Label.Text.Replace('\n', ' ') : "";
            var tip = (queryStore.ToolTip as System.Windows.Controls.TextBlock)?.Text ?? "";
            if (middle != (partial > 0 ? "No point has a rate in this window" : "No Query Store Duration data in this window")
                || shown != PerformanceMonitor.Common.QueryStorePartialPoints.ShortNote(partial) || tip != PerformanceMonitor.Common.QueryStorePartialPoints.Note(partial))
            {
                problems.Add($"{id} Query Store trend with {partial} partial said: '{middle}', title '{shown}', tooltip '{tip}'");
            }
        }

        /* #13975: the drawn point that was read only in part has a ring. */
        var at = DateTime.SpecifyKind(end.Date.AddHours(-5), DateTimeKind.Unspecified);
        List<QueryTrendPoint> drawn = [.. Enumerable.Range(0, 3).Select(i => new QueryTrendPoint { CollectionTime = at.AddHours(i), Value = i + 1, Partial = i == 1 })];
        Call(tab, "UpdateQueryStoreDurationTrendChart",
            new QueryStoreTrendSeries(drawn, PerformanceMonitor.Darling.Storage.QueryStoreTrendRouting.QueryStoreTrendRoute.RawOnly, at, null, PartialPoints: 1),
            at, at.AddHours(3), Array.Empty<PerformanceMonitor.Collectors.BaselineDiscontinuity>());
        var rings = queryStore.Plot.GetPlottables<ScottPlot.Plottables.Scatter>().Where(s => s.MarkerShape == ScottPlot.MarkerShape.OpenCircle)
            .SelectMany(s => s.Data.GetScatterPoints()).Select(p => p.X).ToList();
        if (!rings.SequenceEqual([at.AddHours(1).ToOADate()]))
        {
            problems.Add($"{id} Query Store trend: {rings.Count} rings, not one on the partial point");
        }

        await (Task)Call(tab, "LoadWaitStatsAsync", [null])!;
        Check("WaitStatsChart", "no type to pick", id == Failed);

        tab.WaitStatsReadsOverride = new ViewerServerTab.WaitStatsTabReads(
            (_, _) => Task.FromResult(new List<string> { "LCK_M_X" }),
            (_, _, _) => Task.FromResult(new Dictionary<string, List<WaitStatsTrendPoint>>()));
        await (Task)Call(tab, "LoadWaitStatsAsync", [null])!;
        Check("WaitStatsChart", "a picked type with no row", id == Failed);

        Call(tab, "WaitTypeClearAll_Click", tab, new RoutedEventArgs());
        Check("WaitStatsChart", "every type unticked", unwatched: false);

        await (Task)Call(tab, "LoadLatchSpinlockAsync", [null])!;
        foreach (var name in new[] { "LatchStats", "SpinlockStats" })
        {
            Check(name + "Chart", "no rows", id == Failed);
            if (((WpfPlot)tab.FindName(name + "Chart")).Plot.GetPlottables().Any() == (id == Failed))
            {
                problems.Add($"{id} {name}Chart: only a watched range keeps its zero line");
            }

            var grid = (System.Windows.Controls.DataGrid)tab.FindName(name + "Grid");
            var said = ((System.Windows.Controls.Grid)grid.Parent).Children.OfType<System.Windows.Controls.TextBlock>()
                .Where(t => t.Visibility == Visibility.Visible).Select(t => t.Text).ToList();
            if (said.Count != 1 || (id == Watched ? said[0] != EmptyState.DefaultGridText : !said[0].Contains(NoRun, StringComparison.Ordinal)))
            {
                problems.Add($"{id} {name}Grid said: {string.Join(" | ", said)}");
            }

            if (((UIElement)tab.FindName(name + "TruncationBanner")).Visibility == Visibility.Visible)
            {
                problems.Add($"{id} {name} shows a banner over its empty chart");
            }
        }
    }

    /// <summary>The three Queries strips and the comparison grids under them: one text at a time, and the strip's comes back with Compare off.</summary>
    private static async Task CheckQueriesAsync(ViewerDataService data, int id, List<string> problems)
    {
        var tab = new ViewerServerTab(data, new DarlingServer(id, "s" + id, "s" + id, true, null));
        var end = DateTime.UtcNow;
        foreach (var (index, load, name, own) in new[]
        {
            (3, "LoadTopQueriesAsync", "QueryStats", "No query statistics in this window."),
            (4, "LoadTopProceduresAsync", "ProcStats", "No procedure statistics in this window."),
            (5, "LoadQueryStoreAsync", "QueryStore", ViewerServerTab.QueryStoreEmptyWindowText),
        })
        {
            ((System.Windows.Controls.TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = index;
            var pass = 0;
            foreach (var compare in new[] { 0, 1, 0 })
            {
                pass++;
                tab.SetCompareSelectionWithoutReload(compare);
                var timer = new ViewerLoadTimer();
                await (Task)Call(tab, load, end.AddHours(-24), end, timer)!;
                /* #13050: the procedures strip takes the answer its empty grid already read. */
                if (name != "QueryStore" && timer.TrackedNames.Contains("watched range read") != (name == "QueryStats"))
                {
                    problems.Add($"{id} {name}, pass {pass}, compare {compare}, read: {string.Join(", ", timer.TrackedNames)}");
                }

                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded); // the bindings land
                var strip = ((TimeRangeSlicerControl)tab.FindName(name + "Slicer")).EmptyText;
                var blocks = new[] { name + "EmptyMessage", name + "ComparisonEmptyText" }.Select(n => (System.Windows.Controls.TextBlock)tab.FindName(n)).ToList();
                var drawn = blocks
                    .Where(t => t.Visibility == Visibility.Visible && t.Opacity > 0).Select(t => t.Text).ToList();
                var expected = compare == 0 ? own : ComparisonBaselineNote.NoRowsInEither;
                if (id == Watched ? strip != own : strip?.Contains(NoRun, StringComparison.Ordinal) != true)
                {
                    problems.Add($"{id} {name} strip, pass {pass}, compare {compare}, said: {strip}");
                }

                if (drawn.Count != 1 || (id == Watched ? drawn[0] != expected : !drawn[0].Contains(NoRun, StringComparison.Ordinal)))
                {
                    problems.Add($"{id} {name} grid, pass {pass}, compare {compare}, blocks: {string.Join(" | ", blocks.Select(t => $"{t.Name} {t.Visibility}, opacity {t.Opacity}: '{t.Text}'"))}");
                }
            }

            /* #13253: rows in the window only, against a day nobody watched: the banner says why and no row is NEW. */
            var statsRow = new QueryStatsComparisonItem { ExecutionCount = 1 };
            var procRow = new ProcedureStatsComparisonItem { ExecutionCount = 1 };
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                QueryStatsComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { statsRow }),
                ProcStatsComparison = (_, _, _, _) => Task.FromResult(new List<ProcedureStatsComparisonItem> { procRow }),
                QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { statsRow }),
            };
            tab.SetCompareSelectionWithoutReload(1);
            await (Task)Call(tab, load, end.AddHours(-24), end, null)!;
            await tab.BaselineNoteLanded;
            var banner = ((System.Windows.Controls.TextBlock)tab.FindName(name + "ComparisonBanner")).Text;
            ComparisonItemBase shown = name == "ProcStats" ? procRow : statsRow;
            if (shown.IsNew || !banner.Contains("Baseline period: ", StringComparison.Ordinal))
            {
                problems.Add($"{id} {name} with no baseline: badge '{shown.StatusBadge}', banner {banner}");
            }

            tab.QueriesReadsOverride = null;
            tab.SetCompareSelectionWithoutReload(0);
            await (Task)Call(tab, load, end.AddHours(-24), end, null)!;
            if (id == Watched)
            {
                continue;
            }

            /* Rows in the baseline period only: the strip's sentence moves above the comparison rows, and Compare off gives it back. */
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                QueryStatsComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { BaselineExecutionCount = 1 } }),
                ProcStatsComparison = (_, _, _, _) => Task.FromResult(new List<ProcedureStatsComparisonItem> { new() { BaselineExecutionCount = 1 } }),
                QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { BaselineExecutionCount = 1 } }),
            };
            var stripMessage = (System.Windows.Controls.TextBlock)tab.FindName(name + "EmptyMessage");
            var note = (System.Windows.Controls.Border)tab.FindName(name + "ComparisonStripNote");
            var noteText = (System.Windows.Controls.TextBlock)note.Child;
            foreach (var compare in new[] { 1, 0 })
            {
                tab.SetCompareSelectionWithoutReload(compare);
                await (Task)Call(tab, load, end.AddHours(-24), end, null)!;
                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded); // the bindings land
                var over = compare == 1;
                if (over)
                {
                    /* #13522: nobody watched the range, so a query that ran only in the baseline is not GONE, and the banner names the range. */
                    await tab.BaselineNoteLanded;
                    var said = ((System.Windows.Controls.TextBlock)tab.FindName(name + "ComparisonBanner")).Text;
                    var row = ((System.Windows.Controls.DataGrid)tab.FindName(name + "ComparisonGrid")).Items.Cast<ComparisonItemBase>().Single();
                    if (row.StatusBadge != "" || row.ExecutionDeltaPct is not null || !said.Contains("current range: ", StringComparison.Ordinal))
                    {
                        problems.Add($"{id} {name} baseline rows of an unwatched range: badge '{row.StatusBadge}', {row.ExecutionDeltaPct}, banner {said}");
                    }
                }

                if (stripMessage.Opacity != (over ? 0 : 1) || note.Visibility != (over ? Visibility.Visible : Visibility.Collapsed)
                    || noteText.Visibility != Visibility.Visible || !noteText.Text.Contains(NoRun, StringComparison.Ordinal))
                {
                    problems.Add($"{id} {name} over baseline rows, compare {compare}: opacity {stripMessage.Opacity}, note {note.Visibility}, {noteText.Visibility}: {noteText.Text}");
                }
            }

            /* #13313: rows in the range itself: the strip's sentence about an empty range shows nowhere. */
            tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                QueryStatsComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }),
                ProcStatsComparison = (_, _, _, _) => Task.FromResult(new List<ProcedureStatsComparisonItem> { new() { ExecutionCount = 1 } }),
                QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }),
            };
            tab.SetCompareSelectionWithoutReload(1);
            await (Task)Call(tab, load, end.AddHours(-24), end, null)!;
            await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded);
            if (stripMessage.Opacity != 0 || note.Visibility != Visibility.Collapsed)
            {
                problems.Add($"{id} {name} over rows of the range: opacity {stripMessage.Opacity}, note {note.Visibility}: {noteText.Text}");
            }

            /* The plain grid shares its cell with the strip's sentence, which shows only while the grid has no row. */
            tab.SetCompareSelectionWithoutReload(0);
            foreach (var rows in new[] { 1, 0 })
            {
                tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
                {
                    TopQueriesGrid = (_, _) => Task.FromResult(new ViewerRoutedRead<ViewerQueryStatsRow>([.. Enumerable.Range(0, rows).Select(_ => new ViewerQueryStatsRow())], "raw", null)),
                    TopProceduresGrid = (_, _) => Task.FromResult(new ViewerRoutedRead<ViewerProcedureStatsRow>([.. Enumerable.Range(0, rows).Select(_ => new ViewerProcedureStatsRow())], "raw", null)),
                    QueryStoreGrid = (_, _) => Task.FromResult<(List<ViewerQueryStoreRow>, QueryStoreIntervalWide.WideReadPlan?)>(([.. Enumerable.Range(0, rows).Select(_ => new ViewerQueryStoreRow())], null)),
                };
                await (Task)Call(tab, load, end.AddHours(-24), end, null)!;
                await tab.Dispatcher.InvokeAsync(() => { }, System.Windows.Threading.DispatcherPriority.Loaded);
                if (stripMessage.Opacity != 1 - rows || stripMessage.Visibility != Visibility.Visible || !stripMessage.Text.Contains(NoRun, StringComparison.Ordinal))
                {
                    problems.Add($"{id} {name}, plain grid with {rows} rows: opacity {stripMessage.Opacity}, {stripMessage.Visibility}: {stripMessage.Text}");
                }
            }

            tab.QueriesReadsOverride = null;
        }
    }

    private static async Task CheckFinOpsAsync(ViewerDataService data, int id, List<string> problems)
    {
        var tab = new FinOpsTab();
        typeof(FinOpsTab).GetField("_dataService", Private)!.SetValue(tab, data);
        typeof(FinOpsTab).GetField("_populatingServers", Private)!.SetValue(tab, true); // the pick starts no load of its own
        var servers = (System.Windows.Controls.ComboBox)tab.FindName("ServerSelector");
        servers.ItemsSource = new[] { new DarlingServer(id, "s" + id, "s" + id, true, null) };
        servers.SelectedIndex = 0;
        await (Task)Call(tab, "LoadFinOpsWaitCategorySummaryAsync")!;
        var message = (System.Windows.Controls.TextBlock)tab.FindName("FinOpsWaitCategorySummaryNoDataMessage");
        if (message.Visibility != Visibility.Visible
            || (id == Watched ? message.Text != "No wait stats data available" : !message.Text.Contains(NoRun, StringComparison.Ordinal)))
        {
            problems.Add($"{id} Wait categories said: {message.Text}");
        }
    }
}
