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
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.FailedReadProbe;

namespace Darling.Tests;

/// <summary>#13846: a failed read of the event grids, the Performance Trends charts and the single-read Queries pages leaves no figure of the earlier range.</summary>
/* #1776 own-store: ScratchPostgres mints its own database. */
[Collection("viewer-time-statics")]
public sealed class ViewerFailedReadPartsEventsTrendsTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly DateTime Day = new(2026, 11, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>The Blocked Process Reports or Deadlocks page with its grid reads answered by hand.</summary>
    private sealed class EventPage
    {
        private readonly bool _deadlocks;
        private Task _answer = Task.CompletedTask;
        private TaskCompletionSource _reported = new();

        internal EventPage(bool deadlocks, ViewerDataService? store = null, DarlingServer? server = null)
        {
            _deadlocks = deadlocks;
            Tab = OpenTab(store ?? FailingStore(), server ?? new DarlingServer(13846310, "events", "events", true, null), ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", deadlocks ? 4 : 3);
            Tab.SlowLoadSink = _ => { };
            Tab.StatusChanged += _ => _reported.TrySetResult();
            Tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                BlockedProcessLoad = (_, _) => BlockedAsync(_answer),
                BlockedProcessPick = (_, _) => BlockedAsync(CountPick()),
                DeadlockLoad = (_, _) => DeadlocksAsync(_answer),
                DeadlockPick = (_, _) => DeadlocksAsync(CountPick()),
            };
            GridName = deadlocks ? "DeadlockGrid" : "BlockedProcessReportGrid";
            Grid = (DataGrid)Tab.FindName(GridName);
            Strip = (TimeRangeSlicerControl)Tab.FindName(deadlocks ? "DeadlockSlicer" : "BlockingSlicer");
        }

        internal ViewerServerTab Tab { get; }
        internal string GridName { get; }
        internal DataGrid Grid { get; }
        internal TimeRangeSlicerControl Strip { get; }
        internal int PickReads { get; private set; }

        private Task CountPick()
        {
            PickReads++;
            return _answer;
        }

        internal void Choose(string preset) => ((TimeRangePicker)Tab.FindName("RangePicker")).Value = TimeRangePresets.Find(preset)!;

        internal void DrawStrip() =>
            Strip.LoadData([.. Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 })], "Events", Day, Day.AddDays(1));

        internal void NextReadIs(Task answer) => _answer = answer;

        private static async Task<ViewerBlockedProcessReportsRead> BlockedAsync(Task answer)
        {
            await answer;
            return new ViewerBlockedProcessReportsRead([new ViewerBlockedProcessRow { EventTime = Day.AddHours(3) }], null);
        }

        private static async Task<List<ViewerDeadlockRow>> DeadlocksAsync(Task answer)
        {
            await answer;
            return
            [
                new ViewerDeadlockRow
                {
                    DeadlockTime = Day.AddHours(3),
                    DeadlockGraphXml = "<deadlock><victim-list><victimProcess id=\"p1\"/></victim-list><process-list><process id=\"p1\" spid=\"51\"/></process-list></deadlock>",
                },
            ];
        }

        /// <summary>A load ends in a failure either way: the strip's own read has no store.</summary>
        internal async Task LoadAsync() =>
            await Record.ExceptionAsync(() => (Task)typeof(ViewerServerTab).GetMethod(_deadlocks ? "LoadDeadlocksAsync" : "LoadBlockedProcessReportsAsync", Private)!
                .Invoke(Tab, [Day, Day.AddDays(1), null])!);

        internal void Pick() =>
            typeof(ViewerServerTab).GetMethod(_deadlocks ? "OnDeadlockSlicerChanged" : "OnBlockingSlicerChanged", Private)!
                .Invoke(Tab, [null, new SlicerRangeEventArgs(Day.AddHours(3), Day.AddHours(4))]);

        internal async Task FailedPickAsync()
        {
            _reported = new TaskCompletionSource();
            Pick();
            await _reported.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        }

        /// <summary>A pick that lost its place draws and reports nothing, so its end is read from the order of the reads.</summary>
        internal Task PickEndedAsync()
        {
            var reads = typeof(ViewerServerTab).GetField(_deadlocks ? "_deadlockReads" : "_blockedProcessReads", Private)!.GetValue(Tab)!;
            var ended = reads.GetType().GetField("_endedPick", Private)!;
            return TestWait.UntilAsync(() => (int)ended.GetValue(reads)! > 0, "the end of the pick", TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        }

        internal Task ShowsItsRowAsync() =>
            TestWait.UntilAsync(() => Grid.Items.Count == 1, "the row of the good read", TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void AFailedEventRead_EmptiesItsGrid_AndTheNextGoodReadFillsIt(bool deadlocks, bool pick) => RunThemed(async () =>
    {
        var page = new EventPage(deadlocks);
        var (grid, ownText) = Fill(page.Tab, page.GridName);
        page.DrawStrip();

        page.NextReadIs(Task.FromException(new InvalidOperationException("no store")));
        if (pick)
        {
            /* The strip stays for another pick. The failed one is over, so it does not hold the strip against the load that fails next. */
            await page.FailedPickAsync();
            Assert.Empty(grid.Items);
            Assert.True(page.Strip.HasData);
        }

        await page.LoadAsync();
        Assert.False(page.Strip.HasData);
        Assert.Empty(grid.Items);
        var failedText = EmptyState.GetText(grid);
        Assert.NotNull(failedText);
        Assert.NotEqual(ownText, failedText);

        page.NextReadIs(Task.CompletedTask);
        if (pick)
        {
            page.Pick();
        }
        else
        {
            await page.LoadAsync();
        }

        await page.ShowsItsRowAsync();
        Assert.NotEqual(failedText, EmptyState.GetText(grid));
        page.Tab.Dispose();
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFailedEventLoad_KeepsTheRowsOfAPickThatDrewMeanwhile(bool deadlocks) => RunThemed(async () =>
    {
        var page = new EventPage(deadlocks);
        var held = new TaskCompletionSource();
        page.NextReadIs(held.Task);
        var loading = page.LoadAsync();

        page.NextReadIs(Task.CompletedTask);
        page.Pick();
        await page.ShowsItsRowAsync();

        held.SetException(new InvalidOperationException("no store"));
        await loading;

        Assert.Single(page.Grid.Items);
        page.Tab.Dispose();
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void APickOfTheEarlierRange_DrawsNothing_OnceTheLoadOfTheNewRangeFailed(bool deadlocks) => RunThemed(async () =>
    {
        var page = new EventPage(deadlocks);
        page.Choose("4h");
        page.DrawStrip();
        var held = new TaskCompletionSource();
        page.NextReadIs(held.Task);
        page.Pick();

        page.Choose("1w");
        page.NextReadIs(Task.FromException(new InvalidOperationException("no store")));
        await page.LoadAsync();
        Assert.False(page.Strip.HasData);

        held.SetResult();
        await page.PickEndedAsync();
        Assert.Empty(page.Grid.Items);
        page.Tab.Dispose();
    });

    [Theory]
    [InlineData(13846320, false)]
    [InlineData(13846321, true)]
    public async Task AStripOfTheEarlierRange_TakesNoPick(int serverId, bool deadlocks)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live strip test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, serverId, ct, "blocked_process_report", "deadlocks");
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var server = (await viewer.GetServersAsync(ct)).Single(s => s.ServerId == serverId);

        RunThemed(async () =>
        {
            var page = new EventPage(deadlocks, viewer, server);
            page.Choose("4h");
            await page.LoadAsync();
            page.Pick();
            Assert.Equal(1, page.PickReads);

            page.Choose("1w");
            page.Pick();
            Assert.Equal(1, page.PickReads);

            await page.LoadAsync();
            var before = page.PickReads;
            page.Pick();
            Assert.Equal(before + 1, page.PickReads);
            page.Tab.Dispose();
        });
    }

    [Theory]
    [InlineData(13846300, "query_stats", "QueryDurationTrendChart,ExecutionCountTrendChart", "ProcDurationTrendChart,QueryStoreDurationTrendChart")]
    [InlineData(13846301, "procedure_stats", "ProcDurationTrendChart", "QueryDurationTrendChart,ExecutionCountTrendChart,QueryStoreDurationTrendChart")]
    [InlineData(13846302, "query_store_stats", "QueryStoreDurationTrendChart", "QueryDurationTrendChart,ExecutionCountTrendChart,ProcDurationTrendChart")]
    public Task OneFailedTrendRead_CostsOnlyItsCharts(int serverId, string table, string failed, string drawn) =>
        OneFailedReadAsync(serverId, table, ViewerServerTab.QueriesInnerTabIndex, "QueriesSubTabControl", 0, failed, drawn, "query_stats", "procedure_stats", "query_store");

    [Theory]
    [InlineData("heatmap")]
    [InlineData("heatmap metric")]
    [InlineData("clutter")]
    [InlineData("plan corrections")]
    public void AFailedSingleReadPage_LeavesNoFigureOfTheEarlierRange(string page) => RunThemed(async () =>
    {
        var fails = false;
        Task<T> Answer<T>(T value) => fails ? Task.FromException<T>(new InvalidOperationException("no store")) : Task.FromResult(value);
        var tab = OpenTab(FailingStore(), new DarlingServer(13846311, "pages", "pages", true, null), ViewerServerTab.QueriesInnerTabIndex, "QueriesSubTabControl",
            page switch { "clutter" => 7, "plan corrections" => 8, _ => 9 });
        tab.SlowLoadSink = _ => { };
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            Heatmap = (_, _, _) => Answer(new HeatmapResult
            {
                Intensities = new double[,] { { 42 } },
                TimeBuckets = [Day],
                BucketLabels = ["0-1ms"],
                CellDetails = new HeatmapCell[,] { { new() { Count = 42 } } },
            }),
            Clutter = (_, _) => Answer(new ViewerDataService.QueryStoreClutterResult(
                [new ViewerDataService.QueryStoreClutterRow { DatabaseName = "db42", Recommendation = "Remove 42 plans." }],
                new ViewerDataService.QueryStoreOverheadSummary
                {
                    Waits = [new ViewerDataService.QueryStoreOverheadWaitRow { WaitType = "QDS_42" }],
                    MemoryClerk = "The clerk holds 42 MB.",
                    MemoryClerkShort = "42 MB",
                    ServerNote = "42 databases are secondaries.",
                })),
            PlanCorrections = (_, _) => Answer(new List<PlanCorrectionRow>()),
        };
        Task LoadAsync() => tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));

        await LoadAsync();
        if (page == "plan corrections")
        {
            Fill(tab, "PlanCorrectionGrid");
        }

        fails = true;
        if (page.StartsWith("heatmap", StringComparison.Ordinal))
        {
            var chart = Chart(tab, "QueryHeatmapChart");
            var shown = typeof(ViewerServerTab).GetField("_lastHeatmapResult", Private)!;
            var figures = chart.Plot.PlottableList.ToList();
            Assert.NotEmpty(figures);
            Assert.NotNull(shown.GetValue(tab));

            if (page == "heatmap")
            {
                await LoadAsync();
            }
            else
            {
                /* The picker's own handler needs a shown window, so the read it starts is called. */
                var read = typeof(ViewerServerTab).GetMethods(Private).Single(m => m.Name == "ReadAndDrawQueryHeatmapAsync" && m.GetParameters().Length == 4);
                await Assert.ThrowsAsync<InvalidOperationException>(() => (Task)read.Invoke(tab, [HeatmapMetric.Cpu, Day, Day.AddDays(1), new ViewerLoadTimer(0)])!);
            }

            Assert.DoesNotContain(chart.Plot.PlottableList, figures.Contains);
            Assert.True(Card(chart).IsEmpty);
            Assert.NotEmpty(Card(chart).EmptyText);
            /* The hover, the menu and the export read this. */
            Assert.Null(shown.GetValue(tab));

            fails = false;
            await LoadAsync();
            Assert.False(Card(chart).IsEmpty);
            Assert.NotNull(shown.GetValue(tab));
        }
        else if (page == "clutter")
        {
            var grid = (DataGrid)tab.FindName("QueryStoreClutterGrid");
            Assert.Single(grid.Items);
            grid.SelectedIndex = 0;
            var texts = new[] { "QueryStoreOverheadNote", "QueryStoreClutterServerNote", "QueryStoreClutterRecommendation" }.Select(name => (TextBlock)tab.FindName(name)).ToList();
            Assert.All(texts, text => Assert.Contains("42", text.Text, StringComparison.Ordinal));

            await LoadAsync();

            Assert.Empty(grid.Items);
            Assert.Empty(((DataGrid)tab.FindName("QueryStoreOverheadGrid")).Items);
            Assert.All(texts, text => Assert.DoesNotContain("42", text.Text + text.ToolTip, StringComparison.Ordinal));
            Assert.Equal(Visibility.Collapsed, texts[1].Visibility);
        }
        else
        {
            await LoadAsync();
            var grid = (DataGrid)tab.FindName("PlanCorrectionGrid");
            Assert.Empty(grid.Items);
            Assert.NotNull(EmptyState.GetText(grid));
        }

        tab.Dispose();
    });
}
