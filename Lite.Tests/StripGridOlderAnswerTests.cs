/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13019: in the real server tab, the grids with a strip keep the newest choice whatever read ends last or fails. The grid and strip
/// reads are answered by hand, and every other read goes to an empty store.
/// </summary>
[Collection("server-time-helper")]
[InMemoryCredentials]
public sealed class StripGridOlderAnswerTests : IDisposable
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly DateTime Day = new(2026, 11, 1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public StripGridOlderAnswerTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "StripGridOlder_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    /// <summary>One grid of the tab with its strip, its held reads in the order they began, and what it shows.</summary>
    private sealed class HeldGrid
    {
        private readonly ServerTab _tab;
        private readonly string _grid;
        private readonly string _refresh;
        private readonly Dictionary<string, List<TaskCompletionSource<object>>> _reads = [];
        private readonly Dictionary<string, List<DateTime?>> _starts = [];
        private TaskCompletionSource _began = new();

        internal HeldGrid(ServerTab tab, string grid)
        {
            (_tab, _grid) = (tab, grid);
            var blocking = grid is "BlockedProcess" or "Deadlock";
            _refresh = blocking ? "RefreshBlockingAsync" : "RefreshQueriesAsync";
            ((TabControl)tab.FindName(blocking ? "BlockingSubTabControl" : "QueriesSubTabControl")).SelectedIndex =
                grid switch { "ActiveQueries" => 1, "Deadlock" or "ProcStats" => 3, _ => 2 };
            StripName = grid == "BlockedProcess" ? "BlockingSlicer" : grid + "Slicer";
            Strip = (TimeRangeSlicerControl)tab.FindName(StripName);
            tab.StripReadsOverride = (what, from) =>
            {
                var held = new TaskCompletionSource<object>();
                Of(_reads, what).Add(held);
                Of(_starts, what).Add(from);
                _began.TrySetResult();
                return held.Task;
            };
        }

        internal string StripName { get; }
        internal TimeRangeSlicerControl Strip { get; }

        private static List<T> Of<T>(Dictionary<string, List<T>> all, string what) => all.TryGetValue(what, out var of) ? of : all[what] = [];

        internal int GridReads => Of(_reads, _grid).Count;
        internal DateTime? GridReadStart(int index) => Of(_starts, _grid)[index];

        private async Task<TaskCompletionSource<object>> ReadAsync(string what, int index)
        {
            while (Of(_reads, what).Count <= index)
            {
                _began = new();
                await _began.Task.WaitAsync(TimeSpan.FromSeconds(60));
            }

            return Of(_reads, what)[index];
        }

        /// <summary>Answers the grid's read with one row numbered <paramref name="row"/>.</summary>
        internal async Task AnswerGridAsync(int index, int row) => (await ReadAsync(_grid, index)).SetResult(_grid switch
        {
            "BlockedProcess" => new BlockedProcessReportsRead([new BlockedProcessReportRow { BlockedEcid = row, CollectionTime = Day }], null),
            "Deadlock" => new List<DeadlockRow> { new() { DeadlockTime = Day, DeadlockGraphXml = $"<deadlock><process-list><process id=\"p\" spid=\"{row}\"/></process-list></deadlock>" } },
            _ => new List<QuerySnapshotRow> { new() { SessionId = row } },
        });

        internal void PressLiveSnapshot() => typeof(ServerTab).GetMethod("LiveSnapshot_Click", Private)!.Invoke(_tab, [_tab, new RoutedEventArgs()]);

        internal async Task AnswerLiveSnapshotAsync(int index, params QuerySnapshotRow[] rows) => (await ReadAsync("LiveSnapshot", index)).SetResult(rows.ToList());

        internal async Task FailGridAsync(int index, Exception? error = null) => (await ReadAsync(_grid, index)).SetException(error ?? new InvalidOperationException("grid"));

        /// <summary>Answers the strip's read with a day of hourly buckets.</summary>
        internal async Task AnswerStripAsync(int index, DateTime start) => (await ReadAsync(StripName, index)).SetResult(
            Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = start.AddHours(hour), Value = 1 }).ToList());

        internal int StripReads => Of(_reads, StripName).Count;
        internal DateTime? StripReadStart(int index) => Of(_starts, StripName)[index];
        internal Task StripReadBeganAsync(int index) => ReadAsync(StripName, index);

        internal async Task FailStripAsync(int index) => (await ReadAsync(StripName, index)).SetException(new InvalidOperationException("strip"));

        /// <summary>The number of the one row the grid shows.</summary>
        internal int? Row => ((DataGrid)_tab.FindName(_grid switch { "BlockedProcess" => "BlockedProcessReportGrid", "Deadlock" => "DeadlockGrid", _ => "QuerySnapshotsGrid" }))
            .ItemsSource is IEnumerable rows
            ? rows.Cast<object>().Select(r => r switch { BlockedProcessReportRow b => b.BlockedEcid, DeadlockProcessDetail d => d.Spid, QuerySnapshotRow q => q.SessionId, _ => (int?)null }).SingleOrDefault()
            : null;

        /// <summary>Loads the grid and the strip for the day that starts at <paramref name="start"/>, as the toolbar's range does.</summary>
        internal Task Load(DateTime start)
        {
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(_tab, [start, start.AddDays(1)]);
            return (Task)typeof(ServerTab).GetMethod(_refresh, Private)!.Invoke(_tab, [24, start, start.AddDays(1)])!;
        }

        /// <summary>Marks the second half of the strip, as a drag does, and reads the grid for it.</summary>
        internal void PickSecondHalf(DateTime start)
        {
            typeof(TimeRangeSlicerControl).GetField("_rangeStart", Private)!.SetValue(Strip, 0.5);
            var handler = _grid == "BlockedProcess" ? "OnBlockingSlicerChanged" : $"On{_grid}SlicerChanged";
            typeof(ServerTab).GetMethod(handler, Private)!.Invoke(_tab, [null, new SlicerRangeEventArgs(start.AddHours(12), start.AddDays(1))]);
        }

        internal void Drill(string handler, DateTime at) => typeof(ServerTab).GetMethod(handler, Private)!.Invoke(_tab, [at]);
    }

    [Theory]
    [InlineData("BlockedProcess", "OnBlockingDrillDown")]
    [InlineData("Deadlock", "OnDeadlockDrillDown")]
    [InlineData("ActiveQueries", "OnActiveQueriesDrillDown")]
    [InlineData("ActiveQueries", "OnHeatmapDrillDown")]
    public Task ADrillThatEndsLast_DoesNotDrawOverANewerLoad(string grid, string drill) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        held.Drill(drill, Day.AddHours(3));
        var load = held.Load(Day);
        await held.AnswerGridAsync(1, row: 2);
        await held.AnswerStripAsync(0, Day);
        await load;
        await SettleAsync();
        Assert.Equal(2, held.Row);

        await held.AnswerGridAsync(0, row: 1);
        await SettleAsync();
        Assert.Equal(2, held.Row);
    });

    [Theory]
    [InlineData("BlockedProcess", "OnBlockingDrillDown")]
    [InlineData("Deadlock", "OnDeadlockDrillDown")]
    public Task ADrillThatOvertakesALoad_ReadsTheStripForItsOwnRange(string grid, string drill) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        var load = held.Load(Day);
        held.Drill(drill, Day.AddDays(2));
        await held.AnswerGridAsync(1, row: 2);
        await UntilAsync(() => held.StripReads == 1);
        Assert.Equal(held.GridReadStart(1), held.StripReadStart(0));
        await held.AnswerStripAsync(0, Day.AddDays(2));

        await held.AnswerGridAsync(0, row: 1);
        await load;
        await SettleAsync();
        Assert.Equal(2, held.Row);
        Assert.Equal(1, held.StripReads);
    });

    [Theory]
    [InlineData("BlockedProcess")]
    [InlineData("Deadlock")]
    [InlineData("ActiveQueries")]
    public Task APickDraws_WhenTheNewerLoadFails(string grid) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        held.PickSecondHalf(Day);
        var load = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.FailGridAsync(1);
        await load;
        await UntilAsync(() => held.Row == 1);
        await SettleAsync();
        Assert.Equal(2, held.GridReads);
    });

    /// <summary>#13800: a comparison grid says that it is loading from the start of its load to its answer, and only the newest load ends that.</summary>
    [Theory]
    [InlineData("QueryStats", "QueryStatsGrid")]
    [InlineData("ProcStats", "ProcedureStatsGrid")]
    public Task AComparison_SaysThatItIsLoading_UntilItsOwnAnswer(string name, string plainGrid) => WithTabAsync(async tab =>
    {
        var queries = name == "QueryStats";
        var plain = (DataGrid)tab.FindName(plainGrid);
        var comparison = (DataGrid)tab.FindName(name + "ComparisonGrid");
        var text = (TextBlock)tab.FindName(name + "ComparisonEmptyText");
        var compareTo = (ComboBox)tab.FindName("CompareToCombo");
        var (gridReads, comparisons, strips) = (new List<TaskCompletionSource<object>>(), new List<TaskCompletionSource<object>>(), new List<TaskCompletionSource<object>>());
        tab.StripReadsOverride = (what, _) =>
        {
            var held = new TaskCompletionSource<object>();
            (what == name + "Comparison" ? comparisons : what == name + "Slicer" ? strips : gridReads).Add(held);
            return held.Task;
        };
        string? Says() => text.Visibility == Visibility.Visible ? text.Text : null;
        bool ShowsPlainGrid() => plain.Visibility == Visibility.Visible && comparison.Visibility != Visibility.Visible;
        void Pick(DateTime start, int hours = 1, bool carried = false) => typeof(ServerTab).GetMethod($"On{name}SlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(start, start.AddHours(hours), carried: carried)]);
        object Rows() => queries ? new List<QueryStatsRow> { new() } : (ValueTuple<List<ProcedureStatsRow>, IReadOnlyList<string>?>)([new()], null);
        object Compared() => queries
            ? new List<PerformanceMonitor.Ui.QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }
            : new List<PerformanceMonitor.Ui.ProcedureStatsComparisonItem> { new() { ExecutionCount = 1 } };
        const string loading = PerformanceMonitor.Ui.EmptyState.LoadingText;

        compareTo.SelectedIndex = 1;
        Pick(Day);
        Assert.Equal((loading, false), (Says(), ShowsPlainGrid()));
        gridReads[0].SetResult(Rows());
        await UntilAsync(() => comparisons.Count == 1);
        Assert.Equal((loading, false), (Says(), ShowsPlainGrid()));

        /* Another range during the read. */
        Pick(Day.AddHours(5));
        comparisons[0].SetResult(Compared());
        await SettleAsync();
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        gridReads[1].SetResult(Rows());
        await UntilAsync(() => comparisons.Count == 2);
        comparisons[1].SetResult(Compared());
        await UntilAsync(() => comparison.HasItems);
        Assert.Null(Says());

        /* The same range again keeps its rows on screen. */
        Pick(Day.AddHours(5));
        Assert.Equal((null, true), (Says(), comparison.HasItems));

        /* A failed grid read, then a failed comparison. */
        Pick(Day);
        Assert.Equal(loading, Says());
        gridReads[3].SetException(new InvalidOperationException("grid"));
        await UntilAsync(() => Says() == ServerTab.ReadFailedText("the comparison"));
        Pick(Day);
        Assert.Equal(loading, Says());
        gridReads[4].SetResult(Rows());
        await UntilAsync(() => comparisons.Count == 3);
        comparisons[2].SetException(new InvalidOperationException("comparison"));
        await UntilAsync(() => Says() == ServerTab.ReadFailedText("the comparison"));

        /* Compare is switched off during the read. */
        Pick(Day);
        Assert.Equal(loading, Says());
        compareTo.SelectedIndex = 0;
        Pick(Day);
        Assert.Equal((null, true), (Says(), ShowsPlainGrid()));
        gridReads[5].SetResult(Rows());
        await SettleAsync();
        Assert.Equal((null, true), (Says(), ShowsPlainGrid()));

        /* A refresh keeps the rows of the range picked on the strip until that range is read again. The load's own grid read goes to the empty store. */
        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = queries ? 2 : 3;
        typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [Day, Day.AddDays(1)]);
        compareTo.SelectedIndex = 1;
        Task Load() => (Task)typeof(ServerTab).GetMethod("RefreshQueriesAsync", Private)!.Invoke(tab, [24, Day, Day.AddDays(1)])!;
        void AnswerStrip() => strips[^1].SetResult(Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 }).ToList());
        var load = Load();
        await UntilAsync(() => strips.Count == 1);
        await UntilAsync(() => comparisons.Count == 4); // no range is picked on the strip, so the comparison does not wait for it
        AnswerStrip();
        await AnswerComparisonAsync(4);
        await load;
        typeof(TimeRangeSlicerControl).GetField("_rangeStart", Private)!.SetValue(tab.FindName(name + "Slicer"), 0.5);
        Pick(Day.AddHours(12), hours: 12);
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(5);
        var shown = comparison.ItemsSource;
        load = Load();
        Assert.Equal((null, shown), (Says(), comparison.ItemsSource));
        await UntilAsync(() => strips.Count == 2);
        await SettleAsync();
        Assert.Equal(5, comparisons.Count); // the whole range is not compared
        var reads = gridReads.Count;
        AnswerStrip();
        await UntilAsync(() => gridReads.Count > reads);
        await SettleAsync();
        Assert.Equal((5, null, shown), (comparisons.Count, Says(), comparison.ItemsSource));
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(6);
        await load;

        /* A selection carried on by a quarter of its length keeps the rows, by more it does not. */
        shown = comparison.ItemsSource;
        Pick(Day.AddHours(15), hours: 12, carried: true);
        Assert.Equal((null, shown), (Says(), comparison.ItemsSource));
        Pick(Day.AddHours(15).AddMinutes(1), hours: 12, carried: true);
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));

        /* A range picked an hour later is another one, and its failure leaves no older rows. */
        Pick(Day.AddHours(11), hours: 12);
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        gridReads[^1].SetException(new InvalidOperationException("grid"));
        await UntilAsync(() => Says() == ServerTab.ReadFailedText("the comparison"));
        Assert.Null(comparison.ItemsSource);

        /* So is the same range of another database. */
        Pick(Day);
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(7);
        Pick(Day.AddHours(2));
        ((HashSet<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("other");

        /* The pick was made for the databases before, so its answer starts no comparison. */
        gridReads[^1].SetResult(Rows());
        await SettleAsync();
        Assert.Equal((7, loading, null), (comparisons.Count, Says(), comparison.ItemsSource));
        Pick(Day);
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(8);

        /* Compare is switched off with rows on screen. */
        compareTo.SelectedIndex = 0;
        Pick(Day);
        Assert.Equal((null, true), (Says(), ShowsPlainGrid()));

        async Task AnswerComparisonAsync(int count)
        {
            await UntilAsync(() => comparisons.Count == count);
            var before = comparison.ItemsSource;
            comparisons[^1].SetResult(Compared());
            await UntilAsync(() => comparison.HasItems && !ReferenceEquals(before, comparison.ItemsSource));
        }
    });

    /// <summary>#13800: a refresh whose strip carries a selection over ends with the comparison of that selection, so a tick meanwhile starts nothing.
    /// When another range is chosen before its strip answers, the selection starts nothing either.</summary>
    [Theory]
    [InlineData("QueryStats")]
    [InlineData("ProcStats")]
    public Task ARefresh_LastsUntilItsCarriedRangeIsCompared_AndLeavesANewerChoiceLoading(string name) => WithTabAsync(async tab =>
    {
        var queries = name == "QueryStats";
        var comparison = (DataGrid)tab.FindName(name + "ComparisonGrid");
        var text = (TextBlock)tab.FindName(name + "ComparisonEmptyText");
        var (gridReads, comparisons, strips) = (new List<TaskCompletionSource<object>>(), new List<TaskCompletionSource<object>>(), new List<TaskCompletionSource<object>>());
        tab.StripReadsOverride = (what, _) =>
        {
            var held = new TaskCompletionSource<object>();
            (what == name + "Comparison" ? comparisons : what == name + "Slicer" ? strips : gridReads).Add(held);
            return held.Task;
        };
        object Rows() => queries ? new List<QueryStatsRow> { new() } : (ValueTuple<List<ProcedureStatsRow>, IReadOnlyList<string>?>)([new()], null);
        object Compared() => queries
            ? new List<PerformanceMonitor.Ui.QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }
            : new List<PerformanceMonitor.Ui.ProcedureStatsComparisonItem> { new() { ExecutionCount = 1 } };
        void Choose(DateTime from) => typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [from, from.AddDays(1)]);
        void AnswerStrip() => strips[^1].SetResult(Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 }).ToList());
        Task Request(string method) => (Task)typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, null)!;

        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.QueriesTabIndex;
        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = queries ? 2 : 3;
        Choose(Day);
        ((ComboBox)tab.FindName("CompareToCombo")).SelectedIndex = 1;
        var pass = Request("RefreshVisibleTabOnlyAsync");
        await UntilAsync(() => strips.Count == 1);
        AnswerStrip();
        await UntilAsync(() => comparisons.Count == 1);
        comparisons[0].SetResult(Compared());
        await pass;
        typeof(TimeRangeSlicerControl).GetField("_rangeStart", Private)!.SetValue(tab.FindName(name + "Slicer"), 0.5);

        /* The carried range is compared inside the pass. */
        var reads = gridReads.Count;
        pass = Request("RefreshVisibleTabOnlyAsync");
        await UntilAsync(() => strips.Count == 2);
        AnswerStrip();
        await UntilAsync(() => gridReads.Count > reads);
        gridReads[^1].SetResult(Rows());
        await UntilAsync(() => comparisons.Count == 2);
        await SettleAsync();
        Assert.False(pass.IsCompleted);
        var tick = Request("RefreshAllDataOnTimerAsync");
        await SettleAsync();
        Assert.Equal((2, 2), (strips.Count, comparisons.Count));
        var before = comparison.ItemsSource;
        comparisons[1].SetResult(Compared());
        await UntilAsync(() => comparison.HasItems && !ReferenceEquals(before, comparison.ItemsSource));
        await pass;
        await tick;

        /* Another range is chosen while the next refresh reads its strip. */
        reads = gridReads.Count;
        var load = (Task)typeof(ServerTab).GetMethod("RefreshQueriesAsync", Private)!.Invoke(tab, [24, Day, Day.AddDays(1)])!;
        await UntilAsync(() => strips.Count == 3);
        Choose(Day.AddDays(-7));
        tab.BeginPickedComparison();
        Assert.Equal((Visibility.Visible, EmptyState.LoadingText, null), (text.Visibility, text.Text, comparison.ItemsSource));
        AnswerStrip();
        await load;
        await SettleAsync();
        Assert.Equal((reads, 2), (gridReads.Count, comparisons.Count));
        Assert.Equal((Visibility.Visible, EmptyState.LoadingText, null), (text.Visibility, text.Text, comparison.ItemsSource));
    });

    /// <summary>#13800: the Query Store comparison, whose reads go to the empty store: it says that it is loading until its own sentence, never the plain grid's.</summary>
    [Fact]
    public Task AQueryStoreComparison_SaysThatItIsLoading_UntilItsOwnSentence() => WithTabAsync(async tab =>
    {
        var plain = (DataGrid)tab.FindName("QueryStoreGrid");
        var comparison = (DataGrid)tab.FindName("QueryStoreComparisonGrid");
        var text = (TextBlock)tab.FindName("QueryStoreComparisonEmptyText");
        var compareTo = (ComboBox)tab.FindName("CompareToCombo");
        (string? Says, bool Plain) Shows() => (text.Visibility == Visibility.Visible ? text.Text : null, plain.Visibility == Visibility.Visible && comparison.Visibility != Visibility.Visible);
        void Pick(DateTime start) => typeof(ServerTab).GetMethod("OnQueryStoreSlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(start, start.AddHours(1))]);

        compareTo.SelectedIndex = 1;
        foreach (var start in new[] { Day, Day.AddMinutes(10) })
        {
            Pick(start);
            Assert.Equal((EmptyState.LoadingText, false), Shows());
            await UntilAsync(() => comparison.ItemsSource is not null && Shows().Says is { } said && !string.IsNullOrWhiteSpace(said) && said != EmptyState.LoadingText);
            Assert.NotEqual(ServerTab.ReadFailedText("the comparison"), Shows().Says);
            Assert.False(Shows().Plain);
        }

        compareTo.SelectedIndex = 0;
        Pick(Day);
        Assert.Equal((null, true), Shows());
    });

    /// <summary>#13502: the live rows land after a refresh drew its grid and before its strip is in, so the range the strip carries over does not read over them.</summary>
    [Fact]
    public Task ACarriedRange_LeavesTheLiveSnapshotAlone() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        held.PickSecondHalf(Day);
        await held.AnswerGridAsync(1, row: 2);
        await UntilAsync(() => held.Row == 2);

        var second = held.Load(Day);
        await held.AnswerGridAsync(2, row: 3);
        await held.StripReadBeganAsync(1);
        var order = typeof(ServerTab).GetField("_activeQueriesReads", Private)!.GetValue(tab)!;
        order.GetType().GetMethod("DrawWithoutStrip", Private)!.Invoke(order, null);
        await held.AnswerStripAsync(1, Day);
        await second;
        await SettleAsync();
        Assert.True(held.Strip.IsNarrowed);
        Assert.Equal(3, held.GridReads);
    });

    [Theory]
    [InlineData("BlockedProcess")]
    [InlineData("Deadlock")]
    [InlineData("ActiveQueries")]
    public Task AFailedStripRead_ReadsThePickedRangeAgain_WhenItsLoadDrewOverThePick(string grid) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        held.PickSecondHalf(Day);
        await held.AnswerGridAsync(1, row: 2);
        await UntilAsync(() => held.Row == 2);

        var second = held.Load(Day);
        await held.AnswerGridAsync(2, row: 3);
        await held.FailStripAsync(1);
        await second;
        await UntilAsync(() => held.GridReads == 4);
        Assert.Equal(Day.AddHours(12), held.GridReadStart(3));
        await held.AnswerGridAsync(3, row: 4);
        await UntilAsync(() => held.Row == 4);
    });

    [Theory]
    [InlineData("BlockedProcess")]
    [InlineData("Deadlock")]
    [InlineData("ActiveQueries")]
    public Task AFailedStripRead_KeepsTheRowsOfAnotherDay_AndDropsTheOldStrip(string grid) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        held.PickSecondHalf(Day);
        await held.AnswerGridAsync(1, row: 2);
        await UntilAsync(() => held.Row == 2);

        var second = held.Load(Day.AddDays(2));
        await held.AnswerGridAsync(2, row: 3);
        await held.FailStripAsync(1);
        await second;
        await UntilAsync(() => !held.Strip.HasData);
        await SettleAsync();
        Assert.Equal(3, held.Row);
        Assert.Equal(3, held.GridReads);
    });

    /// <summary>A failed load raises the pick inside its refresh pass, and a newer request then cancels the pass.</summary>
    [Theory]
    [InlineData("ActiveQueries")]
    [InlineData("QueryStats")]
    [InlineData("ProcStats")]
    public Task APickCancelledWithItsPass_RaisesNoError(string grid) => WithTabAsync(async tab =>
    {
        var errors = new List<Exception>();
        DispatcherUnhandledExceptionEventHandler onError = (_, e) =>
        {
            errors.Add(e.Exception);
            e.Handled = true;
        };
        Dispatcher.CurrentDispatcher.UnhandledException += onError;
        try
        {
            var held = new HeldGrid(tab, grid);
            using var pass = new CancellationTokenSource();
            ReadScope.Enter(pass.Token);
            held.PickSecondHalf(Day);
            await pass.CancelAsync();
            await held.FailGridAsync(0, new OperationCanceledException(pass.Token));
            await SettleAsync();
            Assert.Empty(errors);
        }
        finally
        {
            Dispatcher.CurrentDispatcher.UnhandledException -= onError;
        }
    });

    /// <summary>Query Store is not here: its strip reads run one at a time, so an older one never ends after a newer one.</summary>
    [Theory]
    [InlineData("BlockedProcess")]
    [InlineData("Deadlock")]
    [InlineData("ActiveQueries")]
    [InlineData("QueryStats")]
    [InlineData("ProcStats")]
    public Task AnOlderLoadsStrip_DoesNotReplaceTheNewerLoads(string grid) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        var heldRows = grid is not ("QueryStats" or "ProcStats");
        var older = held.Load(Day);
        if (heldRows) await held.AnswerGridAsync(0, row: 1);
        await held.StripReadBeganAsync(0);
        var newer = held.Load(Day.AddDays(2));
        if (heldRows) await held.AnswerGridAsync(1, row: 2);
        await held.AnswerStripAsync(1, Day.AddDays(2));
        await newer;
        await SettleAsync();
        Assert.Equal(Day.AddDays(2), held.Strip.SelectionStartUtc);

        await held.AnswerStripAsync(0, Day);
        await older;
        await SettleAsync();
        Assert.Equal(Day.AddDays(2), held.Strip.SelectionStartUtc);
    });

    /// <summary>#13614: the live rows follow the databases and the monitor switch chosen when they are drawn.</summary>
    [Fact]
    public Task ALiveSnapshot_ShowsTheDatabasesAndTheMonitorSwitch_ChosenWhileItRan() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var picked = (HashSet<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!;
        picked.Add("db_a");
        held.PressLiveSnapshot();
        picked.Clear();
        picked.Add("db_b");
        ((CheckBox)tab.FindName("ActiveQueriesIncludeMonitorCheckBox")).IsChecked = true;
        await held.AnswerLiveSnapshotAsync(0,
            new() { SessionId = 1, DatabaseName = "db_a" },
            new() { SessionId = 2, DatabaseName = "db_b", ProgramName = "PerformanceMonitorLite" });
        await SettleAsync();
        Assert.Equal(2, held.Row);
    });

    /// <summary>#13662: two databases of a case-sensitive server are two picks, and one of them alone is not "All".</summary>
    [Fact]
    public Task TheDatabasePicker_KeepsTwoNamesThatDifferOnlyByCase() => WithTabAsync(tab =>
    {
        object? Field(string name) => typeof(ServerTab).GetField(name, Private)!.GetValue(tab);
        void Pick(params (string Name, bool Ticked)[] boxes)
        {
            typeof(ServerTab).GetField("_databaseFilterItems", Private)!.SetValue(tab,
                boxes.Select(b => new SelectableItem { DisplayName = b.Name, IsSelected = b.Ticked }).ToList());
            typeof(ServerTab).GetField("_databaseFilterCollectedNames", Private)!.SetValue(tab, boxes.Select(b => b.Name).ToList());
            typeof(ServerTab).GetMethod("SyncSelectedDatabasesFromItems", Private)!.Invoke(tab, null);
        }

        Pick(("Orders", false), ("SALES", true), ("Sales", true));
        Assert.Equal(new[] { "SALES", "Sales" }, ((HashSet<string>)Field("_selectedDatabases")!).Order(StringComparer.Ordinal));

        Pick(("SALES", true), ("Sales", false));
        Assert.Equal(new[] { "SALES" }, (HashSet<string>)Field("_selectedDatabases")!);
        return Task.CompletedTask;
    });

    /// <summary>#13614: a range picked on the strip after the click keeps the grid, and the line beside the button says why.</summary>
    [Fact]
    public Task ALiveSnapshot_ThatEndsAfterANewerPick_LeavesThePicksRows_AndSaysSo() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        held.PressLiveSnapshot();
        held.PickSecondHalf(Day);
        await held.AnswerLiveSnapshotAsync(0, new QuerySnapshotRow { SessionId = 1 });
        await SettleAsync();
        Assert.Null(held.Row);
        await held.AnswerGridAsync(0, row: 2);
        await UntilAsync(() => held.Row == 2);
        Assert.NotEqual("", ((TextBlock)tab.FindName("LiveSnapshotIndicator")).Text);
        Assert.True(((Button)tab.FindName("LiveSnapshotButton")).IsEnabled);
    });

    /// <summary>#13614: a refresh that ran meanwhile does not take the snapshot away.</summary>
    [Fact]
    public Task ALiveSnapshot_ThatEndsAfterARefresh_IsShown() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        held.PressLiveSnapshot();
        var refresh = held.Load(Day);
        await held.AnswerGridAsync(1, row: 2);
        await held.AnswerStripAsync(1, Day);
        await refresh;
        await held.AnswerLiveSnapshotAsync(0, new QuerySnapshotRow { SessionId = 3 });
        await UntilAsync(() => held.Row == 3);
    });

    /// <summary>#13614: this tab is in no window, as one that was closed while the graph was parsed.</summary>
    [Fact]
    public Task ADeadlockGraph_WhoseTabWasClosed_IsNotShown() => WithTabAsync(async tab =>
    {
        await (Task)typeof(ServerTab).GetMethod("OpenDeadlockGraphAsync", Private)!.Invoke(tab, [new DeadlockProcessDetail()])!;
        var graphs = Application.Current.Windows.OfType<GraphViewerWindow>().ToList();
        graphs.ForEach(graph => graph.Close());
        Assert.Empty(graphs);
    });

    /// <summary>Lets everything already queued on the UI thread run.</summary>
    private static async Task SettleAsync()
    {
        for (var turn = 0; turn < 5; turn++)
        {
            await Dispatcher.Yield(DispatcherPriority.ApplicationIdle);
        }
    }

    private static async Task UntilAsync(Func<bool> done)
    {
        for (var turn = 0; !done() && turn < 1000; turn++)
        {
            await Task.Delay(10);
        }

        Assert.True(done(), "the awaited step did not happen");
    }

    /// <summary>A real ServerTab over the empty store, with no live connection and no refresh of its own.</summary>
    /// <summary>#13502: the reads of a surface with no strip, answered by hand in the order they began.</summary>
    private static List<TaskCompletionSource<object>> HoldReads(ServerTab tab, string surface, Action? began = null)
    {
        var reads = new List<TaskCompletionSource<object>>();
        tab.StripReadsOverride = (what, _) =>
        {
            Assert.Equal(surface, what);
            began?.Invoke();
            reads.Add(new TaskCompletionSource<object>());
            return reads[^1].Task;
        };
        return reads;
    }

    private static object? Call(ServerTab tab, string method, params object?[] args) => typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AnOlderCalendarMonth_NeitherDrawsNorEndsTheNewerOnesLoading(bool olderEndsLast) => WithTabAsync(async tab =>
    {
        var reads = HoldReads(tab, "DailyCalendar");
        var calendar = (PerformanceMonitor.Ui.PerformanceCalendar)tab.FindName("DailyCalendar");
        var older = (Task)Call(tab, "LoadCalendarMonthAsync", Day.AddMonths(-1))!;
        var newer = (Task)Call(tab, "LoadCalendarMonthAsync", Day)!;
        calendar.IsLoading = true;
        async Task EndOlderAsync()
        {
            reads[0].SetResult(new List<DailySummaryRow> { new() { SummaryDate = Day.AddMonths(-1) } });
            await older;
        }

        if (!olderEndsLast)
        {
            await EndOlderAsync();
            Assert.True(calendar.IsLoading);
        }

        reads[1].SetResult(new List<DailySummaryRow> { new() { SummaryDate = Day } });
        await newer;
        if (olderEndsLast)
        {
            await EndOlderAsync();
        }

        Assert.Equal(Day, Assert.Single(calendar.Days!).Date);
        Assert.False(calendar.IsLoading);
    });

    [Fact]
    public Task AnOlderHeatmapRead_DoesNotDrawOverTheNewerMetric() => WithTabAsync(async tab =>
    {
        var reads = HoldReads(tab, "QueryHeatmap");
        static HeatmapResult Answer(int hour) => new() { Intensities = new double[,] { { 1 } }, TimeBuckets = [Day.AddHours(hour)], BucketLabels = ["0-1ms"], CellDetails = new HeatmapCell[1, 1] };
        var older = (Task)Call(tab, "LoadQueryHeatmapAsync", 24, Day, Day.AddDays(1))!;
        var newer = (Task)Call(tab, "LoadQueryHeatmapAsync", 24, Day, Day.AddDays(1))!;
        reads[1].SetResult(Answer(2));
        await newer;
        reads[0].SetResult(Answer(1));
        await older;
        var drawn = (HeatmapResult)typeof(ServerTab).GetField("_lastHeatmapResult", Private)!.GetValue(tab)!;
        Assert.Equal(Day.AddHours(2), Assert.Single(drawn.TimeBuckets));
    });

    /// <summary>The Refresh button is pressed again while its first read still runs, and the first read ends last if it can.</summary>
    [Fact]
    public Task AnOlderSystemEventsRefresh_DoesNotStayOverTheNewerOne() => WithTabAsync(async tab =>
    {
        var firstPass = CancellationToken.None;
        var reads = HoldReads(tab, "SchedulerIssues", () => firstPass = firstPass.CanBeCanceled ? firstPass : ReadScope.Current);
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 16;
        ((TabControl)tab.FindName("SystemEventsSubTabControl")).SelectedIndex = 2;
        SchedulerIssueRow older = new(new SchedulerIssueRecord { EventTime = Day }), newer = new(new SchedulerIssueRecord { EventTime = Day });
        object? Row() => ((DataGrid)tab.FindName("SchedulerIssuesGrid")).ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;

        Call(tab, "SystemEventsRefresh_Click", null, new RoutedEventArgs());
        await UntilAsync(() => reads.Count == 1);
        Call(tab, "SystemEventsRefresh_Click", null, new RoutedEventArgs());
        await UntilAsync(() => reads.Count == 2 || firstPass.IsCancellationRequested);
        if (reads.Count == 2)
        {
            reads[1].SetResult(new List<SchedulerIssueRow> { newer });
            await UntilAsync(() => ReferenceEquals(Row(), newer));
        }

        reads[0].SetResult(new List<SchedulerIssueRow> { older });
        await UntilAsync(() => reads.Count == 2);
        reads[1].TrySetResult(new List<SchedulerIssueRow> { newer });
        await UntilAsync(() => ReferenceEquals(Row(), newer));
        await SettleAsync();
        Assert.Same(newer, Row());
    });

    [Fact]
    public Task AnOlderRowsLine_DoesNotDrawOverTheNewerRowsLine() => WithTabAsync(async tab =>
    {
        var reads = HoldReads(tab, "QueryStatsOverlay");
        var grid = (DataGrid)tab.FindName("QueryStatsGrid");
        QueryStatsRow first = new() { QueryHash = "0x01" }, second = new() { QueryHash = "0x02" };
        grid.ItemsSource = new List<QueryStatsRow> { first, second };
        object? Line() => typeof(TimeRangeSlicerControl).GetField("_overlayLabel", Private)!.GetValue(tab.FindName("QueryStatsSlicer"));

        grid.SelectedItem = first;
        grid.SelectedItem = second;
        Assert.Equal(2, reads.Count);
        reads[1].SetResult(new List<QueryStatsHistoryRow>());
        await UntilAsync(() => Equals(Line(), "0x02"));
        reads[0].SetResult(new List<QueryStatsHistoryRow>());
        await SettleAsync();
        Assert.Equal("0x02", Line());
    });

    private async Task WithTabAsync(Func<ServerTab, Task> body)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "StripGridServer", DisplayName = "StripGridServer", IsEnabled = true, CreatedDate = Day };
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            var clockBefore = ServerTimeHelper.ActiveServerClock;   // the tab sets it
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null));
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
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
}
