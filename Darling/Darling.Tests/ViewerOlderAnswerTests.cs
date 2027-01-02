/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Notifications;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13019: in the real tab and the real tag window, an answer for an earlier choice does not land under a newer one. The reads are held
/// by hand and every other read fails at once, because the store's socket does not exist.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class ViewerOlderAnswerTests
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private const string NoStore = "Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5";
    private static readonly DateTime Day = new(2026, 11, 1, 0, 0, 0, DateTimeKind.Utc);

    /// <summary>One Queries grid with its held reads. A grid read answers one row, or none for null, a comparison read one item.</summary>
    private sealed class HeldGrid
    {
        private readonly ViewerServerTab _tab;
        private readonly string _pick;
        private readonly string _load;
        private readonly DataGrid _grid;
        private readonly DataGrid _comparison;
        internal readonly TimeRangeSlicerControl Strip;
        internal readonly List<(Action Answer, Action Fail)> StripReads = [];
        internal readonly List<(DateTime Start, Action<object?> Answer, Action<Exception> Fail)> Reads = [];
        internal readonly List<(DateTime Start, TaskCompletionSource<IReadOnlyList<DatabaseCpu>> Read)> CpuReads = [];
        internal readonly List<Action<object>> Comparisons = [];
        internal readonly List<Action> ComparisonFailures = [];
        internal readonly List<string> Statuses = [];
        internal readonly Func<object> NewRow;
        internal readonly Func<object> NewItem;

        /// <summary><paramref name="holdStrip"/> false leaves the strip's own read to the missing store, where it fails.</summary>
        internal HeldGrid(string grid, bool holdStrip = false)
        {
            _tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
            _tab.StatusChanged += Statuses.Add;
            _tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                TopQueriesGrid = (start, _) => Hold(start, row => new ViewerRoutedRead<ViewerQueryStatsRow>(Rows<ViewerQueryStatsRow>(row), "raw", null)),
                TopQueriesCpuByDatabase = (start, _) =>
                {
                    CpuReads.Add((start, new()));
                    return CpuReads[^1].Read.Task;
                },
                TopProceduresGrid = (start, _) => Hold(start, row => new ViewerRoutedRead<ViewerProcedureStatsRow>(Rows<ViewerProcedureStatsRow>(row), "raw", null)),
                QueryStoreGrid = (start, _) => Hold(start, row => (Rows<ViewerQueryStoreRow>(row), (QueryStoreIntervalWide.WideReadPlan?)null)),
                TopQueriesSlicer = holdStrip ? (start, _) => HoldStrip(start, buckets => buckets) : null,
                TopProceduresSlicer = holdStrip ? (start, _) => HoldStrip(start, buckets => buckets) : null,
                QueryStoreSlicer = holdStrip ? (start, _) => HoldStrip(start, buckets => (buckets, (QueryStoreIntervalWide.WideReadPlan?)null)) : null,
                QueryStatsComparison = (_, _, _, _) => HoldComparison<QueryStatsComparisonItem>(),
                ProcStatsComparison = (_, _, _, _) => HoldComparison<ProcedureStatsComparisonItem>(),
                QueryStoreComparison = (_, _, _, _) => HoldComparison<QueryStatsComparisonItem>(),
            };
            var stats = grid == "Top Queries";
            var procedures = grid == "Top Procedures";
            _pick = stats ? "OnQueryStatsSlicerChanged" : procedures ? "OnProcStatsSlicerChanged" : "OnQueryStoreSlicerChanged";
            _load = stats ? "LoadTopQueriesAsync" : procedures ? "LoadTopProceduresAsync" : "LoadQueryStoreAsync";
            var gridName = stats ? "QueryStatsGrid" : procedures ? "ProcedureStatsGrid" : "QueryStoreGrid";
            var comparisonName = stats ? "QueryStatsComparisonGrid" : procedures ? "ProcStatsComparisonGrid" : "QueryStoreComparisonGrid";
            NewRow = () => stats ? new ViewerQueryStatsRow() : procedures ? new ViewerProcedureStatsRow() : new ViewerQueryStoreRow();
            NewItem = () => procedures ? new ProcedureStatsComparisonItem() : new QueryStatsComparisonItem();
            _grid = (DataGrid)_tab.FindName(gridName);
            _comparison = (DataGrid)_tab.FindName(comparisonName);
            Strip = (TimeRangeSlicerControl)_tab.FindName(stats ? "QueryStatsSlicer" : procedures ? "ProcStatsSlicer" : "QueryStoreSlicer");
        }

        private MetricBarCards CpuCards => (MetricBarCards)_tab.FindName("QueryStatsByDbCards");

        /// <summary>Opens or closes "Show CPU by database".</summary>
        internal bool CpuPanelOpen { set => ((Expander)((FrameworkElement)CpuCards.Parent).Parent).IsExpanded = value; }

        /// <summary>The databases with a bar, or the sentence in their place.</summary>
        internal string CpuShown => ((Panel)CpuCards.Content).Children.OfType<TextBlock>().SingleOrDefault(t => t.Visibility == Visibility.Visible)?.Text
            ?? string.Join(",", (CpuCards.Items ?? Array.Empty<MetricBarItem>()).Cast<MetricBarItem>().Select(bar => bar.Label));

        /// <summary>A strip read that answers a day of hourly buckets.</summary>
        private Task<T> HoldStrip<T>(DateTime start, Func<List<TimeSliceBucket>, T> answerOf)
        {
            var held = new TaskCompletionSource<T>();
            StripReads.Add((() => held.SetResult(answerOf(StripAnswer ?? [.. Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = start.AddHours(hour), Value = 1 })])),
                () => held.SetException(new InvalidOperationException("strip"))));
            return held.Task;
        }

        /// <summary>Marks the second half of the strip, as a drag does, and reads the grid for it.</summary>
        internal async Task PickSecondHalfAsync(DateTime start, int hours = 1)
        {
            typeof(TimeRangeSlicerControl).GetField("_rangeStart", Private)!.SetValue(Strip, 0.5);
            await PickAsync(start.AddHours(12), hours);
        }

        private static List<T> Rows<T>(object? row) => row is null ? [] : [(T)row];

        private Task<T> Hold<T>(DateTime start, Func<object?, T> answerOf)
        {
            var held = new TaskCompletionSource<T>();
            Reads.Add((start, row => held.SetResult(answerOf(row)), held.SetException));
            return held.Task;
        }

        private Task<List<T>> HoldComparison<T>()
        {
            var held = new TaskCompletionSource<List<T>>();
            Comparisons.Add(item => held.SetResult([(T)item]));
            ComparisonFailures.Add(() => held.SetException(new InvalidOperationException("comparison")));
            return held.Task;
        }

        internal void CompareWithYesterday() => _tab.SetCompareSelectionWithoutReload(1);

        internal void ChooseDatabase(string name) => ((HashSet<string>)typeof(ViewerServerTab).GetField("_selectedDatabases", Private)!.GetValue(_tab)!).Add(name);

        /// <summary>Shows the grid's sub-tab, then picks <paramref name="range"/> in the toolbar, as the picker's handler does before its load.</summary>
        internal void ChooseRange(string range)
        {
            ((TabControl)_tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.QueriesInnerTabIndex;
            ((TabControl)_tab.FindName("QueriesSubTabControl")).SelectedIndex = _load switch
            {
                "LoadTopQueriesAsync" => 3,
                "LoadTopProceduresAsync" => 4,
                _ => 5,
            };
            ((TimeRangePicker)_tab.FindName("RangePicker")).Value = TimeRangePresets.Find(range)!;
            _tab.BeginPickedComparison();
        }

        internal void CompareOff() => _tab.SetCompareSelectionWithoutReload(0);

        /// <summary>The comparison's own text, null when it is hidden.</summary>
        internal string? ComparisonSays => _tab.FindName(_comparison.Name.Replace("ComparisonGrid", "ComparisonEmptyText", StringComparison.Ordinal)) is TextBlock { Visibility: Visibility.Visible } text ? text.Text : null;

        internal bool ShowsPlainGrid => _grid.Visibility == Visibility.Visible && _comparison.Visibility != Visibility.Visible;

        /// <summary>Drags the strip to a range that starts at <paramref name="start"/> and waits until its grid read is held.</summary>
        internal async Task PickAsync(DateTime start, int hours = 1)
        {
            var before = Reads.Count;
            Drag(start, hours);
            await UntilAsync(() => Reads.Count > before);
        }

        internal void Drag(DateTime start, int hours = 1) =>
            typeof(ViewerServerTab).GetMethod(_pick, Private)!.Invoke(_tab, [null, new SlicerRangeEventArgs(start, start.AddHours(hours))]);

        /// <summary>What the plain grid says when it has no rows.</summary>
        internal string? GridText => EmptyState.GetText(_grid);

        /// <summary>What the next strip read answers instead of a day of hourly buckets.</summary>
        internal List<TimeSliceBucket>? StripAnswer;

        internal async Task<Task> LoadAsync(DateTime start, DateTime? end = null)
        {
            var before = Reads.Count;
            var load = (Task)typeof(ViewerServerTab).GetMethod(_load, Private)!.Invoke(_tab, [start, end ?? start.AddDays(1), null])!;
            await UntilAsync(() => Reads.Count > before);
            return load;
        }

        internal object? Row => _grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;

        /// <summary>The range a history window opened from the row on screen gets.</summary>
        internal (DateTime StartUtc, DateTime EndUtc) HistoryRange => _tab.RowsRangeUtc(_grid);

        /// <summary>The rows on screen, and whether the grid and its strip say "Loading...".</summary>
        internal (int Rows, bool Grid, bool Strip) Shown => (_grid.Items.Count, SaysLoading(_grid), Strip.IsShowingLoading);

        /// <summary><see cref="ChooseRange"/> as the picker's handler does it, with the tab's grids.</summary>
        internal void PickRange(string range)
        {
            ChooseRange(range);
            _tab.ShowPickedChoice();
        }

        internal string SaysInTheGrid => ((TextBlock)_tab.FindName("QueryStoreComparisonEmptyText")).Text;

        internal object? Compared => _comparison.ItemsSource is IEnumerable items ? items.Cast<object>().SingleOrDefault() : null;
    }

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void OnlyTheNewestPickDrawsTheGrid_InBothOrders_AndAnOlderFailureSaysNothing(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid);
        var newest = held.NewRow();

        /* The newer answer lands first. */
        await held.PickAsync(Day);
        await held.PickAsync(Day.AddHours(5));
        held.Reads[1].Answer(newest);
        await UntilAsync(() => ReferenceEquals(newest, held.Row));
        held.Reads[0].Answer(held.NewRow());
        await SettleAsync();
        Assert.Same(newest, held.Row);

        /* The older answer lands first. */
        await held.PickAsync(Day);
        await held.PickAsync(Day.AddHours(6));
        held.Reads[2].Answer(held.NewRow());
        await SettleAsync();
        Assert.Same(newest, held.Row);
        newest = held.NewRow();
        held.Reads[3].Answer(newest);
        await UntilAsync(() => ReferenceEquals(newest, held.Row));

        /* The older read fails last. */
        await held.PickAsync(Day);
        await held.PickAsync(Day.AddHours(7));
        newest = held.NewRow();
        held.Reads[5].Answer(newest);
        await UntilAsync(() => ReferenceEquals(newest, held.Row));
        held.Reads[4].Fail(new InvalidOperationException("older"));
        await SettleAsync();
        Assert.Empty(held.Statuses);
        Assert.Same(newest, held.Row);
    });

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void AnOlderPickStoppedAtItsComparison_DoesNotDrawIt_OverTheNewerPicks(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid);
        held.CompareWithYesterday();
        await held.PickAsync(Day);
        var older = held.NewRow();
        held.Reads[0].Answer(older);
        await UntilAsync(() => ReferenceEquals(older, held.Row));

        await held.PickAsync(Day.AddHours(5));
        held.Reads[1].Answer(held.NewRow());
        var newest = held.NewItem();
        await UntilAsync(() => held.Comparisons.Count == 2);
        held.Comparisons[1](newest);
        await UntilAsync(() => ReferenceEquals(newest, held.Compared));

        held.Comparisons[0](held.NewItem());
        await SettleAsync();
        Assert.Same(newest, held.Compared);
    });

    /// <summary>#13956: the bars by database have a read of their own, which a closed panel never starts and a newer range outruns.</summary>
    [Fact]
    public void CpuByDatabase_IsReadOnlyWhileOpen_AndAnOlderRangesAnswerIsNotDrawn() => RunThemed(async () =>
    {
        var held = new HeldGrid("Top Queries", holdStrip: true);
        var load = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        await load;
        Assert.Empty(held.CpuReads);

        held.CpuPanelOpen = true;
        await UntilAsync(() => held.CpuReads.Count == 1);
        Assert.Equal(EmptyState.LoadingText, held.CpuShown);

        await held.PickAsync(Day.AddHours(5));
        held.Reads[1].Answer(held.NewRow());
        await UntilAsync(() => held.CpuReads.Count == 2);
        Assert.Equal(Day.AddHours(5), held.CpuReads[1].Start);
        held.CpuReads[0].Read.SetResult([new DatabaseCpu("older", 1)]);
        await SettleAsync();
        Assert.Equal(EmptyState.LoadingText, held.CpuShown);
        held.CpuReads[1].Read.SetResult([new DatabaseCpu("small", 1), new DatabaseCpu("large", 2)]);
        await SettleAsync();
        Assert.Equal("large,small", held.CpuShown);

        await held.PickAsync(Day.AddHours(6));
        held.Reads[2].Answer(held.NewRow());
        await UntilAsync(() => held.CpuReads.Count == 3);
        held.CpuReads[2].Read.SetException(new InvalidOperationException("cpu"));
        await SettleAsync();
        Assert.Equal(EmptyState.NotLoadedText, held.CpuShown);

        held.CpuPanelOpen = false;
        await held.PickAsync(Day.AddHours(7));
        var closed = held.NewRow();
        held.Reads[3].Answer(closed);
        await UntilAsync(() => ReferenceEquals(closed, held.Row));
        await SettleAsync();
        Assert.Equal(3, held.CpuReads.Count);
    });

    /// <summary>Past raw's retention the rollup answers a range of one hour with one bucket of an hour: the strip draws that hour, not 60 minutes of which 59 are empty.</summary>
    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    public void AnHourlyAnswerForAShortRange_IsDrawnByTheHour(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true)
        {
            StripAnswer = new ViewerDataService.HourlySlicerBuckets([new TimeSliceBucket { BucketTime = Day.AddHours(5), TotalElapsed = 1 }]),
        };
        var load = await held.LoadAsync(Day.AddHours(5), Day.AddHours(6));
        held.StripReads[0].Answer();
        held.Reads[0].Answer(held.NewRow());
        await load;

        /* The hour of the bucket and the hour that begins at the range's end. */
        Assert.Equal(2, held.Strip.DrawnRuns.Sum(run => run.Count));
    });

    /// <summary>The strip's own read fails here, so the reloaded strip is empty and holds no picked range: the grid then reads the whole range.</summary>
    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    public void ALoadThatEndsAfterAPick_DoesNotDrawItsOlderRows_AndReadsTheWholeRangeWhenTheStripKeptNoPick(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid);
        var load = await held.LoadAsync(Day);
        await held.PickAsync(Day.AddHours(5));
        var picked = held.NewRow();
        held.Reads[1].Answer(picked);
        await UntilAsync(() => ReferenceEquals(picked, held.Row));

        held.Reads[0].Answer(held.NewRow());
        await load;
        await UntilAsync(() => held.Reads.Count == 3);
        Assert.Same(picked, held.Row);
        Assert.Equal(Day, held.Reads[2].Start);

        var whole = held.NewRow();
        held.Reads[2].Answer(whole);
        await UntilAsync(() => ReferenceEquals(whole, held.Row));
    });

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void AHistory_CoversTheRangeItsRowWasReadFrom_AndAnOlderAnswerDoesNotChangeIt(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        var load = await held.LoadAsync(Day);
        await held.PickAsync(Day.AddHours(5));
        var picked = held.NewRow();
        held.Reads[1].Answer(picked);
        await UntilAsync(() => ReferenceEquals(picked, held.Row));
        Assert.Equal((Day.AddHours(5), Day.AddHours(6)), held.HistoryRange);

        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        await load;
        await UntilAsync(() => held.Reads.Count == 3);
        Assert.Equal((Day.AddHours(5), Day.AddHours(6)), held.HistoryRange);

        var whole = held.NewRow();
        held.Reads[2].Answer(whole);
        await UntilAsync(() => ReferenceEquals(whole, held.Row));
        Assert.Equal((Day, Day.AddDays(1)), held.HistoryRange);
    });

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void ALoadThatEndsAfterAPick_ReadsTheWholeRange_WhenItsStripShowsTheWholeRange(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        var load = await held.LoadAsync(Day);
        await held.PickAsync(Day.AddHours(5));
        var picked = held.NewRow();
        held.Reads[1].Answer(picked);
        await UntilAsync(() => ReferenceEquals(picked, held.Row));

        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        await load;
        await UntilAsync(() => held.Reads.Count == 3);
        Assert.Same(picked, held.Row);
        Assert.Equal(Day, held.Reads[2].Start);
    });

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void APickDraws_WhenTheNewerLoadFails(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid);
        await held.PickAsync(Day.AddHours(5));
        var load = await held.LoadAsync(Day);
        var picked = held.NewRow();
        held.Reads[0].Answer(picked);
        await UntilAsync(() => ReferenceEquals(picked, held.Row));

        held.Reads[1].Fail(new InvalidOperationException("load"));
        await Assert.ThrowsAnyAsync<Exception>(() => load);
        await SettleAsync();
        Assert.Same(picked, held.Row);
        Assert.Equal(2, held.Reads.Count);
    });

    /// <summary>#13800: a comparison grid says that it is loading from the start of its load to its answer, and only the newest load ends that.</summary>
    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void AComparison_SaysThatItIsLoading_UntilItsOwnAnswer(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        held.CompareWithYesterday();
        await held.PickAsync(Day);
        Assert.Equal((EmptyState.LoadingText, false), (held.ComparisonSays, held.ShowsPlainGrid));
        var row = held.NewRow();
        held.Reads[0].Answer(row);
        await UntilAsync(() => ReferenceEquals(row, held.Row));
        await SettleAsync();
        Assert.Equal((EmptyState.LoadingText, false), (held.ComparisonSays, held.ShowsPlainGrid));

        /* Another range during the read. */
        await held.PickAsync(Day.AddHours(5));
        held.Reads[1].Answer(held.NewRow());
        held.Comparisons[0](held.NewItem());
        await SettleAsync();
        Assert.Equal((EmptyState.LoadingText, null), (held.ComparisonSays, held.Compared));
        var item = held.NewItem();
        held.Comparisons[1](item);
        await UntilAsync(() => ReferenceEquals(item, held.Compared));
        Assert.Null(held.ComparisonSays);

        /* The same range again keeps its rows on screen. */
        await held.PickAsync(Day.AddHours(5));
        Assert.Equal((null, item), (held.ComparisonSays, held.Compared));

        /* A failed grid read. */
        await held.PickAsync(Day);
        Assert.Equal(EmptyState.LoadingText, held.ComparisonSays);
        held.Reads[3].Fail(new InvalidOperationException("grid"));
        await UntilAsync(() => held.ComparisonSays == ViewerServerTab.GridNotLoadedText);

        /* A failed comparison gives the plain grid back, and the status line says why. */
        await held.PickAsync(Day);
        held.Reads[4].Answer(held.NewRow());
        held.ComparisonFailures[4]();
        await UntilAsync(() => held.ShowsPlainGrid);
        Assert.Null(held.ComparisonSays);

        /* Compare is switched off during the read. */
        await held.PickAsync(Day);
        Assert.Equal(EmptyState.LoadingText, held.ComparisonSays);
        held.CompareOff();
        await held.PickAsync(Day);
        Assert.Equal((null, true), (held.ComparisonSays, held.ShowsPlainGrid));
        held.Reads[5].Answer(held.NewRow());
        held.Comparisons[5](held.NewItem());
        await SettleAsync();
        Assert.Equal((null, true), (held.ComparisonSays, held.ShowsPlainGrid));

        /* A refresh keeps the rows of the range picked on the strip until that range is read again. */
        held.CompareWithYesterday();
        var load = await held.LoadAsync(Day);
        held.Reads[^1].Answer(held.NewRow());
        held.StripReads[^1].Answer();
        await AnswerComparisonAsync();
        await load;
        await held.PickSecondHalfAsync(Day, hours: 12);
        Assert.Equal((EmptyState.LoadingText, null), (held.ComparisonSays, held.Compared));
        held.Reads[^1].Answer(held.NewRow());
        item = await AnswerComparisonAsync();
        load = await held.LoadAsync(Day);
        Assert.Equal((null, item), (held.ComparisonSays, held.Compared));
        var reads = held.Reads.Count;
        held.Reads[^1].Answer(held.NewRow());
        held.Comparisons[^1](held.NewItem()); // the whole range's, before the strip
        await SettleAsync();
        Assert.Equal((null, item), (held.ComparisonSays, held.Compared));
        held.StripReads[^1].Answer();
        await UntilAsync(() => held.Reads.Count > reads);
        await load;
        Assert.Equal((null, item), (held.ComparisonSays, held.Compared));
        held.Reads[^1].Answer(held.NewRow());
        await AnswerComparisonAsync();

        /* A range picked an hour later is another one, and its failure leaves no older rows. */
        await held.PickAsync(Day.AddHours(11), hours: 12);
        Assert.Equal((EmptyState.LoadingText, null), (held.ComparisonSays, held.Compared));
        held.Reads[^1].Fail(new InvalidOperationException("grid"));
        await UntilAsync(() => held.ComparisonSays == ViewerServerTab.GridNotLoadedText);
        Assert.Null(held.Compared);

        /* So is the same range of another database. */
        await held.PickAsync(Day);
        held.Reads[^1].Answer(held.NewRow());
        await AnswerComparisonAsync();
        held.ChooseDatabase("other");
        load = await held.LoadAsync(Day);
        Assert.Equal((EmptyState.LoadingText, null), (held.ComparisonSays, held.Compared));
        reads = held.Reads.Count;
        held.Reads[^1].Answer(held.NewRow());
        held.StripReads[^1].Answer();
        await UntilAsync(() => held.Reads.Count > reads); // the strip carries its second half over
        await load;
        held.Reads[^1].Answer(held.NewRow());
        await AnswerComparisonAsync();

        /* Compare is switched off with rows on screen. */
        held.CompareOff();
        await held.LoadAsync(Day);
        Assert.Equal((null, true), (held.ComparisonSays, held.ShowsPlainGrid));

        async Task<object> AnswerComparisonAsync()
        {
            var answer = held.NewItem();
            held.Comparisons[^1](answer);
            await UntilAsync(() => ReferenceEquals(answer, held.Compared));
            return answer;
        }
    });

    /// <summary>#13800: another range is chosen while a load or a pick reads. The selection the load's strip carries over starts nothing, and a failure of
    /// the older read leaves the newer choice loading.</summary>
    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void ANewRange_StaysLoading_WhateverTheOlderReadsDo(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        held.CompareWithYesterday();
        var load = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        held.Comparisons[0](held.NewItem());
        await load;
        await held.PickSecondHalfAsync(Day, hours: 12);
        held.Reads[1].Answer(held.NewRow());
        var item = held.NewItem();
        held.Comparisons[1](item);
        await UntilAsync(() => ReferenceEquals(item, held.Compared));

        load = await held.LoadAsync(Day);
        held.ChooseRange("1w");
        Assert.Equal((EmptyState.LoadingText, null), (held.ComparisonSays, held.Compared));
        held.Reads[2].Answer(held.NewRow());
        held.Comparisons[2](held.NewItem());
        held.StripReads[1].Answer();
        await load;
        await SettleAsync();
        Assert.Equal((3, EmptyState.LoadingText, null), (held.Reads.Count, held.ComparisonSays, held.Compared));

        /* The strip on screen is of the older choice, so a drag on it starts nothing either (#13806). */
        held.Drag(Day);
        await SettleAsync();
        Assert.Equal((3, EmptyState.LoadingText, null), (held.Reads.Count, held.ComparisonSays, held.Compared));

        load = await held.LoadAsync(Day);
        held.Reads[3].Answer(held.NewRow());
        held.StripReads[2].Answer();
        await UntilAsync(() => held.Reads.Count == 5); // the strip carries its second half over
        await load;
        held.ChooseRange("4h");
        held.Reads[4].Fail(new InvalidOperationException("grid"));
        await SettleAsync();
        Assert.Equal((EmptyState.LoadingText, false), (held.ComparisonSays, held.ShowsPlainGrid));
    });

    /// <summary>#13885: another range is picked. The grid and its strip say "Loading..." until the read of the newest pick ends, whatever an older read
    /// answers. A read of the same range keeps the rows, and a failed one leaves neither old rows nor "Loading...".</summary>
    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    [InlineData("Query Store")]
    public void AnotherRange_ShowsLoading_UntilTheReadOfTheNewestPickEnds(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        held.PickRange("1w");
        var load = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        await UntilAsync(() => held.StripReads.Count == 1);
        held.StripReads[0].Answer();
        await load;
        await SettleAsync();
        Assert.Equal((1, false, false), held.Shown);

        load = await held.LoadAsync(Day);
        Assert.Equal((1, false, false), held.Shown);
        held.PickRange("4h");
        Assert.Equal((0, true, true), held.Shown);
        held.Reads[1].Answer(held.NewRow());
        await UntilAsync(() => held.StripReads.Count == 2);
        held.StripReads[1].Answer();
        await load;
        await SettleAsync();
        held.PickRange("1w");
        await SettleAsync();
        Assert.Equal((0, true, true), held.Shown);

        load = await held.LoadAsync(Day);
        var newest = held.NewRow();
        held.Reads[2].Answer(newest);
        await UntilAsync(() => held.StripReads.Count == 3);
        held.StripReads[2].Answer();
        await load;
        await SettleAsync();
        Assert.Equal((1, false, false), held.Shown);
        Assert.Same(newest, held.Row);

        held.PickRange("4h");
        load = await held.LoadAsync(Day);
        held.Reads[3].Fail(new InvalidOperationException("grid"));
        await Assert.ThrowsAnyAsync<Exception>(() => load);
        await SettleAsync();
        Assert.Equal((0, false, false), held.Shown);
        Assert.NotNull(held.ComparisonSays);

        /* The failure's sentence is about the pick before. */
        held.PickRange("4h");
        Assert.NotNull(held.ComparisonSays);
        held.PickRange("1w");
        await SettleAsync();
        Assert.Equal((0, true, true), held.Shown);
        Assert.Null(held.ComparisonSays);
    });

    /// <summary>Whether a person can see "Loading..." over the grid: a text that is there can still be clipped away.</summary>
    private static bool SaysLoading(DataGrid grid)
    {
        FrameworkElement placed = grid;
        while (placed.Parent is Border border)
        {
            placed = border;
        }

        return placed.Parent is Grid cell && cell.Children.OfType<TextBlock>().Any(t =>
            t.Name == EmptyState.LoadingElementName + "_" + grid.Name && t.Visibility == Visibility.Visible && t.Clip is null);
    }

    private static IEnumerable<DataGrid> GridsUnder(DependencyObject node) => node switch
    {
        DataGrid grid => [grid],
        UserControl => [],
        _ => LogicalTreeHelper.GetChildren(node).OfType<DependencyObject>().SelectMany(GridsUnder),
    };

    /// <summary>#13885: on every page of the real tab, a grid whose answer the picked range decides gives its rows up for "Loading...", whatever control it
    /// stands in, and any other grid keeps them. The two ranges end at the same time.</summary>
    [Fact]
    public void EveryGridOfTheRange_SaysLoadingForAnotherRange_AndTheOthersKeepTheirRows() => RunThemed(() =>
    {
        var tab = PostgresTab();
        object? ChoiceOf(DataGrid grid) => typeof(ViewerServerTab).GetMethod("ChoiceOf", Private)?.Invoke(tab, [grid]);
        void Pick(int startHour)
        {
            tab.SetToolbarWindowUtc(Day.AddHours(startHour), Day.AddHours(12));
            tab.ShowPickedChoice();
        }

        var changed = new List<string>();
        var kept = new List<string>();
        var wrong = new List<string>();
        for (var page = 0; page < tab.InnerTabs.Items.Count; page++)
        {
            tab.InnerTabs.SelectedIndex = page;
            var grids = GridsUnder((DependencyObject)((TabItem)tab.InnerTabs.Items[page]).Content).ToList();
            Pick(0);
            foreach (var grid in grids)
            {
                grid.ItemsSource = new[] { "row" };
            }

            Pick(0);
            var before = grids.Select(ChoiceOf).ToList();
            Pick(6);
            for (var i = 0; i < grids.Count; i++)
            {
                var ofTheRange = !Equals(before[i], ChoiceOf(grids[i]));
                (ofTheRange ? changed : kept).Add(grids[i].Name);
                if ((grids[i].Items.Count, SaysLoading(grids[i])) != (ofTheRange ? (0, true) : (1, false)))
                {
                    wrong.Add(grids[i].Name);
                }
            }
        }

        Assert.Empty(wrong);
        Assert.Contains("PgWaitStatsGrid", changed);
        Assert.Contains("CloudEventsGrid", changed);
        Assert.Contains("PgBlockingCyclesGrid", changed);
        Assert.Contains("PgCapacityForecastGrid", kept);
        return Task.CompletedTask;
    });

    /// <summary>#13885: an alert's link opens the grid that is on screen already. The older rows go before the link's first read.</summary>
    [Fact]
    public void AnIncidentLink_ToTheGridOnScreen_HidesItsOlderRows() => RunThemed(async () =>
    {
        var tab = PostgresTab(engineKind: null);
        /* A read of NoStore can fail before the link's first wait, so the deadlock read is held. */
        var read = new TaskCompletionSource<List<ViewerDeadlockRow>>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads { DeadlockLoad = (_, _) => read.Task };
        tab.InnerTabs.SelectedIndex = ViewerServerTab.BlockingInnerTabIndex;
        var grid = (DataGrid)tab.FindName("DeadlockGrid");
        tab.SetToolbarWindowUtc(Day, Day.AddHours(3));
        tab.ShowPickedChoice();
        grid.ItemsSource = new[] { "row" };
        Assert.Single(grid.Items);

        var link = tab.DeepLinkToIncidentAsync(AlertChainView.Deadlocks, Day.AddHours(3), Day.AddHours(6));
        Assert.True(SaysLoading(grid));
        Assert.Empty(grid.Items);
        read.SetException(new InvalidOperationException("ended"));
        await Record.ExceptionAsync(() => link);
    });

    /// <summary>#13885: only the strip's read fails after the range went away and came back. The strip does not go on saying "Loading...".</summary>
    [Fact]
    public void AStripWhoseOwnReadFails_DoesNotGoOnLoading_WhenThePickCameBack() => RunThemed(async () =>
    {
        var held = new HeldGrid("Top Queries", holdStrip: true);
        held.PickRange("1w");
        var load = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        await UntilAsync(() => held.StripReads.Count == 1);
        held.StripReads[0].Answer();
        await load;
        await held.PickSecondHalfAsync(Day);
        held.Reads[1].Answer(held.NewRow());
        await SettleAsync();

        held.PickRange("4h");
        held.PickRange("1w");
        Assert.True(held.Strip.IsShowingLoading);
        load = await held.LoadAsync(Day);
        held.Reads[2].Answer(held.NewRow());
        await UntilAsync(() => held.StripReads.Count == 2);
        held.StripReads[1].Fail();
        await Record.ExceptionAsync(() => load);
        await SettleAsync();
        Assert.False(held.Strip.IsShowingLoading);
    });

    /// <summary>#13885: a log filter's read of the range before does not answer for the newer pick, and a filter set before the newer pick's load
    /// starts no read of the old range.</summary>
    [Fact]
    public void ALogFilterReadOfTheRangeBefore_LeavesLoadingForTheNewerPick() => RunThemed(async () =>
    {
        var tab = PostgresTab();
        var reads = new List<TaskCompletionSource<DarlingPgLogEventReader.PgLogEventsPage>>();
        tab.PgLogEventsReadOverride = _ =>
        {
            reads.Add(new());
            return reads[^1].Task;
        };
        tab.PgWatchedReadOverride = _ => Task.FromResult(new WatchVerdict(WatchKind.NotWatched, "Not watched."));
        Task Call(string method, params object?[] arguments) => (Task)typeof(ViewerServerTab).GetMethod(method, Private)!.Invoke(tab, arguments)!;
        void Pick(int hours)
        {
            tab.SetToolbarWindowUtc(Day, Day.AddHours(hours));
            tab.ShowPickedChoice();
        }

        tab.InnerTabs.SelectedIndex = ViewerServerTab.PgActivityInnerTabIndex;
        Pick(3);
        var load = Call("LoadPgLogEventsAsync", Day, Day.AddHours(3), null);
        reads[0].SetResult(new([], 0));
        await load;
        Assert.False(SaysLoading(tab.PgLogEventsGrid));

        var older = Call("ReloadPgLogEventsAsync");
        Pick(6);
        Assert.True(SaysLoading(tab.PgLogEventsGrid));
        var before = reads.Count;
        reads[^1].SetResult(new([], 0));
        await older;
        Assert.True(SaysLoading(tab.PgLogEventsGrid));

        var early = Call("ReloadPgLogEventsAsync");
        Assert.Equal(before, reads.Count);
        await early;
    });

    /// <summary>#13806: a failed load or pick takes the rows of the earlier range away and says so, until the next good read. A failed load takes the
    /// strip too. An older load that fails after a newer one drew takes nothing. Without a store an empty Top Procedures answer has no note, so it gets a row.</summary>
    [Theory]
    [InlineData("Top Queries", false)]
    [InlineData("Top Queries", true)]
    [InlineData("Top Procedures", false)]
    [InlineData("Top Procedures", true)]
    [InlineData("Query Store", false)]
    public void AFailedRead_EmptiesTheGrid_UntilTheNextGoodRead(string grid, bool pick) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        await LoadedAsync(Day, held.NewRow());
        Assert.NotNull(held.Row);

        if (pick)
        {
            await held.PickAsync(Day.AddHours(5));
            held.Reads[^1].Fail(new InvalidOperationException("grid"));
            await UntilAsync(() => held.Statuses.Count > 0);
        }
        else
        {
            var failing = await held.LoadAsync(Day.AddDays(2));
            held.Reads[^1].Fail(new InvalidOperationException("grid"));
            await Assert.ThrowsAnyAsync<Exception>(() => failing);
        }

        await SettleAsync();
        Assert.Null(held.Row);
        Assert.Equal((ViewerServerTab.GridNotLoadedText, true), (held.ComparisonSays, held.ShowsPlainGrid));
        Assert.Equal(pick, held.Strip.HasData);

        var next = grid == "Top Procedures" ? held.NewRow() : null;
        await LoadedAsync(Day.AddDays(3), next);
        Assert.Same(next, held.Row);
        Assert.Null(held.ComparisonSays);
        Assert.NotEqual(ViewerServerTab.GridNotLoadedText, held.GridText);

        var older = await held.LoadAsync(Day.AddDays(4));
        var newest = held.NewRow();
        await LoadedAsync(Day.AddDays(5), newest);
        held.Reads[^2].Fail(new InvalidOperationException("older"));
        await Assert.ThrowsAnyAsync<Exception>(() => older);
        await SettleAsync();
        Assert.Same(newest, held.Row);
        Assert.True(held.Strip.HasData);
        Assert.Null(held.ComparisonSays);

        async Task LoadedAsync(DateTime start, object? row)
        {
            var load = await held.LoadAsync(start);
            held.Reads[^1].Answer(row);
            held.StripReads[^1].Answer();
            await load;
        }
    });

    /// <summary>#13806: the same rule on Active Queries, whose strip shares its message with the grid.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AFailedActiveQueriesRead_EmptiesTheGrid_UntilTheNextGoodRead(bool pick) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var reads = new List<TaskCompletionSource<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>>();
        Task<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)> Hold()
        {
            reads.Add(new());
            return reads[^1].Task;
        }

        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads { ActiveQueriesLoad = (_, _) => Hold(), ActiveQueriesPick = (_, _) => Hold() };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");
        var label = (TextBlock)tab.FindName("LatestSnapshotIndicator");
        var strip = (TimeRangeSlicerControl)tab.FindName("ActiveQueriesSlicer");
        object? Row() => grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;
        void Read() => _ = pick
            ? typeof(ViewerServerTab).GetMethod("OnActiveQueriesSlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(Day, Day.AddHours(1))])
            : ((Task)typeof(ViewerServerTab).GetMethod("LoadActiveQueriesAsync", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!).ContinueWith(ended => ended.Exception, TaskScheduler.Default);

        Read();
        var row = new ViewerQuerySnapshotRow();
        reads[0].SetResult((2000, [row]));
        await UntilAsync(() => ReferenceEquals(row, Row()) && label.Text.Length > 0);
        await SettleAsync();
        strip.LoadData([.. Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 })], "Sessions", Day, Day.AddDays(1));

        Read();
        reads[1].SetException(new InvalidOperationException("grid"));
        await UntilAsync(() => Row() is null);
        await SettleAsync();
        Assert.Equal((ViewerServerTab.GridNotLoadedText, "", pick), (EmptyState.GetText(grid), label.Text, strip.HasData));

        Read();
        row = new ViewerQuerySnapshotRow();
        reads[2].SetResult((1, [row]));
        await UntilAsync(() => ReferenceEquals(row, Row()));
        await SettleAsync();
        Assert.NotEqual(ViewerServerTab.GridNotLoadedText, EmptyState.GetText(grid));
        Assert.NotEqual(ViewerServerTab.GridNotLoadedText, strip.EmptyText is null ? null : ((TextBlock)tab.FindName("ActiveQueriesEmptyMessage")).Text);
    });

    /// <summary>#13806: the days of the month before do not stand under the name of a month whose read failed.</summary>
    [Fact]
    public void AFailedMonth_EmptiesTheCalendar_AndSaysSo() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var calendar = (PerformanceCalendar)tab.FindName("DailyCalendar");
        calendar.Days = [new PerformanceCalendarDay { Date = Day }];

        await Assert.ThrowsAnyAsync<Exception>(() => (Task)typeof(ViewerServerTab).GetMethod("LoadCalendarMonthAsync", Private)!.Invoke(tab, [Day.AddMonths(1), null])!);

        Assert.Empty(calendar.Days!);
        Assert.False(string.IsNullOrEmpty(typeof(PerformanceCalendar).GetProperty("ReadFailure")?.GetValue(calendar) as string));
    });

    /// <summary>#13806: the rows of a comparison ran only in the baseline, so while the next answer is read the strip still says that the range has no data.</summary>
    [Fact]
    public void AComparisonOfGoneRows_KeepsTheStripsSentence_WhileTheNextAnswerIsRead() => RunThemed(async () =>
    {
        DataGrid plain = new(), comparison = new();
        TextBlock banner = new(), message = new(), stripMessage = new() { Text = "No data in this range." };
        var stripNote = new Border();
        var panel = new ComparisonPanel(plain, comparison, banner, message, stripMessage, stripNote);
        var choice = ComparisonChoice.Of(1, TimeRangePresets.Find("4h")!, null, null);
        panel.Show(new(choice, Day, Day.AddHours(4)), "banner");
        panel.UpdateData(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 0, BaselineExecutionCount = 5 } }, "banner");

        panel.Show(new(choice, Day.AddMinutes(1), Day.AddHours(4).AddMinutes(1)), "banner");
        await SettleAsync();
        Assert.Equal(Visibility.Visible, stripNote.Visibility);
    });

    /// <summary>#13010: the pick has drawn and waits for its comparison when a load fails and empties the grid.</summary>
    [Fact]
    public void AFailedLoad_EndsThePickWhoseRowsItEmptied() => RunThemed(async () =>
    {
        var held = new HeldGrid("Query Store");
        held.CompareWithYesterday();
        await held.PickAsync(Day.AddHours(5));
        var picked = held.NewRow();
        held.Reads[0].Answer(picked);
        await UntilAsync(() => ReferenceEquals(picked, held.Row));

        var load = await held.LoadAsync(Day);
        held.Reads[1].Fail(new InvalidOperationException("load"));
        await Assert.ThrowsAnyAsync<Exception>(() => load);
        held.Comparisons[0](held.NewItem());
        await SettleAsync();
        Assert.Null(held.Row);
        Assert.Null(held.Compared);
        Assert.Equal(ViewerServerTab.GridNotLoadedText, held.SaysInTheGrid);
    });

    [Fact]
    public void APickThatAnsweredDuringALoad_KeepsItsComparison_WhenTheLoadFails() => RunThemed(async () =>
    {
        var held = new HeldGrid("Query Store");
        held.CompareWithYesterday();
        await held.PickAsync(Day.AddHours(5));
        var load = await held.LoadAsync(Day);
        var (picked, item) = (held.NewRow(), held.NewItem());
        held.Reads[0].Answer(picked);
        held.Comparisons[0](item);
        await UntilAsync(() => ReferenceEquals(item, held.Compared));

        held.Reads[1].Fail(new InvalidOperationException("load"));
        await Assert.ThrowsAnyAsync<Exception>(() => load);
        await SettleAsync();
        Assert.Same(picked, held.Row);
        Assert.Same(item, held.Compared);
    });

    /// <summary>The other two grids empty their strip when its read fails, so only Query Store's strip can keep the pick.</summary>
    [Fact]
    public void AFailedStripRead_ReadsThePickedRangeAgain_WhenItsLoadDrewOverThePick() => RunThemed(async () =>
    {
        var held = new HeldGrid("Query Store", holdStrip: true);
        var first = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        await first;
        await held.PickSecondHalfAsync(Day);
        held.Reads[1].Answer(held.NewRow());

        var second = await held.LoadAsync(Day);
        var whole = held.NewRow();
        held.Reads[2].Answer(whole);
        held.StripReads[1].Fail();
        await Assert.ThrowsAnyAsync<Exception>(() => second);
        await SettleAsync();
        Assert.Same(whole, held.Row);
        await UntilAsync(() => held.Reads.Count == 4);
        Assert.Equal(Day.AddHours(12), held.Reads[3].Start);
    });

    [Fact]
    public void AFailedStripRead_KeepsTheRowsOfAnotherDay_AndDropsTheOldStrip() => RunThemed(async () =>
    {
        var held = new HeldGrid("Query Store", holdStrip: true);
        var first = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        held.StripReads[0].Answer();
        await first;
        await held.PickSecondHalfAsync(Day);
        held.Reads[1].Answer(held.NewRow());

        var second = await held.LoadAsync(Day.AddDays(2));
        var newest = held.NewRow();
        held.Reads[2].Answer(newest);
        held.StripReads[1].Fail();
        await Assert.ThrowsAnyAsync<Exception>(() => second);
        await SettleAsync();
        Assert.Same(newest, held.Row);
        Assert.Equal(3, held.Reads.Count);
        Assert.False(held.Strip.HasData);
    });

    [Theory]
    [InlineData("Top Queries")]
    [InlineData("Top Procedures")]
    public void AnOlderLoadsStrip_DoesNotReplaceTheNewerLoads(string grid) => RunThemed(async () =>
    {
        var held = new HeldGrid(grid, holdStrip: true);
        var older = await held.LoadAsync(Day);
        held.Reads[0].Answer(held.NewRow());
        await SettleAsync();
        var newer = await held.LoadAsync(Day.AddDays(2));
        held.Reads[1].Answer(held.NewRow());
        held.StripReads[1].Answer();
        await newer;
        Assert.Equal(Day.AddDays(2), held.Strip.SelectionStartUtc);

        held.StripReads[0].Answer();
        await older;
        Assert.Equal(Day.AddDays(2), held.Strip.SelectionStartUtc);
    });

    /// <summary>#13344: the comparison's rows and banner are shown while the start of the stored rows is still read. It is added when it
    /// arrives, and not once another range was picked.</summary>
    [Theory]
    [InlineData("QueryStats")]
    [InlineData("ProcStats")]
    [InlineData("QueryStore")]
    public void TheComparison_DoesNotWaitForTheStartOfTheStoredRows(string grid) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var starts = new List<TaskCompletionSource<(WatchVerdict, DateTime?)>>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            QueryStatsComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }),
            ProcStatsComparison = (_, _, _, _) => Task.FromResult(new List<ProcedureStatsComparisonItem> { new() { ExecutionCount = 1 } }),
            QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }),
            EmptyBaseline = (_, _) =>
            {
                starts.Add(new());
                return starts[^1].Task;
            },
            ComparedRange = (_, _) => Task.FromResult(new WatchVerdict(WatchKind.AllClear, null)),
            QueryStoreStops = (_, _) => Task.FromResult<IReadOnlyList<QueryStoreStop>?>([]),
        };
        tab.SetCompareSelectionWithoutReload(2);
        var banner = (TextBlock)tab.FindName(grid + "ComparisonBanner");
        var rows = (DataGrid)tab.FindName(grid + "ComparisonGrid");
        var picks = new StripGridReads();
        object? Call(string method, params object?[] arguments) => typeof(ViewerServerTab).GetMethod(method, Private)!.Invoke(tab, arguments);
        async Task PickAsync(int day)
        {
            var apply = (Task)Call($"Apply{grid}ComparisonAsync", Call($"Start{grid}Comparison", Day.AddDays(day), Day.AddDays(day + 1), null, null), picks.BeginPick())!;
            await UntilAsync(() => starts.Count == day + 1);
            await SettleAsync();
            Assert.True(apply.IsCompletedSuccessfully, "the comparison waits for the start of the stored rows");
            Assert.Single(rows.Items);
            Assert.StartsWith("Comparing against baseline", banner.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("gone", banner.Text, StringComparison.Ordinal);
        }

        await PickAsync(0);
        var olderNote = tab.BaselineNoteLanded;
        await PickAsync(1);
        var shown = banner.Text;
        starts[0].SetResult((new WatchVerdict(WatchKind.NotHeld, "The older range is gone."), Day));
        await olderNote;
        Assert.Equal(shown, banner.Text);

        starts[1].SetResult((new WatchVerdict(WatchKind.NotHeld, "The newer range is gone."), Day));
        await tab.BaselineNoteLanded;
        Assert.StartsWith(shown, banner.Text, StringComparison.Ordinal);
        Assert.Contains("The newer range is gone. Stored rows start at", banner.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("older", banner.Text, StringComparison.Ordinal);
    });

    /// <summary>#13988: a baseline that has rows and was not watched is named in the banner, and a query without executions in it is not NEW.</summary>
    [Theory]
    [InlineData("QueryStats")]
    [InlineData("ProcStats")]
    [InlineData("QueryStore")]
    public void AComparison_NamesABaselineWithRowsThatWasNotWatched(string grid) => RunThemed(async () =>
    {
        static List<T> Rows<T>() where T : ComparisonItemBase, new() => [new() { ExecutionCount = 1, BaselineExecutionCount = 1 }, new() { ExecutionCount = 1 }];
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            QueryStatsComparison = (_, _, _, _) => Task.FromResult(Rows<QueryStatsComparisonItem>()),
            ProcStatsComparison = (_, _, _, _) => Task.FromResult(Rows<ProcedureStatsComparisonItem>()),
            QueryStoreComparison = (_, _, _, _) => Task.FromResult(Rows<QueryStatsComparisonItem>()),
            ComparedRange = (from, _) => Task.FromResult(from < Day ? new WatchVerdict(WatchKind.NotWatched, "The earlier range had no run.") : new WatchVerdict(WatchKind.AllClear, null)),
            QueryStoreStops = (_, _) => Task.FromResult<IReadOnlyList<QueryStoreStop>?>([]),
        };
        tab.SetCompareSelectionWithoutReload(2);
        object? Call(string method, params object?[] arguments) => typeof(ViewerServerTab).GetMethod(method, Private)!.Invoke(tab, arguments);
        await (Task)Call($"Apply{grid}ComparisonAsync", Call($"Start{grid}Comparison", Day, Day.AddDays(1), null, null), new StripGridReads().BeginPick())!;
        await tab.BaselineNoteLanded;

        Assert.Contains("The earlier range had no run.", ((TextBlock)tab.FindName(grid + "ComparisonBanner")).Text, StringComparison.Ordinal);
        Assert.All(((DataGrid)tab.FindName(grid + "ComparisonGrid")).Items.Cast<ComparisonItemBase>(), row => Assert.Equal(("", (double?)null), (row.StatusBadge, row.ExecutionDeltaPct)));
    });

    /// <summary>#13855: the comparison's note names the start in the grid's banner when the oldest row lies just after it, and the row's own
    /// time when it lies far from it.</summary>
    [Theory]
    [InlineData(24, 4320, "it starts", 12, 0)]
    [InlineData(24, 4320, "it starts", 1440, 1440)]
    [InlineData(1, 65, "it starts", 12, 0)]
    [InlineData(24, 600, "Showing since", 12, 0)]
    public void TheStoredStartOfAComparison_IsTheOneInTheGridsBanner(int rangeHours, int startMinutes, string words, int oldestRowMinutes, int namedMinutes) => RunThemed(async () =>
    {
        var shown = Day.AddMinutes(startMinutes);
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            QueryStoreGrid = (_, _) => Task.FromResult((new List<ViewerQueryStoreRow>(), (QueryStoreIntervalWide.WideReadPlan?)new QueryStoreIntervalWide.WideReadPlan(
                true, shown, shown, shown, QueryStoreIntervalWide.WideStartBound.TablePurgeEdge))),
            QueryStoreSlicer = (start, _) => Task.FromResult((new List<TimeSliceBucket> { new() { BucketTime = start, Value = 1 } }, (QueryStoreIntervalWide.WideReadPlan?)null)),
            QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { ExecutionCount = 1 } }),
            EmptyBaseline = (_, _) => Task.FromResult((new WatchVerdict(WatchKind.NotHeld, "Gone."), (DateTime?)shown.AddMinutes(oldestRowMinutes))),
            ComparedRange = (_, _) => Task.FromResult(new WatchVerdict(WatchKind.AllClear, null)),
            QueryStoreStops = (_, _) => Task.FromResult<IReadOnlyList<QueryStoreStop>?>([]),
        };
        tab.SetCompareSelectionWithoutReload(1);
        await (Task)typeof(ViewerServerTab).GetMethod("LoadQueryStoreAsync", Private)!.Invoke(tab, [Day, Day.AddHours(rangeHours), null])!;
        await tab.BaselineNoteLanded;

        Assert.Contains($"{words} {ViewerServerTab.BannerTime(shown)}", ((TextBlock)tab.FindName("QueryStoreTruncationBanner")).Text, StringComparison.Ordinal);
        Assert.Contains($"Stored rows start at {ViewerServerTab.BannerTime(shown.AddMinutes(namedMinutes))}.", ((TextBlock)tab.FindName("QueryStoreComparisonBanner")).Text, StringComparison.Ordinal);
    });

    /// <summary>#13905: the Query Store strip has no point for the bucket that starts before its range.</summary>
    [Fact]
    public void TheQueryStoreStrip_HasNoPointForABucketThatStartsBeforeItsRange() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            QueryStoreGrid = (_, _) => Task.FromResult((new List<ViewerQueryStoreRow> { new() }, (QueryStoreIntervalWide.WideReadPlan?)null)),
            QueryStoreSlicer = (_, _) => Task.FromResult((Enumerable.Range(1, 5).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1, TotalElapsed = 1 }).ToList(), (QueryStoreIntervalWide.WideReadPlan?)null)),
        };
        await (Task)typeof(ViewerServerTab).GetMethod("LoadQueryStoreAsync", Private)!.Invoke(tab, [Day.AddMinutes(6), Day.AddHours(6), null])!;

        Assert.Equal(new[] { (1, 5) }, ((TimeRangeSlicerControl)tab.FindName("QueryStoreSlicer")).DrawnRuns);
    });

    /// <summary>#13665: the captures of an older comparison do not mark the rows of a newer one, and those of the newer one do.</summary>
    [Fact]
    public void TheCapturesOfAnOlderComparison_MarkNoRowOfANewerOne() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var captures = new Dictionary<DateTime, TaskCompletionSource<IReadOnlyList<QueryStoreStop>?>>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            QueryStoreComparison = (_, _, _, _) => Task.FromResult(new List<QueryStatsComparisonItem> { new() { DatabaseName = "older", BaselineExecutionCount = 1 }, new() { DatabaseName = "newer", BaselineExecutionCount = 1 } }),
            ComparedRange = (_, _) => Task.FromResult(new WatchVerdict(WatchKind.AllClear, null)),
            QueryStoreStops = (from, _) => from < Day ? Task.FromResult<IReadOnlyList<QueryStoreStop>?>([]) : (captures[from] = new()).Task,
        };
        tab.SetCompareSelectionWithoutReload(2);
        var banner = (TextBlock)tab.FindName("QueryStoreComparisonBanner");
        var grid = (DataGrid)tab.FindName("QueryStoreComparisonGrid");
        var picks = new StripGridReads();
        object? Call(string method, params object?[] arguments) => typeof(ViewerServerTab).GetMethod(method, Private)!.Invoke(tab, arguments);
        Task PickAsync(int day) => (Task)Call("ApplyQueryStoreComparisonAsync", Call("StartQueryStoreComparison", Day.AddDays(day), Day.AddDays(day + 1), null, null), picks.BeginPick())!;
        string[] Gone() => [.. grid.Items.Cast<QueryStatsComparisonItem>().Where(i => i.IsGone).Select(i => i.DatabaseName)];
        QueryStoreStop[] Stopped(string database, int day) => [new(database, "READ_ONLY", Day.AddDays(day).AddHours(6), null, 1, false)];

        await PickAsync(0);
        var olderNote = tab.BaselineNoteLanded;
        await PickAsync(1);
        var shown = banner.Text;
        captures[Day].SetResult(Stopped("older", 0));
        await olderNote;
        Assert.Equal(shown, banner.Text);
        Assert.Empty(Gone());

        captures[Day.AddDays(1)].SetResult(Stopped("newer", 1));
        await tab.BaselineNoteLanded;
        Assert.Contains("newer", banner.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("older", banner.Text, StringComparison.Ordinal);
        Assert.Equal(["older"], Gone());
    });

    /// <summary>#13437: a start of whole intervals that is too close to report changes the drawn Exec Delta of rows already laid out.</summary>
    [Fact]
    public void AStartOfWholeIntervalsReadAfterTheRowsAreDrawn_ChangesTheDrawnExecDelta() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var (current, baseline) = ((From: Day.AddDays(1), To: Day.AddDays(1).AddHours(2)), (From: Day, To: Day.AddHours(2)));
        var item = new QueryStatsComparisonItem { ExecutionCount = 10, BaselineExecutionCount = 10 };
        var start = new TaskCompletionSource<DateTime?>();
        var comparison = new ViewerServerTab.ComparisonRead<QueryStatsComparisonItem>(current.From, current.To, baseline.From, baseline.To,
            Task.FromResult(new List<QueryStatsComparisonItem> { item }))
        {
            BaselineDataStart = () => start.Task,
            Finished = () => (new QueryStoreFinishedIntervals.Window(current.From, current.To, false), baseline),
        };
        await (Task)typeof(ViewerServerTab).GetMethod("ApplyQueryStoreComparisonAsync", Private)!.Invoke(tab, [comparison, new StripGridReads().BeginPick()])!;
        var grid = (DataGrid)tab.FindName("QueryStoreComparisonGrid");
        var column = grid.Columns.OfType<DataGridTextColumn>().Single(c => c.Binding is System.Windows.Data.Binding { Path.Path: "ExecutionDeltaDisplay" });
        string Drawn()
        {
            grid.Measure(new Size(3000, 600));
            grid.Arrange(new Rect(0, 0, 3000, 600));
            grid.UpdateLayout();
            return Assert.IsType<TextBlock>(column.GetCellContent(item)).Text;
        }

        var before = Drawn();
        Assert.Equal(item.ExecutionDeltaDisplay, before);

        start.SetResult(baseline.From.AddHours(1));
        await tab.BaselineNoteLanded;
        await SettleAsync();

        Assert.NotEqual(before, item.ExecutionDeltaDisplay);
        Assert.Equal(item.ExecutionDeltaDisplay, Drawn());
    });

    /// <summary>Both reads are held, so the older one fails while the newer pick waits.</summary>
    [Theory]
    [InlineData("OnActiveQueriesSlicerChanged")]
    [InlineData("OnBlockingSlicerChanged")]
    [InlineData("OnDeadlockSlicerChanged")]
    public void OnTheOtherStripGrids_OnlyTheNewestPicksFailureIsShown(string pick) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var fail = new List<Action>();
        Func<DateTime, DateTime, Task<T>> Hold<T>() => (_, _) =>
        {
            var read = new TaskCompletionSource<T>();
            fail.Add(() => read.SetException(new InvalidOperationException("The read failed.")));
            return read.Task;
        };
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ActiveQueriesPick = Hold<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>(),
            BlockedProcessPick = Hold<ViewerBlockedProcessReportsRead>(),
            DeadlockPick = Hold<List<ViewerDeadlockRow>>(),
        };
        var statuses = new List<string>();
        tab.StatusChanged += statuses.Add;
        for (var hour = 0; hour < 2; hour++)
        {
            typeof(ViewerServerTab).GetMethod(pick, Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(Day.AddHours(hour), Day.AddHours(hour + 1))]);
        }

        Assert.Equal(2, fail.Count);
        fail[0]();
        await SettleAsync();
        Assert.Empty(statuses);

        fail[1]();
        await UntilAsync(() => statuses.Count > 0);
        await SettleAsync();
        Assert.Single(statuses);
    });

    private static ViewerServerTab PostgresTab(string? engineKind = MonitoredEngineKind.Postgres) =>
        new(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: engineKind)) { SlowLoadSink = _ => { } };

    private static object? Field(ViewerServerTab tab, string name) => typeof(ViewerServerTab).GetField(name, Private)!.GetValue(tab);

    private static ViewerDataService.PgTrend<DarlingPgTrendReader.PgDatabaseTrendPoint> DatabaseTrend(string subject) =>
        new(subject, 5, [.. Enumerable.Range(1, 2).Select(hour => new DarlingPgTrendReader.PgDatabaseTrendPoint(Day.AddHours(hour), 1, 0, 0, 1, 1, 1, 50, 0, 0, 0, 0, false))]);

    private static ViewerDataService.PgTrend<DarlingPgTrendReader.PgQueryDurationTrendPoint> DurationTrend(string subject) =>
        new(subject, 5, [.. Enumerable.Range(1, 2).Select(hour => new DarlingPgTrendReader.PgQueryDurationTrendPoint(Day.AddHours(hour), 1, 1, 1, 1))]);

    private static int LinesIn(DependencyObject root) =>
        root is ScottPlot.WPF.WpfPlot chart
            ? chart.Plot.GetPlottables().OfType<ScottPlot.Plottables.Scatter>().Count()
            : LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().Sum(LinesIn);

    /// <summary>#13525: the first filter's read fails after the second filter's read answered.</summary>
    [Fact]
    public void AnOlderLogFiltersFailure_LeavesTheNewerFiltersAnswer() => RunThemed(async () =>
    {
        var tab = PostgresTab();
        var reads = new List<TaskCompletionSource<DarlingPgLogEventReader.PgLogEventsPage>>();
        tab.PgLogEventsReadOverride = _ =>
        {
            reads.Add(new());
            return reads[^1].Task;
        };
        tab.PgWatchedReadOverride = _ => Task.FromResult(new WatchVerdict(WatchKind.NotWatched, "The newer answer."));
        Task Call(string method, params object?[] arguments) => (Task)typeof(ViewerServerTab).GetMethod(method, Private)!.Invoke(tab, arguments)!;
        Task Reload() => Call("ReloadPgLogEventsAsync");

        /* A filter is read on its own only after the tab's first load. */
        tab.SetToolbarWindowUtc(Day, Day.AddHours(3));
        var load = Call("LoadPgLogEventsAsync", Day, Day.AddHours(3), null);
        reads[0].SetResult(new([], 0));
        await load;
        reads.Clear();

        var older = Reload();
        var newer = Reload();
        reads[1].SetResult(new([], 0));
        await newer;
        var answered = tab.PgLogEventsNote.Text;
        reads[0].SetException(new InvalidOperationException("older"));
        await older;
        Assert.Contains("The newer answer.", answered, StringComparison.Ordinal);
        Assert.Equal(answered, tab.PgLogEventsNote.Text);

        /* The newest read's own failure is shown. */
        var last = Reload();
        reads[2].SetException(new InvalidOperationException("last"));
        await last;
        Assert.NotEqual(answered, tab.PgLogEventsNote.Text);
    });

    /// <summary>#13525: "By statement" reads the Activity tab again, and a newer range ends that load as it ends a refresh.</summary>
    [Fact]
    public void AByStatementLoad_DrawsNothing_OnceANewerRangeIsPicked() => RunThemed(async () =>
    {
        var tab = PostgresTab();
        TaskCompletionSource<ViewerDataService.PgTrend<DarlingPgTrendReader.PgDatabaseTrendPoint>>? held = null;
        var subject = "first";
        var hold = false;
        tab.PgDatabaseTrendReadOverride = _ => hold ? (held = new()).Task : Task.FromResult(DatabaseTrend(subject));
        var window = new Window { Content = tab, Width = 1600, Height = 900 };
        StaTestThread.ShowOffScreen(window);
        try
        {
            tab.InnerTabs.SelectedIndex = ViewerServerTab.PgActivityInnerTabIndex;
            await UntilAsync(() => tab.PgDatabaseTrendNote.Text.Contains("first", StringComparison.Ordinal) && Field(tab, "_refreshInFlight") is false);

            hold = true;
            tab.PgTopByStatementCheckBox.IsChecked = true;
            await UntilAsync(() => held is not null);

            hold = false;
            subject = "newer";
            tab.SetToolbarWindowUtc(Day, Day.AddHours(3));
            typeof(ViewerServerTab).GetMethod("RangePicker_RangeChanged", Private)!.Invoke(tab, [null, new TimeRangeChangedEventArgs(tab.HeldRange, tab.RangePicker.Resolve()!)]);
            await UntilAsync(() => tab.PgDatabaseTrendNote.Text.Contains("newer", StringComparison.Ordinal));

            held!.SetResult(DatabaseTrend("older"));
            await SettleAsync();
            Assert.Contains("newer", tab.PgDatabaseTrendNote.Text, StringComparison.Ordinal);
        }
        finally
        {
            window.Close();
        }
    });

    /// <summary>#13525: the check's answer is about the range it was started in.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnIndexCheck_ShowsItsAnswer_OnlyWhileItsRangeIsPicked(bool pickAnother) => RunThemed(async () =>
    {
        var tab = PostgresTab();
        var selection = new PgIndexCandidateSelection([new PgIndexCandidates.Candidate("app", "public", "t1", ["id"], "CREATE INDEX CONCURRENTLY ON public.t1 (id)",
            [PgIndexCandidates.SourceQualstats], [new PgIndexCandidates.QueryServed(1, 1)], 100, 50d, 0.1, null, null, null,
            new PgIndexCandidates.Overlap(PgIndexCandidates.OverlapNone, null), null)], loginReason: null);
        selection.Rows[0].IsChecked = true;
        typeof(ViewerServerTab).GetField("_pgCandidateSelection", Private)!.SetValue(tab, selection);
        var held = new TaskCompletionSource<CommandResult?>();
        tab.PgCandidateCheckOverride = () => held.Task;

        typeof(ViewerServerTab).GetMethod("PgCheckSelected_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        if (pickAnother)
        {
            tab.SetToolbarWindowUtc(Day, Day.AddHours(3));
        }

        held.SetResult(new CommandResult("failed", "the-answer", null));
        await UntilAsync(() => Field(tab, "_pgCandidateCheckRunning") is false);
        Assert.Equal(!pickAnother, tab.PgIndexCandidateResultsNote.Text.Contains("the-answer", StringComparison.Ordinal));
    });

    /// <summary>#13525: one of the two trends fails for a new range. The other is drawn, and the failed one keeps no line of the old range.</summary>
    [Fact]
    public void ATrendThatFails_IsCleared_AndTheOtherOneIsDrawn() => RunThemed(async () =>
    {
        var tab = PostgresTab();
        tab.PgDatabaseTrendReadOverride = _ => Task.FromResult(DatabaseTrend("first"));
        tab.PgQueryDurationTrendReadOverride = _ => Task.FromResult(DurationTrend("first"));
        await tab.LoadInnerTabAsync(ViewerServerTab.PgActivityInnerTabIndex, new ViewerLoadTimer(0));
        Assert.True(LinesIn(tab.PgDatabaseTrendHost) > 0);
        Assert.True(LinesIn(tab.PgQueryDurationTrendHost) > 0);

        tab.PgDatabaseTrendReadOverride = _ => Task.FromResult(DatabaseTrend("second"));
        tab.PgQueryDurationTrendReadOverride = _ => Task.FromException<ViewerDataService.PgTrend<DarlingPgTrendReader.PgQueryDurationTrendPoint>>(new InvalidOperationException("boom"));
        await tab.LoadInnerTabAsync(ViewerServerTab.PgActivityInnerTabIndex, new ViewerLoadTimer(0));
        Assert.Contains("second", tab.PgDatabaseTrendNote.Text, StringComparison.Ordinal);
        Assert.True(LinesIn(tab.PgDatabaseTrendHost) > 0);
        Assert.Equal(0, LinesIn(tab.PgQueryDurationTrendHost));
    });

    /// <summary>#13528: the connections list is cut at its limit, and the note names the number of all groups.</summary>
    [Fact]
    public void ACutConnectionsList_NamesTheNumberOfAllGroups() => RunThemed(async () =>
    {
        var tab = PostgresTab();
        long total = 40;
        tab.PgConnectionGroupsReadOverride = _ => Task.FromResult<(DarlingPgConnectionStatsReader.PgConnectionTotals?, List<DarlingPgConnectionStatsReader.PgConnectionGroup>)>(
            (null, [.. Enumerable.Range(0, 25).Select(n => new DarlingPgConnectionStatsReader.PgConnectionGroup("g" + n, 1, 0, 0, null, 1, Day, total))]));
        Task Load() => (Task)typeof(ViewerServerTab).GetMethod("LoadPgConnectionGroupsAsync", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!;

        await Load();
        Assert.Contains("40", tab.PgConnectionsNote.Text, StringComparison.Ordinal);
        total = 25;
        await Load();
        Assert.Equal(string.Empty, tab.PgConnectionsNote.Text);
    });

    /// <summary>#13530: a tab opened before the engine was known gets the PostgreSQL pages when it is, and keeps its range. A later record moves nothing.</summary>
    [Fact]
    public void ATabWhoseEngineBecomesKnown_GetsItsPagesOnce_AndKeepsItsRange() => RunThemed(() =>
    {
        var tab = PostgresTab(engineKind: null);
        tab.SetToolbarWindowUtc(Day, Day.AddHours(3));
        var range = tab.HeldRange;
        Visibility PageAt(int index) => ((TabItem)tab.InnerTabs.Items[index]).Visibility;
        Assert.Equal(Visibility.Collapsed, PageAt(ViewerServerTab.PgActivityInnerTabIndex));

        var known = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.Postgres);
        tab.UpdateServer(known);
        Assert.Equal(Visibility.Visible, PageAt(ViewerServerTab.PgActivityInnerTabIndex));
        Assert.Equal(Visibility.Collapsed, PageAt(0));
        Assert.Equal(ViewerPostgresTabs.FirstInnerTabIndex, tab.InnerTabs.SelectedIndex);
        Assert.Equal(range, tab.HeldRange);

        tab.InnerTabs.SelectedIndex = ViewerServerTab.PgActivityInnerTabIndex;
        tab.UpdateServer(known);
        Assert.Equal(ViewerServerTab.PgActivityInnerTabIndex, tab.InnerTabs.SelectedIndex);
        return Task.CompletedTask;
    });

    /// <summary>#13135: the connections grid has two reads, the groups and then why it is empty. All of them are held.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOlderConnectionsLoad_WritesNeitherTheGridNorTheNote(bool regroup) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.Postgres)) { SlowLoadSink = _ => { } };
        var reads = new List<TaskCompletionSource<(DarlingPgConnectionStatsReader.PgConnectionTotals?, List<DarlingPgConnectionStatsReader.PgConnectionGroup>)>>();
        var watched = new List<TaskCompletionSource<WatchVerdict>>();
        tab.PgConnectionGroupsReadOverride = _ =>
        {
            reads.Add(new());
            return reads[^1].Task;
        };
        tab.PgWatchedReadOverride = _ =>
        {
            watched.Add(new());
            return watched[^1].Task;
        };
        var grid = (DataGrid)tab.FindName("PgConnectionsGrid");
        var note = (TextBlock)tab.FindName("PgConnectionsNote");
        var grouping = (ComboBox)tab.FindName("PgConnectionGroupByCombo");
        Task Load(int day) => (Task)typeof(ViewerServerTab).GetMethod("LoadPgConnectionGroupsAsync", Private)!.Invoke(tab, [Day.AddDays(day), Day.AddDays(day + 1), null])!;
        void Answer(int read, params string[] names) =>
            reads[read].SetResult((null, [.. names.Select(name => new DarlingPgConnectionStatsReader.PgConnectionGroup(name, 1, 0, 0, null, 1, Day))]));
        void ShowsOnly(string name)
        {
            Assert.Equal(name, Assert.Single(grid.ItemsSource.Cast<PgDisplay.ConnectionRow>()).Name);
            Assert.Equal(string.Empty, note.Text);
        }

        /* The older load waits for its note while the newer one draws. */
        var older = Load(0);
        Answer(0);
        await UntilAsync(() => watched.Count == 1);
        grouping.SelectedIndex = regroup ? 1 : grouping.SelectedIndex;
        var newer = Load(regroup ? 0 : 1);
        Answer(1, "first");
        await newer;
        watched[0].SetResult(new WatchVerdict(WatchKind.NotWatched, "The older range was not watched."));
        await older;
        ShowsOnly("first");

        /* The older load's rows arrive last, and then its failure does. */
        older = Load(0);
        newer = Load(1);
        Answer(3, "second");
        await newer;
        Answer(2, "older");
        await older;
        ShowsOnly("second");

        older = Load(0);
        newer = Load(1);
        Answer(5, "third");
        await newer;
        reads[4].SetException(new InvalidOperationException("older"));
        await older;
        ShowsOnly("third");

        /* A tab load's section waits for its turn while a newer load runs from start to end. */
        var sections = (ViewerServerTab.PgSection[])typeof(ViewerServerTab).GetMethod("PgConnectionSections", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!;
        newer = Load(1);
        Answer(6, "fourth");
        await newer;
        var queued = sections[1].Load();
        if (reads.Count > 7)
        {
            Answer(7, "queued");
        }

        await queued;
        ShowsOnly("fourth");
    });

    [Fact]
    public void TheTagWindow_ReadsAgainForTheNewestChoice_AndDoesNotShowTheOlderReadsError() => RunThemed(async () =>
    {
        var reads = new List<TaskCompletionSource<List<DarlingServer>>>();
        var window = new QueryTagUsageWindow(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null), () =>
        {
            reads.Add(new TaskCompletionSource<List<DarlingServer>>());
            return reads[^1].Task;
        });
        var message = (TextBlock)typeof(QueryTagUsageWindow).GetField("_message", Private)!.GetValue(window)!;
        var range = (TimeRangePicker)typeof(QueryTagUsageWindow).GetField("_range", Private)!.GetValue(window)!;
        void Pick(string preset) => Assert.True(range.Select(TimeRangePresets.Find(preset)!));
        ((ComboBox)typeof(QueryTagUsageWindow).GetField("_scope", Private)!.GetValue(window)!).SelectedIndex = 1;
        Assert.Single(reads);

        Pick("4h");
        Pick("1w");
        Assert.Single(reads);
        reads[0].SetException(new InvalidOperationException("the older read"));
        await SettleAsync();
        Assert.DoesNotContain("the older read", message.Text, StringComparison.Ordinal);
        Assert.Equal(2, reads.Count);

        reads[1].SetException(new InvalidOperationException("the newest read"));
        await SettleAsync();
        Assert.Contains("the newest read", message.Text, StringComparison.Ordinal);
        /* The third one is the picker's note of where the stored data starts. */
        Assert.Equal(3, reads.Count);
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

    private static void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await body();
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    /// <summary>#13502: the metric is changed while the first metric's read still runs, and the first read ends last.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOlderHeatmapRead_NeitherDrawsNorFailsOverTheNewerMetric(bool olderFails) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var reads = new List<TaskCompletionSource<HeatmapResult>>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            HeatmapDataStart = (_, _) => Task.FromResult<DateTime?>(null),
            Heatmap = (_, _, _) =>
            {
                reads.Add(new TaskCompletionSource<HeatmapResult>());
                return reads[^1].Task;
            },
        };
        static HeatmapResult Answer(int hour) => new() { Intensities = new double[,] { { 1 } }, TimeBuckets = [Day.AddHours(hour)], BucketLabels = ["0-1ms"], CellDetails = new HeatmapCell[1, 1] };
        var load = typeof(ViewerServerTab).GetMethod("LoadQueryHeatmapAsync", Private)!;
        var older = (Task)load.Invoke(tab, [Day, Day.AddDays(1), null])!;
        var newer = (Task)load.Invoke(tab, [Day, Day.AddDays(1), null])!;
        await UntilAsync(() => reads.Count == 2);

        reads[1].SetResult(Answer(2));
        await newer;
        if (olderFails)
        {
            reads[0].SetException(new InvalidOperationException("older"));
        }
        else
        {
            reads[0].SetResult(Answer(1));
        }

        await older;
        var drawn = (HeatmapResult)typeof(ViewerServerTab).GetField("_lastHeatmapResult", Private)!.GetValue(tab)!;
        Assert.Equal(Day.AddHours(2), Assert.Single(drawn.TimeBuckets));
    });

    /// <summary>#13502: the System Events Refresh button is pressed again while its first read still runs, and the first read ends last if it can.</summary>
    [Fact]
    public void AnOlderSystemEventsRefresh_DoesNotStayOverTheNewerOne() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var reads = new List<TaskCompletionSource<List<SchedulerIssueRow>>>();
        tab.SchedulerIssuesReadOverride = () =>
        {
            reads.Add(new TaskCompletionSource<List<SchedulerIssueRow>>());
            return reads[^1].Task;
        };
        ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.SystemEventsInnerTabIndex;
        ((TabControl)tab.FindName("SystemEventsSubTabControl")).SelectedIndex = 2;
        var grid = (DataGrid)tab.FindName("SchedulerIssuesGrid");
        object? Row() => grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;
        void Click() => typeof(ViewerServerTab).GetMethod("SystemEventsRefresh_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        bool Queued() => (bool)typeof(ViewerServerTab).GetField("_refreshRequested", Private)!.GetValue(tab)!;
        SchedulerIssueRow older = NewIssue(), newer = NewIssue();

        Click();
        await UntilAsync(() => reads.Count == 1);
        Click();
        await UntilAsync(() => reads.Count == 2 || Queued());
        if (reads.Count == 2)
        {
            reads[1].SetResult([newer]);
            await UntilAsync(() => ReferenceEquals(Row(), newer));
        }

        reads[0].SetResult([older]);
        await UntilAsync(() => reads.Count == 2);
        reads[1].TrySetResult([newer]);
        await UntilAsync(() => ReferenceEquals(Row(), newer));
        await SettleAsync();
        Assert.Same(newer, Row());
    });

    private static SchedulerIssueRow NewIssue() => new(new SchedulerIssueRecord { EventTime = Day });

    /// <summary>#13957: another range takes the note over the statement grid with its rows: it counts evictions of the range before.</summary>
    [Fact]
    public void AnotherRange_TakesTheStatementsNoteWithTheRows() => RunThemed(() =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        ((TabControl)tab.FindName("InnerTabs")).SelectedItem = tab.FindName("PgActivityTab");
        var grid = (DataGrid)tab.FindName("PgTopQueriesGrid");
        var note = (TextBlock)tab.FindName("PgStatementsNote");
        tab.ShowPickedChoice();
        grid.ItemsSource = new[] { new object() };
        note.Text = "evicted 3 times";

        tab.ShowPickedChoice();
        Assert.Equal("evicted 3 times", note.Text); // the same range keeps both

        ((TimeRangePicker)tab.FindName("RangePicker")).Value = TimeRangeSpec.FixedRange(Day, Day.AddDays(1));
        tab.ShowPickedChoice();
        Assert.Equal((true, ""), (EmptyState.IsShowingLoading(grid), note.Text));
        return Task.CompletedTask;
    });

    /// <summary>#14126: another range takes the note and the data-start banner of every PostgreSQL grid with its rows. The same range keeps them.</summary>
    [Fact]
    public void AnotherRange_TakesTheTextsOverEveryPostgresGrid() => RunThemed(() =>
    {
        var server = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.AuroraPostgres);
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), server) { SlowLoadSink = _ => { } };
        var tabs = (TabControl)tab.FindName("InnerTabs");
        var picker = (TimeRangePicker)tab.FindName("RangePicker");
        var left = tab.PgGridTexts().Select(row => row.Texts).Where(texts => texts.Grids.Count > 0).ToList();
        var days = 0;
        foreach (var page in tabs.Items.OfType<TabItem>())
        {
            var here = left.Where(texts => IsOn(page, texts.Grids[0])).ToList();
            if (here.Count == 0) continue;
            tabs.SelectedItem = page;
            tab.ShowPickedChoice();
            foreach (var texts in here)
            {
                texts.Grids[0].ItemsSource = new[] { new object() };
                texts.Note!.Text = "note";
                if (texts.Banner is not null) texts.Banner.Visibility = Visibility.Visible;
            }

            tab.ShowPickedChoice();
            Assert.All(here, texts => Assert.Equal(("note", texts.Banner is not null), (texts.Note!.Text, texts.Banner?.Visibility == Visibility.Visible)));

            picker.Value = TimeRangeSpec.FixedRange(Day.AddDays(days), Day.AddDays(++days));
            tab.ShowPickedChoice();
            Assert.All(here, texts => Assert.Equal((texts.Grids[0].Name, true, false, false),
                (texts.Grids[0].Name, EmptyState.IsShowingLoading(texts.Grids[0]), texts.Note!.Text == "note", texts.Banner?.Visibility == Visibility.Visible)));
            left.RemoveAll(here.Contains);
        }

        Assert.Empty(left);
        return Task.CompletedTask;
    });

    /// <summary>#14126: an answer with no rows hides its grid and leaves its note, so the note says that the next range is being read.</summary>
    [Theory]
    [InlineData("PgWaitStatsGrid", "PgWaitStatsGridHost", "PgWaitsNote")]
    [InlineData("PgBouncerPoolsGrid", "PgBouncerContent", "PgBouncerNote")]
    public void AnotherRange_SaysLoadingInTheNote_WhenTheGridIsHidden(string gridName, string hostName, string noteName) => RunThemed(() =>
    {
        var server = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.AuroraPostgres);
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), server) { SlowLoadSink = _ => { } };
        var grid = (DataGrid)tab.FindName(gridName);
        ((TabControl)tab.FindName("InnerTabs")).SelectedItem = ((TabControl)tab.FindName("InnerTabs")).Items.OfType<TabItem>().Single(page => IsOn(page, grid));
        var note = (TextBlock)tab.FindName(noteName);
        tab.ShowPickedChoice();
        grid.ItemsSource = Array.Empty<object>();
        ((FrameworkElement)tab.FindName(hostName)).Visibility = Visibility.Collapsed;
        note.Text = "No rows in this window.";

        ((TimeRangePicker)tab.FindName("RangePicker")).Value = TimeRangeSpec.FixedRange(Day, Day.AddDays(1));
        tab.ShowPickedChoice();

        Assert.Equal(EmptyState.LoadingText, note.Text);
        return Task.CompletedTask;
    });

    private static bool IsOn(TabItem page, DependencyObject? node)
    {
        while (node is not null && node != page) node = LogicalTreeHelper.GetParent(node);
        return node is not null;
    }

    /// <summary>#14126: another range takes the banner of a SQL Server grid with its rows. A chart keeps its lines, so its banner stays.</summary>
    [Theory]
    [InlineData("QueryStatsGrid", "QueryStatsTruncationBanner", true)]
    [InlineData("ProcedureStatsGrid", "ProcStatsLeftOutBanner", true)]
    [InlineData("SchedulerIssuesGrid", "SystemEventsTruncationBanner", true)]
    [InlineData("DeadlockGrid", "LockWaitTrendTruncationBanner", false)]
    [InlineData("LatchStatsGrid", "LatchStatsTruncationBanner", false)]
    public void AnotherRange_TakesTheBannerOfASqlServerGrid(string gridName, string bannerName, bool goes) => RunThemed(() =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var grid = (DataGrid)tab.FindName(gridName);
        var banner = (TextBlock)tab.FindName(bannerName);
        for (var node = LogicalTreeHelper.GetParent(grid); node is not null; node = LogicalTreeHelper.GetParent(node))
        {
            if (node is TabItem page) page.IsSelected = true;
        }

        tab.ShowPickedChoice();
        grid.ItemsSource = new[] { new object() };
        banner.Visibility = Visibility.Visible;

        tab.ShowPickedChoice();
        Assert.Equal(Visibility.Visible, banner.Visibility); // the same range keeps both

        ((TimeRangePicker)tab.FindName("RangePicker")).Value = TimeRangeSpec.FixedRange(Day, Day.AddDays(1));
        tab.ShowPickedChoice();
        Assert.Equal((true, goes ? Visibility.Collapsed : Visibility.Visible), (EmptyState.IsShowingLoading(grid), banner.Visibility));
        return Task.CompletedTask;
    });

    /// <summary>#13998: a failed read hides the banners about where the data starts, since they describe the range before.</summary>
    [Theory]
    [InlineData("LoadPgActivityAsync", "PgStatementsDataStartBanner", "PgDatabasesDataStartBanner", "PgBlockingDataStartBanner")]
    [InlineData("LoadPgWaitsAsync", "PgWaitStatsDataStartBanner")]
    [InlineData("LoadPgIoAsync", "PgIoStatsDataStartBanner")]
    public void AFailedRead_HidesWhereTheDataStarted(string loader, params string[] names) => RunThemed(async () =>
    {
        /* Aurora has every collector of these tabs, so no section is left out. */
        var server = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.AuroraPostgres);
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), server) { SlowLoadSink = _ => { } };
        var banners = names.Select(name => (TextBlock)tab.FindName(name)).ToList();
        foreach (var banner in banners)
        {
            banner.Text = "Data starts later than the range.";
            banner.Visibility = Visibility.Visible;
        }

        await (Task)typeof(ViewerServerTab).GetMethod(loader, Private)!.Invoke(tab, [null])!;

        Assert.All(banners, banner => Assert.Equal(Visibility.Collapsed, banner.Visibility));
    });

    /// <summary>#13502: a drag on the Active Queries strip during a slower refresh keeps its rows.</summary>
    [Fact]
    public void AnOlderActiveQueriesRefresh_LeavesTheRowsOfTheDrag() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var refresh = new TaskCompletionSource<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>();
        var drag = new TaskCompletionSource<(int TotalCount, List<ViewerQuerySnapshotRow> Rows)>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads { ActiveQueriesLoad = (_, _) => refresh.Task, ActiveQueriesPick = (_, _) => drag.Task };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");
        object? Row() => grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;

        var loading = (Task)typeof(ViewerServerTab).GetMethod("LoadActiveQueriesAsync", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!;
        typeof(ViewerServerTab).GetMethod("OnActiveQueriesSlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(Day.AddHours(3), Day.AddHours(4))]);
        var dragged = new ViewerQuerySnapshotRow();
        drag.SetResult((1, [dragged]));
        await UntilAsync(() => ReferenceEquals(Row(), dragged));

        refresh.SetResult((1, [new ViewerQuerySnapshotRow()]));
        /* The strip's own read has no store, so the load ends in a failure after its rows were judged. */
        await Task.WhenAny(loading);
        _ = loading.Exception;
        Assert.Same(dragged, Row());
    });

    /// <summary>#13502: a refresh carries the picked range over while Latest Snapshot waits, and again while its rows show. A capture that fails gives the grid back to the picked range.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ACarriedRange_LeavesTheLatestSnapshotAlone(bool captureFails) => RunThemed(async () =>
    {
        var service = new ViewerDataService(NoStore);
        typeof(ViewerDataService).GetProperty(nameof(ViewerDataService.IsReadOnly))!.SetValue(service, true);
        var tab = new ViewerServerTab(service, new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var latest = new TaskCompletionSource<(DateTime? BatchTime, List<ViewerQuerySnapshotRow> Rows)>();
        ViewerQuerySnapshotRow picked = new(), captured = new();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ActiveQueriesPick = (_, _) => Task.FromResult((1, new List<ViewerQuerySnapshotRow> { picked })),
            ActiveQueriesLatest = () => latest.Task,
        };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");
        object? Row() => grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;
        var strip = (TimeRangeSlicerControl)tab.FindName("ActiveQueriesSlicer");
        void Reload() => strip.LoadData(Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 }).ToList(), "Sessions", Day, Day.AddDays(1));
        Reload();
        typeof(TimeRangeSlicerControl).GetField("_rangeStart", Private)!.SetValue(strip, 0.5);

        typeof(ViewerServerTab).GetMethod("LatestSnapshot_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        Reload();
        await SettleAsync();
        if (captureFails)
        {
            latest.SetException(new InvalidOperationException("capture"));
            await UntilAsync(() => ReferenceEquals(Row(), picked));
            return;
        }

        latest.SetResult((Day, [captured]));
        await UntilAsync(() => ((Button)tab.FindName("LatestSnapshotButton")).IsEnabled);
        Assert.Same(captured, Row());

        Reload();
        await SettleAsync();
        Assert.Same(captured, Row());
    });

    /// <summary>#13502: the filter changes while Latest Snapshot reads. Its rows are of the old filter, so they are read again and never drawn.</summary>
    [Fact]
    public void AFilterChangedDuringTheLatestSnapshotRead_ReadsItAgain() => RunThemed(async () =>
    {
        var service = new ViewerDataService(NoStore);
        typeof(ViewerDataService).GetProperty(nameof(ViewerDataService.IsReadOnly))!.SetValue(service, true);
        var tab = new ViewerServerTab(service, new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        TaskCompletionSource<(DateTime? BatchTime, List<ViewerQuerySnapshotRow> Rows)>[] reads = [new(), new()];
        ViewerQuerySnapshotRow oldFilter = new(), newFilter = new();
        var asked = 0;
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads { ActiveQueriesLatest = () => reads[asked++].Task };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");

        typeof(ViewerServerTab).GetMethod("LatestSnapshot_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        ((HashSet<string>)typeof(ViewerServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("beta");
        reads[0].SetResult((Day, [oldFilter]));
        await UntilAsync(() => asked == 2);
        reads[1].SetResult((Day, [newFilter]));
        await UntilAsync(() => ((Button)tab.FindName("LatestSnapshotButton")).IsEnabled);
        Assert.Same(newFilter, ((IEnumerable)grid.ItemsSource).Cast<object>().Single());
    });

    /// <summary>#13682: a newest capture with no row of the picked database keeps its time and says how far its run came. A range picked after takes both down.</summary>
    [Fact]
    public void AnEmptyLatestSnapshot_NamesItsCapture_UntilARangeIsPicked() => RunThemed(async () =>
    {
        var service = new ViewerDataService(NoStore);
        typeof(ViewerDataService).GetProperty(nameof(ViewerDataService.IsReadOnly))!.SetValue(service, true);
        var server = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineEdition: CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
        var tab = new ViewerServerTab(service, server) { SlowLoadSink = _ => { } };
        ((HashSet<string>)typeof(ViewerServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("beta");
        ViewerQuerySnapshotRow picked = new();
        var fails = false;
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ActiveQueriesLatest = () => fails
                ? Task.FromException<(DateTime?, List<ViewerQuerySnapshotRow>)>(new InvalidOperationException("latest"))
                : Task.FromResult<(DateTime?, List<ViewerQuerySnapshotRow>)>((Day, [])),
            ActiveQueriesLatestReach = _ => Task.FromResult<SnapshotRunReach?>(new SnapshotRunReach((3, 12), 0, 0, [])),
            ActiveQueriesPick = (_, _) => Task.FromResult((1, new List<ViewerQuerySnapshotRow> { picked })),
        };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");
        var label = (TextBlock)tab.FindName("LatestSnapshotIndicator");

        typeof(ViewerServerTab).GetMethod("LatestSnapshot_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        await UntilAsync(() => ((Button)tab.FindName("LatestSnapshotButton")).IsEnabled);
        Assert.Contains("3 of 12 databases", label.Text, StringComparison.Ordinal);
        Assert.Contains("picked databases", EmptyState.GetText(grid), StringComparison.Ordinal);

        /* #13806: a click that fails leaves the rows, so the words that date them stay too. */
        var words = label.Text;
        fails = true;
        typeof(ViewerServerTab).GetMethod("LatestSnapshot_Click", Private)!.Invoke(tab, [null, new RoutedEventArgs()]);
        await UntilAsync(() => ((Button)tab.FindName("LatestSnapshotButton")).IsEnabled);
        Assert.Equal(words, label.Text);

        typeof(ViewerServerTab).GetMethod("OnActiveQueriesSlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(Day, Day.AddHours(1))]);
        await UntilAsync(() => grid.ItemsSource is IEnumerable rows && rows.Cast<object>().Contains(picked));
        Assert.Equal("", label.Text);
    });

    /// <summary>#13720: an empty range whose runs all missed the picked database says so in the grid, not that nothing ran. The runs are
    /// read from the same start as the rows, so the run at a selection's left edge counts for both.</summary>
    [Fact]
    public void AnEmptyRangeThatNoRunRead_NamesThePickedDatabaseInTheGrid() => RunThemed(async () =>
    {
        var server = new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineEdition: CollectorEngineCapability.AzureSqlDatabaseEngineEdition);
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), server) { SlowLoadSink = _ => { } };
        ((HashSet<string>)typeof(ViewerServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("beta");
        DateTime? rowsFrom = null, runsFrom = null;
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ActiveQueriesPick = (start, _) =>
            {
                rowsFrom = start;
                return Task.FromResult((0, new List<ViewerQuerySnapshotRow>()));
            },
            ActiveQueriesRangeReach = (start, _, picked) =>
            {
                runsFrom = start;
                return Task.FromResult(SnapshotRangeReach.Of([(EnumeratedCollectorDriver.BuildPartialFailureNote(1, 2, ["beta"], "timeout"), 3)], picked));
            },
        };
        var grid = (DataGrid)tab.FindName("QuerySnapshotsGrid");

        typeof(ViewerServerTab).GetMethod("OnActiveQueriesSlicerChanged", Private)!.Invoke(tab, [null, new SlicerRangeEventArgs(Day, Day.AddHours(1), readStartUtc: Day.AddMicroseconds(-1))]);
        await UntilAsync(() => EmptyState.GetText(grid) is { } text && text.Contains("beta", StringComparison.Ordinal));
        Assert.Contains("3 of 3", EmptyState.GetText(grid), StringComparison.Ordinal);
        Assert.Equal(Day.AddMicroseconds(-1), rowsFrom);
        Assert.Equal(rowsFrom, runsFrom);
    });

    /// <summary>#13502: an older Long Queries load learns last that the trace was off, after the newer one learned that it is on.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOlderTraceAnswer_DoesNotRaiseTheTraceOffNote(bool olderReadFails) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        TaskCompletionSource<bool>[] traces = [new(), new()];
        int checks = 0, reads = 0;
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            LongQueryTraceEnabled = () => traces[checks++].Task,
            LongQueriesDataStart = (_, _) => Task.FromResult<DateTime?>(null),
            LongQueries = (_, _) => reads++ == 0 && olderReadFails
                ? Task.FromException<List<ViewerLongQueryRow>>(new InvalidOperationException("older"))
                : Task.FromResult(new List<ViewerLongQueryRow> { new() { EventTime = Day } }),
        };
        var load = typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!;
        var older = (Task)load.Invoke(tab, [null])!;
        var newer = (Task)load.Invoke(tab, [null])!;
        traces[1].SetResult(true);
        await newer;

        traces[0].SetResult(false);
        await Task.WhenAny(older);
        _ = older.Exception;
        await SettleAsync();
        Assert.Equal(Visibility.Collapsed, ((TextBlock)tab.FindName("LongQueriesDisabledWarning")).Visibility);
    });

    /// <summary>#13502: the rows are drawn while the read of where the stored data starts still runs.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheRows_DoNotWaitForTheStartOfTheStoredData(bool heatmap) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        var dataStart = new TaskCompletionSource<DateTime?>();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            HeatmapDataStart = (_, _) => dataStart.Task,
            Heatmap = (_, _, _) => Task.FromResult(new HeatmapResult { Intensities = new double[,] { { 1 } }, TimeBuckets = [Day], BucketLabels = ["0-1ms"], CellDetails = new HeatmapCell[1, 1] }),
            LongQueryTraceEnabled = () => Task.FromResult(true),
            LongQueriesDataStart = (_, _) => dataStart.Task,
            LongQueries = (_, _) => Task.FromResult(new List<ViewerLongQueryRow> { new() { EventTime = Day } }),
        };
        var grid = (DataGrid)tab.FindName("LongQueryCompletionsGrid");
        var loading = heatmap
            ? (Task)typeof(ViewerServerTab).GetMethod("LoadQueryHeatmapAsync", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!
            : (Task)typeof(ViewerServerTab).GetMethod("LoadLongQueriesAsync", Private)!.Invoke(tab, [null])!;
        await UntilAsync(() => heatmap
            ? typeof(ViewerServerTab).GetField("_lastHeatmapResult", Private)!.GetValue(tab) is HeatmapResult { TimeBuckets.Length: 1 }
            : grid.ItemsSource is IEnumerable rows && rows.Cast<object>().Any());
        Assert.False(loading.IsCompleted);
        dataStart.SetResult(null);
        await loading;
    });

    /// <summary>#13502: a drag on the Blocked Process Reports or Deadlocks strip during a slower refresh keeps its rows.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnOlderBlockingRefresh_LeavesTheRowsOfTheDrag(bool deadlocks) => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
        TaskCompletionSource<ViewerBlockedProcessReportsRead> blockedRefresh = new(), blockedDrag = new();
        TaskCompletionSource<List<ViewerDeadlockRow>> deadlockRefresh = new(), deadlockDrag = new();
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            BlockedProcessLoad = (_, _) => blockedRefresh.Task,
            BlockedProcessPick = (_, _) => blockedDrag.Task,
            DeadlockLoad = (_, _) => deadlockRefresh.Task,
            DeadlockPick = (_, _) => deadlockDrag.Task,
        };
        var grid = (DataGrid)tab.FindName(deadlocks ? "DeadlockGrid" : "BlockedProcessReportGrid");
        DateTime? Shown() => (grid.ItemsSource as IEnumerable)?.Cast<object>().SingleOrDefault() switch
        {
            ViewerBlockedProcessRow row => row.EventTime,
            DeadlockProcessDetail row => row.DeadlockTime,
            _ => null,
        };
        void Answer(TaskCompletionSource<ViewerBlockedProcessReportsRead> blocked, TaskCompletionSource<List<ViewerDeadlockRow>> deadlock, int hour)
        {
            blocked.SetResult(new ViewerBlockedProcessReportsRead([new ViewerBlockedProcessRow { EventTime = Day.AddHours(hour) }], null));
            deadlock.SetResult([new ViewerDeadlockRow
            {
                DeadlockTime = Day.AddHours(hour),
                DeadlockGraphXml = "<deadlock><victim-list><victimProcess id=\"p1\"/></victim-list><process-list><process id=\"p1\" spid=\"51\"/></process-list></deadlock>",
            }]);
        }

        var loading = (Task)typeof(ViewerServerTab).GetMethod(deadlocks ? "LoadDeadlocksAsync" : "LoadBlockedProcessReportsAsync", Private)!.Invoke(tab, [Day, Day.AddDays(1), null])!;
        typeof(ViewerServerTab).GetMethod(deadlocks ? "OnDeadlockSlicerChanged" : "OnBlockingSlicerChanged", Private)!
            .Invoke(tab, [null, new SlicerRangeEventArgs(Day.AddHours(3), Day.AddHours(4))]);
        Answer(blockedDrag, deadlockDrag, 3);
        await UntilAsync(() => Shown() == Day.AddHours(3));

        Answer(blockedRefresh, deadlockRefresh, 20);
        /* The strip's own read has no store, so the load ends in a failure after its rows were judged. */
        await Task.WhenAny(loading);
        _ = loading.Exception;
        Assert.Equal(Day.AddHours(3), Shown());
    });

    /// <summary>#13502: a second link to PostgreSQL Activity is followed while the first one still reads, and the first read ends last if it can.</summary>
    [Fact]
    public void AnOlderPostgresActivityLink_DoesNotStayOverTheNewerOne() => RunThemed(async () =>
    {
        var tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null, engineKind: MonitoredEngineKind.Postgres)) { SlowLoadSink = _ => { } };
        var reads = new List<TaskCompletionSource<List<DarlingPgLockStatsReader.PgLockStatRow>>>();
        tab.PgLockStatsReadOverride = () =>
        {
            reads.Add(new());
            return reads[^1].Task;
        };
        var grid = (DataGrid)tab.FindName("PgLockStatsGrid");
        string? Shown() => (grid.ItemsSource as IEnumerable)?.Cast<PgDisplay.LockStatRow>().SingleOrDefault()?.RelationName;
        bool Queued() => (bool)typeof(ViewerServerTab).GetField("_refreshRequested", Private)!.GetValue(tab)!;
        static List<DarlingPgLockStatsReader.PgLockStatRow> Rows(string relation) => [new("db", "relation", "RowExclusiveLock", true, 1, relation, 1, 1, 1, null, Day)];

        var older = tab.DeepLinkToPgActivityAsync(RecommendationLinkTarget.PgBlocking, Day, Day.AddHours(1));
        await UntilAsync(() => reads.Count == 1);
        var newer = tab.DeepLinkToPgActivityAsync(RecommendationLinkTarget.PgBlocking, Day.AddHours(2), Day.AddHours(3));
        await UntilAsync(() => reads.Count == 2 || Queued());
        if (reads.Count == 2)
        {
            reads[1].SetResult(Rows("newer"));
            await UntilAsync(() => Shown() == "newer");
        }

        reads[0].SetResult(Rows("older"));
        await UntilAsync(() => reads.Count == 2);
        reads[1].TrySetResult(Rows("newer"));
        await Task.WhenAll(older, newer);
        await SettleAsync();
        Assert.Equal("newer", Shown());
    });

    /// <summary>#13502: the late report of the request picked before does not appear, and Close Request closes the one that is shown.</summary>
    [Fact]
    public void CloseRequest_ClosesTheRequestThatIsShown() => RunThemed(async () =>
    {
        var window = new InvestigationsWindow(new ViewerDataService(NoStore), false, "tester");
        var reads = new List<(Guid Id, TaskCompletionSource<InvestigationRequestDetail> Read)>();
        var closed = new List<Guid>();
        window.ReadDetail = id =>
        {
            reads.Add((id, new TaskCompletionSource<InvestigationRequestDetail>()));
            return reads[^1].Read.Task;
        };
        window.CloseRequest = (id, _) =>
        {
            closed.Add(id);
            return Task.FromResult(true);
        };
        void Answer(int read) => reads[read].Read.SetResult(new InvestigationRequestDetail { RequestId = reads[read].Id, BriefJson = reads[read].Id.ToString() });
        var a = new InvestigationRequestViewRow { RequestId = Guid.NewGuid(), State = "reported" };
        var b = new InvestigationRequestViewRow { RequestId = Guid.NewGuid(), State = "reported" };
        var rows = (System.Collections.ObjectModel.ObservableCollection<InvestigationRequestViewRow>)window.RequestsGrid.ItemsSource;
        rows.Add(a);
        rows.Add(b);
        window.CloseReasonBox.Text = "reviewed";

        window.RequestsGrid.SelectedItem = a;
        window.RequestsGrid.SelectedItem = b;
        Assert.Equal([a.RequestId, b.RequestId], reads.Select(r => r.Id));
        Answer(1);
        await UntilAsync(() => window.BriefBox.Text == b.RequestId.ToString());
        Answer(0);
        await SettleAsync();
        Assert.Equal(b.RequestId.ToString(), window.BriefBox.Text);

        window.RequestsGrid.SelectedItem = a;
        await window.CloseRequestCommandAsync();
        Assert.Empty(closed);

        Answer(2);
        await UntilAsync(() => window.BriefBox.Text == a.RequestId.ToString());
        await window.CloseRequestCommandAsync();
        Assert.Equal([a.RequestId], closed);
        window.Close();
    });

    /// <summary>#14654: feedback saved while its request's detail is still read starts a second read, and that answer is the one shown.</summary>
    [Fact]
    public void FeedbackSavedWhileTheDetailIsRead_ReadsTheDetailAgain() => RunThemed(async () =>
    {
        var window = new InvestigationsWindow(new ViewerDataService(NoStore), false, "tester");
        var reads = new List<TaskCompletionSource<InvestigationRequestDetail>>();
        window.ReadDetail = _ =>
        {
            reads.Add(new TaskCompletionSource<InvestigationRequestDetail>());
            return reads[^1].Task;
        };
        var saved = new List<Guid>();
        window.RecordFeedback = (id, _, _, _, _) =>
        {
            saved.Add(id);
            return Task.FromResult(new InvestigationFeedbackResult(InvestigationFeedbackOutcome.Recorded, null));
        };
        var request = new InvestigationRequestViewRow { RequestId = Guid.NewGuid(), State = "reported" };
        ((System.Collections.ObjectModel.ObservableCollection<InvestigationRequestViewRow>)window.RequestsGrid.ItemsSource).Add(request);
        var report = new InvestigationsWindow.FeedbackReportItem(new InvestigationFeedbackListRow(
            request.RequestId, "srv", "blocking", "Blocking", Day, Day, "agent-a", "real", "root", null, Array.Empty<InvestigationFeedbackRow>()));
        ((System.Collections.ObjectModel.ObservableCollection<InvestigationsWindow.FeedbackReportItem>)window.FeedbackReportsGrid.ItemsSource).Add(report);

        window.RequestsGrid.SelectedItem = request;
        Assert.Single(reads);
        window.FeedbackReportsGrid.SelectedItem = report;
        window.FeedbackVerdictBox.SelectedItem = window.FeedbackVerdictBox.Items.Cast<ComboBoxItem>().Single(i => i.Tag as string == "right");
        var save = window.SaveFeedbackCommandAsync();
        await UntilAsync(() => reads.Count == 2 || save.IsCompleted);
        Assert.Equal([request.RequestId], saved);
        Assert.Equal(2, reads.Count);

        reads[1].SetResult(new InvestigationRequestDetail { RequestId = request.RequestId, BriefJson = "after" });
        await UntilAsync(() => save.IsCompleted);
        await save;
        reads[0].SetResult(new InvestigationRequestDetail { RequestId = request.RequestId, BriefJson = "before" });
        await SettleAsync();
        Assert.Equal("after", window.BriefBox.Text);
        window.Close();
    });

    /// <summary>#14654: while a picked request's detail is read, and after that read fails, nothing of the request shown before is left.</summary>
    [Fact]
    public void APickedRequest_NeverShowsTheDetailOfTheOneBefore() => RunThemed(async () =>
    {
        var window = new InvestigationsWindow(new ViewerDataService(NoStore), false, "tester");
        var reads = new List<TaskCompletionSource<InvestigationRequestDetail>>();
        window.ReadDetail = _ =>
        {
            reads.Add(new TaskCompletionSource<InvestigationRequestDetail>());
            return reads[^1].Task;
        };
        var a = new InvestigationRequestViewRow { RequestId = Guid.NewGuid(), State = "reported" };
        var b = new InvestigationRequestViewRow { RequestId = Guid.NewGuid(), State = "reported" };
        var rows = (System.Collections.ObjectModel.ObservableCollection<InvestigationRequestViewRow>)window.RequestsGrid.ItemsSource;
        rows.Add(a);
        rows.Add(b);
        var detail = new InvestigationRequestDetail { RequestId = a.RequestId, BriefJson = "brief-a" };
        detail.Alerts.Add(new InvestigationAlertViewRow(Day, "metric-a", null));
        detail.Journal.Add(new InvestigationJournalViewRow(Day, "opened", "service", null));
        detail.Reports.Add(new InvestigationReportViewRow { RootCause = "cause-a" });
        detail.Reports[0].Links.Add(new InvestigationReportLink("ticket", "https://example.com/a", null));
        void AssertNothingOfA()
        {
            Assert.DoesNotContain("brief-a", window.BriefBox.Text, StringComparison.Ordinal);
            Assert.DoesNotContain("cause-a", window.ReportBox.Text, StringComparison.Ordinal);
            Assert.Equal(System.Windows.Visibility.Collapsed, window.ReportLinks.Visibility);
            Assert.Empty(window.AlertsGrid.Items);
            Assert.Empty(window.JournalGrid.Items);
        }

        window.RequestsGrid.SelectedItem = a;
        reads[0].SetResult(detail);
        await UntilAsync(() => window.BriefBox.Text == "brief-a");
        Assert.Contains("cause-a", window.ReportBox.Text, StringComparison.Ordinal);

        window.RequestsGrid.SelectedItem = b;
        AssertNothingOfA();
        reads[1].SetException(new InvalidOperationException("store-down"));
        await UntilAsync(() => window.ReportBox.Text.Contains("store-down", StringComparison.Ordinal));
        AssertNothingOfA();
        window.Close();
    });
}
