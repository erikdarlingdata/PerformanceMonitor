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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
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

    /// <summary>One Queries grid with its held reads. A grid read answers one row, a comparison read one item.</summary>
    private sealed class HeldGrid
    {
        private readonly ViewerServerTab _tab;
        private readonly string _pick;
        private readonly string _load;
        private readonly DataGrid _grid;
        private readonly DataGrid _comparison;
        internal readonly List<(DateTime Start, Action<object> Answer, Action<Exception> Fail)> Reads = [];
        internal readonly List<Action<object>> Comparisons = [];
        internal readonly List<string> Statuses = [];
        internal readonly Func<object> NewRow;
        internal readonly Func<object> NewItem;

        internal HeldGrid(string grid)
        {
            _tab = new ViewerServerTab(new ViewerDataService(NoStore), new DarlingServer(31, "older-answer.invalid", "older-answer", true, null)) { SlowLoadSink = _ => { } };
            _tab.StatusChanged += Statuses.Add;
            _tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
            {
                TopQueriesGrid = (start, _) => Hold(start, row => new ViewerRoutedRead<ViewerQueryStatsRow>([(ViewerQueryStatsRow)row], "raw", null)),
                TopProceduresGrid = (start, _) => Hold(start, row => new ViewerRoutedRead<ViewerProcedureStatsRow>([(ViewerProcedureStatsRow)row], "raw", null)),
                QueryStoreGrid = (start, _) => Hold(start, row => (new List<ViewerQueryStoreRow> { (ViewerQueryStoreRow)row }, (QueryStoreIntervalWide.WideReadPlan?)null)),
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
        }

        private Task<T> Hold<T>(DateTime start, Func<object, T> answerOf)
        {
            var held = new TaskCompletionSource<T>();
            Reads.Add((start, row => held.SetResult(answerOf(row)), held.SetException));
            return held.Task;
        }

        private Task<List<T>> HoldComparison<T>()
        {
            var held = new TaskCompletionSource<List<T>>();
            Comparisons.Add(item => held.SetResult([(T)item]));
            return held.Task;
        }

        internal void CompareWithYesterday() => _tab.SetCompareSelectionWithoutReload(1);

        /// <summary>Drags the strip to a range that starts at <paramref name="start"/> and waits until its grid read is held.</summary>
        internal async Task PickAsync(DateTime start)
        {
            var before = Reads.Count;
            typeof(ViewerServerTab).GetMethod(_pick, Private)!.Invoke(_tab, [null, new SlicerRangeEventArgs(start, start.AddHours(1))]);
            await UntilAsync(() => Reads.Count > before);
        }

        internal async Task<Task> LoadAsync(DateTime start)
        {
            var before = Reads.Count;
            var load = (Task)typeof(ViewerServerTab).GetMethod(_load, Private)!.Invoke(_tab, [start, start.AddDays(1), null])!;
            await UntilAsync(() => Reads.Count > before);
            return load;
        }

        internal object? Row => _grid.ItemsSource is IEnumerable rows ? rows.Cast<object>().SingleOrDefault() : null;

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
        var hours = (ComboBox)typeof(QueryTagUsageWindow).GetField("_hours", Private)!.GetValue(window)!;
        ((ComboBox)typeof(QueryTagUsageWindow).GetField("_scope", Private)!.GetValue(window)!).SelectedIndex = 1;
        Assert.Single(reads);

        hours.SelectedIndex = 0;
        hours.SelectedIndex = 2;
        Assert.Single(reads);
        reads[0].SetException(new InvalidOperationException("the older read"));
        await SettleAsync();
        Assert.DoesNotContain("the older read", message.Text, StringComparison.Ordinal);
        Assert.Equal(2, reads.Count);

        reads[1].SetException(new InvalidOperationException("the newest read"));
        await SettleAsync();
        Assert.Contains("the newest read", message.Text, StringComparison.Ordinal);
        Assert.Equal(2, reads.Count);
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
}
