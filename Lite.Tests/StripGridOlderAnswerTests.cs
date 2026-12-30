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
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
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

        /// <summary>Answers the Blocked Process Reports read with no rows.</summary>
        internal async Task AnswerBlockedEmptyAsync(int index) => (await ReadAsync(_grid, index)).SetResult(new BlockedProcessReportsRead([], null));

        internal int CpuReads => Of(_reads, "CpuByDatabase").Count;
        internal void AnswerCpu(int index, params DatabaseCpu[] databases) => Of(_reads, "CpuByDatabase")[index].SetResult(databases);

        internal int NoteReads => Of(_reads, "BlockedProcessNote").Count;
        internal void AnswerNote(int index, string note) => Of(_reads, "BlockedProcessNote")[index].SetResult(note);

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
        internal Task Load(DateTime start, int hours = 24)
        {
            HoldRange(start, hours);
            return (Task)typeof(ServerTab).GetMethod(_refresh, Private)!.Invoke(_tab, [hours, start, start.AddHours(hours)])!;
        }

        /// <summary>Puts the range on the toolbar and reads nothing.</summary>
        internal void HoldRange(DateTime start, int hours = 24) =>
            typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(_tab, [start, start.AddHours(hours)]);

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
    [InlineData("BlockedProcess", false)]
    [InlineData("Deadlock", false)]
    [InlineData("ActiveQueries", false)]
    [InlineData("BlockedProcess", true)]
    [InlineData("Deadlock", true)]
    [InlineData("ActiveQueries", true)]
    public Task APickDraws_WhenTheNewerLoadFails(string grid, bool loadEndsFirst) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, grid);
        held.HoldRange(Day);
        if (loadEndsFirst)
        {
            var first = held.Load(Day);
            await held.AnswerGridAsync(0, row: 1);
            await held.AnswerStripAsync(0, Day);
            await first;
            await SettleAsync();
        }

        var pick = held.GridReads;
        held.PickSecondHalf(Day);
        var load = held.Load(Day);
        if (loadEndsFirst)
        {
            await held.FailGridAsync(pick + 1);
            await load;
            await SettleAsync();
            Assert.Null(held.Row); // the rows of the read before both
            Assert.True(held.Strip.HasData);
            await held.AnswerGridAsync(pick, row: 5);
        }
        else
        {
            await held.AnswerGridAsync(pick, row: 5);
            await held.FailGridAsync(pick + 1);
            await load;
        }

        await UntilAsync(() => held.Row == 5);
        await SettleAsync();
        Assert.Equal(pick + 2, held.GridReads);
    });

    /// <summary>#13796: the other order. The pick began before the load, so its failure says nothing about the rows the load drew.</summary>
    [Fact]
    public Task APickThatFailsAfterANewerLoadDrew_LeavesTheLoadsRows() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        held.PickSecondHalf(Day);
        var load = held.Load(Day.AddDays(2));
        await held.AnswerGridAsync(1, row: 2);
        await held.AnswerStripAsync(0, Day.AddDays(2));
        await load;
        await held.FailGridAsync(0);
        await SettleAsync();
        Assert.Equal(2, held.Row);
        Assert.True(held.Strip.HasData);
    });

    /// <summary>#13796: "Apply to All" gives a server tab that is not selected a new range. Its strip still shows the earlier one, so the tab
    /// reads the new range when it is shown, and a pick on the strip works after it.</summary>
    [Fact]
    public Task ARangeAppliedToATabThatIsNotShown_IsReadWhenTheTabIsShown() => WithTabAsync(async tab =>
    {
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.QueriesTabIndex;
        var held = new HeldGrid(tab, "ActiveQueries");
        await SettleAsync();
        var (grids, strips) = (held.GridReads, held.StripReads);
        var first = held.Load(Day);
        await held.AnswerGridAsync(grids, row: 1);
        await held.AnswerStripAsync(strips, Day);
        await first;
        await SettleAsync();
        Assert.True(held.Strip.HasData);
        (grids, strips) = (held.GridReads, held.StripReads);

        var applied = Day.AddDays(2);
        tab.SetTimeRange(TimeRangeSpec.FixedRange(applied, applied.AddDays(1)));
        await SettleAsync();
        Assert.Equal(grids, held.GridReads);

        var window = new Window { Content = tab, Width = 1200, Height = 800 };
        try
        {
            StaTestThread.ShowOffScreen(window);
            await held.AnswerGridAsync(grids, row: 2);
            Assert.Equal(applied, held.GridReadStart(grids));
            await held.AnswerStripAsync(strips, applied);
            await UntilAsync(() => held.Row == 2);
            await SettleAsync();

            held.PickSecondHalf(applied);
            Assert.Equal(grids + 2, held.GridReads);
        }
        finally
        {
            window.Close();
        }
    });

    /// <summary>#13885: another range is picked. The grid and its strip say "Loading..." until the read of the newest pick ends, whatever an older read
    /// answers. A read of the same range keeps the rows, and a failed one leaves neither old rows nor "Loading...".</summary>
    [Theory]
    [InlineData("ActiveQueries")]
    [InlineData("BlockedProcess")]
    [InlineData("Deadlock")]
    public Task AnotherRange_ShowsLoading_UntilTheReadOfTheNewestPickEnds(string grid) => WithTabAsync(async tab =>
    {
        void Pick(DateTime start)
        {
            /* The tab is not loaded, so the picker's handler starts no read. */
            var suppress = typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!;
            suppress.SetValue(tab, false);
            tab.SetTimeRange(TimeRangeSpec.FixedRange(start, start.AddDays(1)));
            suppress.SetValue(tab, true);
        }

        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = grid == "ActiveQueries" ? ServerTab.QueriesTabIndex : ServerTab.BlockingTabIndex;
        var held = new HeldGrid(tab, grid);
        var rows = (DataGrid)tab.FindName(grid switch { "BlockedProcess" => "BlockedProcessReportGrid", "Deadlock" => "DeadlockGrid", _ => "QuerySnapshotsGrid" });
        (int Rows, bool Grid, bool Strip) Shown() => (rows.Items.Count, EmptyState.IsShowingLoading(rows), held.Strip.IsShowingLoading);

        Pick(Day);
        var load = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await load;
        await SettleAsync();
        Assert.Equal((1, false, false), Shown());

        load = held.Load(Day);
        Assert.Equal((1, false, false), Shown());
        Pick(Day.AddDays(2));
        Assert.Equal((0, true, true), Shown());
        await held.AnswerGridAsync(1, row: 1);
        await held.AnswerStripAsync(1, Day);
        await load;
        Pick(Day.AddDays(4));
        await SettleAsync();
        Assert.Equal((0, true, true), Shown());

        load = held.Load(Day.AddDays(4));
        await held.AnswerGridAsync(2, row: 3);
        await held.AnswerStripAsync(2, Day.AddDays(4));
        await load;
        await SettleAsync();
        Assert.Equal((1, false, false), Shown());
        Assert.Equal(3, held.Row);

        Pick(Day);
        load = held.Load(Day);
        await held.FailGridAsync(3);
        await load;
        await SettleAsync();
        Assert.Equal((0, false, false), Shown());
    });

    /// <summary>#13934: the bars over the Top Queries grid are drawn from its rows, so another range hides both until its answer.</summary>
    [Fact]
    public Task AnotherRange_HidesTheBarsByDatabase_UntilItsAnswer() => WithTabAsync(async tab =>
    {
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.QueriesTabIndex;
        var held = new HeldGrid(tab, "QueryStats");
        var grid = (DataGrid)tab.FindName("QueryStatsGrid");
        var cards = (MetricBarCards)tab.FindName("QueryStatsByDbCards");
        IEnumerable<FrameworkElement> parts = cards.Content is Panel panel ? panel.Children.OfType<FrameworkElement>() : [(FrameworkElement)cards.Content];
        var bars = parts.OfType<ItemsControl>().Single();
        bool SaysLoading() => parts.OfType<TextBlock>().Any(t => t.Visibility == Visibility.Visible && t.Text == EmptyState.LoadingText);

        /* The tab is not loaded, so the picker's handler starts no read. */
        var suppress = typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!;
        void Pick(DateTime start)
        {
            suppress.SetValue(tab, false);
            tab.SetTimeRange(TimeRangeSpec.FixedRange(start, start.AddDays(1)));
            suppress.SetValue(tab, true);
        }

        Pick(Day);
        var load = held.Load(Day);
        await held.AnswerStripAsync(0, Day);
        await load;
        await SettleAsync();
        cards.Items = new List<MetricBarItem> { new() { Label = "old database", Value = 1 } };
        Assert.Equal((Visibility.Visible, false), (bars.Visibility, SaysLoading()));

        Pick(Day.AddDays(2));
        await SettleAsync();
        Assert.True(EmptyState.IsShowingLoading(grid));
        Assert.Equal((Visibility.Collapsed, true), (bars.Visibility, SaysLoading()));

        load = held.Load(Day.AddDays(2));
        await held.AnswerStripAsync(1, Day.AddDays(2));
        await load;
        await SettleAsync();
        Assert.Equal((Visibility.Visible, false), (bars.Visibility, SaysLoading()));
    });

    /// <summary>#13956: the bars by database have a read of their own, which a closed panel never starts and a newer range outruns.</summary>
    [Fact]
    public Task CpuByDatabase_IsReadOnlyWhileOpen_AndAnOlderRangesAnswerIsNotDrawn() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "QueryStats");
        var cards = (MetricBarCards)tab.FindName("QueryStatsByDbCards");
        var panel = (Expander)((FrameworkElement)cards.Parent).Parent;
        string Shown() => ((Panel)cards.Content).Children.OfType<TextBlock>().SingleOrDefault(t => t.Visibility == Visibility.Visible)?.Text
            ?? string.Join(",", (cards.Items ?? Array.Empty<MetricBarItem>()).Cast<MetricBarItem>().Select(bar => bar.Label));
        async Task LoadAsync(int index, DateTime start)
        {
            var load = held.Load(start);
            await held.AnswerStripAsync(index, start);
            await load;
            await SettleAsync();
        }

        await LoadAsync(0, Day);
        Assert.Equal(0, held.CpuReads);
        panel.IsExpanded = true;
        await UntilAsync(() => held.CpuReads == 1);
        Assert.Equal(EmptyState.LoadingText, Shown());

        await LoadAsync(1, Day.AddDays(2));
        await UntilAsync(() => held.CpuReads == 2);
        held.AnswerCpu(0, new DatabaseCpu("older", 1));
        await SettleAsync();
        Assert.Equal(EmptyState.LoadingText, Shown());
        held.AnswerCpu(1, new DatabaseCpu("small", 1), new DatabaseCpu("large", 2));
        await SettleAsync();
        Assert.Equal("large,small", Shown());

        panel.IsExpanded = false;
        await LoadAsync(2, Day.AddDays(4));
        Assert.Equal(2, held.CpuReads);
    });

    /// <summary>#13934: the empty Blocked Process Reports grid gets its rows and its sentence together, after the check of whether the range was watched.</summary>
    [Fact]
    public Task AnEmptyBlockedGrid_SaysNothing_UntilTheWatchedCheckAnswers() => WithTabAsync(async tab =>
    {
        const string Note = "Nothing watched this window.";
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.BlockingTabIndex;
        var held = new HeldGrid(tab, "BlockedProcess");
        var grid = (DataGrid)tab.FindName("BlockedProcessReportGrid");
        var saidAtBind = new List<string>();
        void Bound(object? sender, EventArgs e) => saidAtBind.Add(EmptyState.GetText(grid) ?? "");
        var rows = DependencyPropertyDescriptor.FromProperty(ItemsControl.ItemsSourceProperty, typeof(DataGrid));
        rows.AddValueChanged(grid, Bound);
        try
        {
            var load = held.Load(Day);
            await held.AnswerBlockedEmptyAsync(0);
            await UntilAsync(() => held.NoteReads + held.StripReads > 0);
            Assert.Empty(saidAtBind);

            held.AnswerNote(0, Note);
            await held.AnswerStripAsync(0, Day);
            await load;
            Assert.Equal(Note, Assert.Single(saidAtBind));
        }
        finally
        {
            rows.RemoveValueChanged(grid, Bound);
        }
    });

    /// <summary>#13885: an alert's link opens the grid that is on screen already, so no tab switch says "Loading..." for it.</summary>
    [Theory]
    [InlineData(AlertChainView.Blocking, "BlockedProcess", "BlockedProcessReportGrid")]
    [InlineData(AlertChainView.Deadlocks, "Deadlock", "DeadlockGrid")]
    public Task AnIncidentLink_ToTheGridOnScreen_HidesItsOlderRows(AlertChainView view, string reads, string name) => WithTabAsync(async tab =>
    {
        await tab.ShowIncidentAsync(view, Day, Day.AddDays(1), reload: false);
        var held = new HeldGrid(tab, reads);
        var rows = (DataGrid)tab.FindName(name);
        var load = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await load;
        await SettleAsync();
        Assert.Single(rows.Items);

        await tab.ShowIncidentAsync(view, Day.AddDays(2), Day.AddDays(3), reload: false);
        Assert.True(EmptyState.IsShowingLoading(rows));
        Assert.Empty(rows.Items);
    });

    private const string OutOfMemory = "Out of Memory Error: could not allocate block of size 128.0 MiB (1.8 GiB/1.8 GiB used)";

    private static async Task<string?> FailureOfAsync(Task load)
    {
        await load;
        return load is Task<string?> named ? await named : null;
    }

    private static string GridText(ServerTab tab, string grid) => EmptyState.GetText((DataGrid)tab.FindName(grid)) ?? "";

    /// <summary>#13796: the range that failed shows nothing of the range before it and says why, until a read works again.</summary>
    [Fact]
    public Task AFailedLoad_EmptiesTheGridAndItsStrip_AndSaysWhy_UntilTheNextGoodRead() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        Assert.True(held.Strip.HasData);
        var ownText = GridText(tab, "QuerySnapshotsGrid");
        EmptyState.SetText((DataGrid)tab.FindName("QuerySnapshotsGrid"), "A note about the earlier range.");

        var failed = held.Load(Day.AddDays(2));
        await held.FailGridAsync(1, new InvalidOperationException(OutOfMemory));
        await failed;
        await SettleAsync();
        Assert.Null(held.Row);
        Assert.False(held.Strip.HasData);
        Assert.NotNull(await FailureOfAsync(failed));
        Assert.NotEqual(ownText, held.Strip.EmptyText);
        Assert.Equal(GridText(tab, "QuerySnapshotsGrid"), held.Strip.EmptyText);

        /* A live snapshot of a quiet server reads no strip, so nothing else takes the sentence down. */
        var message = (TextBlock)tab.FindName("ActiveQueriesEmptyMessage");
        message.Visibility = Visibility.Visible;
        held.PressLiveSnapshot();
        await held.AnswerLiveSnapshotAsync(0);
        await UntilAsync(() => ((Button)tab.FindName("LiveSnapshotButton")).IsEnabled);
        Assert.Equal(Visibility.Collapsed, message.Visibility);
        Assert.Equal(ownText, GridText(tab, "QuerySnapshotsGrid")); // not the note, which is about stored rows

        var good = held.Load(Day.AddDays(3));
        await held.AnswerGridAsync(2, row: 3);
        await held.AnswerStripAsync(1, Day.AddDays(3));
        Assert.Null(await FailureOfAsync(good));
        await SettleAsync();
        Assert.Equal(3, held.Row);
        Assert.True(held.Strip.HasData);
        Assert.Equal(ownText, GridText(tab, "QuerySnapshotsGrid"));
    });

    /// <summary>#13796: rows of a pick made before the range or the databases changed do not stand under a load that failed, also when
    /// the two ranges overlap, and whichever of the two answers first.</summary>
    [Theory]
    [InlineData(48, 24, false, true)]
    [InlineData(48, 24, false, false)]
    [InlineData(18, 4, false, true)]
    [InlineData(18, 4, false, false)]
    [InlineData(0, 24, true, true)]
    [InlineData(0, 24, true, false)]
    public Task AFailedLoad_DropsTheRowsOfAPickOfAnotherRange(int fromHour, int hours, bool otherDatabase, bool pickEndsFirst) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();

        held.PickSecondHalf(Day);
        if (otherDatabase) ((HashSet<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("db_a");
        var load = held.Load(Day.AddHours(fromHour), hours);
        if (pickEndsFirst)
        {
            await held.AnswerGridAsync(1, row: 5);
            await UntilAsync(() => held.Row == 5);
        }

        await held.FailGridAsync(2);
        await load;
        if (!pickEndsFirst) await held.AnswerGridAsync(1, row: 5);
        await SettleAsync();
        Assert.Null(held.Row);
        Assert.False(held.Strip.HasData);
    });

    /// <summary>
    /// #13796: the choice changes first, and then the strip that still shows the earlier one is clicked. The click reads nothing, so a failure of the
    /// newer load leaves no rows of the earlier choice. When the newer load works over the same range, it reads the range the click marked.
    /// </summary>
    [Theory]
    [InlineData("range", false, true)]
    [InlineData("range", true, true)]
    [InlineData("databases", false, true)]
    [InlineData("monitor", true, true)]
    [InlineData("databases", true, false)]
    public Task APickOnTheStripOfAnEarlierChoice_ReadsNothing(string changed, bool loadBegan, bool loadFails) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();

        var start = changed == "range" ? Day.AddDays(2) : Day;
        held.HoldRange(start);
        if (changed == "databases") ((HashSet<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("db_a");
        if (changed == "monitor") ((CheckBox)tab.FindName("ActiveQueriesIncludeMonitorCheckBox")).IsChecked = true;
        var load = loadBegan ? held.Load(start) : null;
        var before = held.GridReads;
        held.PickSecondHalf(Day);
        Assert.Equal(before, held.GridReads);

        load ??= held.Load(start);
        if (loadFails)
        {
            await held.FailGridAsync(1);
            await load;
            await SettleAsync();
            Assert.Null(held.Row);
            Assert.False(held.Strip.HasData);
            return;
        }

        await held.AnswerGridAsync(1, row: 2);
        await held.AnswerStripAsync(1, start);
        await load;
        await UntilAsync(() => held.GridReads == 3);
        Assert.Equal(start.AddHours(12), held.GridReadStart(2));
        Assert.True(held.Strip.IsNarrowed);
    });

    /// <summary>The Top Queries grid had no row under a strip with samples, so its "no query ran" sentence is up when the pick fails.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AFailedPick_IsNotCoveredByTheSentenceOfAnEmptyWindow(bool stripEndsLast) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "QueryStats");
        var nothingRan = (TextBlock)tab.FindName("QueryStatsEmptyMessage");
        var first = held.Load(Day);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        Assert.Equal(Visibility.Visible, nothingRan.Visibility);
        var ownText = GridText(tab, "QueryStatsGrid");

        if (stripEndsLast)
        {
            var second = held.Load(Day);
            await held.StripReadBeganAsync(1);
            await second;
        }

        held.PickSecondHalf(Day);
        await held.FailGridAsync(0);
        await UntilAsync(() => GridText(tab, "QueryStatsGrid") != ownText);
        if (stripEndsLast) await held.AnswerStripAsync(1, Day);
        await SettleAsync();
        Assert.Equal(Visibility.Collapsed, nothingRan.Visibility);
        Assert.True(held.Strip.HasData);
    });

    [Fact]
    public Task AFailedPick_EmptiesTheGrid_AndKeepsTheStrip() => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        var first = held.Load(Day);
        await held.AnswerGridAsync(0, row: 1);
        await held.AnswerStripAsync(0, Day);
        await first;
        await SettleAsync();
        var ownText = GridText(tab, "QuerySnapshotsGrid");
        held.PickSecondHalf(Day);
        await held.FailGridAsync(1, new InvalidOperationException(OutOfMemory));
        await UntilAsync(() => held.Row is null);
        Assert.True(held.Strip.HasData);
        Assert.NotEqual(ownText, GridText(tab, "QuerySnapshotsGrid"));
    });

    /// <summary>#13796: the status line names the failed read and leaves the reason to the grid, and a tab-only read or a pick that works gives back the line it covered.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AFailedRead_StandsOnTheStatusLine_UntilTheNextGoodRead(bool byPick) => WithTabAsync(async tab =>
    {
        var held = new HeldGrid(tab, "ActiveQueries");
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 2;
        var status = (TextBlock)tab.FindName("ConnectionStatusText");
        status.Text = "Last refresh: 10:00:00";
        Task Pass() => (Task)Call(tab, "RunRefreshPassAsync", RefreshScope.VisibleTab, CancellationToken.None)!;

        var before = held.GridReads;
        var failed = Pass();
        await held.FailGridAsync(before, new InvalidOperationException(OutOfMemory));
        await failed;
        Assert.StartsWith("Error: ", status.Text, StringComparison.Ordinal);
        Assert.DoesNotContain(GridText(tab, "QuerySnapshotsGrid"), status.Text, StringComparison.Ordinal);

        before = held.GridReads;
        var good = Task.CompletedTask;
        if (byPick) held.PickSecondHalf(Day);
        else good = Pass();
        await held.AnswerGridAsync(before, row: 1);
        await good;
        await UntilAsync(() => held.Row == 1);
        Assert.Equal("Last refresh: 10:00:00", status.Text);
    });

    /// <summary>#13796: the other sub-tabs whose read fails, here for a table that is gone.</summary>
    [Theory]
    [InlineData("query_stats", 2, "QueryStatsGrid")]
    [InlineData("procedure_stats", 3, "ProcedureStatsGrid")]
    [InlineData("query_store_stats", 4, "QueryStoreGrid")]
    [InlineData("query_stats", 6, null)]
    public Task AFailedReadOfAnotherQueriesSubTab_IsReported(string table, int subTab, string? grid) => WithTabAsync(async tab =>
    {
        using (_duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            connection.Open();
            using var drop = connection.CreateCommand();
            drop.CommandText = $"DROP VIEW IF EXISTS v_{table}; DROP TABLE {table}";
            drop.ExecuteNonQuery();
        }

        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = subTab;
        var ownText = grid is null ? null : GridText(tab, grid);
        var load = subTab == 4
            ? (Task)Call(tab, "RefreshQueryStoreByDurationAsync", 24, Day, Day.AddDays(1), CancellationToken.None)!
            : (Task)Call(tab, "RefreshQueriesAsync", 24, Day, Day.AddDays(1))!;
        Assert.NotNull(await FailureOfAsync(load));
        if (grid is not null) Assert.NotEqual(ownText, GridText(tab, grid));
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
        var gridFailed = ServerTab.ReadFailedText(queries ? "the top queries" : "the top procedures", new InvalidOperationException("grid"));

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
        await UntilAsync(() => Says() == gridFailed);
        Assert.False(ShowsPlainGrid());
        Pick(Day);
        Assert.Equal(loading, Says());
        gridReads[4].SetResult(Rows());
        await UntilAsync(() => comparisons.Count == 3);
        comparisons[2].SetException(new InvalidOperationException("comparison"));
        await UntilAsync(() => Says() == ServerTab.ReadFailedText("the comparison", new InvalidOperationException("comparison")));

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
        await UntilAsync(() => Says() == gridFailed);
        Assert.Null(comparison.ItemsSource);

        /* A pick that fails under a newer load leaves the "Loading..." to that load. */
        Pick(Day.AddHours(1), hours: 6);
        var older = gridReads[^1];
        load = Load();
        older.SetException(new InvalidOperationException("grid"));
        await UntilAsync(() => strips.Count == 3);
        await SettleAsync();
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        reads = gridReads.Count;
        AnswerStrip();
        await UntilAsync(() => gridReads.Count > reads);
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(7);
        await load;

        /* So is the same range of another database. */
        Pick(Day);
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(8);
        Pick(Day.AddHours(2));
        ((HashSet<string>)typeof(ServerTab).GetField("_selectedDatabases", Private)!.GetValue(tab)!).Add("other");

        /* The pick was made for the databases before, so its answer starts no comparison. */
        gridReads[^1].SetResult(Rows());
        await SettleAsync();
        Assert.Equal((8, loading, null), (comparisons.Count, Says(), comparison.ItemsSource));

        /* The strip on screen is of the databases before, so the next pick waits for the load of the new ones (#13796). */
        reads = gridReads.Count;
        Pick(Day);
        Assert.Equal(reads, gridReads.Count);
        load = Load();
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));
        await UntilAsync(() => strips.Count == 4);
        AnswerStrip();
        await UntilAsync(() => gridReads.Count > reads);
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(9);
        await load;

        /* Compare is switched off with rows on screen. */
        compareTo.SelectedIndex = 0;
        Pick(Day);
        Assert.Equal((null, true), (Says(), ShowsPlainGrid()));

        /* "Apply to All" while this server tab is not shown: the rows of the older range do not wait for the tab to be shown. */
        compareTo.SelectedIndex = 1;
        Pick(Day);
        gridReads[^1].SetResult(Rows());
        await AnswerComparisonAsync(10);
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.QueriesTabIndex;
        Assert.True(comparison.HasItems);
        tab.SetTimeRange(TimeRangeSpec.FixedRange(Day.AddDays(2), Day.AddDays(3)));
        Assert.Equal((loading, null), (Says(), comparison.ItemsSource));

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
            Assert.DoesNotContain("failed", Shows().Says, StringComparison.Ordinal);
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

    /// <summary>The older read is the one of a refresh pass when the newer one fails: the failure stays on the status line when the pass ends (#13796).</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AnOlderHeatmapRead_DoesNotDrawOverTheNewerMetric(bool newerFails) => WithTabAsync(async tab =>
    {
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 2;
        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 6;
        var reads = HoldReads(tab, "QueryHeatmap");
        static HeatmapResult Answer(int hour) => new() { Intensities = new double[,] { { 1 } }, TimeBuckets = [Day.AddHours(hour)], BucketLabels = ["0-1ms"], CellDetails = new HeatmapCell[1, 1] };
        if (newerFails)
        {
            var status = (TextBlock)tab.FindName("ConnectionStatusText");
            status.Text = "Last refresh: 10:00:00";
            var pass = (Task)Call(tab, "RunRefreshPassAsync", RefreshScope.VisibleTab, CancellationToken.None)!;
            await UntilAsync(() => reads.Count == 1);
            var failing = (Task)Call(tab, "LoadQueryHeatmapAsync", 24, Day, Day.AddDays(1))!;
            reads[1].SetException(new InvalidOperationException("heatmap"));
            Call(tab, "ShowReadError", await FailureOfAsync(failing));
            var shown = status.Text;
            reads[0].SetResult(Answer(1));
            await pass;
            Assert.NotEqual("Last refresh: 10:00:00", shown);
            Assert.Equal(shown, status.Text);
            return;
        }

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

    /// <summary>#13886: the server tab is left while its read runs, a pick is made, and the tab is shown again.</summary>
    [Fact]
    public Task AHiddenServerTab_StopsItsRead_AndReadsOnceWhenShownAgain() => WithTabAsync(async tab =>
    {
        var began = CancellationToken.None;
        var reads = HoldReads(tab, "SchedulerIssues", () => began = ReadScope.Current);
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 16;
        ((TabControl)tab.FindName("SystemEventsSubTabControl")).SelectedIndex = 2;
        Call(tab, "SystemEventsRefresh_Click", null, new RoutedEventArgs());
        await UntilAsync(() => reads.Count == 1);

        tab.IsShown = () => false;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => began.IsCancellationRequested);
        reads[0].SetCanceled();
        await SettleAsync();
        Call(tab, "SystemEventsRefresh_Click", null, new RoutedEventArgs());
        await SettleAsync();
        Assert.Single(reads);

        tab.IsShown = () => true;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => reads.Count == 2);
        SchedulerIssueRow row = new(new SchedulerIssueRecord { EventTime = Day });
        reads[1].SetResult(new List<SchedulerIssueRow> { row });
        await UntilAsync(() => ((DataGrid)tab.FindName("SchedulerIssuesGrid")).ItemsSource is IEnumerable rows && rows.Cast<object>().Contains(row));
        await SettleAsync();
        Assert.Equal(2, reads.Count);
    });

    /// <summary>#13886: the refresh has ended and only the strip above the grid still loads when the server tab is left.</summary>
    [Theory]
    [InlineData(1, "ActiveQueriesSlicer")]
    [InlineData(2, "QueryStatsSlicer")]
    [InlineData(3, "ProcStatsSlicer")]
    [InlineData(4, "QueryStoreSlicer")]
    public Task AStripStillLoadingAfterItsPass_IsStoppedByHiding_AndLoadsAgainWhenShown(int subTab, string strip) => WithTabAsync(async tab =>
    {
        var (began, reads) = (CancellationToken.None, new List<TaskCompletionSource<object>>());
        tab.StripReadsOverride = (what, _) =>
        {
            if (what != strip) return Task.FromResult<object>(new List<QuerySnapshotRow>());
            began = ReadScope.Current;
            reads.Add(new TaskCompletionSource<object>());
            return reads[^1].Task;
        };
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = ServerTab.QueriesTabIndex;
        ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = subTab;
        typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [Day, Day.AddDays(1)]);
        await (Task)Call(tab, "RefreshVisibleTabOnlyAsync")!;
        Assert.Single(reads);
        Assert.False(began.IsCancellationRequested);

        tab.IsShown = () => false;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => began.IsCancellationRequested);
        reads[0].SetException(new InvalidOperationException("INTERRUPT Error: Interrupted!"));
        await SettleAsync();
        Assert.True(((TimeRangeSlicerControl)tab.FindName(strip)).EmptyText is null or PerformanceMonitor.Ui.EmptyState.LoadingText, "a stopped strip says nothing");

        tab.IsShown = () => true;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => reads.Count == 2);
        reads[1].SetResult(Enumerable.Range(0, 24).Select(hour => new TimeSliceBucket { BucketTime = Day.AddHours(hour), Value = 1 }).ToList());
        await UntilAsync(() => ((TimeRangeSlicerControl)tab.FindName(strip)).HasData);
    });

    /// <summary>#13886: the server tab is left before the selected row's line is drawn, and the refresh that follows binds the same row objects.
    /// The stopped read can still answer, for the range of before.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AStoppedLineOfASelectedQueryStoreRow_IsReadAgain_WhenTheSameRowsAreBound(bool stillAnswers) => WithTabAsync(async tab =>
    {
        var began = CancellationToken.None;
        var reads = HoldReads(tab, "QueryStoreOverlay", () => began = ReadScope.Current);
        var strip = (TimeRangeSlicerControl)tab.FindName("QueryStoreSlicer");
        bool HasLine() => typeof(TimeRangeSlicerControl).GetField("_overlayData", Private)!.GetValue(strip) is not null;
        QueryStoreRow row = new() { DatabaseName = "db", QueryId = 1, PlanId = 1 };
        void Bind() => Call(tab, "BindQueryStoreRows", new List<QueryStoreRow> { row });

        Bind();
        ((DataGrid)tab.FindName("QueryStoreGrid")).SelectedItem = row;
        Bind();
        Assert.Single(reads);
        tab.IsShown = () => false;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => began.IsCancellationRequested);
        if (stillAnswers)
        {
            reads[0].SetResult(new List<LocalDataService.QueryStoreItemTimelinePoint> { new(Day, 1, 1, 1, 1) });
        }
        else
        {
            reads[0].SetException(new InvalidOperationException("INTERRUPT Error: Interrupted!"));
        }

        await SettleAsync();
        Assert.False(HasLine());

        tab.IsShown = () => true;
        Bind();
        Bind();
        Assert.Equal(2, reads.Count);
        reads[1].SetResult(new List<LocalDataService.QueryStoreItemTimelinePoint> { new(Day, 1, 1, 1, 1) });
        await UntilAsync(HasLine);
        Bind();
        await SettleAsync();
        Assert.Equal(2, reads.Count);
        Assert.True(HasLine());
    });

    /// <summary>#13886: the read of where the stored rows start waits for an archive slot that another read holds. Leaving the tab ends the wait.</summary>
    [Fact]
    public Task AStoredStartReadThatWaitsForAnArchiveSlot_Ends_WhenTheTabIsLeft() => WithTabAsync(async tab =>
    {
        var archive = Directory.CreateDirectory(Path.Combine(_tempDir, "archive")).FullName;
        await File.WriteAllTextAsync(Path.Combine(archive, "20260101_000000_query_store_stats.parquet"), "never read");
        var limiter = new ArchiveReadLimiter(1);
        using var held = await limiter.EnterAsync(CancellationToken.None);
        typeof(ServerTab).GetField("_dataService", Private)!.SetValue(tab, new LocalDataService(_duckDb, limiter));

        var read = (Task<DateTime?>)Call(tab, "ReadStoredStartAsync", QueryWindowRelation.QueryStoreStats, Day, Day.AddDays(7))!;
        await SettleAsync();
        Assert.False(read.IsCompleted);

        tab.IsShown = () => false;
        Call(tab, "OnShownOrHidden");
        await UntilAsync(() => read.IsCompleted);
        Assert.True(read.IsCanceled);
    });

    /// <summary>#13886: a read that has no token of its own, such as a selected row's line, leaves the archive queue when its scope ends.</summary>
    [Fact]
    public async Task AReadOfAStoppedScope_LeavesTheArchiveQueue()
    {
        await _duckDb.InitializeFromTemplateAsync();
        var archive = Directory.CreateDirectory(Path.Combine(_tempDir, "archive")).FullName;
        await File.WriteAllTextAsync(Path.Combine(archive, "20260101_000000_query_store_stats.parquet"), "never read");
        var limiter = new ArchiveReadLimiter(1);
        using var held = await limiter.EnterAsync(CancellationToken.None);
        var service = new LocalDataService(_duckDb, limiter);
        using var scope = new CancellationTokenSource();

        var read = Task.Run(() =>
        {
            ReadScope.Enter(scope.Token);
            return service.GetQueryStoreItemTimelineAsync(1, "db", 1, 1, 24, Day, Day.AddDays(7));
        });
        await Task.Delay(300);
        Assert.False(read.IsCompleted);

        await scope.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read.WaitAsync(TimeSpan.FromSeconds(30)));
    }

    /// <summary>#13886: on screen, the Blocking tab's own read raises the count. A hidden tab does not make that read.</summary>
    [Fact]
    public Task AHiddenServerTabOnBlocking_StillRaisesItsAlertCount() => WithTabAsync(async tab =>
    {
        ((TabControl)tab.FindName("MainTabControl")).SelectedIndex = 8;
        var raised = 0;
        tab.AlertCountsChanged += (_, _, _) => raised++;
        tab.IsShown = () => false;
        await (Task)Call(tab, "RunRefreshPassAsync", RefreshScope.Full, CancellationToken.None)!;
        Assert.Equal(1, raised);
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

    /// <summary>#13905: the Query Store strip has no point for the bucket that starts before its range.</summary>
    [Fact]
    public Task TheQueryStoreStrip_HasNoPointForABucketThatStartsBeforeItsRange() => WithTabAsync(async tab =>
    {
        typeof(ServerTab).GetMethod("SetDrillDownTimeRange", Private)!.Invoke(tab, [Day.AddMinutes(6), Day.AddHours(6)]);
        var (hoursBack, fromDate, toDate) = (ValueTuple<int, DateTime?, DateTime?>)typeof(ServerTab).GetMethod("GetCurrentWindowUtc", Private)!.Invoke(tab, null)!;
        var (from, _) = LocalDataService.GetQueriesTabWindowUtc(hoursBack, fromDate, toDate);
        var firstHour = from.Date.AddHours(from.Hour);
        var server = new ServerConnection { ServerName = "StripGridServer", DisplayName = "StripGridServer" };
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        using (var readLock = _duckDb.AcquireReadLock())
        {
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync();
            for (var hour = 1; hour <= 4; hour++)
            {
                using var command = connection.CreateCommand();
                command.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc, first_execution_time,
     execution_count, avg_cpu_time_us, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, replica_role)
VALUES ($1, $2, $3, 'StripGridServer', 'TestDb', 1, 1, 'Regular', $2, 1, 1000, 2000, $1, $2, 'PRIMARY')";
                command.Parameters.Add(new DuckDBParameter { Value = (long)hour });
                command.Parameters.Add(new DuckDBParameter { Value = firstHour.AddHours(hour) });
                command.Parameters.Add(new DuckDBParameter { Value = serverId });
                await command.ExecuteNonQueryAsync();
            }
        }

        await (Task)typeof(ServerTab).GetMethod("LoadQueryStoreSlicerAsync", Private)!.Invoke(tab, [null, null])!;

        Assert.Equal(new[] { (1, 4) }, ((TimeRangeSlicerControl)tab.FindName("QueryStoreSlicer")).DrawnRuns); // the store holds no run, so the last row ends it
    });

    /// <summary>#14126: a pick stops the read of the range before, whose banner must not come back over a grid that says "Loading...".</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task ABannerOfAStoppedRead_StaysAway(bool stopped) => WithTabAsync(async tab =>
    {
        var banner = (TextBlock)tab.FindName("SchedulerIssuesWindowTruncatedBanner");
        var floor = new TaskCompletionSource<DateTime?>();
        using var pass = new CancellationTokenSource();
        ReadScope.Enter(pass.Token);
        var older = (Task)Call(tab, "RefreshWindowTruncatedBannerAsync", QueryWindowRelation.SystemHealthEvents, banner, Day, Day.AddDays(2),
            null, true, true, null, floor.Task, CancellationToken.None)!;

        if (stopped) await pass.CancelAsync();
        floor.SetResult(Day.AddDays(1));
        await older;

        Assert.Equal(stopped ? Visibility.Collapsed : Visibility.Visible, banner.Visibility);
    });

    /// <summary>#14126: another range takes the banner of a grid with its rows. A chart keeps its lines, so its banner stays.</summary>
    [Theory]
    [InlineData("QueryStatsGrid", "QueryStatsWindowTruncatedBanner", true)]
    [InlineData("SchedulerIssuesGrid", "SchedulerIssuesWindowTruncatedBanner", true)]
    [InlineData("DeadlockGrid", "LockWaitTrendTruncationBanner", false)]
    [InlineData("LatchStatsGrid", "LatchStatsWindowTruncatedBanner", false)]
    public async Task AnotherRange_TakesTheBannerOfTheGrid(string gridName, string bannerName, bool goes) => await WithTabAsync(tab =>
    {
        var show = typeof(ServerTab).GetMethod("ShowPickedChoice", Private)!;
        var grid = (DataGrid)tab.FindName(gridName);
        var banner = (TextBlock)tab.FindName(bannerName);
        for (var node = LogicalTreeHelper.GetParent(grid); node is not null; node = LogicalTreeHelper.GetParent(node))
        {
            if (node is TabItem page) page.IsSelected = true;
        }

        show.Invoke(tab, null);
        grid.ItemsSource = new[] { new object() };
        banner.Visibility = Visibility.Visible;

        show.Invoke(tab, null);
        Assert.Equal(Visibility.Visible, banner.Visibility); // the same range keeps both

        tab.SetTimeRange(TimeRangeSpec.FixedRange(Day, Day.AddDays(1)));
        show.Invoke(tab, null);
        Assert.Equal((true, goes ? Visibility.Collapsed : Visibility.Visible), (EmptyState.IsShowingLoading(grid), banner.Visibility));
        return Task.CompletedTask;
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
                tab.IsShown = () => true; // the tab is in no window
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
