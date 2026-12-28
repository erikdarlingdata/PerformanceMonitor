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
/// #13806: a failed read on the Blocking tab leaves nothing of the earlier range and says why. The grid and strip reads are answered by hand,
/// and every other read goes to an empty store.
/// </summary>
[Collection("server-time-helper")]
[InMemoryCredentials]
public sealed class FailedReadClearsBlockingTests : IDisposable
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private const string Reason = "disk went away";
    private const string EarlierNote = "a note about an earlier range";
    private static readonly DateTime Day = new(2026, 11, 1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public FailedReadClearsBlockingTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "FailedBlocking_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); }
        catch (IOException) { /* best-effort cleanup */ }
    }

    /// <summary>Blocked Process Reports or Deadlocks: its held reads in the order they began, and what it shows.</summary>
    private sealed class Held
    {
        private readonly ServerTab _tab;
        private readonly bool _deadlocks;
        private readonly Dictionary<string, List<TaskCompletionSource<object>>> _reads = [];

        internal Held(ServerTab tab, bool deadlocks)
        {
            (_tab, _deadlocks) = (tab, deadlocks);
            Find<TabControl>(tab, "MainTabControl").SelectedIndex = 8;
            Find<TabControl>(tab, "BlockingSubTabControl").SelectedIndex = deadlocks ? 3 : 2;
            Grid = Find<DataGrid>(tab, deadlocks ? "DeadlockGrid" : "BlockedProcessReportGrid");
            Strip = Find<TimeRangeSlicerControl>(tab, deadlocks ? "DeadlockSlicer" : "BlockingSlicer");
            Banner = Find<TextBlock>(tab, deadlocks ? "DeadlocksWindowTruncatedBanner" : "BlockedProcessReportsWindowTruncatedBanner");
            Status = Find<TextBlock>(tab, "ConnectionStatusText");
            tab.StripReadsOverride = (what, _) =>
            {
                if (what == "BlockedProcessNote") return Task.FromResult<object>(null!); // no note: the grid keeps its own text
                var read = new TaskCompletionSource<object>();
                Of(what).Add(read);
                return read.Task;
            };
        }

        internal int GridReads => Of(_deadlocks ? "Deadlock" : "BlockedProcess").Count;
        internal DataGrid Grid { get; }
        internal TimeRangeSlicerControl Strip { get; }
        internal TextBlock Banner { get; }
        internal TextBlock Status { get; }
        internal string Text => EmptyState.GetText(Grid) ?? "";
        internal int? Row => Grid.ItemsSource is IEnumerable rows
            ? rows.Cast<object>().Select(r => r is DeadlockProcessDetail d ? d.Spid : ((BlockedProcessReportRow)r).BlockedEcid).Cast<int?>().SingleOrDefault()
            : null;

        private List<TaskCompletionSource<object>> Of(string what) => _reads.TryGetValue(what, out var of) ? of : _reads[what] = [];

        private async Task<TaskCompletionSource<object>> NextAsync(bool strip, int index)
        {
            var reads = Of((_deadlocks ? "Deadlock" : strip ? "Blocking" : "BlockedProcess") + (strip ? "Slicer" : ""));
            await UntilAsync(() => reads.Count > index);
            return reads[index];
        }

        /// <summary>Answers a grid read with one row of that number, or with none.</summary>
        internal async Task GridAsync(int index, int? row) => (await NextAsync(strip: false, index)).SetResult(_deadlocks
            ? row is null ? new List<DeadlockRow>() : [new DeadlockRow { DeadlockTime = Day, DeadlockGraphXml = $"<deadlock><process-list><process id=\"p\" spid=\"{row}\"/></process-list></deadlock>" }]
            : new BlockedProcessReportsRead(row is { } ecid ? [new BlockedProcessReportRow { BlockedEcid = ecid, CollectionTime = Day }] : [], null));

        internal async Task FailGridAsync(int index) => (await NextAsync(strip: false, index)).SetException(new InvalidOperationException(Reason));

        internal async Task StripAsync(int index, DateTime start, int hours = 24) => (await NextAsync(strip: true, index)).SetResult(
            Enumerable.Range(0, hours).Select(hour => new TimeSliceBucket { BucketTime = start.AddHours(hour), Value = 1 }).ToList());

        internal async Task FailStripAsync(int index) => (await NextAsync(strip: true, index)).SetException(new InvalidOperationException(Reason));

        internal Task Load(DateTime start)
        {
            Call(_tab, "SetDrillDownTimeRange", start, start.AddDays(1));
            return (Task)Call(_tab, "RefreshBlockingAsync", 24, start, start.AddDays(1))!;
        }

        internal void Drill(DateTime at) => Call(_tab, _deadlocks ? "OnDeadlockDrillDown" : "OnBlockingDrillDown", at);

        internal void Pick(DateTime start) =>
            Call(_tab, _deadlocks ? "OnDeadlockSlicerChanged" : "OnBlockingSlicerChanged", null, new SlicerRangeEventArgs(start.AddHours(12), start.AddDays(1)));

        /// <summary>One good load of <see cref="Day"/>, with the banner and the note an earlier range can leave behind.</summary>
        internal async Task<string> DrawFirstAsync()
        {
            var first = Load(Day);
            await GridAsync(0, row: 1);
            await StripAsync(0, Day);
            Assert.Null(await FailureOfAsync(first));
            await SettleAsync();
            Assert.Equal(1, Row);
            Assert.True(Strip.HasData);
            var ownText = Text;
            Banner.Visibility = Visibility.Visible;
            EmptyState.SetText(Grid, EarlierNote);
            Status.Text = "Last refresh: 10:00:00";
            return ownText;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task AFailedLoadOrDrill_LeavesNothingOfTheEarlierRange_UntilTheNextGoodRead(bool deadlocks, bool byDrill) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        var ownText = await held.DrawFirstAsync();

        var failed = Task.CompletedTask;
        if (byDrill) held.Drill(Day.AddDays(2));
        else failed = held.Load(Day.AddDays(2));
        await held.FailGridAsync(1);
        await failed;
        await SettleAsync();
        Assert.Null(held.Row);
        Assert.False(held.Strip.HasData);
        Assert.Equal(Visibility.Collapsed, held.Banner.Visibility);
        Assert.Contains(Reason, held.Text, StringComparison.Ordinal);
        Assert.Contains(Reason, held.Strip.EmptyText, StringComparison.Ordinal);
        Assert.Contains(Reason, byDrill ? held.Status.Text : await FailureOfAsync(failed), StringComparison.Ordinal);

        var empty = held.Load(Day.AddDays(3));
        await held.GridAsync(2, row: null);
        await held.StripAsync(1, Day.AddDays(3), hours: 0);
        Assert.Null(await FailureOfAsync(empty));
        await SettleAsync();
        foreach (var text in new[] { held.Text, held.Strip.EmptyText! })
        {
            Assert.DoesNotContain(Reason, text, StringComparison.Ordinal);
            Assert.NotEqual(EarlierNote, text);
        }

        Assert.Equal("Last refresh: 10:00:00", held.Status.Text);
        var good = held.Load(Day.AddDays(4));
        await held.GridAsync(3, row: 4);
        await held.StripAsync(2, Day.AddDays(4));
        Assert.Null(await FailureOfAsync(good));
        await SettleAsync();
        Assert.Equal(4, held.Row);
        Assert.True(held.Strip.HasData);
        Assert.Equal(ownText, held.Text);
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AFailedPick_EmptiesTheGrid_KeepsTheStrip_AndSaysWhy(bool deadlocks) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        var ownText = await held.DrawFirstAsync();
        held.Pick(Day);
        await held.FailGridAsync(1);
        await UntilAsync(() => held.Row is null);
        Assert.True(held.Strip.HasData);
        Assert.Equal(Visibility.Collapsed, held.Banner.Visibility);
        Assert.Contains(Reason, held.Text, StringComparison.Ordinal);
        Assert.Contains(Reason, held.Status.Text, StringComparison.Ordinal);

        held.Pick(Day);
        await held.GridAsync(2, row: 3);
        await UntilAsync(() => held.Row == 3);
        await SettleAsync();
        Assert.Equal(ownText, held.Text);
        Assert.Equal("Last refresh: 10:00:00", held.Status.Text);
    });

    /// <summary>The strip still shows the earlier range while the load of another one reads. A drag on it reads nothing, so nothing of that range is left.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ADragOnTheEarlierStrip_ReadsNothing_AndTheFailedLoadClearsIt(bool deadlocks) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        await held.DrawFirstAsync();
        var load = held.Load(Day.AddDays(2));
        var before = held.GridReads;
        held.Pick(Day);
        Assert.Equal(before, held.GridReads);

        await held.FailGridAsync(1);
        Assert.Contains(Reason, await FailureOfAsync(load), StringComparison.Ordinal);
        await SettleAsync();
        Assert.Null(held.Row);
        Assert.False(held.Strip.HasData);
    });

    /// <summary>The older load ends last: its failure takes nothing from the newer one, and its rows do not end the newer one's failure.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task AnOlderLoadThatEndsLast_ChangesNothing(bool deadlocks, bool newerFails) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        await held.DrawFirstAsync();
        var older = held.Load(Day.AddDays(1));
        var newer = held.Load(Day.AddDays(2));
        if (newerFails)
        {
            await held.FailGridAsync(2);
            await newer;
            await held.GridAsync(1, row: 2);
        }
        else
        {
            await held.GridAsync(2, row: 3);
            await held.StripAsync(1, Day.AddDays(2));
            await newer;
            await held.FailGridAsync(1);
        }

        var said = await FailureOfAsync(older);
        await SettleAsync();
        Assert.Equal(newerFails ? null : 3, held.Row);
        Assert.Equal(!newerFails, held.Strip.HasData);
        Assert.Equal(newerFails, held.Text.Contains(Reason, StringComparison.Ordinal));
        Assert.Equal(newerFails, said is not null);
    });

    /// <summary>The refresh of the same range ends after a pick has drawn, so its failure takes nothing away and is not the tab's.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task ARefreshThatFailsUnderAPicksRows_SaysNothing(bool deadlocks) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        await held.DrawFirstAsync();
        var refresh = held.Load(Day);
        held.Pick(Day);
        await held.GridAsync(2, row: 3);
        await UntilAsync(() => held.Row == 3);
        await held.FailGridAsync(1);
        Assert.Null(await FailureOfAsync(refresh));
        await SettleAsync();
        Assert.Equal(3, held.Row);
        Assert.True(held.Strip.HasData);
        Assert.Equal("Last refresh: 10:00:00", held.Status.Text);
    });

    /// <summary>A pick that ends after another sub-tab was picked leaves that sub-tab's line alone, also when it fails.</summary>
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public Task APickOfAHiddenSubTab_LeavesTheStatusLineAlone(bool deadlocks, bool fails) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        await held.DrawFirstAsync();
        held.Pick(Day);
        Find<TabControl>(tab, "BlockingSubTabControl").SelectedIndex = 1;
        if (!fails) Call(tab, "ShowReadError", "the current waits failed");
        var line = held.Status.Text;
        if (fails) await held.FailGridAsync(1);
        else await held.GridAsync(1, row: 3);
        await UntilAsync(() => fails ? held.Row is null : held.Row == 3);
        await SettleAsync();
        Assert.Equal(line, held.Status.Text);
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task AFailedStrip_KeepsTheRowsOfItsLoad_AndIsReported(bool deadlocks) => WithTabAsync(async tab =>
    {
        var held = new Held(tab, deadlocks);
        await held.DrawFirstAsync();
        var load = held.Load(Day.AddDays(2));
        await held.GridAsync(1, row: 2);
        await held.FailStripAsync(1);
        var failure = await FailureOfAsync(load);
        await SettleAsync();
        Assert.Equal(2, held.Row);
        Assert.False(held.Strip.HasData);
        Assert.Contains(Reason, failure, StringComparison.Ordinal);
        Assert.Contains(Reason, held.Strip.EmptyText, StringComparison.Ordinal);
    });

    /// <summary>The sub-tabs of charts, for a view that is gone and then comes back.</summary>
    [Theory]
    [InlineData(0, "v_deadlocks", "DeadlockTrendChart")]
    [InlineData(1, "v_waiting_tasks", "CurrentWaitsDurationChart")]
    [InlineData(4, "v_deadlocks", "DeadlockWaitChart")]
    public Task AFailedChart_LosesItsSeries_AndIsReported(int subTab, string view, string chartName) => WithTabAsync(async tab =>
    {
        Find<TabControl>(tab, "BlockingSubTabControl").SelectedIndex = subTab;
        var chart = Find<ScottPlot.WPF.WpfPlot>(tab, chartName);
        Task Load() => (Task)Call(tab, "RefreshBlockingAsync", 24, Day, Day.AddDays(1))!;
        Assert.Null(await FailureOfAsync(Load()));
        var earlier = chart.Plot.Add.Scatter(new double[] { 1, 2 }, new double[] { 1, 2 });

        var create = (string)Sql($"SELECT sql FROM duckdb_views() WHERE view_name = '{view}'")!;
        Sql($"DROP VIEW {view}");
        var failure = await FailureOfAsync(Load());
        Assert.NotNull(failure);
        Assert.DoesNotContain(earlier, chart.Plot.GetPlottables());
        var shown = ((ChartPanel)chart.Parent).EmptyText;
        Assert.Contains("failed", shown, StringComparison.Ordinal);

        Sql(create);
        Assert.Null(await FailureOfAsync(Load()));
        Assert.NotEqual(shown, ((ChartPanel)chart.Parent).EmptyText);
    });

    private object? Sql(string text)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = text;
        return command.ExecuteScalar();
    }

    private static T Find<T>(ServerTab tab, string name) where T : class => (T)tab.FindName(name);

    private static object? Call(ServerTab tab, string method, params object?[] args) => typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args);

    private static async Task<string?> FailureOfAsync(Task load)
    {
        await load;
        return load is Task<string?> named ? await named : null;
    }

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

    private async Task WithTabAsync(Func<ServerTab, Task> body)
    {
        await _duckDb.InitializeFromTemplateAsync();
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = "FailedBlocking", DisplayName = "FailedBlocking", IsEnabled = true, CreatedDate = Day };
        StaTestThread.Run(async () =>
        {
            var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
            ResourceDictionary? added = null;
            if (!app.Resources.Contains("NumericCell"))
            {
                added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
                app.Resources.MergedDictionaries.Add(added);
            }

            /* An error that leaves a drill-down is the test's failure, not the end of the test process. */
            var errors = new List<Exception>();
            DispatcherUnhandledExceptionEventHandler onError = (_, e) =>
            {
                errors.Add(e.Exception);
                e.Handled = true;
            };
            Dispatcher.CurrentDispatcher.UnhandledException += onError;
            var clockBefore = ServerTimeHelper.ActiveServerClock;   // the tab sets it
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null));
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
                await body(tab);
                Assert.Empty(errors);
            }
            finally
            {
                tab.StopRefresh();
                Dispatcher.CurrentDispatcher.UnhandledException -= onError;
                ServerTimeHelper.ActiveServerClock = clockBefore;
                if (added is not null)
                {
                    app.Resources.MergedDictionaries.Remove(added);
                }
            }
        });
    }
}
