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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.FailedReadProbe;

namespace Darling.Tests;

/// <summary>#14216, #14217: an empty panel says why only once that is known, and the Server Actions grid shows its actions.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerEmptyReasonTests
{
    private const string Reason = "Reason 42.";
    private const int ClutterSubTabIndex = 7;

    [Theory]
    [InlineData("none")]
    [InlineData("reason")]
    [InlineData("fails")]
    public void AnEmptyPressureChart_SaysLoading_UntilItsNotesAnswer(string answer) => RunThemed(async () =>
    {
        var asked = Signal<bool>();
        var held = Signal<string?>();
        var tab = OpenMemoryTab(14216001);
        tab.MemoryReadsOverride = MemoryReads(() => [], () =>
        {
            asked.TrySetResult(true);
            return held.Task;
        });
        var chart = Chart(tab, "MemoryPressureEventsChart");

        var load = tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        await asked.Task;
        Assert.Empty(ViewerFailedReadPartsCpuMemoryTests.SentencesOf(chart));
        Assert.False(Card(chart).IsEmpty);
        Assert.True(EmptyState.IsShowingLoading(chart));

        if (answer == "fails")
        {
            held.SetException(new TimeoutException("notes"));
        }
        else
        {
            held.SetResult(answer == "reason" ? Reason : null);
        }

        await load;
        Assert.False(EmptyState.IsShowingLoading(chart));
        Assert.Equal(answer == "reason", Card(chart).IsEmpty);
        if (answer == "reason")
        {
            Assert.Contains("42", Card(chart).EmptyText, StringComparison.Ordinal);
        }
        else
        {
            Assert.Single(ViewerFailedReadPartsCpuMemoryTests.SentencesOf(chart));
        }

        tab.Dispose();
    });

    [Theory]
    [InlineData(null)]
    [InlineData(Reason)]
    public void ARefreshOfAnEmptyPressureChart_KeepsItsWords_UntilItsNotesAnswer(string? first) => RunThemed(async () =>
    {
        var asked = Signal<bool>();
        var held = Signal<string?>();
        var refreshes = false;
        var tab = OpenMemoryTab(14216003);
        tab.MemoryReadsOverride = MemoryReads(() => [], () =>
        {
            if (!refreshes)
            {
                return Task.FromResult(first);
            }

            asked.TrySetResult(true);
            return held.Task;
        });
        var chart = Chart(tab, "MemoryPressureEventsChart");

        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        var words = ViewerFailedReadPartsCpuMemoryTests.SentencesOf(chart);
        Assert.Equal(first is not null, Card(chart).IsEmpty);

        refreshes = true;
        var refresh = tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        await asked.Task;
        Assert.False(EmptyState.IsShowingLoading(chart));
        Assert.Equal(first is not null, Card(chart).IsEmpty);
        Assert.Equal(words, ViewerFailedReadPartsCpuMemoryTests.SentencesOf(chart));

        held.SetResult(first is null ? Reason : null);
        await refresh;
        Assert.Equal(first is null, Card(chart).IsEmpty);
        Assert.False(EmptyState.IsShowingLoading(chart));
        tab.Dispose();
    });

    [Fact]
    public void ALateNoteOfAnOlderLoad_LeavesTheNewerPressureChartAlone() => RunThemed(async () =>
    {
        var asked = Signal<bool>();
        var held = Signal<string?>();
        var rows = new List<MemoryPressureEventRow>();
        var tab = OpenMemoryTab(14216002);
        tab.MemoryReadsOverride = MemoryReads(() => rows, () =>
        {
            asked.TrySetResult(true);
            return held.Task;
        });
        var chart = Chart(tab, "MemoryPressureEventsChart");

        var older = tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        await asked.Task;
        Assert.True(EmptyState.IsShowingLoading(chart));

        rows = [new(DateTime.UtcNow.AddHours(-1), "RESOURCE_MEMPHYSICAL_LOW", 3, 3)];
        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        held.SetResult(Reason);
        await older;

        Assert.False(EmptyState.IsShowingLoading(chart));
        Assert.False(Card(chart).IsEmpty);
        Assert.Empty(ViewerFailedReadPartsCpuMemoryTests.SentencesOf(chart));
        Assert.NotEmpty(chart.Plot.PlottableList.OfType<ScottPlot.Plottables.BarPlot>());
        tab.Dispose();
    });

    [Fact]
    public void AnEmptyClutterGrid_ShowsItsReason_AndAsksForNoSelection() => RunThemed(async () =>
    {
        var rows = new List<ViewerDataService.QueryStoreClutterRow>();
        var tab = OpenTab(FailingStore(), new DarlingServer(14217001, "clutter", "clutter", true, null), ViewerServerTab.QueriesInnerTabIndex, "QueriesSubTabControl", ClutterSubTabIndex);
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ClutterDataStart = (_, _) => Task.FromResult<DateTime?>(null),
            Clutter = (_, _) => Task.FromResult(new ViewerDataService.QueryStoreClutterResult(rows, new ViewerDataService.QueryStoreOverheadSummary())),
            ClutterEmptyReason = () => Task.FromResult<(string?, string?)>((Reason, null)),
        };
        var note = (TextBlock)tab.FindName("QueryStoreClutterServerNote");
        var recommendation = (TextBlock)tab.FindName("QueryStoreClutterRecommendation");

        await tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));
        Assert.Equal(Visibility.Visible, note.Visibility);
        Assert.Contains("42", note.Text, StringComparison.Ordinal);
        Assert.Empty(recommendation.Text);

        rows = [new()];
        await tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));
        Assert.Equal(Visibility.Collapsed, note.Visibility);
        Assert.NotEmpty(recommendation.Text);
        tab.Dispose();
    });

    [Fact]
    public void ARefreshOfAnEmptyClutterGrid_KeepsItsReason_AndItsLateAnswerLeavesNewerRowsAlone() => RunThemed(async () =>
    {
        var asked = Signal<bool>();
        var held = Signal<(string?, string?)>();
        var refreshes = false;
        var rows = new List<ViewerDataService.QueryStoreClutterRow>();
        var tab = OpenTab(FailingStore(), new DarlingServer(14217002, "clutter", "clutter", true, null), ViewerServerTab.QueriesInnerTabIndex, "QueriesSubTabControl", ClutterSubTabIndex);
        tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
        {
            ClutterDataStart = (_, _) => Task.FromResult<DateTime?>(null),
            Clutter = (_, _) => Task.FromResult(new ViewerDataService.QueryStoreClutterResult(rows, new ViewerDataService.QueryStoreOverheadSummary())),
            ClutterEmptyReason = () =>
            {
                if (!refreshes)
                {
                    return Task.FromResult<(string?, string?)>((Reason, null));
                }

                asked.TrySetResult(true);
                return held.Task;
            },
        };
        var note = (TextBlock)tab.FindName("QueryStoreClutterServerNote");
        await tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));

        refreshes = true;
        var older = tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));
        await asked.Task;
        Assert.Equal(Visibility.Visible, note.Visibility);

        rows = [new()];
        await tab.LoadInnerTabAsync(ViewerServerTab.QueriesInnerTabIndex, new ViewerLoadTimer(0));
        held.SetResult((Reason, null));
        await older;
        Assert.Equal(Visibility.Collapsed, note.Visibility);
        tab.Dispose();
    });

    [Fact]
    public void ServerActions_InANarrowWindow_KeepTheActionReadable() => RunThemed(() =>
    {
        var tab = new ServerActionsTab();
        var grid = (DataGrid)tab.FindName("ServersGrid");
        var state = new ServerActionSwitchState("kill_session", Valid: false, Enabled: true, "tester", DateTime.UtcNow);
        /* The tab takes its grid style from the window it is in. */
        var window = new Window { Width = 900, Height = 600 };
        window.Resources.MergedDictionaries.Add(new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/ViewerDarkTheme.xaml") });
        window.Content = tab;
        grid.ItemsSource = new List<ServerActionViewRow> { new(new ServerActionSwitchRow(1, "server", "sqlserver", [state]), state) };
        try
        {
            StaTestThread.Settle(window);
            var action = grid.Columns.Single(c => Equals(c.Header, "Action"));
            Assert.True(action.ActualWidth >= 220, $"The Action column is {action.ActualWidth} wide.");
        }
        finally
        {
            window.Close();
        }

        return Task.CompletedTask;
    });

    private static TaskCompletionSource<T> Signal<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ViewerServerTab OpenMemoryTab(int serverId) =>
        OpenTab(FailingStore(), new DarlingServer(serverId, "empty-reason", "empty-reason", true, null), ViewerServerTab.MemoryInnerTabIndex, strip: null, subTab: 0);

    /// <summary>Memory reads without rows, but for the pressure events, on a server with no engine gap.</summary>
    private static ViewerServerTab.MemoryTabReads MemoryReads(Func<List<MemoryPressureEventRow>> pressure, Func<Task<string?>> watched) => new(
        () => Task.FromResult<MemoryStatsRow?>(null),
        (_, _) => Task.FromResult(new List<MemoryTrendPoint>()),
        (_, _) => Task.FromResult(new List<MemoryGrantTrendPoint>()),
        (_, _) => Task.FromResult(new List<string>()),
        (_, _) => Task.FromResult(new List<MemoryGrantChartPoint>()),
        (_, _) => Task.FromResult((DateTime?)null),
        (_, _) => Task.FromResult(pressure()),
        (_, _, _) => Task.FromResult(new Dictionary<string, List<MemoryClerkTrendPoint>>()),
        (_, _) => Task.FromResult(new List<PlanCacheTrendPoint>()),
        (_, _) => Task.FromResult(new List<PlanCacheGroupRow>()),
        (_, _) => Task.FromResult(new PlanCacheSummary(0, 0, null)),
        (_, _) => Task.FromResult(new List<MemoryGrantWindowRow>()),
        (_, _) => Task.FromResult(new List<ResourceSemaphoreRow>()),
        (_, _) => Task.FromResult(("", Visibility.Collapsed)),
        (_, _) => watched());
}
