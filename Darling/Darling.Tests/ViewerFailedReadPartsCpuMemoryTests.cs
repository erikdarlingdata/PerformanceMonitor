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
using System.Windows.Media;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;
using static Darling.Tests.FailedReadProbe;

namespace Darling.Tests;

/// <summary>#13846: on the CPU, tempdb, Memory and Session Stats tabs a failed read costs only the parts it feeds.</summary>
/* #1776 own-store: ScratchPostgres mints its own database. */
[Collection("viewer-time-statics")]
public sealed class ViewerFailedReadPartsCpuMemoryTests
{
    private const string MemoryTexts =
        "PhysicalMemoryText,TotalServerMemoryText,BufferPoolText,PlanCacheText,MemoryCollectedText,MemoryClerksTotalText,MemoryClerksTopText,"
        + "PlanCacheTotalPlansText,PlanCacheOldestPlanText,PlanCacheCompiledSingleUseText,PlanCacheCollectedText,ResourceSemaphoreCollectedText";

    private const string SessionTexts =
        "SessionStatsTopAppText,SessionStatsTopHostText,SessionStatsDatabasesText,SessionStatsCollectedText,SessionsByApplicationCollectedText";

    [Theory]
    [InlineData(13846102, "v_cpu_scheduler_stats", ViewerServerTab.CpuInnerTabIndex, "CpuSchedulerChart,CpuSchedulerGrid", "CpuChart")]
    [InlineData(13846103, "v_tempdb_stats", ViewerServerTab.TempDbInnerTabIndex, "TempDbChart,TempDbSizeChart", "TempDbFileIoChart")]
    [InlineData(13846104, "v_file_io_stats", ViewerServerTab.TempDbInnerTabIndex, "TempDbFileIoChart", "TempDbChart,TempDbSizeChart")]
    [InlineData(13846105, "v_memory_stats", ViewerServerTab.MemoryInnerTabIndex, "MemoryChart",
        "MemoryClerksChart,MemoryGrantSizingChart,MemoryGrantActivityChart,MemoryPressureEventsChart,PlanCacheChart,PlanCacheByTypeGrid,ResourceSemaphorePressureGrid,ResourceSemaphoreGrid")]
    [InlineData(13846106, "v_memory_clerks", ViewerServerTab.MemoryInnerTabIndex, "MemoryClerksChart",
        "MemoryChart,MemoryGrantSizingChart,MemoryPressureEventsChart,PlanCacheChart,PlanCacheByTypeGrid,ResourceSemaphoreGrid")]
    [InlineData(13846107, "v_plan_cache_stats", ViewerServerTab.MemoryInnerTabIndex, "PlanCacheChart,PlanCacheByTypeGrid",
        "MemoryChart,MemoryClerksChart,MemoryGrantSizingChart,ResourceSemaphorePressureGrid,ResourceSemaphoreGrid")]
    [InlineData(13846108, "v_memory_grant_stats", ViewerServerTab.MemoryInnerTabIndex,
        "MemoryGrantSizingChart,MemoryGrantActivityChart,ResourceSemaphorePressureGrid,ResourceSemaphoreGrid",
        "MemoryChart,MemoryClerksChart,MemoryPressureEventsChart,PlanCacheChart,PlanCacheByTypeGrid")]
    [InlineData(13846109, "v_session_summary_stats", ViewerServerTab.SessionStatsInnerTabIndex, "SessionStatsChart", "SessionsByApplicationGrid")]
    [InlineData(13846110, "v_session_stats", ViewerServerTab.SessionStatsInnerTabIndex, "SessionsByApplicationGrid", "SessionStatsChart")]
    public Task AFailedRead_CostsOnlyItsOwnParts(int serverId, string view, int tabIndex, string failed, string drawn) =>
        OneFailedReadAsync(serverId, view, tabIndex, strip: null, subTab: 0, failed, drawn,
            "cpu_utilization", "cpu_scheduler_stats", "tempdb_stats", "file_io_stats", "memory_stats", "memory_clerks", "memory_grant_stats",
            "memory_pressure_events", "plan_cache_stats", "session_stats", "session_summary_stats");

    [Theory]
    [InlineData(true, 1)]
    [InlineData(false, 4)]
    public void TheMemoryChart_DrawsTheTrendThatAnswered_AndItsCardNamesTheOther(bool memoryFails, int lines) => RunThemed(async () =>
    {
        var fails = true;
        var time = DateTime.UtcNow.AddHours(-1);
        var tab = OpenTab(FailingStore(), new DarlingServer(13846121, "failed-read", "failed-read", true, null), ViewerServerTab.MemoryInnerTabIndex, strip: null, subTab: 0);
        tab.MemoryReadsOverride = new ViewerServerTab.MemoryTabReads(
            () => Task.FromResult<MemoryStatsRow?>(null),
            (_, _) => fails && memoryFails
                ? Task.FromException<List<MemoryTrendPoint>>(new TimeoutException("memory"))
                : Task.FromResult(new List<MemoryTrendPoint> { new(time, 4096, 8192, 2048, 512), new(time.AddMinutes(1), 4096, 8192, 2048, 512) }),
            (_, _) => fails && !memoryFails
                ? Task.FromException<List<MemoryGrantTrendPoint>>(new TimeoutException("grants"))
                : Task.FromResult(new List<MemoryGrantTrendPoint> { new(time, 100), new(time.AddMinutes(1), 200) }),
            (_, _) => Task.FromResult(new List<string>()),
            (_, _) => Task.FromResult(new List<MemoryGrantChartPoint>()),
            (_, _) => Task.FromResult((DateTime?)null),
            (_, _) => Task.FromResult(new List<MemoryPressureEventRow>()),
            (_, _, _) => Task.FromResult(new Dictionary<string, List<MemoryClerkTrendPoint>>()),
            (_, _) => Task.FromResult(new List<PlanCacheTrendPoint>()),
            (_, _) => Task.FromResult(new List<PlanCacheGroupRow>()),
            (_, _) => Task.FromResult(new PlanCacheSummary(0, 0, null)),
            (_, _) => Task.FromResult(new List<MemoryGrantWindowRow>()),
            (_, _) => Task.FromResult(new List<ResourceSemaphoreRow>()));
        var chart = Chart(tab, "MemoryChart");
        int Lines() => chart.Plot.PlottableList.OfType<ScottPlot.Plottables.Scatter>().Count();

        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        Assert.Equal(lines, Lines());
        Assert.False(Card(chart).IsEmpty);
        Assert.NotEmpty(Card(chart).Subtitle);
        Assert.NotNull(tab.PartialFailureText);

        fails = false;
        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        Assert.Equal(5, Lines());
        Assert.Empty(Card(chart).Subtitle);
        tab.Dispose();
    });

    [Fact]
    public void AGridThatFailedOnce_HasNoTextOverItsRows_AfterTheNextGoodRead() => RunThemed(async () =>
    {
        var fails = true;
        var time = DateTime.UtcNow.AddHours(-1);
        Task<List<T>> Read<T>(T row) => fails ? Task.FromException<List<T>>(new TimeoutException("read")) : Task.FromResult(new List<T> { row });
        var tab = OpenTab(FailingStore(), new DarlingServer(13846122, "failed-read", "failed-read", true, null), ViewerServerTab.MemoryInnerTabIndex, strip: null, subTab: 0);
        tab.MemoryReadsOverride = new ViewerServerTab.MemoryTabReads(
            () => Task.FromResult<MemoryStatsRow?>(null),
            (_, _) => Task.FromResult(new List<MemoryTrendPoint>()),
            (_, _) => Task.FromResult(new List<MemoryGrantTrendPoint>()),
            (_, _) => Task.FromResult(new List<string>()),
            (_, _) => Task.FromResult(new List<MemoryGrantChartPoint>()),
            (_, _) => Task.FromResult((DateTime?)null),
            (_, _) => Task.FromResult(new List<MemoryPressureEventRow>()),
            (_, _, _) => Task.FromResult(new Dictionary<string, List<MemoryClerkTrendPoint>>()),
            (_, _) => Task.FromResult(new List<PlanCacheTrendPoint>()),
            (_, _) => Read(new PlanCacheGroupRow(time, "Compiled Plan", "Adhoc", 1, 1, 1, 1, 0, 0, 1m)),
            (_, _) => Task.FromResult(new PlanCacheSummary(0, 0, null)),
            (_, _) => Read(new MemoryGrantWindowRow(0, 2, 1, time, time, 0, time, 1, 1, 0, 0, time)),
            (_, _) => Read(new ResourceSemaphoreRow(time, 0, 2, 1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 60)));
        var grids = new[] { "PlanCacheByTypeGrid", "ResourceSemaphorePressureGrid", "ResourceSemaphoreGrid" }.Select(name => (DataGrid)tab.FindName(name)).ToList();
        static Visibility TextOver(DataGrid grid) =>
            ((Grid)grid.Parent).Children.OfType<TextBlock>().Single(t => t.Name.EndsWith("_" + grid.Name, StringComparison.Ordinal)).Visibility;

        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        Assert.All(grids, grid => Assert.Equal(Visibility.Visible, TextOver(grid)));

        fails = false;
        await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
        Assert.All(grids, grid => Assert.Single(grid.Items));
        Assert.All(grids, grid => Assert.Equal(Visibility.Collapsed, TextOver(grid)));
        tab.Dispose();
    });

    /// <summary>#14206: the pressure card says one sentence at a time. An Azure SQL Database has no such events, which its note says beside the card.</summary>
    [Fact]
    public void TheMemoryPressureCard_ShowsOneSentence_InEachState() => RunThemed(async () =>
    {
        var time = DateTime.UtcNow.AddHours(-1);
        var pressure = Task.FromResult(new List<MemoryPressureEventRow>());
        var tab = OpenTab(FailingStore(), new DarlingServer(14206001, "one-sentence", "one-sentence", true, 12, engineEdition: 5), ViewerServerTab.MemoryInnerTabIndex, strip: null, subTab: 0);
        tab.MemoryReadsOverride = new ViewerServerTab.MemoryTabReads(
            () => Task.FromResult<MemoryStatsRow?>(null),
            (_, _) => Task.FromResult(new List<MemoryTrendPoint>()),
            (_, _) => Task.FromResult(new List<MemoryGrantTrendPoint>()),
            (_, _) => Task.FromResult(new List<string>()),
            (_, _) => Task.FromResult(new List<MemoryGrantChartPoint>()),
            (_, _) => Task.FromResult((DateTime?)null),
            (_, _) => pressure,
            (_, _, _) => Task.FromResult(new Dictionary<string, List<MemoryClerkTrendPoint>>()),
            (_, _) => Task.FromResult(new List<PlanCacheTrendPoint>()),
            (_, _) => Task.FromResult(new List<PlanCacheGroupRow>()),
            (_, _) => Task.FromResult(new PlanCacheSummary(0, 0, null)),
            (_, _) => Task.FromResult(new List<MemoryGrantWindowRow>()),
            (_, _) => Task.FromResult(new List<ResourceSemaphoreRow>()));
        var chart = Chart(tab, "MemoryPressureEventsChart");
        var note = (TextBlock)tab.FindName("MemoryPressureEventsNoDataMessage");
        async Task<List<string>> SaidAsync(Task<List<MemoryPressureEventRow>> read)
        {
            pressure = read;
            await tab.LoadInnerTabAsync(ViewerServerTab.MemoryInnerTabIndex, new ViewerLoadTimer(0));
            return SentencesOf(chart);
        }

        var none = Task.FromResult(new List<MemoryPressureEventRow>());
        var gap = Assert.Single(await SaidAsync(none));
        Assert.Equal(note.Text, gap);

        /* A message that is visible without a text hides nothing. */
        note.Text = "";
        Assert.Equal([MemoryPressureBars.EmptyText(0)], SentencesOf(chart));

        var failed = Assert.Single(await SaidAsync(Task.FromException<List<MemoryPressureEventRow>>(new TimeoutException("pressure"))));
        Assert.NotEqual(gap, failed);
        Assert.NotEqual(MemoryPressureBars.EmptyText(0), failed);

        Assert.Equal([gap], await SaidAsync(none));
        Assert.Empty(await SaidAsync(Task.FromResult(new List<MemoryPressureEventRow> { new(time, "RESOURCE_MEMPHYSICAL_LOW", 3, 3) })));
        Assert.NotEqual(gap, Assert.Single(await SaidAsync(Task.FromResult(new List<MemoryPressureEventRow> { new(time, "RESOURCE_MEM_STEADY", 1, 1) }))));
        Assert.Equal([gap], await SaidAsync(none));
        tab.Dispose();
    });

    /// <summary>The sentences on screen in the card's cell: the chart's own text, the card's, and the page's message. Hidden parents hide theirs.</summary>
    internal static List<string> SentencesOf(WpfPlot chart)
    {
        var found = new List<string>();
        Walk((Grid)((ChartPanel)chart.Parent).Parent);
        return found;

        void Walk(DependencyObject at)
        {
            if (at is UIElement { Visibility: not Visibility.Visible })
            {
                return;
            }

            if (at is TextBlock text && !string.IsNullOrWhiteSpace(text.Text)
                && (text.Name == "PART_Empty" || text.Name.StartsWith(EmptyState.ElementName, StringComparison.Ordinal) || text.Name.EndsWith("Message", StringComparison.Ordinal)))
            {
                found.Add(text.Text);
            }

            for (var i = 0; i < VisualTreeHelper.GetChildrenCount(at); i++)
            {
                Walk(VisualTreeHelper.GetChild(at, i));
            }
        }
    }

    [Theory]
    [InlineData(ViewerServerTab.CpuInnerTabIndex, "", "CpuChart")]
    [InlineData(ViewerServerTab.CpuInnerTabIndex, "", "CpuSchedulerChart")]
    [InlineData(ViewerServerTab.MemoryInnerTabIndex, MemoryTexts, null)]
    [InlineData(ViewerServerTab.SessionStatsInnerTabIndex, SessionTexts, null)]
    public void AFailedRead_LeavesNoFigureInItsTexts_AndHidesNoGridThatAnswered(int tabIndex, string textNames, string? failedCpuChart)
    {
        RunThemed(async () =>
        {
            var tab = OpenTab(FailingStore(), new DarlingServer(13846120, "failed-read", "failed-read", true, null), tabIndex, strip: null, subTab: 0);
            tab.CpuReadsOverride = new ViewerServerTab.CpuTabReads(
                (_, _) => failedCpuChart == "CpuChart"
                    ? Task.FromException<List<CpuUtilizationSample>>(new TimeoutException("utilization"))
                    : Task.FromResult(new List<CpuUtilizationSample>()),
                (_, _) => failedCpuChart == "CpuSchedulerChart"
                    ? Task.FromException<List<CpuSchedulerTrendPoint>>(new TimeoutException("trend"))
                    : Task.FromResult(new List<CpuSchedulerTrendPoint>()),
                (_, _) => Task.FromResult<CpuSchedulerSnapshot?>(new CpuSchedulerSnapshot(
                    DateTime.UtcNow, 512, 8, 8, 1, 0, 40, 1m, 2, 0, 0, 0, 1, 2, 50m, false, false, false, false,
                    1024, 512, null, false, 1, 1, 0, false)));
            var texts = Names(textNames).Select(name => (TextBlock)tab.FindName(name)).ToList();
            texts.ForEach(text => text.Text = "42");

            await tab.LoadInnerTabAsync(tabIndex, new ViewerLoadTimer(0));

            Assert.All(texts, text => Assert.DoesNotContain(text.Text, char.IsDigit));
            if (failedCpuChart is not null)
            {
                var grid = (DataGrid)tab.FindName("CpuSchedulerGrid");
                Assert.NotEmpty(grid.Items);
                Assert.Equal(Visibility.Visible, grid.Visibility);
                Assert.True(Card(Chart(tab, failedCpuChart)).IsEmpty);
                Assert.NotNull(tab.PartialFailureText);
            }

            tab.Dispose();
        });
    }
}
