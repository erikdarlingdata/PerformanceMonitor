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
using PerformanceMonitor.Darling.Viewer;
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
        "MemoryChart,MemoryGrantSizingChart,MemoryGrantActivityChart,ResourceSemaphorePressureGrid,ResourceSemaphoreGrid",
        "MemoryClerksChart,MemoryPressureEventsChart,PlanCacheChart,PlanCacheByTypeGrid")]
    [InlineData(13846109, "v_session_summary_stats", ViewerServerTab.SessionStatsInnerTabIndex, "SessionStatsChart", "SessionsByApplicationGrid")]
    [InlineData(13846110, "v_session_stats", ViewerServerTab.SessionStatsInnerTabIndex, "SessionsByApplicationGrid", "SessionStatsChart")]
    public Task AFailedRead_CostsOnlyItsOwnParts(int serverId, string view, int tabIndex, string failed, string drawn) =>
        OneFailedReadAsync(serverId, view, tabIndex, strip: null, subTab: 0, failed, drawn,
            "cpu_utilization", "cpu_scheduler_stats", "tempdb_stats", "file_io_stats", "memory_stats", "memory_clerks", "memory_grant_stats",
            "memory_pressure_events", "plan_cache_stats", "session_stats", "session_summary_stats");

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
