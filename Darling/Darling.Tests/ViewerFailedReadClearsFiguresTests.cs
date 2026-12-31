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
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;
using static Darling.Tests.FailedReadProbe;

namespace Darling.Tests;

/// <summary>#13846: a failed read empties the charts and grids it feeds, so an earlier range's figures never stand under the new range.</summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerFailedReadClearsFiguresTests
{
    private static readonly string[] StatsTexts =
    [
        "BlockingStatsEventCountText", "BlockingStatsTotalDurationText", "BlockingStatsMaxDurationText", "BlockingStatsAvgDurationText",
        "BlockingStatsDeadlockCountText", "BlockingStatsDeadlockVictimsText", "BlockingStatsDeadlockWaitText",
    ];

    [Theory]
    [InlineData(ViewerServerTab.CpuInnerTabIndex, null, 0, "CpuChart,CpuSchedulerChart", "CpuSchedulerGrid")]
    [InlineData(ViewerServerTab.MemoryInnerTabIndex, null, 0, "MemoryChart,MemoryClerksChart,PlanCacheChart", "PlanCacheByTypeGrid,ResourceSemaphoreGrid")]
    [InlineData(ViewerServerTab.ConfigurationInnerTabIndex, null, 0, "", "ServerConfigGrid,TraceFlagsGrid")]
    [InlineData(ViewerServerTab.LatchSpinlockInnerTabIndex, null, 0, "LatchStatsChart,SpinlockStatsChart", "LatchStatsGrid,SpinlockStatsGrid")]
    [InlineData(ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", 0, "LockWaitTrendChart,BlockingTrendChart,DeadlockTrendChart", "")]
    [InlineData(ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", 2, "CurrentWaitsDurationChart,CurrentWaitsBlockedChart", "")]
    [InlineData(ViewerServerTab.SystemEventsInnerTabIndex, "SystemEventsSubTabControl", 0, "BadPagesChart,DumpRequestsChart", "")]
    [InlineData(ViewerServerTab.SystemEventsInnerTabIndex, "SystemEventsSubTabControl", 5, "", "MemoryBrokerGrid")]
    public void AFailedLoad_EmptiesAndMarksThePage_AndACancelledLoadLeavesIt(int tabIndex, string? strip, int subTab, string charts, string grids)
    {
        RunThemed(async () =>
        {
            foreach (var cancelled in new[] { false, true })
            {
                var tab = OpenTab(FailingStore(), new DarlingServer(9411, "first", "first", true, null), tabIndex, strip, subTab);
                var drawn = Names(charts).Select(name => Draw(tab, name)).ToList();
                var filled = Names(grids).Select(name => Fill(tab, name)).ToList();

                using var cancel = new CancellationTokenSource();
                if (cancelled)
                {
                    await cancel.CancelAsync();
                }

                await tab.LoadInnerTabAsync(tabIndex, new ViewerLoadTimer(0), cancel.Token);

                foreach (var (chart, figure) in drawn)
                {
                    Assert.Equal(cancelled, chart.Plot.PlottableList.Contains(figure));
                    Assert.Equal(!cancelled, Card(chart).IsEmpty);
                    Assert.Equal(!cancelled, Card(chart).EmptyText.Length > 0);
                }

                foreach (var (grid, ownText) in filled)
                {
                    Assert.Equal(cancelled ? 1 : 0, grid.Items.Count);
                    Assert.Equal(cancelled, EmptyState.GetText(grid) == ownText);
                }

                tab.Dispose();
            }
        });
    }

    [Fact]
    public void AFailedLoad_LeavesNoOldNumberInTheBlockingStatsStrip()
    {
        RunThemed(async () =>
        {
            var tab = OpenTab(FailingStore(), new DarlingServer(9411, "first", "first", true, null), ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", 1);
            var texts = StatsTexts.Select(name => (TextBlock)tab.FindName(name)).ToList();
            texts.ForEach(text => text.Text = "42");

            await tab.LoadInnerTabAsync(ViewerServerTab.BlockingInnerTabIndex, new ViewerLoadTimer(0));

            Assert.All(texts, text => Assert.DoesNotContain(text.Text, char.IsDigit));
            tab.Dispose();
        });
    }

    [Fact]
    public Task AFailedLockWaitRead_CostsOnlyItsChart() =>
        OneFailedReadAsync(
            1384602, "v_wait_stats", ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", 0,
            failed: "LockWaitTrendChart", drawn: "BlockingTrendChart,DeadlockTrendChart",
            "wait_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks");

    [Fact]
    public async Task OneFailedRead_CostsOnlyItsOwnParts_AndTheNextGoodReadTakesTheMarksAway()
    {
        const int id = 1384601;
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live failed read test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await SeedAsync(connection, id, ct, "wait_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "latch_stats", "spinlock_stats");
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var server = (await viewer.GetServersAsync(ct)).Single(s => s.ServerId == id);

        RunThemed(async () =>
        {
            var tab = OpenTab(viewer, server, ViewerServerTab.BlockingInnerTabIndex, "BlockingSubTabs", 0);
            var (lockWaits, lockWaitFigure) = Draw(tab, "LockWaitTrendChart");
            var (blocking, blockingFigure) = Draw(tab, "BlockingTrendChart");
            var (deadlocks, deadlockFigure) = Draw(tab, "DeadlockTrendChart");
            await ExecAsync(connection, "ALTER VIEW v_deadlocks RENAME TO v_deadlocks_away", ct);

            await tab.LoadInnerTabAsync(ViewerServerTab.BlockingInnerTabIndex, new ViewerLoadTimer(0));

            foreach (var (chart, figure) in new[] { (lockWaits, lockWaitFigure), (blocking, blockingFigure) })
            {
                Assert.False(Card(chart).IsEmpty);
                Assert.NotEmpty(chart.Plot.PlottableList);
                Assert.DoesNotContain(figure, chart.Plot.PlottableList);
            }

            Assert.True(Card(deadlocks).IsEmpty);
            Assert.DoesNotContain(deadlockFigure, deadlocks.Plot.PlottableList);
            Assert.NotNull(tab.PartialFailureText);

            /* The strip: the blocking part is a read zero, the deadlock part is not known. */
            ((TabControl)tab.FindName("BlockingSubTabs")).SelectedIndex = 1;
            var texts = StatsTexts.Select(name => (TextBlock)tab.FindName(name)).ToList();
            texts.ForEach(text => text.Text = "42");
            await tab.LoadInnerTabAsync(ViewerServerTab.BlockingInnerTabIndex, new ViewerLoadTimer(0));
            Assert.Equal("0", texts[0].Text);
            Assert.All(texts.Skip(4), text => Assert.DoesNotContain(text.Text, char.IsDigit));
            Assert.False(Card(Chart(tab, "BlockingDurationChart")).IsEmpty);
            Assert.True(Card(Chart(tab, "DeadlockWaitChart")).IsEmpty);

            ((TabControl)tab.FindName("BlockingSubTabs")).SelectedIndex = 0;
            await ExecAsync(connection, "ALTER VIEW v_deadlocks_away RENAME TO v_deadlocks", ct);
            await tab.LoadInnerTabAsync(ViewerServerTab.BlockingInnerTabIndex, new ViewerLoadTimer(0));
            Assert.All([lockWaits, blocking, deadlocks], chart => Assert.False(Card(chart).IsEmpty));
            Assert.Null(tab.PartialFailureText);

            /* The view feeds the latch chart and the latch grid: both are marked, then have their own texts back. */
            ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.LatchSpinlockInnerTabIndex;
            var (latches, latchFigure) = Draw(tab, "LatchStatsChart");
            var (latchGrid, ownText) = Fill(tab, "LatchStatsGrid");
            await ExecAsync(connection, "ALTER VIEW v_latch_stats RENAME TO v_latch_stats_away", ct);
            await tab.LoadInnerTabAsync(ViewerServerTab.LatchSpinlockInnerTabIndex, new ViewerLoadTimer(0));
            Assert.True(Card(latches).IsEmpty);
            Assert.DoesNotContain(latchFigure, latches.Plot.PlottableList);
            Assert.Empty(latchGrid.Items);
            Assert.NotEqual(ownText, EmptyState.GetText(latchGrid));

            await ExecAsync(connection, "ALTER VIEW v_latch_stats_away RENAME TO v_latch_stats", ct);
            await tab.LoadInnerTabAsync(ViewerServerTab.LatchSpinlockInnerTabIndex, new ViewerLoadTimer(0));
            Assert.False(Card(latches).IsEmpty);
            Assert.Equal(ownText, EmptyState.GetText(latchGrid));
            tab.Dispose();
        });
    }
}
