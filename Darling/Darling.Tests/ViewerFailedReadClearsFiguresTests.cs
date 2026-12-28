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

    private static ViewerDataService FailingStore() =>
        new(FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false");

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

        /* Every collector ran each minute and found nothing, so a read that answers draws a watched, empty chart. */
        await ExecAsync(connection, $"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            VALUES ({id}, 'failed-read', 'failed-read', TRUE, 16, (now() AT TIME ZONE 'UTC') - INTERVAL '30 days', (now() AT TIME ZONE 'UTC') - INTERVAL '30 days');
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT 900000 + row_number() OVER (), {id}, 'failed-read', c, (now() AT TIME ZONE 'UTC') - make_interval(mins => m), 10, 'SUCCESS', 0
            FROM unnest(ARRAY['wait_stats', 'blocked_process_report', 'dmv_blocking_snapshot', 'deadlocks', 'latch_stats', 'spinlock_stats']) AS c, generate_series(0, 1500) AS m;
            """, ct);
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

            /* A page whose loader joins its reads: the whole page is marked, then has its own texts back. */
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

    private static ViewerServerTab OpenTab(ViewerDataService store, DarlingServer server, int tabIndex, string? strip, int subTab)
    {
        var tab = new ViewerServerTab(store, server);
        ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = tabIndex;
        if (strip is not null)
        {
            ((TabControl)tab.FindName(strip)).SelectedIndex = subTab;
        }

        return tab;
    }

    private static string[] Names(string list) => list.Split(',', StringSplitOptions.RemoveEmptyEntries);

    private static WpfPlot Chart(ViewerServerTab tab, string name) => (WpfPlot)tab.FindName(name);

    private static ChartPanel Card(WpfPlot chart) => (ChartPanel)chart.Parent;

    /// <summary>Puts a line of an earlier range on the chart.</summary>
    private static (WpfPlot Chart, ScottPlot.IPlottable Figure) Draw(ViewerServerTab tab, string name)
    {
        var chart = Chart(tab, name);
        return (chart, chart.Plot.Add.Scatter(new double[] { 1, 2 }, new double[] { 5, 6 }));
    }

    /// <summary>Puts a row of an earlier range in the grid, through its filter manager where it has one.</summary>
    private static (DataGrid Grid, string? OwnText) Fill(ViewerServerTab tab, string name)
    {
        var grid = (DataGrid)tab.FindName(name);
        var managers = (IDictionary)typeof(ViewerServerTab).GetField("_filterManagers", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(tab)!;
        if (managers[grid] is { } manager)
        {
            var rowType = manager.GetType().GetGenericArguments()[0];
            var rows = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(rowType))!;
            rows.Add(RuntimeHelpers.GetUninitializedObject(rowType));
            manager.GetType().GetMethod("UpdateData")!.Invoke(manager, [rows]);
        }
        else
        {
            grid.ItemsSource = new[] { new object() };
        }

        Assert.Single(grid.Items);
        return (grid, EmptyState.GetText(grid));
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary[] theme =
        [
            new() { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") },
            new() { Source = ThemeManager.SharedStylesUri },
        ];
        foreach (var dictionary in theme)
        {
            app.Resources.MergedDictionaries.Add(dictionary);
        }

        try
        {
            await body();
        }
        finally
        {
            foreach (var dictionary in theme)
            {
                app.Resources.MergedDictionaries.Remove(dictionary);
            }
        }
    });
}
