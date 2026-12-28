/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Darling.Tests;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4284: <c>GetQueryStatsComparisonAsync</c>/<c>GetProcedureStatsComparisonAsync</c>/<c>GetQueryStoreComparisonAsync</c>
/// (<c>Lite/Services/LocalDataService.QueryStats.cs</c> and <c>.QueryStore.cs</c>) compare their bounds straight
/// against UTC <c>collection_time</c>, with no offset conversion of their own. Two callers used to hand them a
/// server-local window instead: a custom range (ServerTab.Comparison.cs's old parameterless
/// <c>GetComparisonRange()</c>, and ServerTab.Refresh.cs's <c>cStart</c>/<c>cEnd</c>) and a slicer drag
/// (ServerTab.Slicers.cs's <c>fromServer</c>/<c>toServer</c>). On a server not on UTC, that shifted the
/// comparison window by the server's offset. Pins <see cref="ServerTab.ShiftComparisonRange"/>'s pure day-shift
/// arithmetic directly, and the call sites by running the grids' own loads on a tab that is never shown.
/// </summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class ComparisonWindowUtcTests : IClassFixture<SharedDuckDbFixture>
{
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 4284000;

    public ComparisonWindowUtcTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    /// <summary>
    /// #4284 ruling item 2/6: the shift is a fixed duration (1 or 7 days), so it commutes with whatever UTC
    /// offset built the "current" window -- a server at UTC+5 and one at UTC-7 both get a baseline that is
    /// exactly their own current window moved back by the same number of days, covering the SAME span
    /// (ruling item 3: after a slicer drag, the baseline is the dragged window shifted back, not the whole
    /// preset range).
    /// </summary>
    [Fact]
    public void ShiftComparisonRange_MatchesGridsUtcWindow_ShiftedByOneOrSevenDays()
    {
        // The same derivation CompareToCombo_SelectionChanged and the ServerTab.Refresh.cs call sites
        // now use for "current": the tab's held UTC pair, handed to LocalDataService.GetQueriesTabWindowUtc as it is (#4766).
        var fromUtc = new DateTime(2026, 3, 10, 9, 0, 0, DateTimeKind.Unspecified);
        var toUtc = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var (currentStartUtc, currentEndUtc) = LocalDataService.GetQueriesTabWindowUtc(24, fromUtc, toUtc);

        var yesterday = ServerTab.ShiftComparisonRange(1, currentStartUtc, currentEndUtc);
        Assert.NotNull(yesterday);
        Assert.Equal(currentStartUtc.AddDays(-1), yesterday!.Value.From);
        Assert.Equal(currentEndUtc.AddDays(-1), yesterday.Value.To);
        Assert.Equal(currentEndUtc - currentStartUtc, yesterday.Value.To - yesterday.Value.From);

        var lastWeek = ServerTab.ShiftComparisonRange(2, currentStartUtc, currentEndUtc);
        Assert.NotNull(lastWeek);
        Assert.Equal(currentStartUtc.AddDays(-7), lastWeek!.Value.From);
        Assert.Equal(currentEndUtc.AddDays(-7), lastWeek.Value.To);

        var sameDayLastWeek = ServerTab.ShiftComparisonRange(3, currentStartUtc, currentEndUtc);
        Assert.Equal(lastWeek, sameDayLastWeek);

        Assert.Null(ServerTab.ShiftComparisonRange(0, currentStartUtc, currentEndUtc));
        Assert.Null(ServerTab.ShiftComparisonRange(-1, currentStartUtc, currentEndUtc));
    }

    /// <summary>A window longer than the shift (seven days compared with Yesterday, thirty days compared with Last
    /// week) ends its baseline where the current window starts, so the two periods never share a sample. A straight
    /// shift overlapped the window by all but one day of it, and the grid compared the window mostly with itself.</summary>
    [Fact]
    public void ShiftComparisonRange_OnAWindowLongerThanTheShift_EndsWhereTheCurrentWindowStarts()
    {
        var endUtc = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);

        var sevenDays = endUtc.AddDays(-7);
        var yesterday = ServerTab.ShiftComparisonRange(1, sevenDays, endUtc);
        Assert.NotNull(yesterday);
        Assert.Equal(sevenDays.AddDays(-1), yesterday!.Value.From);
        Assert.Equal(sevenDays, yesterday.Value.To);

        var thirtyDays = endUtc.AddDays(-30);
        var lastWeek = ServerTab.ShiftComparisonRange(2, thirtyDays, endUtc);
        Assert.NotNull(lastWeek);
        Assert.Equal(thirtyDays.AddDays(-7), lastWeek!.Value.From);
        Assert.Equal(thirtyDays, lastWeek.Value.To);

        /* A window no longer than the shift is still the straight shift. */
        var eightHours = endUtc.AddHours(-8);
        Assert.Equal((eightHours.AddDays(-1), endUtc.AddDays(-1)), ServerTab.ShiftComparisonRange(1, eightHours, endUtc));
    }

    /// <summary>
    /// #4284: the comparison reads compare their bounds with UTC collection_time, so every Queries grid (the refresh pass and the time
    /// strip) hands them the UTC window its own rows were read over, never a server-local one. The tab, never shown, watches a
    /// server 7 hours behind UTC. The only baseline row sits in the UTC window one day back, which a window moved by the offset misses.
    /// </summary>
    [Fact]
    public void TheQueriesGridsComparisons_ReadTheBaselineOverTheUtcWindow()
    {
        var now = DateTime.UtcNow;
        var to = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified).AddHours(-1);
        var from = to.AddHours(-2);

        RunOnTab(async (tab, serverId) =>
        {
            Seed(serverId, from.AddHours(1), executions: 10);
            Seed(serverId, from.AddHours(1).AddDays(-1), executions: 7);

            var subTabs = (TabControl)tab.FindName("QueriesSubTabControl");
            var compare = (ComboBox)tab.FindName("CompareToCombo");

            foreach (var (subTab, grid, rowsGrid, strip) in new[] { (2, "QueryStatsComparisonGrid", "QueryStatsGrid", "QueryStatsSlicer"), (3, "ProcStatsComparisonGrid", "ProcedureStatsGrid", "ProcStatsSlicer"), (4, "QueryStoreComparisonGrid", "QueryStoreGrid", "QueryStoreSlicer") })
            {
                subTabs.SelectedIndex = subTab;
                compare.SelectedIndex = 1; // Yesterday
                var comparison = (DataGrid)tab.FindName(grid);

                comparison.ItemsSource = null;
                await (subTab == 4
                    ? Call(tab, "RefreshQueryStoreByDurationAsync", 24, from, to, CancellationToken.None)
                    : Call(tab, "RefreshQueriesAsync", 24, from, to));
                AssertBaselineRead(comparison, grid + " after a refresh");
                /* #13523: the toolbar still stands on its own preset, so only the range the rows were read with answers here. */
                var rows = (DataGrid)tab.FindName(rowsGrid);
                Assert.Equal((from, to), tab.RowsRangeUtc(rows));

                comparison.ItemsSource = null;
                /* The refresh does not wait for its strip. A strip that draws after a pick and is not narrowed, as here, reads the whole range again. */
                var slicer = (TimeRangeSlicerControl)tab.FindName(strip);
                for (var wait = 0; wait < 300 && !slicer.HasData; wait++)
                {
                    await Task.Delay(50);
                }

                Assert.True(slicer.HasData, strip + " was not filled");
                var handler = subTab == 2 ? "OnQueryStatsSlicerChanged" : subTab == 3 ? "OnProcStatsSlicerChanged" : "OnQueryStoreSlicerChanged";
                typeof(ServerTab).GetMethod(handler, Private)!.Invoke(tab, new object?[] { null, new SlicerRangeEventArgs(from.AddMinutes(30), to) });
                for (var wait = 0; wait < 300 && comparison.ItemsSource is null; wait++)
                {
                    await Task.Delay(50);
                }

                AssertBaselineRead(comparison, grid + " after a time strip pick");
                Assert.Equal((from.AddMinutes(30), to), tab.RowsRangeUtc(rows));
            }
        });
    }

    /// <summary>
    /// #13618: a preset grid and the range its history windows open with share one end. The load waits for the store while a sample is
    /// stored, so a read that ends later than the kept range shows a sample that the history leaves out.
    /// </summary>
    [Theory]
    [InlineData("ProcedureStatsGrid")]
    [InlineData("QueryStoreRegressionsGrid")]
    public void ASampleStoredWhileAPresetLoadWaits_IsInTheGridOnlyWhenTheKeptRangeHoldsIt(string gridName)
    {
        RunOnTab(async (tab, serverId) =>
        {
            var older = DateTime.UtcNow.AddHours(-2);
            Seed(serverId, older.AddDays(-2), executions: 10);
            Seed(serverId, older, executions: 10, cpuUs: 5_000_000);

            ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 3;
            var grid = (DataGrid)tab.FindName(gridName);
            Task LoadAsync() => gridName == "ProcedureStatsGrid"
                ? Call(tab, "RefreshQueriesAsync", 24, null, null)
                : tab.LoadQueryStoreRegressionsAsync(24, null, null);

            var (load, sampleAt) = StoreWhileWaiting(LoadAsync, serverId);
            await load;
            var range = tab.RowsRangeUtc(grid);
            Assert.InRange(older, range.StartUtc, range.EndUtc);
            Assert.Equal(sampleAt <= range.EndUtc ? 15 : 10, ShownExecutions(grid));

            await LoadAsync();
            range = tab.RowsRangeUtc(grid);
            Assert.InRange(sampleAt, range.StartUtc, range.EndUtc);
            Assert.Equal(15, ShownExecutions(grid));
        });
    }

    /// <summary>#13618: a Query Store answer that is shown again keeps the range it was read over. A new sample is read again, over a new range.</summary>
    [Fact]
    public void AKeptQueryStoreAnswer_KeepsTheRangeItWasReadOver()
    {
        RunOnTab(async (tab, serverId) =>
        {
            Seed(serverId, DateTime.UtcNow.AddHours(-2), executions: 10);
            ((TabControl)tab.FindName("QueriesSubTabControl")).SelectedIndex = 4;
            var grid = (DataGrid)tab.FindName("QueryStoreGrid");
            Task LoadAsync() => Call(tab, "RefreshQueryStoreByDurationAsync", 24, null, null, CancellationToken.None);

            await LoadAsync();
            var first = tab.RowsRangeUtc(grid);
            Assert.Single(grid.Items);

            await Task.Delay(20);
            await LoadAsync();
            Assert.Equal(first, tab.RowsRangeUtc(grid));

            var sampleAt = DateTime.UtcNow;
            Seed(serverId, sampleAt, executions: 5);
            await Task.Delay(20);
            await LoadAsync();
            var range = tab.RowsRangeUtc(grid);
            Assert.InRange(sampleAt, range.StartUtc, range.EndUtc);
        });
    }

    private static long ShownExecutions(DataGrid grid) => Assert.Single(grid.Items.Cast<object>()) switch
    {
        ProcedureStatsRow row => row.TotalExecutions,
        QueryStoreRegressionRow row => row.RecentExecCount,
        var other => throw new InvalidOperationException(other.GetType().Name),
    };

    /// <summary>Starts a load while the store is locked, stores a sample of 5 executions later than the load's start, then lets the load read.</summary>
    private (Task Load, DateTime SampleAt) StoreWhileWaiting(Func<Task> load, int serverId)
    {
        using var writeLock = _duckDb.AcquireWriteLock();
        var started = load();
        Assert.False(started.IsCompleted);
        TestWait.Elapse(TimeSpan.FromMilliseconds(20));
        var at = DateTime.UtcNow;
        at = new DateTime(at.Ticks - at.Ticks % TimeSpan.TicksPerMillisecond, at.Kind);
        Seed(serverId, at, executions: 5, cpuUs: 5_000_000);
        return (started, at);
    }

    /// <summary>Runs <paramref name="body"/> with a tab that is never shown, for a server 7 hours behind UTC.</summary>
    private void RunOnTab(Func<ServerTab, int, Task> body)
    {
        var server = new ServerConnection
        {
            Id = Guid.NewGuid().ToString(), ServerName = "comparison-tab-test", DisplayName = "comparison-tab-test", IsEnabled = true,
        };
        var serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));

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
            var tab = new ServerTab(server, _duckDb, new CredentialResolver(new CredentialService(), null), utcOffsetMinutes: -420);
            tab.IsShown = () => true; // the tab is in no window
            try
            {
                typeof(ServerTab).GetField("_suppressRangeRefresh", Private)!.SetValue(tab, true);
                await body(tab, serverId);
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

    private static void AssertBaselineRead(DataGrid grid, string step)
    {
        Assert.True(grid.ItemsSource is not null, $"{step}: the comparison grid was not filled");
        var row = Assert.Single(grid.ItemsSource!.Cast<ComparisonItemBase>());
        Assert.True((10, 7) == (row.ExecutionCount, row.BaselineExecutionCount),
            $"{step}: expected 10 executions against a baseline of 7, got {row.ExecutionCount} against {row.BaselineExecutionCount}");
    }

    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static Task Call(ServerTab tab, string method, params object?[] args) =>
        (Task)typeof(ServerTab).GetMethod(method, Private)!.Invoke(tab, args)!;

    /// <summary>One query, procedure and Query Store interval collected at <paramref name="at"/> (UTC).</summary>
    private void Seed(int serverId, DateTime at, int executions, int cpuUs = 100)
    {
        var time = $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss.fff}'";
        var began = $"TIMESTAMP '{at.AddMinutes(-10):yyyy-MM-dd HH:mm:ss.fff}'";
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in new[]
        {
            $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                   last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', '0x11', '0x11', {time}, {executions}, 100, 200, 1, 'SELECT 1')",
            $@"INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
                   object_type, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', 'dbo', 'usp_Compare', 'SQL_STORED_PROCEDURE', {time}, {executions}, 100, 200)",
            $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
                   execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
                   avg_duration_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
               VALUES ({++_nextId}, {time}, {serverId}, 'S', 'Db', 11, 22, 'Regular', {began}, {time}, 'SELECT 1', '0x0000000000000011',
                   {executions}, {cpuUs}, {cpuUs * 2}, 1, 1, 1, {at.Ticks / TimeSpan.TicksPerHour}, {began}, {time})",
        })
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }
}
