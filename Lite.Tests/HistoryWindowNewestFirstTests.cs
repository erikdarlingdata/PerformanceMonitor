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
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using ScottPlot.WPF;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: Lite's three history grids open newest first with the arrow on Collection Time, and the chart above stays in time order.</summary>
[Collection("application-theme")]
[InMemoryCredentials]
public sealed class HistoryWindowNewestFirstTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 12805;
    private readonly DuckDB.NET.Data.DuckDBConnection _connection;
    private readonly LocalDataService _data;
    private long _nextId = 12805000;

    public HistoryWindowNewestFirstTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _connection = fixture.DuckDb.CreateConnection();
        _data = new LocalDataService(fixture.DuckDb);
    }

    [Fact]
    public void TheHistoryGrids_OpenNewestFirstWithTheArrow_AndTheChartStaysInTimeOrder()
    {
        var recent = DateTime.UtcNow.AddMinutes(-30);
        var older = new DateTime(recent.Year, recent.Month, recent.Day, recent.Hour, recent.Minute, 0, DateTimeKind.Unspecified);
        var newer = older.AddMinutes(10);

        RunThemed(async () =>
        {
            await SeedAsync(older);
            await SeedAsync(newer);

            Func<TimeZoneInfo> zone = () => TimeZoneInfo.Utc;
            foreach (var window in new Window[]
            {
                new QueryStatsHistoryWindow(_data, ServerId, "S", "Db", "0x11", 24, null, null, zone, () => ServerClock.Utc),
                new ProcedureHistoryWindow(_data, ServerId, "S", "Db", "dbo", "usp_Order", 24, null, zone, () => ServerClock.Utc),
                new QueryStoreHistoryWindow(_data, ServerId, "S", "Db", 11, 22, "SELECT 1", 24, null, zone),
            })
            {
                var name = window.GetType().Name;
                var shown = await LoadedTimesAsync(window);
                Assert.True(shown.SequenceEqual([newer, older]), $"{name}: the grid shows {string.Join(", ", shown)}");

                var grid = (DataGrid)window.FindName("HistoryDataGrid");
                var column = grid.Columns.Single(c => c.SortMemberPath == "CollectionTime");
                Assert.True(column.SortDirection == ListSortDirection.Descending, $"{name}: no sort arrow");

                var chart = (WpfPlot)window.FindName("HistoryChart");
                var xs = chart.Plot.GetPlottables<ScottPlot.Plottables.Scatter>().Single().Data.GetScatterPoints().Select(p => p.X).ToList();
                Assert.True(xs.Count >= 2 && xs.SequenceEqual(xs.OrderBy(x => x)), $"{name}: the chart is out of time order");
            }
        });
    }

    [Fact]
    public void TheHistoryWindows_ShowNoRowOutsideTheRangeTheyWereOpenedWith()
    {
        var now = DateTime.UtcNow;
        var inside = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Unspecified).AddHours(-5);
        var (from, to) = (inside.AddMinutes(-30), inside.AddMinutes(30));

        RunThemed(async () =>
        {
            await SeedAsync(inside.AddHours(-1));
            await SeedAsync(inside);
            await SeedAsync(inside.AddHours(1));

            Func<TimeZoneInfo> zone = () => TimeZoneInfo.Utc;
            foreach (var window in new Window[]
            {
                new QueryStatsHistoryWindow(_data, ServerId, "S", "Db", "0x11", 24, null, null, zone, () => ServerClock.Utc, from, to),
                new ProcedureHistoryWindow(_data, ServerId, "S", "Db", "dbo", "usp_Order", 24, null, zone, () => ServerClock.Utc, from, to),
                new QueryStoreHistoryWindow(_data, ServerId, "S", "Db", 11, 22, "SELECT 1", 24, null, zone, from, to),
            })
            {
                Assert.Equal(inside, Assert.Single(await LoadedTimesAsync(window)));
            }
        });
    }

    /// <summary>Loads a history window and gives the collection times its grid shows, from the top.</summary>
    private static async Task<List<DateTime>> LoadedTimesAsync(Window window)
    {
        await (Task)window.GetType().GetMethod("LoadHistoryAsync", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(window, [])!;
        return ((DataGrid)window.FindName("HistoryDataGrid")).Items.Cast<object>()
            .Select(r => (DateTime)r.GetType().GetProperty("CollectionTime")!.GetValue(r)!).ToList();
    }

    private void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitorLite;component/Themes/DarkTheme.xaml") };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await _connection.OpenAsync();
            await body();
        }
        finally
        {
            _connection.Dispose();
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });

    /// <summary>One query, procedure and Query Store interval collected at <paramref name="at"/> (UTC).</summary>
    private async Task SeedAsync(DateTime at)
    {
        var time = $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'";
        string[] statements =
        [
            $@"INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                   last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time, max_dop, query_text)
               VALUES ({++_nextId}, {time}, {ServerId}, 'S', 'Db', '0x11', '0x11', {time}, 10, 100, 200, 1, 'SELECT 1')",
            $@"INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
                   object_type, last_execution_time, delta_execution_count, delta_worker_time, delta_elapsed_time)
               VALUES ({++_nextId}, {time}, {ServerId}, 'S', 'Db', 'dbo', 'usp_Order', 'SQL_STORED_PROCEDURE', {time}, 10, 100, 200)",
            $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
                   execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
                   avg_duration_us, avg_logical_io_reads, avg_logical_io_writes, avg_physical_io_reads, runtime_stats_interval_id, interval_start_time_utc)
               VALUES ({++_nextId}, {time}, {ServerId}, 'S', 'Db', 11, 22, 'Regular', {time}, {time}, 'SELECT 1', '0x0000000000000011',
                   10, 100, 200, 1, 1, 1, {at.Ticks / TimeSpan.TicksPerMinute}, {time})",
        ];

        foreach (var sql in statements)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            await command.ExecuteNonQueryAsync();
        }
    }
}
