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

/// <summary>#13846: puts figures of an earlier range on a server tab, makes one store view fail, and reads what the tab shows.</summary>
/* #1776 own-store: ScratchPostgres mints its own database. */
internal static class FailedReadProbe
{
    internal static ViewerDataService FailingStore() =>
        new(FastFailingStore.Endpoint + ";Username=nobody;Database=nothing;Timeout=3;Pooling=false");

    /// <summary>
    /// Loads a tab once with <paramref name="view"/> (a view or a table) missing and once with it back. The <paramref name="failed"/> surfaces lose the earlier range's
    /// figures and say something of their own until the good load, and the <paramref name="drawn"/> ones show what the good load shows.
    /// The names are the XAML names of charts and grids. Use an own server id per caller, and a class in the collection "viewer-time-statics".
    /// </summary>
    internal static async Task OneFailedReadAsync(
        int serverId, string view, int tabIndex, string? strip, int subTab, string failed, string drawn, params string[] collectors)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live failed read test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, serverId, ct, collectors);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var server = (await viewer.GetServersAsync(ct)).Single(s => s.ServerId == serverId);

        RunThemed(async () =>
        {
            var tab = OpenTab(viewer, server, tabIndex, strip, subTab);
            var surfaces = Names(failed).Concat(Names(drawn)).ToList();
            var figures = surfaces.Where(name => tab.FindName(name) is WpfPlot).Select(name => Draw(tab, name)).ToList();
            foreach (var name in surfaces.Where(name => tab.FindName(name) is DataGrid))
            {
                Fill(tab, name);
            }

            await ExecAsync(connection, $"ALTER TABLE {view} RENAME TO {view}_away", ct);
            await tab.LoadInnerTabAsync(tabIndex, new ViewerLoadTimer(0));

            Assert.NotNull(tab.PartialFailureText);
            Assert.All(figures, f => Assert.DoesNotContain(f.Figure, f.Chart.Plot.PlottableList));
            Assert.All(surfaces.Select(tab.FindName).OfType<DataGrid>(), grid => Assert.Empty(grid.Items));
            var afterFailure = surfaces.ToDictionary(name => name, name => Said(tab, name));

            await ExecAsync(connection, $"ALTER TABLE {view}_away RENAME TO {view}", ct);
            await tab.LoadInnerTabAsync(tabIndex, new ViewerLoadTimer(0));

            Assert.Null(tab.PartialFailureText);
            Assert.All(Names(failed), name => Assert.NotEqual(Said(tab, name), afterFailure[name]));
            Assert.All(Names(drawn), name => Assert.Equal(Said(tab, name), afterFailure[name]));
            tab.Dispose();
        });
    }

    /// <summary>The text a chart or grid shows in place of figures.</summary>
    private static string? Said(ViewerServerTab tab, string name) => tab.FindName(name) switch
    {
        WpfPlot chart => Card(chart).IsEmpty ? Card(chart).EmptyText : null,
        DataGrid grid => EmptyState.GetText(grid),
        _ => throw new ArgumentException($"{name} is no chart or grid of the tab.", nameof(name)),
    };

    /// <summary>Registers a server whose collectors ran each minute and found nothing, so a read that answers draws a watched, empty surface.</summary>
    internal static async Task SeedAsync(NpgsqlConnection connection, int id, CancellationToken ct, params string[] collectors)
    {
        await ExecAsync(connection, $"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            VALUES ({id}, 'failed-read', 'failed-read', TRUE, 16, (now() AT TIME ZONE 'UTC') - INTERVAL '30 days', (now() AT TIME ZONE 'UTC') - INTERVAL '30 days');
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT 900000 + row_number() OVER (), {id}, 'failed-read', c, (now() AT TIME ZONE 'UTC') - make_interval(mins => m), 10, 'SUCCESS', 0
            FROM unnest(ARRAY['{string.Join("','", collectors)}']) AS c, generate_series(0, 1500) AS m;
            """, ct);
    }

    internal static ViewerServerTab OpenTab(ViewerDataService store, DarlingServer server, int tabIndex, string? strip, int subTab)
    {
        var tab = new ViewerServerTab(store, server);
        ((TabControl)tab.FindName("InnerTabs")).SelectedIndex = tabIndex;
        if (strip is not null)
        {
            ((TabControl)tab.FindName(strip)).SelectedIndex = subTab;
        }

        return tab;
    }

    internal static string[] Names(string list) => list.Split(',', StringSplitOptions.RemoveEmptyEntries);

    internal static WpfPlot Chart(ViewerServerTab tab, string name) => (WpfPlot)tab.FindName(name);

    internal static ChartPanel Card(WpfPlot chart) => (ChartPanel)chart.Parent;

    /// <summary>Puts a line of an earlier range on the chart.</summary>
    internal static (WpfPlot Chart, ScottPlot.IPlottable Figure) Draw(ViewerServerTab tab, string name)
    {
        var chart = Chart(tab, name);
        return (chart, chart.Plot.Add.Scatter(new double[] { 1, 2 }, new double[] { 5, 6 }));
    }

    /// <summary>Puts a row of an earlier range in the grid, through its filter manager where it has one.</summary>
    internal static (DataGrid Grid, string? OwnText) Fill(ViewerServerTab tab, string name)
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

    internal static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    internal static void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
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
