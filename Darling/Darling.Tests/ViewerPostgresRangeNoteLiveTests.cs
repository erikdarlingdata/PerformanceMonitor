/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12943: the Vacuum tab's own load, for a range the store holds nothing of, gives no all-clear under any of the three
/// grids that have one.
/// </summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresRangeNoteLiveTests
{
    private const int ServerId = -1294301;
    private const string ServerName = "pg-viewer-range-note";

    [Fact]
    public async Task ARangeTheStoreDoesNotHold_GetsNoAllClear()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer range note test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeDir = Directory.CreateTempSubdirectory("darling-range-note-").FullName;
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            /* A three-day range that ended long before the server was added. */
            var end = DateTime.UtcNow.AddDays(-100);
            var start = end.AddDays(-3);
            var server = new DarlingServer(ServerId, ServerName, ServerName, true, null, engineKind: MonitoredEngineKind.Postgres);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var store = new ViewerServerStore(Path.Combine(storeDir, "servers.json"));

            StaTestThread.Run(async () =>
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
                    var tab = new ViewerServerTab(viewer, server, serverStore: store);
                    try
                    {
                        await (Task)typeof(ViewerServerTab)
                            .GetMethod("LoadPgVacuumMainAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
                            .Invoke(tab, [start, end, null])!;

                        string Note(string name) => ((TextBlock)tab.FindName(name)).Text;
                        Assert.False(Note("PgSessionStatesNote").StartsWith("No session held", StringComparison.Ordinal), Note("PgSessionStatesNote"));
                        Assert.False(Note("PgXminNote").StartsWith("Nothing held", StringComparison.Ordinal), Note("PgXminNote"));
                        Assert.False(Note("PgAutovacuumNote").StartsWith("No table reported", StringComparison.Ordinal), Note("PgAutovacuumNote"));
                    }
                    finally
                    {
                        tab.Dispose();
                    }
                }
                finally
                {
                    foreach (var dictionary in theme)
                    {
                        app.Resources.MergedDictionaries.Remove(dictionary);
                    }
                }
            });
            bodySucceeded = true;
        }
        finally
        {
            Directory.Delete(storeDir, recursive: true);
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
