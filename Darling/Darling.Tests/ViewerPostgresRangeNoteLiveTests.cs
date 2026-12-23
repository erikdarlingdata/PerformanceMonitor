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
using System.Threading;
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
/// #12943: the PostgreSQL tabs' own loads. A range the store holds nothing of gets no all-clear, and a range whose collector
/// ran and found nothing keeps its healthy note.
/// </summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresRangeNoteLiveTests
{
    private const int ServerId = -1294301;
    private const string ServerName = "pg-viewer-range-note";

    [Fact]
    public Task ARangeTheStoreDoesNotHold_GetsNoAllClear()
    {
        /* A three-day range that ended long before the server was added. */
        var end = DateTime.UtcNow.AddDays(-100);
        return LoadAsync("LoadPgVacuumMainAsync", end.AddDays(-3), end, static (_, _) => Task.CompletedTask, note =>
        {
            Assert.False(note("PgSessionStatesNote").StartsWith("No session held", StringComparison.Ordinal), note("PgSessionStatesNote"));
            Assert.False(note("PgXminNote").StartsWith("Nothing held", StringComparison.Ordinal), note("PgXminNote"));
            Assert.False(note("PgAutovacuumNote").StartsWith("No table reported", StringComparison.Ordinal), note("PgAutovacuumNote"));
        });
    }

    /// <summary>The slots collector's name differs from its table's, so the probe is asked by name and the short range by table.</summary>
    [Theory]
    [InlineData(24)]
    [InlineData(1)]
    public Task AServerWithoutSlots_WhoseCollectorRan_KeepsTheHealthyNote(int hours)
    {
        var end = DateTime.UtcNow;
        return LoadAsync("LoadPgSlotsAsync", end.AddHours(-hours), end,
            async (connection, ct) =>
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                    ServerId, DarlingMcpTestData.Naive(end.AddDays(-3)));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, 'pg_replication_slots', t, 12, 'SUCCESS', 0
FROM generate_series($3::timestamp, $4::timestamp, interval '5 minutes') AS t",
                    ServerId, ServerName, DarlingMcpTestData.Naive(end.AddDays(-2)), DarlingMcpTestData.Naive(end));
            },
            note => Assert.StartsWith("This server has no replication slots.", note("PgReplicationNote"), StringComparison.Ordinal));
    }

    private static async Task LoadAsync(
        string load, DateTime start, DateTime end, Func<NpgsqlConnection, CancellationToken, Task> seed, Action<Func<string, string>> check)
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

            await seed(connection, ct);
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
                            .GetMethod(load, BindingFlags.Instance | BindingFlags.NonPublic)!
                            .Invoke(tab, [start, end, null])!;

                        check(name => ((TextBlock)tab.FindName(name)).Text);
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
