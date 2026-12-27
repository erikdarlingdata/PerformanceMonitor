/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each live test mints its own database. */
/// <summary>#12805: a PostgreSQL panel says nothing happened only when its collector ran in the window, and the long-query grid shows no second message while the trace is off.</summary>
[Collection("viewer-time-statics")]
public sealed class ViewerPgNotCollectedLiveTests
{
    private const int ServerId = 7;
    private const string ServerName = "pg-notrun";

    private static readonly DarlingServer Server =
        new(ServerId, ServerName, ServerName, true, null, engineKind: MonitoredEngineKind.Postgres, postgresMajorVersion: 17);

    [Fact]
    public async Task PanelsOverARangeWithNoRun_SayNothingWasWatched()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var shown = LoadNotes(scratch.ConnectionString);
            Assert.Contains("nothing was watched", shown.Sessions, StringComparison.Ordinal);
            Assert.Contains("nothing was watched", shown.Xmin, StringComparison.Ordinal);
            Assert.Contains("nothing was watched", shown.Connections, StringComparison.Ordinal);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A panel the engine does not offer gets no rows, so once the Activity tab was read its grid says no "Loading...", picked or not.</summary>
    [Fact]
    public async Task TheActivityTab_OfAnAuroraServer_LeavesNoGridLoadingOnAnUnpickedSubTab()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.AuroraPostgres);

            var aurora = new DarlingServer(ServerId, ServerName, ServerName, true, null, engineKind: MonitoredEngineKind.AuroraPostgres, postgresMajorVersion: 16);
            var picked = -1;
            var loading = true;
            StaTestThread.Run(async () =>
            {
                using var theme = Theme();
                var tab = new ViewerServerTab(new ViewerDataService(scratch.ConnectionString), aurora) { SlowLoadSink = _ => { } };
                var window = new System.Windows.Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    ((System.Windows.Controls.TabControl)tab.FindName("InnerTabs")).SelectedIndex = ViewerServerTab.PgActivityInnerTabIndex;
                    window.UpdateLayout();
                    await tab.RefreshActiveInnerTabAsync();
                    /* The pick above can already have started a pass; the call then only asks that pass for one more. */
                    var inFlight = typeof(ViewerServerTab).GetField("_refreshInFlight", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    while ((bool)inFlight.GetValue(tab)!)
                    {
                        await Task.Delay(20, ct);
                    }

                    picked = tab.PgActivitySubTabs.SelectedIndex;
                    loading = PerformanceMonitor.Ui.EmptyState.IsShowingLoading(tab.PgKernelStatsGrid);
                }
                finally
                {
                    window.Close();
                }
            });

            Assert.Equal(0, picked);
            Assert.False(loading);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public void LongQueryGrid_ShowsNoSecondMessageWhileTheTraceIsOff()
    {
        StaTestThread.Run(async () =>
        {
            using var theme = Theme();
            var tab = new ViewerServerTab(new ViewerDataService("Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5"), Server);
            var apply = typeof(ViewerServerTab).GetMethod("ApplyTraceNoteAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            await (Task)apply.Invoke(tab, new object[] { Task.FromResult(false) })!;
            Assert.Equal(string.Empty, PerformanceMonitor.Ui.EmptyState.GetText(tab.LongQueryCompletionsGrid));
        });
    }

    private static (string Sessions, string Xmin, string Connections) LoadNotes(string connectionString)
    {
        var shown = (Sessions: string.Empty, Xmin: string.Empty, Connections: string.Empty);
        StaTestThread.Run(async () =>
        {
            using var theme = Theme();
            var tab = new ViewerServerTab(new ViewerDataService(connectionString), Server);
            tab.SlowLoadSink = _ => { };
            var window = new System.Windows.Window { Content = tab, Width = 1600, Height = 900 };
            StaTestThread.ShowOffScreen(window);
            try
            {
                await tab.LoadInnerTabAsync(ViewerServerTab.PgVacuumInnerTabIndex, new ViewerLoadTimer(0));
                await tab.LoadInnerTabAsync(ViewerServerTab.PgActivityInnerTabIndex, new ViewerLoadTimer(0));
                shown = (tab.PgSessionStatesNote.Text, tab.PgXminNote.Text, tab.PgConnectionsNote.Text);
            }
            finally
            {
                window.Close();
            }
        });
        return shown;
    }

    private static ThemeScope Theme()
    {
        var app = System.Windows.Application.Current ?? new System.Windows.Application { ShutdownMode = System.Windows.ShutdownMode.OnExplicitShutdown };
        if (app.Resources.Contains("NumericCell"))
        {
            return new ThemeScope(app, null);
        }

        var added = new System.Windows.ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(added);
        return new ThemeScope(app, added);
    }

    private sealed class ThemeScope(System.Windows.Application app, System.Windows.ResourceDictionary? added) : IDisposable
    {
        public void Dispose()
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    }
}
