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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13667: the Viewer's server tab says that an Azure SQL Database server registered without a database name shows the figures of
/// <c>master</c>, on the tabs that hold them. A server with a database name, and a box server, say nothing.
/// </summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerMasterFiguresNoteLiveTests
{
    [Fact]
    public async Task TheServerTab_ShowsTheLineForAMasterOnly_AndOnlyOnTheTabsWithItsFigures()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live master figures test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        foreach (var (id, edition, database) in new (int, int, string?)[] { (1366701, 5, null), (1366702, 5, "AppDb"), (1366703, 3, null) })
        {
            var name = "master-figures-" + id;
            await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET sql_engine_edition = $2 WHERE server_id = $1", id, edition);
            await viewer.UpsertMonitoredServerAsync(
                new MonitoredServerRow { ServerId = id, Name = name, Host = name + ".example.test", Database = database, Auth = "windows", EncryptMode = "Mandatory" }, ct);
        }

        var servers = await viewer.GetServersAsync(ct);
        Assert.Equal([1366701], servers.Where(s => s.ShowsMasterFigures).Select(s => s.ServerId));

        Dictionary<int, List<string>> shown = [];
        StaTestThread.Run(() =>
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
                foreach (var server in servers)
                {
                    var tab = new ViewerServerTab(viewer, server);
                    var note = (TextBlock)tab.FindName("MasterFiguresNote");
                    var tabs = (TabControl)tab.FindName("InnerTabs");
                    List<string> on = shown[server.ServerId] = [];
                    foreach (var item in tabs.Items.OfType<TabItem>().Reverse())
                    {
                        tabs.SelectedItem = item;
                        if (note.Visibility == Visibility.Visible)
                        {
                            on.Add((string)item.Header);
                        }
                    }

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

        Assert.Equal(["Blocking", "CPU", "Daily Summary", "Latches & Spinlocks", "Memory", "Overview", "Perfmon", "Wait Stats", "tempdb"], shown[1366701].Order(StringComparer.Ordinal));
        Assert.Empty(shown[1366702]);
        Assert.Empty(shown[1366703]);
    }

    [Theory]
    [InlineData(5, null, true)]
    [InlineData(5, "AppDb", false)]
    [InlineData(3, null, false)]
    public void TheConnectionTest_SaysItToo(int edition, string? database, bool expected)
    {
        var text = AddServerDialog.DescribeTestResult(
            new CommandResult(ViewerDataService.StatusSucceeded, "connected", $$"""{"success":true,"engine":"SqlServer","majorVersion":12,"engineEdition":{{edition}}}"""), database);

        Assert.Equal(expected, text.Contains(AzureMasterFigures.Detail, StringComparison.Ordinal));
    }
}
