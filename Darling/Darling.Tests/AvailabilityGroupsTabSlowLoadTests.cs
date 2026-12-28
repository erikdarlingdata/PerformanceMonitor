/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches another test's rows. */

/// <summary>
/// #13926: the Availability Groups tab's slow-load line. The shell loads the hidden tab once at startup, so the reader's first open
/// usually reads unchanged rows: that load has to write the line too, and the startup load must leave the first-open clock alone.
/// </summary>
[Collection("viewer-time-statics")]
public sealed class AvailabilityGroupsTabSlowLoadTests
{
    private const string GroupsRead = "availability groups read ";
    private const string LinksRead = "distributed availability groups read ";
    private const string NamesRead = "server names read ";
    private const string FirstOpen = "first open > ";

    [Fact]
    public async Task TheFirstOpenAfterTheStartupLoad_WritesALineForUnchangedRows_AndReadsTheServerNamesOnce()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Availability Groups tab load.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await SeedOneGroupAndOneLinkAsync(scratch.ConnectionString, ct);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var startup = new List<string>();
            var opened = new List<string>();
            RunThemed(async () =>
            {
                var tab = new AvailabilityGroupsTab { FirstOpenSlowThresholdMs = 0, SlowLoadSink = startup.Add };
                tab.Initialize(viewer);
                await tab.RefreshAgAsync();
                Assert.True(tab.HasAvailabilityGroups);

                tab.SlowLoadSink = opened.Add;
                var window = new Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    tab.BeginFirstOpen();
                    await tab.RefreshAgAsync();
                }
                finally
                {
                    window.Close();
                }
            });

            var startupLine = Assert.Single(startup);
            Assert.DoesNotContain(FirstOpen, startupLine, StringComparison.Ordinal);
            Assert.Contains("show the cards ", startupLine, StringComparison.Ordinal);
            Assert.Equal(1, CountOf(NamesRead, startupLine));

            var openedLine = Assert.Single(opened);
            Assert.Contains(FirstOpen, openedLine, StringComparison.Ordinal);
            /* The rows are unchanged, so the cards are not bound again, and their layout is still timed. */
            Assert.DoesNotContain("show the cards ", openedLine, StringComparison.Ordinal);
            Assert.Contains("layout and render ", openedLine, StringComparison.Ordinal);
            /* The links read's name ends in the groups read's name. */
            Assert.Equal(2, CountOf(GroupsRead, openedLine));
            Assert.Equal(1, CountOf(LinksRead, openedLine));
            Assert.Equal(1, CountOf(NamesRead, openedLine));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    [Fact]
    public void AStoreThatRefusesConnections_EndsTheLoad_AndReportsBothReads()
    {
        var lines = new List<string>();
        var statuses = new List<string>();
        RunThemed(async () =>
        {
            await using var viewer = RefusingViewer();
            var tab = new AvailabilityGroupsTab { FirstOpenSlowThresholdMs = 0, SlowLoadSink = lines.Add };
            tab.StatusChanged += statuses.Add;
            tab.Initialize(viewer);
            tab.BeginFirstOpen();
            await tab.RefreshAgAsync();
            Assert.False(tab.HasAvailabilityGroups);
        });

        /* The links' failure first, the cards' last, so the cards' line is the one left in the status bar. */
        Assert.Equal(2, statuses.Count);
        Assert.Contains("distributed", statuses[0], StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("distributed", statuses[1], StringComparison.OrdinalIgnoreCase);
        var line = Assert.Single(lines);
        Assert.Contains(LinksRead, line, StringComparison.Ordinal);
        Assert.DoesNotContain(NamesRead, line, StringComparison.Ordinal);
    }

    [Fact]
    public void AnOpenWhileTheStartupLoadRuns_GetsALoadOfItsOwn_AndLaterRequestsJoinIt()
    {
        var lines = new List<string>();
        RunThemed(async () =>
        {
            await using var viewer = RefusingViewer();
            var tab = new AvailabilityGroupsTab { FirstOpenSlowThresholdMs = 0, SlowLoadSink = lines.Add };
            tab.Initialize(viewer);
            /* The shell asks the hidden tab again on every timer tick. */
            var startup = Task.WhenAll(tab.RefreshAgAsync(), tab.RefreshAgAsync(), tab.RefreshAgAsync());
            tab.BeginFirstOpen();
            await Task.WhenAll(startup, tab.RefreshAgAsync(), tab.RefreshAgAsync(), tab.RefreshAgAsync());
        });

        Assert.Equal(2, lines.Count);
        Assert.DoesNotContain(FirstOpen, lines[0], StringComparison.Ordinal);
        Assert.Contains(FirstOpen, lines[1], StringComparison.Ordinal);
    }

    private static ViewerDataService RefusingViewer() =>
        new(FastFailingStore.Endpoint + ";Database=darling;Username=darling;Timeout=5");

    private static int CountOf(string part, string line) => line.Split(part).Length - 1;

    private static async Task SeedOneGroupAndOneLinkAsync(string connectionString, CancellationToken ct)
    {
        const string server = "darling-ag-slow-load";
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var serverId = ServerIdHelper.GetDeterministicHashCode(server);
        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, server, ct);
        var when = DarlingMcpTestData.Naive(DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow).AddMinutes(-5));

        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, operational_state_desc, connected_state_desc, recovery_health_desc, synchronization_health_desc, availability_mode_desc, failover_mode_desc, endpoint_url, group_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)",
            CollectionIdGenerator.Next(), when, serverId, server, "AG1", "AGNODE-A", "PRIMARY",
            "ONLINE", "CONNECTED", "ONLINE", "HEALTHY", "SYNCHRONOUS_COMMIT", "AUTOMATIC", "TCP://AGNODE-A:5022", "11111111-2222-3333-4444-555555555555");
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, connected_state_desc, synchronization_health_desc, availability_mode_desc, is_local)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
            CollectionIdGenerator.Next(), when, serverId, server, "DAG1", "AG1", "CONNECTED", "HEALTHY", "ASYNCHRONOUS_COMMIT", true);
    }

    private static void RunThemed(Func<Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        ResourceDictionary? added = null;
        if (!app.Resources.Contains("NumericCell"))
        {
            added = new ResourceDictionary
            {
                Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml"),
            };
            app.Resources.MergedDictionaries.Add(added);
        }

        try
        {
            await body();
        }
        finally
        {
            if (added is not null)
            {
                app.Resources.MergedDictionaries.Remove(added);
            }
        }
    });
}
