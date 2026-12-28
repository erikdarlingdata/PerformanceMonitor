/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;
using static Darling.Tests.FailedReadProbe;

namespace Darling.Tests;

/// <summary>#13846: one failed read on the latch, configuration, collection health and system event tabs costs only what it feeds.</summary>
/* #1776 own-store: ScratchPostgres mints its own database. */
[Collection("viewer-time-statics")]
public sealed class ViewerFailedReadPartsBTests
{
    private static readonly string[] EventCounts =
    [
        "SchedulerIssuesCountIndicator", "SevereErrorsCountIndicator", "MemoryConditionsCountIndicator", "MemoryBrokerCountIndicator",
        "MemoryNodeOomCountIndicator", "SignificantWaitsCountIndicator", "CpuTasksCountIndicator", "IoIssuesCountIndicator",
        "DefaultTraceCountIndicator", "SystemHealthEntriesCountIndicator",
    ];

    [Theory]
    [InlineData(13846200, "v_latch_stats", ViewerServerTab.LatchSpinlockInnerTabIndex,
        "LatchStatsChart,LatchStatsGrid", "SpinlockStatsChart,SpinlockStatsGrid", "latch_stats,spinlock_stats")]
    [InlineData(13846201, "v_spinlock_stats", ViewerServerTab.LatchSpinlockInnerTabIndex,
        "SpinlockStatsChart,SpinlockStatsGrid", "LatchStatsChart,LatchStatsGrid", "latch_stats,spinlock_stats")]
    [InlineData(13846202, "v_database_config", ViewerServerTab.ConfigChangesInnerTabIndex,
        "DatabaseConfigChangesGrid", "ServerConfigChangesGrid,TraceFlagChangesGrid", "server_config,database_config,trace_flags")]
    [InlineData(13846203, "v_database_scoped_config", ViewerServerTab.ConfigurationInnerTabIndex,
        "DatabaseScopedConfigGrid", "ServerConfigGrid,DatabaseConfigGrid,QueryStoreHealthGrid,AutomaticTuningGrid,TraceFlagsGrid",
        "server_config,database_config,database_scoped_config,query_store_health,trace_flags")]
    [InlineData(13846204, "v_database_size_stats", ViewerServerTab.HealthInnerTabIndex,
        "CollectionHealthGrid", "CollectorDurationChart", "wait_stats")]
    public Task OneFailedRead_CostsOnlyWhatItFeeds(int serverId, string view, int tabIndex, string failed, string drawn, string collectors) =>
        OneFailedReadAsync(serverId, view, tabIndex, null, 0, failed, drawn, Names(collectors));

    [Fact]
    public async Task AFailedRead_LeavesNoOldCount_AndTheCollectionLogKeepsItsRows()
    {
        const int id = 13846205;
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live failed read test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await SeedAsync(connection, id, ct, "wait_stats");
        await ExecAsync(connection, "ALTER VIEW v_database_size_stats RENAME TO v_database_size_stats_away", ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var server = (await viewer.GetServersAsync(ct)).Single(s => s.ServerId == id);

        RunThemed(async () =>
        {
            var health = OpenTab(viewer, server, ViewerServerTab.HealthInnerTabIndex, null, 0);
            var failures = (TextBlock)health.FindName("ConnectionFailureLine");
            failures.Text = "42";
            failures.Visibility = Visibility.Visible;
            await health.LoadInnerTabAsync(ViewerServerTab.HealthInnerTabIndex, new ViewerLoadTimer(0));
            Assert.NotEmpty(((DataGrid)health.FindName("CollectionLogGrid")).Items);
            Assert.Empty(((DataGrid)health.FindName("CollectionHealthGrid")).Items);
            Assert.DoesNotContain(failures.Text, char.IsDigit);

            /* A purge or a finished collector run reloads without the tab's own refresh. */
            var log = (DataGrid)health.FindName("CollectionLogGrid");
            await ExecAsync(connection, "ALTER VIEW v_collection_log RENAME TO v_collection_log_away", ct);
            await Assert.ThrowsAnyAsync<Exception>(() => health.LoadInnerTabAsync(ViewerServerTab.HealthInnerTabIndex, new ViewerLoadTimer(0)));
            var failedText = EmptyState.GetText(log);
            Assert.Empty(log.Items);
            Assert.NotNull(failedText);
            await ExecAsync(connection, "ALTER VIEW v_collection_log_away RENAME TO v_collection_log; DELETE FROM collection_log", ct);
            await (Task)typeof(ViewerServerTab).GetMethod("LoadHealthAsync", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(health, [null])!;
            Assert.Empty(log.Items);
            Assert.NotEqual(failedText, EmptyState.GetText(log));
            health.Dispose();

            var events = OpenTab(FailingStore(), server, ViewerServerTab.SystemEventsInnerTabIndex, "SystemEventsSubTabControl", 0);
            var counts = EventCounts.Select(name => (TextBlock)events.FindName(name)).ToList();
            counts.ForEach(count => count.Text = "42");
            var strip = (TabControl)events.FindName("SystemEventsSubTabControl");
            for (var subTab = 0; subTab < strip.Items.Count; subTab++)
            {
                strip.SelectedIndex = subTab;
                await events.LoadInnerTabAsync(ViewerServerTab.SystemEventsInnerTabIndex, new ViewerLoadTimer(0));
            }

            Assert.All(counts, count => Assert.DoesNotContain(count.Text, char.IsDigit));
            events.Dispose();
        });
    }
}
