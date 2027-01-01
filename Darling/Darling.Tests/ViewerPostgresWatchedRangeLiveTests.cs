/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
/// #12948: an empty panel of the PostgreSQL tabs gives its healthy sentence only for a range its collector watched to the end.
/// </summary>
/* #1776 own-store: ScratchPostgres mints its own database, so nothing is shared. The collection is for the theme it merges (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresWatchedRangeLiveTests
{
    private const int ServerId = -1294831;
    private const string ServerName = "pg-viewer-watched";

    private static readonly string[] Collectors = ["pg_database_stats", "pg_statement_stats", "pg_wait_stats", "pg_io_stats", "pg_replication_stats",
        "pg_server_config", "pg_log_events", "pg_deadlocks", "pg_session_states", "pg_xmin_horizon", "pg_autovacuum_stats", "pg_replication_slots",
        "pg_subscription_stats", "pg_table_bloat_stats", "pg_index_usage_stats", "pg_instance_events", "pg_instance_metrics", "pg_instance_cluster", "pg_wait_sampling", "pg_progress", "pg_index_gaps",
        "pg_connection_stats", "pg_lock_stats", "pg_kernel_stats", "pg_predicate_stats", "pg_plan_capture", "pg_wraparound_tables", "pg_sequence_capacity",
        "pg_disk_usage", "pg_cron_job_runs", "pg_wraparound_stats"];

    /// <summary>#13055: the panels whose own text names the extension or the grant that is missing, and the name it gives.</summary>
    private static readonly Dictionary<string, string> SetupNotes = new()
    {
        ["PgKernelStatsNote"] = "pg_stat_kcache",
        ["PgPredicateStatsNote"] = "pg_qualstats",
        ["PgCapturedPlansNote"] = "auto_explain",
        ["PgCronJobsNote"] = "cron.job_run_details",
        ["PgInstanceSignalsNote"] = "cloudwatch:GetMetricData",
        ["PgInstanceClusterNote"] = "rds:DescribePendingMaintenanceActions",
    };

    /// <summary>Each load, its note, the start of the sentence it keeps for a watched range, and whether only Aurora has it.</summary>
    private static readonly (string Load, string Note, string Healthy, bool Aurora)[] Panels =
    [
        ("LoadPgDatabasesSectionAsync", "PgDatabasesNote", "No database counter moved in this window.", false),
        ("LoadPgTopQueriesSectionAsync", "PgStatementsNote", "No statement accumulated execution time in this window.", false),
        ("LoadPgIoStatsAsync", "PgIoNote", "No I/O was recorded in this window.", false),
        ("LoadPgIoTrendAsync", "PgIoTrendNote", "No I/O samples for the busiest backend and context in this window.", false),
        ("LoadPgDatabaseTrendAsync", "PgDatabaseTrendNote", "No differenced intervals for the busiest database in this window.", false),
        ("LoadPgQueryDurationTrendAsync", "PgQueryDurationTrendNote", "No statement recorded execution time in this window, so there is nothing to follow.", false),
        ("LoadPgReplicationStatsAsync", "PgReplicationStatsNote", "No standby was streaming from this server in this window.", false),
        ("LoadPgVacuumMainAsync", "PgSessionStatesNote", "No session held a transaction open", false),
        ("LoadPgVacuumMainAsync", "PgXminNote", "Nothing held the xmin horizon back in this window.", false),
        ("LoadPgVacuumMainAsync", "PgAutovacuumNote", "No table reported an autovacuum backlog in this window.", false),
        ("LoadPgVacuumMainAsync", "PgWraparoundNote", "No per-database freeze headroom has been collected in this window.", false),
        ("LoadPgSlotsAsync", "PgReplicationNote", "This server has no replication slots.", false),
        ("LoadPgSubscriptionsAsync", "PgSubscriptionsNote", "This server has no logical replication subscription in this window.", false),
        ("LoadPgConfigChangesAsync", "PgConfigChangesNote", "No setting changed value in this window.", false),
        ("LoadPgLogEventsAsync", "PgLogEventsNote", "No log event was stored in this window.", false),
        ("LoadPgDeadlocksAsync", "PgDeadlocksNote", "No deadlock was reported in this window.", false),
        ("LoadPgStorageMainAsync", "PgTableBloatNote", "No table of at least 1 MB was measured on this server in this window.", false),
        ("LoadPgStorageMainAsync", "PgIndexUsageNote", "No index of at least 64 KB was recorded on this server in this window.", false),
        ("LoadPgWaitSamplingAsync", "PgWaitSamplingNote", "No wait samples were taken for this server in this window.", false),
        ("LoadPgProgressAsync", "PgProgressNote", "No index build, ANALYZE, CLUSTER, base backup or COPY was running", false),
        ("LoadPgIndexGapsAsync", "PgIndexGapsNote", "No duplicate index, overlapping index or foreign key without an index was stored in this window.", false),
        ("LoadPgVacuumAdviceAsync", "PgVacuumAdviceNote", "No vacuum recommendations for this window.", false),
        ("LoadPgConnectionTrendAsync", "PgConnectionTrendNote", "No connections were captured in this window.", false),
        ("LoadPgConnectionGroupsAsync", "PgConnectionsNote", "No connections were captured in this window.", false),
        ("LoadPgLockStatsAsync", "PgLockStatsNote", "No lock sample was taken for this server in this window.", false),
        ("LoadPgKernelStatsAsync", "PgKernelStatsNote", "No OS CPU figures were collected for this server in this window.", false),
        ("LoadPgPredicateStatsAsync", "PgPredicateStatsNote", "No predicate statistics were collected for this server in this window.", false),
        ("LoadPgPlanCaptureAsync", "PgCapturedPlansNote", "No plans have been captured.", false),
        ("LoadPgVacuumMainAsync", "PgWraparoundTablesNote", "No relation was collected for this server in this window.", false),
        ("LoadPgSequenceCapacityAsync", "PgSequenceCapacityNote", "No sequence was collected for this server in this window.", false),
        ("LoadPgDiskUsageAsync", "PgDiskUsageNote", "No disk usage snapshot was collected for this server in this window.", false),
        ("LoadPgCronJobsAsync", "PgCronJobsNote", "No pg_cron job or finished run was collected for this server in this window.", false),
        ("LoadPgInstanceEventsAsync", "PgInstanceEventsNote", "No control-plane event was stored in this window.", true),
        ("LoadPgInstanceEventsAsync", "PgInstanceSignalsNote", "No CloudWatch signal was stored in this window.", true),
        ("LoadPgInstanceEventsAsync", "PgInstanceClusterNote", "No cluster snapshot was stored in this window.", true),
        ("LoadPgWaitStatsAsync", "PgWaitsNote", "No wait time was recorded for this server in this window.", true),
        ("LoadPgWaitTrendAsync", "PgWaitTrendNote", "There is no wait time to chart in this window.", true),
        ("LoadPgReplicationStatsAsync", "PgReplicationStatsNote", "No standby was streaming from this server in this window.", true),
    ];

    /// <summary>Runs from the range's start to <paramref name="runsForPercent"/> of it. A null sentence keeps the healthy one.
    /// A negative percent is one run before the range and none in it.
    /// The purged case ended before every retention: its runs stored rows and none is left. The half-watched week leaves a gap longer than any schedule here allows.</summary>
    [Theory]
    [InlineData(24, 100, "SUCCESS", 0, 0, null)]
    [InlineData(1, 100, "SUCCESS", 0, 0, null)]
    [InlineData(168, 50, "SUCCESS", 0, 0, "was watched, and nothing was found in it.")]
    [InlineData(24, 100, "ERROR", 0, 0, "no run succeeded")]
    [InlineData(1, 100, "ERROR", 0, 0, "no run succeeded")]
    [InlineData(24, 100, "EXTENSION_MISSING", 0, 0, "no run succeeded")]
    [InlineData(24, 100, "PERMISSIONS", 0, 0, "no run succeeded")]
    [InlineData(24, 100, "EXTENSION_MISSING", 0, 3, "no run succeeded")]
    [InlineData(24, 100, "PERMISSIONS", 0, 3, "no run succeeded")]
    [InlineData(1, -50, "EXTENSION_MISSING", 0, 0, "did not run in this range")]
    [InlineData(1, -50, "PERMISSIONS", 0, 0, "did not run in this range")]
    [InlineData(24, 100, "SUCCESS", 5, 500, "its rows are no longer stored.")]
    public async Task AnEmptyPanel_SaysWhatItsCollectorWatched(int hours, int runsForPercent, string status, int rowsCollected, int endedDaysAgo, string? sentence)
    {
        var now = DateTime.UtcNow.AddDays(-endedDaysAgo);
        var end = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerMinute));
        var start = end.AddHours(-hours);
        var lastRun = start.AddMinutes(hours * 60 * runsForPercent / 100.0);

        foreach (var aurora in new[] { false, true })
        {
            var panels = Panels.Where(p => p.Aurora == aurora).ToArray();
            await LoadAsync(aurora ? MonitoredEngineKind.AuroraPostgres : MonitoredEngineKind.Postgres,
                panels.Select(p => p.Load).Distinct().ToArray(), start, end,
                async (connection, ct) =>
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                        ServerId, DarlingMcpTestData.Naive(start.AddDays(-3)));
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER (), $1, $2, c, t, 12, $6, $7
FROM unnest($3::text[]) AS c, generate_series($4::timestamp, $5::timestamp, interval '5 minutes') AS t",
                        ServerId, ServerName, Collectors, DarlingMcpTestData.Naive(lastRun < start ? lastRun : start), DarlingMcpTestData.Naive(lastRun), status, rowsCollected);
                },
                note => Assert.All(panels, panel =>
                {
                    var (text, hover) = note(panel.Note);
                    var both = text + "\n" + hover;
                    /* An Aurora server never lists a standby, watched or not. A missing extension or grant is in the panel's own text (#13055),
                       except over a past range, since that text speaks about today (#13447). */
                    if (sentence is null || (endedDaysAgo == 0 && runsForPercent > 0 && status is ("EXTENSION_MISSING" or "PERMISSIONS") && SetupNotes.ContainsKey(panel.Note)) || (aurora && panel.Note == "PgReplicationStatsNote"))
                    {
                        /* The advice note opens with what the advice is missing, so its answer can be in the help text. */
                        if (panel.Note == "PgVacuumAdviceNote")
                        {
                            Assert.Contains(panel.Healthy, both, StringComparison.Ordinal);
                        }
                        else
                        {
                            Assert.StartsWith(panel.Healthy, text, StringComparison.Ordinal);
                        }
                    }
                    else
                    {
                        /* These two say on their own that no run is recorded, and why a reader has none. */
                        var ownText = runsForPercent < 0 && panel.Note is ("PgTableBloatNote" or "PgIndexUsageNote");
                        Assert.Contains(ownText ? "run is recorded for this server in this window" : sentence, both, StringComparison.Ordinal);
                        Assert.DoesNotContain(panel.Healthy, text, StringComparison.Ordinal);
                        if (runsForPercent < 0 && SetupNotes.TryGetValue(panel.Note, out var setup))
                        {
                            Assert.Contains(setup, hover, StringComparison.Ordinal);
                        }
                        else
                        {
                            Assert.DoesNotContain(panel.Healthy, hover, StringComparison.Ordinal);
                        }
                    }
                }));
        }
    }

    /// <summary>#13143: refused runs that stored members which are purged by now do not read as a range with no snapshot.</summary>
    [Fact]
    public async Task PurgedMembersOfRefusedRuns_DoNotReadAsNeverStored()
    {
        var end = DateTime.UtcNow.AddDays(-40);
        await LoadAsync(MonitoredEngineKind.AuroraPostgres, ["LoadPgInstanceEventsAsync"], end.AddHours(-1), end,
            async (connection, ct) =>
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                    ServerId, DarlingMcpTestData.Naive(end.AddDays(-3)));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES (1, $2, $3, 'pg_instance_cluster', $1, 12, 'PERMISSIONS', 1, 'refused')", DarlingMcpTestData.Naive(end.AddMinutes(-5)), ServerId, ServerName);
            },
            note => Assert.DoesNotContain("No cluster snapshot was stored", note("PgInstanceClusterNote").Text, StringComparison.Ordinal));
    }

    /// <summary>#13135, #13143: the members are stored though the maintenance call failed, and the note goes by the run that stored them, not by a
    /// newer one.</summary>
    [Theory]
    [InlineData("PERMISSIONS", null)]
    [InlineData("SUCCESS", null)]
    [InlineData("ERROR", null)]
    [InlineData("SUCCESS", "PERMISSIONS")]
    [InlineData("PERMISSIONS", "SUCCESS")]
    [InlineData("PERMISSIONS", null, 3)]
    public async Task AClusterWithARefusedMaintenanceCall_DoesNotSayNothingIsQueued(string status, string? newerStatus, int endedDaysAgo = 0)
    {
        var end = DateTime.UtcNow.AddDays(-endedDaysAgo);
        await LoadAsync(MonitoredEngineKind.AuroraPostgres, ["LoadPgInstanceEventsAsync"], end.AddHours(-1), end,
            async (connection, ct) =>
            {
                var at = DarlingMcpTestData.Naive(end.AddMinutes(-5));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.pg_instance_cluster (collection_id, collection_time, server_id, server_name, row_kind, item_id, role)
VALUES (1, $1, $2, $3, 'member', 'solo', 'writer')", at, ServerId, ServerName);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES (1, $2, $3, 'pg_instance_cluster', $1, 12, $4, 0, $5)", at, ServerId, ServerName, status,
                    status == "SUCCESS" ? "" : "The role is not authorized to perform rds:DescribePendingMaintenanceActions.");
                if (newerStatus is not null)
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
VALUES (2, $2, $3, 'pg_instance_cluster', $1, 12, $4, 0, '')", DarlingMcpTestData.Naive(end.AddMinutes(-1)), ServerId, ServerName, newerStatus);
                }
            },
            note =>
            {
                var (text, hover) = note("PgInstanceClusterNote");
                Assert.Contains("1 member", text, StringComparison.Ordinal);
                Assert.Equal(status == "SUCCESS", text.Contains("0 maintenance actions", StringComparison.Ordinal));
                Assert.Equal(status != "SUCCESS", text.Contains("the queued maintenance was not read", StringComparison.Ordinal));
                /* The line shows one sentence, so the missing permission is in the hover. */
                Assert.Equal(status != "SUCCESS", hover.Contains("rds:DescribePendingMaintenanceActions", StringComparison.Ordinal));
                if (endedDaysAgo > 0)
                {
                    Assert.DoesNotContain("cannot read", text + hover, StringComparison.Ordinal);
                    Assert.Contains("The run that stored this snapshot ended as", hover, StringComparison.Ordinal);
                }
            });
    }

    /// <summary>#13345: a grid with events says since when they were read, only when that is after the range's start.</summary>
    [Fact]
    public async Task AnEventGridWithRows_SaysSinceWhenEventsWereRead()
    {
        var now = DateTime.UtcNow;
        var end = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerMinute));
        foreach (var (hours, says) in new[] { (168, true), (24, false) })
        {
            await LoadAsync(MonitoredEngineKind.AuroraPostgres, ["LoadPgInstanceEventsAsync"], end.AddHours(-hours), end,
                async (connection, ct) =>
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1",
                        ServerId, DarlingMcpTestData.Naive(end.AddDays(-30)));
                    /* The first read, two hours ago, asked AWS for one day back. */
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (1, $2, $3, 'pg_instance_events', $1, 12, 'SUCCESS', 1)", DarlingMcpTestData.Naive(end.AddHours(-2)), ServerId, ServerName);
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.pg_instance_events (collection_id, collection_time, server_id, server_name, event_time, source_type, source_id, event_kind, categories, message)
VALUES (1, $1, $2, $3, $4, 'db-instance', 'solo', 'restart', 'test', 'restarted')",
                        DarlingMcpTestData.Naive(end.AddHours(-2)), ServerId, ServerName, DarlingMcpTestData.Naive(end.AddHours(-3)));
                },
                note =>
                {
                    Assert.StartsWith("  Showing 1 of 1 events", note("PgInstanceEventsNote").Text, StringComparison.Ordinal);
                    Assert.Equal(says, note("PgInstanceEventsDataStartBanner").Text.StartsWith("Showing since", StringComparison.Ordinal));
                });
        }
    }

    /// <summary>The text of every block under a drawn view.</summary>
    private static IEnumerable<string> Texts(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>()
            .SelectMany(child => (child is TextBlock block ? new[] { block.Text } : []).Concat(Texts(child)));

    /// <summary>#13553: both sampled wait charts name the time the sampler changed inside the range, which is where their figures start.</summary>
    [Fact]
    public async Task TheSampledWaitCharts_NameWhereTheSamplerChanged()
    {
        var now = DateTime.UtcNow;
        var end = now.AddTicks(-(now.Ticks % TimeSpan.TicksPerMinute));
        var changedAt = end.AddMinutes(-30);
        await LoadAsync(MonitoredEngineKind.Postgres, ["LoadPgWaitTrendAsync", "LoadPgTimelineAsync"], end.AddHours(-1), end,
            async (connection, ct) =>
            {
                foreach (var (id, minutesAgo, count, sampledMs) in new[] { (1L, 50, 100L, (int?)null), (2L, 40, 200L, null), (3L, 30, 10L, 30_000), (4L, 20, 25L, 30_000), (5L, 10, 40L, 30_000) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        @"INSERT INTO collect.pg_wait_sampling
    (collection_id, collection_time, server_id, server_name, event_type, event, query_id, sample_count, profile_period_ms, backend_count, sampled_ms)
VALUES ($1, $2, $3, $4, 'IO', 'DataFileRead', 1, $5, $6, 1, $7::int)",
                        id, DarlingMcpTestData.Naive(end.AddMinutes(-minutesAgo)), ServerId, ServerName, count, sampledMs is null ? 10 : 1_000, (object?)sampledMs ?? DBNull.Value);
                }
            },
            note =>
            {
                Assert.Contains(ViewerTimeHelper.FormatForDisplay(changedAt, "yyyy-MM-dd HH:mm"), note("PgWaitTrendNote").Text, StringComparison.Ordinal);
                Assert.Contains(note("PgTimelineContent").Text.Split('\n'), text => text.StartsWith("Sampled wait load", StringComparison.Ordinal)
                    && text.Contains(ViewerTimeHelper.FormatForDisplay(changedAt, "MM-dd HH:mm"), StringComparison.Ordinal));
            });
    }

    /// <summary>#14503: with no report in the window, the Deadlocks panel goes by the server's own deadlock counter.</summary>
    [Theory]
    [InlineData(0, false, true)]
    [InlineData(2, true, false)]
    [InlineData(-3, false, false)]
    public async Task AnEmptyDeadlocksPanel_GoesByTheServersCounter(int step, bool counted, bool none)
    {
        var end = DateTime.UtcNow;
        await LoadAsync(MonitoredEngineKind.Postgres, ["LoadPgDeadlocksAsync"], end.AddHours(-1), end,
            async (connection, ct) =>
            {
                await DarlingMcpTestData.AddedLongAgoAsync(connection, ServerId, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT m, $1, $2, 'pg_deadlocks', $3::timestamp - make_interval(mins => m), 12, 'SUCCESS', 0 FROM generate_series(0, 70) AS m",
                    ServerId, ServerName, DarlingMcpTestData.Naive(end));
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    @"INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, deadlocks)
SELECT m, $3::timestamp - make_interval(mins => m), $1, $2, 'appdb', 7 + CASE WHEN m <= 30 THEN $4 ELSE 0 END FROM generate_series(0, 62) AS m",
                    ServerId, ServerName, DarlingMcpTestData.Naive(end), step);
            },
            note =>
            {
                var (text, hover) = note("PgDeadlocksNote");
                Assert.Equal(counted, text.Contains("2 deadlocks", StringComparison.Ordinal) && hover.Contains("appdb", StringComparison.Ordinal));
                Assert.Equal(none, hover.Contains("pg_stat_database", StringComparison.Ordinal) && !counted);
                Assert.Equal(!none, hover.Contains("readiness", StringComparison.Ordinal));
            });
    }

    private static async Task LoadAsync(
        string engineKind, string[] loads, DateTime start, DateTime end, Func<NpgsqlConnection, CancellationToken, Task> seed, Action<Func<string, (string Text, string Hover)>> check)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer watched range test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var storeDir = Directory.CreateTempSubdirectory("darling-pg-watched-").FullName;
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, engineKind);

            await seed(connection, ct);
            var server = new DarlingServer(ServerId, ServerName, ServerName, true, null, engineKind: engineKind);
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
                        foreach (var load in loads)
                        {
                            var method = typeof(ViewerServerTab).GetMethod(load, BindingFlags.Instance | BindingFlags.NonPublic)!;
                            object?[] arguments = method.GetParameters().Length switch { 0 => [], 4 => [start, end, false, null], _ => [start, end, null] };
                            await (Task)method.Invoke(tab, arguments)!;
                        }

                        check(name =>
                        {
                            if (tab.FindName(name) is not TextBlock block)
                            {
                                return (string.Join("\n", Texts((DependencyObject)tab.FindName(name))), "");
                            }

                            return (block.Text, System.Windows.Automation.AutomationProperties.GetHelpText(block));
                        });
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
