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
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using ScottPlot.WPF;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
/// <summary>
/// #12948: the SQL Server tab's event surfaces, loaded by their own methods over an empty range. A range watched to its end keeps
/// the surface's own words. One watched partway, one where every run failed and one whose rows were purged each say so instead.
/// </summary>
[Collection("application-theme")]
public sealed class ViewerWatchedRangeEmptyLiveTests
{
    private const int ServerId = -129481;
    private const string ServerName = "viewer-watched-range";

    private static readonly string[] AllCollectors =
    [
        "blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "query_snapshots", "plan_correction", "long_query_completions",
        "system_health_events", "default_trace_events", "server_config", "database_config", "trace_flags", "query_store",
    ];

    [Theory]
    [InlineData("held", 24, null)]
    [InlineData("partway", 24, "was watched, and nothing was found in it.")]
    [InlineData("partway", 1, "was watched, and nothing was found in it.")]
    [InlineData("failed", 24, "no run succeeded")]
    [InlineData("purged", 24, "its rows are no longer stored")]
    public async Task AnEmptySurface_SaysItsOwnWords_OnlyForARangeWatchedToItsEnd(string state, int hours, string? sentence)
    {
        await RunAsync(hours, async (connection, start, end) =>
        {
            foreach (var collector in AllCollectors)
            {
                await SeedRunsAsync(connection, collector, start, state == "partway" ? start.AddMinutes(hours * 20) : end,
                    state == "failed" ? "ERROR" : "SUCCESS", state == "purged" ? 5 : 0);
            }
        }, texts =>
        {
            foreach (var (surface, (text, own)) in texts)
            {
                if (sentence is null)
                {
                    Assert.True(own == text, $"{surface}: {text}");
                }
                else
                {
                    Assert.True(text?.Contains(sentence, StringComparison.Ordinal) == true, $"{surface}: {text}");
                }
            }
        }, zeroLines: sentence is null, endsDaysAgo: state == "purged" ? 20 : 0);
    }

    /// <summary>#13521: a past range that was watched to its end keeps each surface's own words, although every collector is refused today.</summary>
    [Fact]
    public async Task APastRange_KeepsItsOwnWords_WhateverTheCollectorsSayToday() =>
        await RunAsync(24, async (connection, start, end) =>
        {
            foreach (var collector in AllCollectors)
            {
                await SeedRunsAsync(connection, collector, start, end, "SUCCESS", 0);
                await SeedRunsAsync(connection, collector, end.AddDays(3), end.AddDays(3), "SESSION_MISSING", 0);
            }
        }, texts => Assert.All(texts, t => Assert.True(t.Value.Own == t.Value.Text, $"{t.Key}: {t.Value.Text}")), zeroLines: true, endsDaysAgo: 3);

    /// <summary>#13901: with the threshold at 0 the empty Blocked Process Reports sub-tab says that reports are off. The past range names no step.</summary>
    [Theory]
    [InlineData(1, 0)]
    [InlineData(0, 0)]
    [InlineData(1, 3)]
    public async Task TheBlockedProcessReports_NameTheThreshold_OnlyAtZero(int offCount, int endsDaysAgo)
    {
        await RunAsync(24, async (connection, start, end) =>
        {
            foreach (var collector in AllCollectors)
            {
                await SeedRunsAsync(connection, collector, start, end, "SUCCESS", 0);
            }

            await DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
                "UPDATE collect.collection_log SET error_message = $1 WHERE collector_name = 'blocked_process_report'",
                BlockedProcessThresholdOffNote.Label + "=" + offCount);
        }, texts =>
        {
            foreach (var surface in new[] { "BlockedProcessReportGrid", "BlockingSlicer" })
            {
                var (text, own) = texts[surface];
                Assert.Equal(offCount == 0 ? own : BlockedProcessThresholdOffNote.EmptyText(own!, DateTime.UtcNow.AddDays(-endsDaysAgo), isCloudSql: false), text);
                Assert.Equal(offCount > 0, EmptyState.ShownText(text!).Contains(endsDaysAgo > 0 ? "reports were off" : "reports are off", StringComparison.Ordinal));
            }
        }, zeroLines: true, endsDaysAgo: endsDaysAgo);
    }

    /// <summary>The blocking surfaces list DMV snapshot rows too, so the snapshot collector alone watches their range.</summary>
    [Fact]
    public async Task TheBlockingSurfaces_KeepTheirWords_WhenTheSnapshotCollectorAloneWatchedTheRange()
    {
        await RunAsync(24, async (connection, start, end) =>
        {
            await SeedRunsAsync(connection, "blocked_process_report", start, start.AddHours(8), "SUCCESS", 0);
            await SeedRunsAsync(connection, "dmv_blocking_snapshot", start, end, "SUCCESS", 0);
            await SeedRunsAsync(connection, "deadlocks", start, end, "SUCCESS", 0);
        }, texts =>
        {
            foreach (var surface in new[] { "BlockedProcessReportGrid", "BlockingSlicer", "BlockingTrendChart" })
            {
                Assert.Equal(texts[surface].Own, texts[surface].Text);
            }
        }, zeroLines: true);
    }

    /// <summary>#14176: the empty Overview Blocking lane says that events were lost, whichever of its two capture sessions lost them.</summary>
    [Theory]
    [InlineData(new string[0], false)]
    [InlineData(new[] { "deadlocks" }, true)]
    [InlineData(new[] { "blocked_process_report", "deadlocks" }, true)]
    public Task TheEmptyBlockingLane_SaysTheLoss_OnlyWhenEventsWereLost(string[] lossy, bool saysLoss) =>
        RunTabAsync(24, async (connection, start, end) =>
        {
            foreach (var collector in new[] { "blocked_process_report", "dmv_blocking_snapshot", "deadlocks" })
            {
                await SeedRunsAsync(connection, collector, start, end, "SUCCESS", 0);
            }

            await DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
                "UPDATE collect.collection_log SET error_message = 'ring_buffer_evicted=12 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000' WHERE collector_name = ANY($1) AND collection_time = $2",
                lossy, Naive(start.AddHours(4)));
        }, 0, async (tab, start, end) =>
        {
            var lanes = Named<CorrelatedTimelineLanesControl>(tab, "OverviewLanes");
            await lanes.RefreshAsync(24, Naive(start), Naive(end));
            var said = Assert.Single(Named<WpfPlot>(lanes, "BlockingChart").Plot.GetPlottables<ScottPlot.Plottables.Annotation>()).LabelText.Replace('\n', ' ');
            Assert.Equal(saysLoss, said.Contains("lost events", StringComparison.Ordinal));
            Assert.Equal(!saysLoss, said.EndsWith("data in this window", StringComparison.Ordinal));
            Assert.Equal(saysLoss ? 2 : 1, said.Split("lost events").Length);
        });

    /// <summary>#14292: the empty Overview lanes are judged at the same time, both series of the Blocking lane too, and each gets its sentence.</summary>
    [Fact]
    public Task TheEmptyLanes_AreJudgedAtTheSameTime()
    {
        NpgsqlConnection? store = null;
        return RunTabAsync(24, async (connection, start, end) =>
        {
            store = connection;
            foreach (var collector in new[] { "cpu_utilization", "wait_stats", "blocked_process_report", "dmv_blocking_snapshot", "deadlocks", "memory_stats", "file_io_stats" })
            {
                await SeedRunsAsync(connection, collector, start, start.AddHours(8), "SUCCESS", 0);
            }
        }, 0, async (tab, start, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var lanes = Named<CorrelatedTimelineLanesControl>(tab, "OverviewLanes");
            /* The lanes' own reads take the lock's table too, so they end before the lock is taken. */
            await lanes.RefreshAsync(24, Naive(start), Naive(end));
            var charts = new[] { "CpuChart", "WaitStatsChart", "BlockingChart", "MemoryChart", "FileIoChart" };
            var notes = charts.ToDictionary(chart => chart, chart => Assert.Single(Named<WpfPlot>(lanes, chart).Plot.GetPlottables<ScottPlot.Plottables.Annotation>()));
            var before = charts.ToDictionary(chart => chart, chart => notes[chart].LabelText);
            foreach (var note in notes.Values)
            {
                note.LabelText = "";
            }

            List<(WpfPlot Chart, (string, string?)[] Sides)> empty =
            [
                (Named<WpfPlot>(lanes, "CpuChart"), [("cpu_utilization", null)]),
                (Named<WpfPlot>(lanes, "WaitStatsChart"), [("wait_stats", null)]),
                (Named<WpfPlot>(lanes, "BlockingChart"), [("blocked_process_report", "dmv_blocking_snapshot"), ("deadlocks", null)]),
                (Named<WpfPlot>(lanes, "MemoryChart"), [("memory_stats", null)]),
                (Named<WpfPlot>(lanes, "FileIoChart"), [("file_io_stats", null)]),
            ];
            Task judged;
            await using (var hold = await store!.BeginTransactionAsync(ct))
            {
                await using (var take = new NpgsqlCommand("LOCK TABLE collect.collection_log IN ACCESS EXCLUSIVE MODE", store, hold))
                {
                    await take.ExecuteNonQueryAsync(ct);
                }

                judged = lanes.ShowUnwatchedLanesAsync(empty, Naive(start), Naive(end), ct);
                await TestWait.UntilAsync(async () =>
                {
                    await using var waiting = new NpgsqlCommand(
                        "SELECT count(DISTINCT pid) FROM pg_locks WHERE NOT granted AND relation = 'collect.collection_log'::regclass", store, hold);
                    return (long)(await waiting.ExecuteScalarAsync(ct))! == 6;
                }, "six judged series that wait for the runs", TimeSpan.FromSeconds(12), ct);
                await hold.RollbackAsync(ct);
            }

            await judged;
            foreach (var chart in charts)
            {
                var said = notes[chart].LabelText;
                Assert.Equal(before[chart], said);
                Assert.False(said.Replace('\n', ' ').EndsWith("data in this window", StringComparison.Ordinal), $"{chart} said: {said}");
            }
        });
    }

    /// <summary>
    /// #13075: a range older than the stored Query Store data says so once. The empty grid says it, unless the range was not watched,
    /// and then the banner does. The banner keeps what else it has to say.
    /// </summary>
    [Fact]
    public async Task QueryStoreRegressions_NameAStartAfterTheRange_InTheGridOrTheBanner_NotInBoth()
    {
        await RunTabAsync(24, (connection, start, end) => SeedRunsAsync(connection, "query_store", start, end, "SUCCESS", 0), 0, async (tab, start, end) =>
        {
            async Task<(string? Grid, string? Banner)> ShownAsync(DateTime from, DateTime to, DateTime dataStart, int afterEnd = 0)
            {
                tab.QueriesReadsOverride = new ViewerServerTab.QueriesSubTabReads
                {
                    RegressionsDataStart = (_, _) => Task.FromResult<DateTime?>(dataStart),
                    Regressions = (_, _) => Task.FromResult(new ViewerQueryStoreRegressionsRead([], null, AfterEndIntervals: afterEnd)),
                };
                await Load(tab, "LoadQueryStoreRegressionsAsync", from, to, null);
                var banner = Named<TextBlock>(tab, "QueryStoreRegressionsTruncationBanner");
                return (EmptyState.GetText(Named<DataGrid>(tab, "QueryStoreRegressionsGrid")), banner.Visibility == Visibility.Visible ? banner.Text : null);
            }

            var (from, to) = (Naive(start), Naive(end));
            var later = to.AddDays(1);
            var sentence = ViewerServerTab.QueryStoreRegressionsStartAfterRangeText(later, to);
            Assert.NotNull(sentence);

            /* No run watched this range, so the grid says that and the start is the banner's. */
            var unwatched = await ShownAsync(from.AddDays(-20), to.AddDays(-20), later);
            Assert.NotEqual(sentence, unwatched.Grid);
            Assert.NotEqual(ViewerServerTab.QueryStoreRegressionsEmptyText, unwatched.Grid);
            Assert.Equal(sentence, unwatched.Banner);

            Assert.Equal((sentence, null), await ShownAsync(from, to, later));

            var note = new ViewerQueryStoreRegressionsRead([], null, AfterEndIntervals: 2).AfterEndNote;
            Assert.Equal((sentence, note), await ShownAsync(from, to, later, afterEnd: 2));

            /* Data that starts inside the range keeps its banner. */
            var inside = await ShownAsync(from, to, from.AddHours(6));
            Assert.Equal(ViewerServerTab.QueryStoreRegressionsEmptyText, inside.Grid);
            Assert.StartsWith("Showing since ", inside.Banner, StringComparison.Ordinal);
        });
    }

    /* One more event than a kind keeps, so the 24 hours leave one out and the last hour, which has none, leaves out nothing. */
    [Fact]
    public async Task TheDefaultTraceCountTooltip_GoesAway_WhenALaterLoadLeavesNothingOut() =>
        await RunTabAsync(24, (connection, start, _) => DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
            """
            INSERT INTO collect.default_trace_events
                (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, event_class, event_sequence)
            SELECT n, $1::timestamp + n * interval '20 seconds', $2, $3, $1::timestamp + n * interval '20 seconds', 'Object:Created', 46, n
            FROM generate_series(1, $4::int) AS n
            """,
            Naive(start), ServerId, ServerName, DefaultTraceCountText.NewestPerEvent + 1), endsDaysAgo: 0, async (tab, _, end) =>
        {
            var count = Named<TextBlock>(tab, "DefaultTraceCountIndicator");
            await Load(tab, "LoadDefaultTraceEventsAsync", [null]);
            Assert.NotNull(count.ToolTip);

            Named<TimeRangePicker>(tab, "RangePicker").Value = TimeRangeSpec.FixedRange(end.AddHours(-1), end);
            await Load(tab, "LoadDefaultTraceEventsAsync", [null]);
            Assert.Null(count.ToolTip);
        });

    private static Task RunAsync(
        int hours, Func<NpgsqlConnection, DateTime, DateTime, Task> seed, Action<Dictionary<string, (string? Text, string? Own)>> check, bool zeroLines, int endsDaysAgo = 0) =>
        RunTabAsync(hours, seed, endsDaysAgo, async (tab, start, end) =>
        {
            check(await LoadAllAsync(tab, Naive(start), Naive(end)));
            foreach (var chart in new[] { "BlockingTrendChart", "DeadlockTrendChart" })
            {
                Assert.Equal(zeroLines, Named<WpfPlot>(tab, chart).Plot.GetPlottables<ScottPlot.Plottables.Scatter>().Any());
            }
        });

    internal static async Task RunTabAsync(
        int hours, Func<NpgsqlConnection, DateTime, DateTime, Task> seed, int endsDaysAgo, Func<ViewerServerTab, DateTime, DateTime, Task> body)
    {
        var baseConnection = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnection), "Set DARLING_TEST_PG to run the live viewer watched-range tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnection!, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.UtcNow.AddDays(-endsDaysAgo).AddMinutes(-2);
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        var start = end.AddHours(-hours);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) VALUES ($1, $2, $2, TRUE, 16, $3, $3)",
            ServerId, ServerName, Naive(start.AddDays(-30)));
        /* Ten days kept: a range that ended 20 days ago is purged. */
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO config.config_collector_schedules (server_id, collector_name, frequency_minutes, retention_days, enabled) SELECT NULL, c, 5, 10, TRUE FROM unnest($1::text[]) AS c",
            new object[] { AllCollectors });
        await seed(connection, start, end);

        InTheme(async () =>
        {
            var store = new ViewerServerStore(Path.Combine(Path.GetTempPath(), "WatchedRange_" + Guid.NewGuid().ToString("N") + ".json"));
            var tab = new ViewerServerTab(viewer, new DarlingServer(ServerId, ServerName, ServerName, isEnabled: true, sqlMajorVersion: 16), serverStore: store);
            try
            {
                Named<TimeRangePicker>(tab, "RangePicker").Value = TimeRangeSpec.FixedRange(start, end);
                await body(tab, start, end);
            }
            finally
            {
                tab.Dispose();
            }
        });
    }

    /// <summary>Every surface's text after its own load, beside the words it says for an all-clear.</summary>
    private static async Task<Dictionary<string, (string? Text, string? Own)>> LoadAllAsync(ViewerServerTab tab, DateTime start, DateTime end)
    {
        var texts = new Dictionary<string, (string? Text, string? Own)>();

        string[] grids = ["BlockedProcessReportGrid", "DeadlockGrid", "QuerySnapshotsGrid", "PlanCorrectionGrid"];
        var ownGrid = grids.ToDictionary(g => g, g => EmptyState.GetText(Named<DataGrid>(tab, g)));
        string[] messages =
        [
            "SchedulerIssuesNoDataMessage", "SevereErrorsNoDataMessage", "MemoryConditionsNoDataMessage", "MemoryBrokerNoDataMessage",
            "MemoryNodeOomNoDataMessage", "SignificantWaitsNoDataMessage", "CpuTasksNoDataMessage", "IoIssuesNoDataMessage",
            "DefaultTraceNoDataMessage", "SystemHealthEntriesNoDataMessage", "ServerConfigChangesNoDataMessage", "DatabaseConfigChangesNoDataMessage", "TraceFlagChangesNoDataMessage",
        ];
        var ownMessage = messages.ToDictionary(m => m, m => Named<TextBlock>(tab, m).Text);

        foreach (var ranged in new[] { "LoadBlockedProcessReportsAsync", "LoadDeadlocksAsync", "LoadActiveQueriesAsync", "LoadPlanCorrectionsAsync" })
        {
            await Load(tab, ranged, start, end, null);
        }

        foreach (var load in new[]
        {
            "LoadSchedulerIssuesAsync", "LoadSevereErrorsAsync", "LoadMemoryConditionsAsync", "LoadMemoryBrokerAsync", "LoadMemoryNodeOomAsync",
            "LoadSignificantWaitsAsync", "LoadCpuTasksAsync", "LoadIoIssuesAsync", "LoadDefaultTraceEventsAsync", "LoadSystemHealthEntriesAsync", "LoadConfigChangesAsync",
            "LoadLongQueriesAsync", "LoadSystemHealthChartsAsync",
        })
        {
            await Load(tab, load, [null]);
        }

        Named<TabControl>(tab, "BlockingSubTabs").SelectedIndex = 0;
        await Load(tab, "LoadBlockingAsync", [null]);

        foreach (var grid in grids)
        {
            /* A grid under a slicer leaves the screen to the slicer's message, so its own wording is read off the grid. */
            texts[grid] = (grid == "PlanCorrectionGrid" ? ShownText(tab, grid) : EmptyState.GetText(Named<DataGrid>(tab, grid)), ownGrid[grid]);
        }

        foreach (var message in messages)
        {
            texts[message] = (Named<TextBlock>(tab, message).Text, ownMessage[message]);
        }

        /* #13043: these two sub-tabs hold charts, which a watched range keeps and any other gives up to the message. */
        foreach (var name in new[] { "CorruptionEvents", "ContentionEvents" })
        {
            var message = Named<TextBlock>(tab, name + "NoDataMessage");
            Assert.NotEqual(message.Visibility, Named<Grid>(tab, name + "Charts").Visibility);
            texts[name] = (message.Visibility == Visibility.Visible ? message.Text : null, null);
        }

        texts["LongQueryCompletionsGrid"] = (ShownText(tab, "LongQueryCompletionsGrid"), LongQueriesEmptyText.Text(traceEnabled: true));
        texts["BlockingSlicer"] = (Named<TimeRangeSlicerControl>(tab, "BlockingSlicer").EmptyText, "No blocked process reports in this window.");
        texts["DeadlockSlicer"] = (Named<TimeRangeSlicerControl>(tab, "DeadlockSlicer").EmptyText, "No deadlocks in this window.");
        texts["ActiveQueriesSlicer"] = (Named<TimeRangeSlicerControl>(tab, "ActiveQueriesSlicer").EmptyText, "No active query samples in this window.");
        /* A watched range keeps the plot, with its zero line, and no card text. */
        foreach (var chart in new[] { "BlockingTrendChart", "DeadlockTrendChart" })
        {
            var card = Assert.IsType<ChartPanel>(Named<WpfPlot>(tab, chart).Parent);
            texts[chart] = (card.IsEmpty ? card.EmptyText : null, null);
        }

        return texts;
    }

    /// <summary>The empty sentence on screen over a grid, or null when none is.</summary>
    private static string? ShownText(ViewerServerTab tab, string surface)
    {
        DependencyObject? at = Named<FrameworkElement>(tab, surface);
        while (at is not null)
        {
            if (at is Panel panel && panel.Children.OfType<TextBlock>().FirstOrDefault(t => t.Name == EmptyState.ElementName + "_" + surface
                && t.Visibility == Visibility.Visible) is { } text)
            {
                return text.Text;
            }

            at = LogicalTreeHelper.GetParent(at);
        }

        return null;
    }

    private static Task SeedRunsAsync(NpgsqlConnection connection, string collector, DateTime from, DateTime to, string status, int rows) =>
        DarlingMcpTestData.ExecAsync(connection, TestContext.Current.CancellationToken,
            "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected) " +
            "SELECT $1 + row_number() OVER (), $2, $3, $4, t, 10, $5, CASE WHEN $5 = 'ERROR' THEN 'boom' END, $6 FROM generate_series($7::timestamp, $8::timestamp, INTERVAL '5 minutes') AS t",
            CollectionIdGenerator.Next() + (long)Array.IndexOf(AllCollectors, collector) * 10_000, ServerId, ServerName, collector, status, rows, Naive(from), Naive(to));

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    private static void InTheme(Func<Task> body) => StaTestThread.Run(async () =>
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

    private static Task Load(ViewerServerTab tab, string method, params object?[] args) =>
        (Task)typeof(ViewerServerTab).GetMethods(BindingFlags.Instance | BindingFlags.NonPublic)
            .Single(m => m.Name == method && m.GetParameters().Length == args.Length)
            .Invoke(tab, args)!;

    private static T Named<T>(FrameworkElement tab, string name) => (T)tab.FindName(name);
}
