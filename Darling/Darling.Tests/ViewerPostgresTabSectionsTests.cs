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
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12862, #12863: the PostgreSQL tabs' sections start together and draw on their own, and the readability points of those tabs.</summary>
/* #1776 own-store: each live test mints its own scratch database. */
[Collection("viewer-time-statics")]
public sealed class ViewerPostgresTabSectionsTests
{
    private static readonly DarlingServer PostgresServer =
        new(7, "pg-sections", "pg-sections", true, null, engineKind: MonitoredEngineKind.Postgres, postgresMajorVersion: 17);

    [Fact]
    public void WithOneSectionHeld_TheOthersStart_TheCapIsNotPassed_AndOneFailureLeavesTheOthersRunning()
    {
        /* One thread, as in the Viewer, so the lists and counters need no lock. */
        StaTestThread.Run(async () =>
        {
            var held = new TaskCompletionSource();
            var release = Enumerable.Range(0, 8).Select(_ => new TaskCompletionSource()).ToList();
            var started = new List<int>();
            var failed = new List<int>();
            var running = 0;
            var peak = 0;

            ViewerServerTab.PgSection Make(int index, Task wait) => new(
                async () =>
                {
                    started.Add(index);
                    peak = Math.Max(peak, ++running);
                    try { await wait; }
                    finally { running--; }
                },
                _ => failed.Add(index));

            var sections = new List<ViewerServerTab.PgSection> { Make(0, held.Task) };
            sections.AddRange(release.Select((r, i) => Make(i + 1, r.Task)));
            var all = ViewerServerTab.RunPgSectionsAsync(sections);

            await WaitUntil(() => started.Count == ViewerServerTab.PgSectionWidth);
            release[0].SetException(new InvalidOperationException("boom"));
            foreach (var r in release.Skip(1))
            {
                r.SetResult();
            }

            await WaitUntil(() => started.Count == sections.Count);
            await WaitUntil(() => failed.Count == 1);
            Assert.False(all.IsCompleted);
            Assert.Equal(ViewerServerTab.PgSectionWidth, peak);
            Assert.Equal(new[] { 1 }, failed);

            held.SetResult();
            await all;
        });
    }

    [Fact]
    public void SectionsWithManyReads_NeverHoldMoreThanTheReadLimit_AndAllRun()
    {
        using var shippedPool = ViewerStorePool.Use(ViewerSettings.ManagedMaxPoolSize);
        var limit = ViewerReadFanOut.MaxConcurrentReads;
        var inFlight = 0;
        var peak = 0;
        var ran = 0;
        var sections = new[] { 4, 3, 2, limit + 5, limit, 1, limit - 1, 4 }.Select(reads => new ViewerServerTab.PgSection(
            async () =>
            {
                var counted = Math.Min(reads, limit);
                peak = Math.Max(peak, inFlight += counted);
                await Task.Yield();
                inFlight -= counted;
                ran++;
            },
            _ => { },
            reads)).ToList();

        /* One thread, so the counters need no lock. */
        StaTestThread.Run(() => ViewerServerTab.RunPgSectionsAsync(sections));

        Assert.Equal(sections.Count, ran);
        Assert.Equal(limit, peak);
    }

    /// <summary>The Storage tab against a store nothing is at: the bloat and index reads are held, so the other sections report their own failures
    /// while they wait, then the held rows draw, or draw nothing when the load was cancelled meanwhile.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AHeldSection_DoesNotHoldTheOthers_AndACancelledLoadsAnswerIsNotDrawn(bool cancel)
    {
        WithTab(new ViewerDataService("Host=/no-such-socket-dir;Port=5432;Database=darling;Username=darling;Timeout=5"), PostgresServer, async tab =>
        {
            var bloat = new TaskCompletionSource<List<DarlingPgTableBloatReader.PgTableBloatRow>>();
            tab.PostgresRoleReadOverride = () => Task.FromResult<bool?>(false);
            tab.PgStorageReadsOverride = new ViewerServerTab.PgStorageTabReads(
                (_, _, _) => bloat.Task,
                (_, _, _) => Task.FromResult(new List<DarlingPgIndexUsageReader.PgIndexUsageRow> { IndexRow() }));

            using var pick = new CancellationTokenSource();
            var load = tab.LoadInnerTabAsync(ViewerServerTab.PgStorageInnerTabIndex, new ViewerLoadTimer(0), pick.Token);

            await WaitUntil(() => tab.PgColumnStatsNote.Text.Length > 0 && tab.PgCronJobsNote.Text.Length > 0);
            Assert.False(load.IsCompleted);

            if (cancel)
            {
                pick.Cancel();
            }

            bloat.SetResult(new List<DarlingPgTableBloatReader.PgTableBloatRow>());
            await load;

            Assert.Equal(cancel ? 0 : 1, tab.PgIndexUsageGrid.Items.Count);
        });
    }

    [Fact]
    public void ALimitFarAboveTheStates_StaysOffTheAxis_AndIsANumberInTheNote_AndADurationReadsAsOne()
    {
        var at = new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc);
        var lines = PgDisplay.ConnectionStateLines([new DarlingPgConnectionStatsReader.PgConnectionTrendPoint(at, 9, 2, 6, 1, 0, 0, null)]);

        Assert.True(lines.Max(l => l.Values.Max()) < 20);
        Assert.Contains("1,000", PgDisplay.UsableCeilingNote(1000), StringComparison.Ordinal);

        var row = PgDisplay.ConnectionRows([new DarlingPgConnectionStatsReader.PgConnectionGroup("app", 7, 2, 0, 259_200, 12, at)]).Single();
        Assert.Equal("3 d", row.MaxStateSeconds);
        Assert.Equal(259_200, row.MaxStateSecondsSort);
    }

    [Fact]
    public async Task AProgressCollectorThatStartedInsideTheWindow_ShowsItsDataStartBanner_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live progress data-start test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = QueryGridSeed.NowToTheMinute();

        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await EventGridSeed.AddServerAsync(connection, PostgresServer.ServerId, PostgresServer.ServerName, end.AddMinutes(-10), "pg_progress", end, clockOffsetMinutes: null, ct);
        }

        var visibility = Visibility.Collapsed;
        WithTab(new ViewerDataService(scratch.ConnectionString), PostgresServer, async tab =>
        {
            await tab.LoadInnerTabAsync(ViewerServerTab.PgVacuumInnerTabIndex, new ViewerLoadTimer(0));
            visibility = tab.PgProgressDataStartBanner.Visibility;
        });

        Assert.Equal(Visibility.Visible, visibility);
    }

    [Fact]
    public async Task AnOverviewLoadThatFails_ThenOneThatWorks_LeavesNoFailureText_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live overview note test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        async Task Rename(string from, string to)
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var command = new NpgsqlCommand($"ALTER VIEW {from} RENAME TO {to}", connection);
            await command.ExecuteNonQueryAsync(ct);
        }

        var own = ViewerPostgresTabs.NoteFor("overview");
        var afterFailure = "";
        var afterSuccess = "";
        await Rename("v_collection_log", "v_collection_log_away");
        WithTab(new ViewerDataService(scratch.ConnectionString), PostgresServer, async tab =>
        {
            await tab.LoadInnerTabAsync(ViewerServerTab.PgOverviewInnerTabIndex, new ViewerLoadTimer(0));
            afterFailure = tab.PgOverviewNote.Text;
            await Rename("v_collection_log_away", "v_collection_log");
            await tab.LoadInnerTabAsync(ViewerServerTab.PgOverviewInnerTabIndex, new ViewerLoadTimer(0));
            afterSuccess = tab.PgOverviewNote.Text;
        });

        Assert.Contains("collector health", afterFailure, StringComparison.Ordinal);
        Assert.Equal(own, afterSuccess);
    }

    [Fact]
    public Task AHeldTopQueriesRead_DoesNotKeepTheBlockingGridFromDrawing_AgainstDevPostgres() =>
        WithTopQueriesHeld(tab => WaitUntil(() => tab.PgBlockingChainsGrid.Items.Count == 1));

    [Fact]
    public Task AHeldTopQueriesRead_DoesNotKeepTheLockStatisticsSectionFromStarting_AgainstDevPostgres() =>
        WithTopQueriesHeld(tab => WaitUntil(() => tab.PgLockStatsNote.Text.Length > 0));

    /// <summary>#13528: a root blocker takes one place of the Timeline's limit however often it was sampled, and a cut row says so.</summary>
    [Theory]
    [InlineData(60, 1, 2, false)]
    [InlineData(1, 60, 50, true)]
    public async Task TheTimelineMarksEachBlockingRootOnce_AndSaysWhenItIsCut_AgainstDevPostgres(int samplesOfTheFirst, int otherRoots, int marks, bool cut)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live timeline test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = QueryGridSeed.NowToTheMinute();
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await EventGridSeed.AddServerAsync(connection, PostgresServer.ServerId, PostgresServer.ServerName, end.AddHours(-3), "pg_blocking", end, clockOffsetMinutes: null, ct);
        await using (var edges = new NpgsqlCommand(
            "INSERT INTO pg_blocking_edges (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid, blocked_pid_count, blocking_is_idle_in_transaction, query_text_may_be_truncated) " +
            "SELECT s, $1::timestamp - make_interval(mins => s), $2, $3, 1000 + v, 1000 + v, 1, 1, 1, FALSE, FALSE FROM generate_series(1, $4) AS s, generate_series(1, 3) AS v " +
            "UNION ALL SELECT 1000 + r, $1::timestamp - make_interval(mins => 61 + r), $2, $3, 2000 + r, 2000 + r, 100 + r, 100 + r, 1, FALSE, FALSE FROM generate_series(1, $5) AS r", connection))
        {
            edges.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            edges.Parameters.AddWithValue(PostgresServer.ServerId);
            edges.Parameters.AddWithValue(PostgresServer.ServerName);
            edges.Parameters.AddWithValue(samplesOfTheFirst);
            edges.Parameters.AddWithValue(otherRoots);
            await edges.ExecuteNonQueryAsync(ct);
        }

        var drawn = 0;
        var title = "";
        WithTab(new ViewerDataService(scratch.ConnectionString), PostgresServer, async tab =>
        {
            tab.SetToolbarWindowUtc(end.AddHours(-3), end);
            await tab.LoadInnerTabAsync(ViewerServerTab.PgTimelineInnerTabIndex, new ViewerLoadTimer(0));
            var all = LogicalDescendants(tab.PgTimelineContent).ToList();
            title = all.OfType<TextBlock>().Single(t => t.Text.StartsWith("Blocking roots", StringComparison.Ordinal)).Text;
            drawn = all.OfType<Canvas>().SelectMany(c => c.Children.OfType<System.Windows.Shapes.Rectangle>()).Count();
        });

        Assert.Equal(marks, drawn);
        Assert.Equal(cut, title.Contains("50", StringComparison.Ordinal));
    }

    /// <summary>#13528: foreign keys sort last, so the counts are taken before the list is cut.</summary>
    [Fact]
    public async Task TheIndexGapsNote_CountsTheFindingsPastTheListsLimit_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live index gaps test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = QueryGridSeed.NowToTheMinute();
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var gaps = new NpgsqlCommand(
            "INSERT INTO pg_index_gaps (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, kind, index_name, covering_index_name, index_columns, constraint_name, table_bytes, droppable) " +
            "SELECT 1, $1::timestamp - interval '5 minutes', $2, $3, 'app', 'public', 't' || n, CASE WHEN n <= 210 THEN $4 ELSE $5 END, CASE WHEN n <= 210 THEN 'ix' || n END, CASE WHEN n <= 210 THEN 'pk' || n END, 'id', CASE WHEN n > 210 THEN 'fk' || n END, 5000, n <= 210 " +
            "FROM generate_series(1, 217) AS n", connection))
        {
            gaps.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            gaps.Parameters.AddWithValue(PostgresServer.ServerId);
            gaps.Parameters.AddWithValue(PostgresServer.ServerName);
            gaps.Parameters.AddWithValue(PgIndexGapsCollector.KindDuplicate);
            gaps.Parameters.AddWithValue(PgIndexGapsCollector.KindForeignKey);
            await gaps.ExecuteNonQueryAsync(ct);
        }

        var listed = 0;
        var note = "";
        WithTab(new ViewerDataService(scratch.ConnectionString), PostgresServer, async tab =>
        {
            tab.SetToolbarWindowUtc(end.AddHours(-1), end);
            await tab.LoadInnerTabAsync(ViewerServerTab.PgStorageInnerTabIndex, new ViewerLoadTimer(0));
            listed = tab.PgIndexGapsGrid.Items.Count;
            note = tab.PgIndexGapsNote.Text;
        });

        Assert.Equal(200, listed);
        Assert.Contains("7 foreign keys", note, StringComparison.Ordinal);
        Assert.Contains("217", note, StringComparison.Ordinal);
    }

    private static IEnumerable<DependencyObject> LogicalDescendants(DependencyObject root) =>
        LogicalTreeHelper.GetChildren(root).OfType<DependencyObject>().SelectMany(child => LogicalDescendants(child).Prepend(child));

    /// <summary>Loads the Activity tab while a transaction of this test holds the statement table, so the reads of it wait until the rollback.</summary>
    private static async Task WithTopQueriesHeld(Func<ViewerServerTab, Task> whileHeld)
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live held-read test.");
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var end = QueryGridSeed.NowToTheMinute();

        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await EventGridSeed.AddServerAsync(connection, PostgresServer.ServerId, PostgresServer.ServerName, end.AddHours(-2), "pg_blocking", end, clockOffsetMinutes: null, ct);
        await using (var edge = new NpgsqlCommand(
            "INSERT INTO pg_blocking_edges (collection_id, collection_time, server_id, server_name, blocked_backend_id, blocked_pid, blocking_backend_id, blocking_pid, blocked_pid_count, blocking_is_idle_in_transaction, query_text_may_be_truncated) " +
            "VALUES (1, $1, $2, $3, 1, 100, 2, 200, 1, FALSE, FALSE)", connection))
        {
            edge.Parameters.AddWithValue(DateTime.SpecifyKind(end.AddMinutes(-5), DateTimeKind.Unspecified));
            edge.Parameters.AddWithValue(PostgresServer.ServerId);
            edge.Parameters.AddWithValue(PostgresServer.ServerName);
            await edge.ExecuteNonQueryAsync(ct);
        }

        WithTab(new ViewerDataService(scratch.ConnectionString), PostgresServer, async tab =>
        {
            Assert.Empty(tab.PgLockStatsNote.Text);
            await using var hold = await connection.BeginTransactionAsync(ct);
            await using (var statement = new NpgsqlCommand("LOCK TABLE pg_statement_stats IN ACCESS EXCLUSIVE MODE", connection, hold))
            {
                await statement.ExecuteNonQueryAsync(ct);
            }

            var load = tab.LoadInnerTabAsync(ViewerServerTab.PgActivityInnerTabIndex, new ViewerLoadTimer(0));
            try
            {
                await whileHeld(tab);
                Assert.False(load.IsCompleted);
                /* The held read is still waiting: it has not timed out and let the next section start. */
                Assert.Null(tab.PartialFailureText);
            }
            finally
            {
                await hold.RollbackAsync(ct);
                await load;
            }
        });
    }

    private static DarlingPgIndexUsageReader.PgIndexUsageRow IndexRow() =>
        new("appdb", "public", "widget", "widget_ix", DateTime.UtcNow, 0L, 0L, 0L, 0L, 0L, 5000L, 1_000_000L, 20_000_000L, false, false, true, true, false,
            false, false, false, "btree", 1, "CREATE INDEX widget_ix ON public.widget USING btree (grp)", null, null, DateTime.UtcNow.AddDays(-1), 2, false);

    private static async Task WaitUntil(Func<bool> condition)
    {
        for (var i = 0; i < 1500 && !condition(); i++)
        {
            await Task.Delay(20);
        }

        Assert.True(condition());
    }

    private static void WithTab(ViewerDataService data, DarlingServer server, Func<ViewerServerTab, Task> body) =>
        StaTestThread.Run(async () =>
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
                var tab = new ViewerServerTab(data, server) { SlowLoadSink = _ => { } };
                var window = new Window { Content = tab, Width = 1600, Height = 900 };
                StaTestThread.ShowOffScreen(window);
                try
                {
                    await body(tab);
                }
                finally
                {
                    window.Close();
                }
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
