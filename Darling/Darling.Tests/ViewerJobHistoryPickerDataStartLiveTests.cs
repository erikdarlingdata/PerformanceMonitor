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
using System.Windows.Controls;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8342: the Job History tab's time range picker names where the stored job history starts, for the scope on screen: the oldest
/// run the store holds, fleet-wide at All Servers and the picked server's own at one server. A typed range wider than the stored
/// history previews that run, and a range inside the stored history shows no note. The note cannot come from the grid's
/// window-bounded coverage probe: a server collected for a month whose job history reaches back three days covers a week's
/// window, so that probe answers the window's own start and the note stays silent. The tab is driven through its own load over a
/// real store.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here reaches DARLING_TEST_PG only to CREATE and
   DROP its own database through ScratchPostgres, then works entirely inside it. */
public sealed class ViewerJobHistoryPickerDataStartLiveTests
{
    private const int ServerA = -834211;
    private const int ServerB = -834212;

    private static string ServerName(int serverId) => $"SERVER-{Math.Abs(serverId)}";

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc, DateTimeKind.Unspecified);

    /// <summary>The seeded instants, relative to the clock the picker's relative ranges resolve against.</summary>
    private sealed record Seeded(DateTime OldestA, DateTime LaterA, DateTime FirstB);

    private sealed class Store : IAsyncDisposable
    {
        private readonly ScratchPostgres _scratch;

        private Store(ScratchPostgres scratch, ViewerDataService viewer, Seeded seeded)
        {
            _scratch = scratch;
            Viewer = viewer;
            Seeded = seeded;
        }

        public ViewerDataService Viewer { get; }

        public Seeded Seeded { get; }

        public string ConnectionString => _scratch.ConnectionString;

        /// <summary>
        /// A store where both servers have been collected daily for a month (so a week's window is covered), holding server A's run
        /// from three days ago and a later one, and server B's first run, both of the later ones within the last day.
        /// </summary>
        public static async Task<Store> CreateAsync(CancellationToken ct)
        {
            var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
            Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
                "Set DARLING_TEST_PG to a Postgres connection string to run the live Job History picker data-start tests.");

            var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
            try
            {
                var now = DateTime.UtcNow;
                var nowUtc = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
                var seeded = new Seeded(nowUtc.AddDays(-3), nowUtc.AddHours(-20), nowUtc.AddHours(-10));

                await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
                {
                    await connection.OpenAsync(ct);
                    await PgMigrations.MigrateAsync(connection, ct);

                    foreach (var serverId in new[] { ServerA, ServerB })
                    {
                        await DarlingMcpTestData.RegisterServerAsync(connection, serverId, ServerName(serverId), ct);
                        await using var added = new NpgsqlCommand("UPDATE collect.servers SET created_date = $2 WHERE server_id = $1", connection);
                        added.Parameters.AddWithValue(serverId);
                        added.Parameters.AddWithValue(Naive(nowUtc.AddDays(-30)));
                        await added.ExecuteNonQueryAsync(ct);

                        await using var log = new NpgsqlCommand(@"
INSERT INTO collect.collection_log
    (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT row_number() OVER () + $4, $1, $2, 'job_history', t, 12, 'SUCCESS', 0
FROM generate_series($3::timestamp - interval '30 days', $3::timestamp, interval '1 day') AS t", connection);
                        log.Parameters.AddWithValue(serverId);
                        log.Parameters.AddWithValue(ServerName(serverId));
                        log.Parameters.AddWithValue(Naive(nowUtc));
                        log.Parameters.AddWithValue(-(long)serverId * 1000L);
                        await log.ExecuteNonQueryAsync(ct);
                    }

                    await InsertRunAsync(connection, 1, ServerA, seeded.OldestA, ct);
                    await InsertRunAsync(connection, 2, ServerA, seeded.LaterA, ct);
                    await InsertRunAsync(connection, 3, ServerB, seeded.FirstB, ct);
                }

                return new Store(scratch, new ViewerDataService(scratch.ConnectionString), seeded);
            }
            catch
            {
                await scratch.DisposeAsync();
                throw;
            }
        }

        /* One job outcome, stored at its own run time (the server has no clock row, so its stored run time reads as UTC). */
        private static Task InsertRunAsync(NpgsqlConnection connection, long id, int serverId, DateTime utc, CancellationToken ct) =>
            InsertRunAsync(connection, id, serverId, utc, utc, ct);

        /* One job outcome stored at collectedUtc that ran at runUtc: a first collection copies the history msdb already holds. */
        private static async Task InsertRunAsync(NpgsqlConnection connection, long id, int serverId, DateTime collectedUtc, DateTime runUtc, CancellationToken ct)
        {
            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.job_history
    (job_history_id, collection_time, server_id, server_name, instance_id, job_id, job_name, job_enabled, step_id, step_name,
     run_status, run_status_desc, run_datetime, run_duration_seconds, retries_attempted, message)
VALUES ($1, $3, $2, $4, $1, 'job-1', 'Nightly', true, 0, '(Job outcome)', 1, 'The job succeeded.', $5, 5, 0, NULL)", connection);
            insert.Parameters.AddWithValue(id);
            insert.Parameters.AddWithValue(serverId);
            insert.Parameters.AddWithValue(Naive(collectedUtc));
            insert.Parameters.AddWithValue(ServerName(serverId));
            insert.Parameters.AddWithValue(Naive(runUtc));
            await insert.ExecuteNonQueryAsync(ct);
        }

        /// <summary>Adds a run of <paramref name="serverId"/> stored at <paramref name="collectedUtc"/> that ran at <paramref name="runWall"/>, the
        /// server's wall clock.</summary>
        public async Task AddRunAsync(long id, int serverId, DateTime collectedUtc, DateTime runWall, CancellationToken ct)
        {
            await using var connection = new NpgsqlConnection(_scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await InsertRunAsync(connection, id, serverId, collectedUtc, runWall, ct);
        }

        /// <summary>Gives <paramref name="serverId"/> a clock: its newest server_properties row carries <paramref name="timeZoneId"/> and the
        /// offset that zone has at <paramref name="collectedUtc"/>, the row the grid reads the server's run times on.</summary>
        public async Task AddClockAsync(int serverId, string timeZoneId, int offsetMinutes, DateTime collectedUtc, CancellationToken ct)
        {
            await using var connection = new NpgsqlConnection(_scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.server_properties (collection_id, server_id, server_name, collection_time, utc_offset_minutes, time_zone_id)
VALUES (1, $1, $2, $3, $4, $5)", connection);
            insert.Parameters.AddWithValue(serverId);
            insert.Parameters.AddWithValue(ServerName(serverId));
            insert.Parameters.AddWithValue(Naive(collectedUtc));
            insert.Parameters.AddWithValue(offsetMinutes);
            insert.Parameters.AddWithValue(timeZoneId);
            await insert.ExecuteNonQueryAsync(ct);
        }

        public ValueTask DisposeAsync() => _scratch.DisposeAsync();
    }

    private static JobHistoryTab Tab(ViewerDataService viewer)
    {
        var tab = new JobHistoryTab();
        tab.Initialize(viewer);

        /* #10145: in a window, so the grid's cells load, and unload when the host's drain closes it after the body. Laid out with Measure and
           Arrange alone they never unloaded, and their text watchers stayed on the shared thread (583 across this class's facts). */
        var window = new Window { Width = 1000, Height = 680, Content = tab };
        StaTestThread.Settle(window);
        return tab;
    }

    /// <summary>The compact picker's notes: it collapses its note line and carries the notes in its button's tooltip, under the range's label.</summary>
    private static string Notes(TimeRangePicker picker) => Assert.IsType<string>(Assert.IsType<Button>(picker.FindName("PickerButton")).ToolTip);

    [Fact]
    public async Task AWeekAtAllServers_NamesTheOldestStoredRun_NotTheWindowStart_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1w")!;

            await tab.RefreshJobsAsync();

            Assert.Equal(store.Seeded.OldestA, tab.TimeRangePickerControl.DataStartUtc);
            Assert.Contains("\nData starts ", Notes(tab.TimeRangePickerControl), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task FourHoursInsideTheStoredHistory_ShowsNoNote_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("4h")!;

            await tab.RefreshJobsAsync();

            Assert.Equal(store.Seeded.OldestA, tab.TimeRangePickerControl.DataStartUtc);
            Assert.DoesNotContain("Data starts", Notes(tab.TimeRangePickerControl), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task OneServer_NamesThatServersOwnFirstRun_NotAnotherServersOlderOne_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1w")!;
            await tab.RefreshJobsAsync();

            /* The combo offers both servers after the first load; picking B scopes the next load, and the note, to it. */
            var pickedB = false;
            for (var i = 1; i < tab.ServerFilterComboBox.Items.Count; i++)
            {
                if ((tab.ServerFilterComboBox.Items[i] as ComboBoxItem)?.Tag as string == ServerB.ToString(System.Globalization.CultureInfo.InvariantCulture))
                {
                    tab.ServerFilterComboBox.SelectedIndex = i;
                    pickedB = true;
                }
            }

            Assert.True(pickedB, "the Server combo does not offer server B");
            await tab.RefreshJobsAsync();

            Assert.Equal(store.Seeded.FirstB, tab.TimeRangePickerControl.DataStartUtc);
            Assert.Contains("\nData starts ", Notes(tab.TimeRangePickerControl), StringComparison.Ordinal);
        });
    }

    /* Server A's first collection, three days ago, copied a run msdb already held from a week before that. The grid can show
       that run, so the note names it, not the collection that stored it. */
    [Fact]
    public async Task ARunCopiedFromMsdbBeforeTheFirstCollection_IsWhereTheDataStarts_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var copiedRun = store.Seeded.OldestA.AddDays(-7);
        await store.AddRunAsync(4, ServerA, store.Seeded.OldestA, copiedRun, ct);
        /* The instant the grid shows for that run: the server has no clock row, so its runs are read on the machine's clock, the
           rule every grid row follows. */
        var expected = (await store.Viewer.GetServerClockOrMachineAsync(ServerA, ct)).ToUtc(copiedRun);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            /* A month: a range that starts before the copied run, so the note has something to say. */
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1mo")!;

            await tab.RefreshJobsAsync();

            Assert.Equal(expected, tab.TimeRangePickerControl.DataStartUtc);
            Assert.Contains("\nData starts ", Notes(tab.TimeRangePickerControl), StringComparison.Ordinal);
        });
    }

    /* Server A keeps Pacific time: its newest clock row carries the zone and November's offset (-480), and its oldest run is a July
       noon on its wall clock, when the zone was an hour ahead of that offset. The note names the instant the grid shows for that
       run, read on the server's zone, not the wall clock shifted by the one newest offset. */
    [Fact]
    public async Task AnOldestRunAcrossADaylightSavingChange_IsReadOnTheServersZone_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var pacific = TimeZoneInfo.FindSystemTimeZoneById("Pacific Standard Time");
        var oldest = store.Seeded.OldestA;
        var julyNoon = new DateTime(oldest.Month <= 7 ? oldest.Year - 1 : oldest.Year, 7, 1, 12, 0, 0, DateTimeKind.Unspecified);
        await store.AddClockAsync(ServerA, pacific.Id, -480, oldest, ct);
        await store.AddRunAsync(4, ServerA, oldest, julyNoon, ct);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1mo")!;

            await tab.RefreshJobsAsync();

            Assert.Equal(TimeZoneInfo.ConvertTimeToUtc(julyNoon, pacific), tab.TimeRangePickerControl.DataStartUtc);
        });
    }

    /* A read that fails on another scope hides the note. Coming back to a scope whose start was read within the cache's life
       must show that start again, not stay hidden until the cache ages out. */
    [Fact]
    public async Task AHiddenNote_ComesBackOnACachedScope_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1w")!;
            await tab.RefreshJobsAsync();
            Assert.Equal(store.Seeded.OldestA, tab.TimeRangePickerControl.DataStartUtc);

            /* What a failed read on another scope leaves behind, with this scope's read still cached. */
            tab.TimeRangePickerControl.DataStartUtc = null;

            await tab.RefreshJobsAsync();

            Assert.Equal(store.Seeded.OldestA, tab.TimeRangePickerControl.DataStartUtc);
            Assert.Contains("\nData starts ", Notes(tab.TimeRangePickerControl), StringComparison.Ordinal);
        });
    }

    /* #10112: the note's read used to start after the rows were bound, so a first open waited for the page read and then for it. A held
       lock on the server list keeps the page read waiting (it joins the list for names); the note's read must be running anyway, at
       its own statement, and it starts none on a scope it read a moment ago. */
    [Fact]
    public async Task TheDataStartsRead_StartsBesideThePageRead_AndANewLoadOfACachedScopeStartsNone_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        var observed = new int[3];

        StaTestThread.Run(async () =>
        {
            var tab = Tab(store.Viewer);
            tab.TimeRangePickerControl.Value = TimeRangePresets.Find("1w")!;

            await using var holder = new NpgsqlConnection(store.ConnectionString);
            await holder.OpenAsync(ct);
            await using var tx = await holder.BeginTransactionAsync(ct);
            await using (var lockIt = new NpgsqlCommand("LOCK TABLE collect.servers IN ACCESS EXCLUSIVE MODE", holder, tx))
            {
                await lockIt.ExecuteNonQueryAsync(ct);
            }

            var first = tab.RefreshJobsAsync();
            Assert.True(await WaitForWaitersAsync(store.ConnectionString, PageReadText, 1, ct), "the page read is waiting on the lock");
            Assert.True(await WaitForWaitersAsync(store.ConnectionString, DataStartsReadText, 1, ct), "the Data starts read runs while the page read waits");
            Assert.False(first.IsCompleted, "the page read has not finished");
            await tx.RollbackAsync(ct);
            await first;
            Assert.Equal(store.Seeded.OldestA, tab.TimeRangePickerControl.DataStartUtc);

            /* The scope was read a moment ago: the next load starts no read for it, with the page read held again. */
            await using var holder2 = new NpgsqlConnection(store.ConnectionString);
            await holder2.OpenAsync(ct);
            await using var tx2 = await holder2.BeginTransactionAsync(ct);
            await using (var lockAgain = new NpgsqlCommand("LOCK TABLE collect.servers IN ACCESS EXCLUSIVE MODE", holder2, tx2))
            {
                await lockAgain.ExecuteNonQueryAsync(ct);
            }

            var second = tab.RefreshJobsAsync();
            Assert.True(await WaitForWaitersAsync(store.ConnectionString, PageReadText, 1, ct), "the second page read is waiting on the lock");
            await Task.Delay(1500, ct);
            observed[0] = await WaitersAsync(store.ConnectionString, DataStartsReadText, ct);
            await tx2.RollbackAsync(ct);
            await second;
            observed[1] = tab.TimeRangePickerControl.DataStartUtc == store.Seeded.OldestA ? 1 : 0;
        });

        Assert.Equal(0, observed[0]);
        Assert.Equal(1, observed[1]);
    }

    /* #10112: the one statement that replaced several must answer what they answered, at every scope: a run copied from msdb that sits
       before its first collection, a server on its own time zone, a server the store holds history for that is not registered (the fleet's
       oldest collection counts it, its oldest run does not), and a store with no history at all. */
    [Fact]
    public async Task TheDataStartsRead_EqualsTheOldStatements_AtEveryScope_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await Store.CreateAsync(ct);
        const int Unregistered = -834219;
        var pacific = TimeZoneInfo.FindSystemTimeZoneById("Pacific Standard Time");
        await store.AddRunAsync(4, ServerA, store.Seeded.OldestA, store.Seeded.OldestA.AddDays(-7), ct);
        await store.AddClockAsync(ServerB, pacific.Id, -480, store.Seeded.FirstB, ct);
        await store.AddRunAsync(5, Unregistered, store.Seeded.OldestA.AddDays(-10), store.Seeded.OldestA.AddDays(-12), ct);

        await using var oracle = new NpgsqlConnection(store.ConnectionString);
        await oracle.OpenAsync(ct);
        foreach (int? scope in new int?[] { null, ServerA, ServerB, Unregistered })
        {
            var expected = await JobHistoryOldestRetainedOracle.ExpectedAsync(oracle, store.Viewer, scope, ct);
            Assert.NotNull(expected);
            Assert.Equal(expected, await store.Viewer.GetJobHistoryOldestRetainedAsync(scope, ct));
        }

        await using var empty = await ScratchPostgres.CreateAsync(Environment.GetEnvironmentVariable("DARLING_TEST_PG")!, ct);
        await using var emptyViewer = new ViewerDataService(empty.ConnectionString);
        await using var emptyOracle = new NpgsqlConnection(empty.ConnectionString);
        await emptyOracle.OpenAsync(ct);
        Assert.Null(await JobHistoryOldestRetainedOracle.ExpectedAsync(emptyOracle, emptyViewer, null, ct));
        Assert.Null(await emptyViewer.GetJobHistoryOldestRetainedAsync(null, ct));
        Assert.Null(await emptyViewer.GetJobHistoryOldestRetainedAsync(ServerA, ct));
    }

    /* #10112: the clocks are read only when a run is found. A store with no run answers null whatever the clocks read would do, and leaves
       no read behind that nobody awaits: App.OnUnobservedTaskException logs a faulted one as an Error. The clocks relation is gone here, so
       a read of it would fail. */
    [Fact]
    public async Task AStoreWithNoRun_AnswersNull_AndLeavesNoClocksReadUnobserved_AgainstDevPostgres()
    {
        var ct = TestContext.Current.CancellationToken;
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live Job History picker data-start tests.");

        var unobserved = new List<Exception>();
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            foreach (var inner in args.Exception.Flatten().InnerExceptions)
            {
                if (inner.StackTrace?.Contains(nameof(DarlingServerClocksReader), StringComparison.Ordinal) == true)
                {
                    lock (unobserved)
                    {
                        unobserved.Add(inner);
                    }
                }
            }
        }

        await using var empty = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(empty.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await using var drop = new NpgsqlCommand("DROP TABLE collect.server_properties CASCADE", connection);
            await drop.ExecuteNonQueryAsync(ct);
        }

        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await using (var viewer = new ViewerDataService(empty.ConnectionString))
            {
                Assert.Null(await viewer.GetJobHistoryOldestRetainedAsync(null, ct));
                Assert.Null(await viewer.GetJobHistoryOldestRetainedAsync(ServerA, ct));
            }

            await Task.Delay(500, ct);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            await Task.Delay(50, ct);
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }

        Assert.Empty(unobserved);
    }

    /* The page's statement drives off job_history through active_servers; the note's read, on a store with no oldest-run rollup, reaches
       the server list through its fleet statement's lateral join. */
    private const string PageReadText = "%active_servers AS%";
    private const string DataStartsReadText = "%SELECT run_datetime FROM job_history WHERE server_id = s.server_id%";

    private static async Task<int> WaitersAsync(string connectionString, string queryLike, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE $1", connection);
        command.Parameters.AddWithValue(queryLike);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<bool> WaitForWaitersAsync(string connectionString, string queryLike, int atLeast, CancellationToken ct)
    {
        var until = DateTime.UtcNow.AddSeconds(15);
        while (DateTime.UtcNow < until)
        {
            if (await WaitersAsync(connectionString, queryLike, ct) >= atLeast)
            {
                return true;
            }

            await Task.Delay(100, ct);
        }

        return false;
    }
}
