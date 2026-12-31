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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#12948: a Viewer screen with no rows says nothing happened only when the collector behind it watched the range.</summary>
/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres. The collection is for the theme its windows need (#8395). */
[Collection("viewer-time-statics")]
public sealed class ViewerEmptyClaimsLiveTests
{
    private const int Watched = 9301;
    private const int Stopped = 9302;
    private const int Failed = 9303;
    private const string NoJobs = "No job runs recorded in this window.";

    [Fact]
    public async Task AnEmptyScreen_ClaimsNothingHappened_OnlyForAWatchedRange()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Viewer empty-claim cases.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var now = DateTime.UtcNow;
            var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
            var start = end.AddHours(-24);
            await SeedAsync(connection, end, ct);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            /* Runs that stored rows, and no row left: a screen on raw rows says they are gone, one on a rollup does not. */
            await using (var purged = new NpgsqlCommand("""
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                VALUES (9304, 's9304', 's9304', TRUE, 16, $1 - INTERVAL '30 days', $1 - INTERVAL '30 days');
                """.Replace("$1", $"TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}'", StringComparison.Ordinal) + $"""
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT 900000 + row_number() OVER (), 9304, 's9304', c, TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - make_interval(mins => m), 10, 'SUCCESS', 5
                FROM unnest(ARRAY['procedure_stats', 'query_stats', 'query_store']) AS c, generate_series(0, 1440, 5) AS m;
                """, connection))
            {
                await purged.ExecuteNonQueryAsync(ct);
            }

            foreach (var collector in new[] { "procedure_stats", "query_stats", "query_store" })
            {
                Assert.Contains("no longer stored", await viewer.EmptyRangeClaimAsync(9304, collector, start, end, readRaw: true, ct), StringComparison.Ordinal);
                Assert.Null(await viewer.EmptyRangeClaimAsync(9304, collector, start, end, readRaw: false, ct));
            }

            /* #13021: a range that ends before the run history starts, on a server that was there then. */
            await using (var older = new NpgsqlCommand("UPDATE collect.servers SET created_date = created_date - INTERVAL '3 years' WHERE server_id = 9304", connection))
            {
                await older.ExecuteNonQueryAsync(ct);
            }

            Assert.StartsWith("The run history no longer covers this range",
                await viewer.EmptyRangeClaimAsync(9304, "query_stats", start.AddYears(-1), end.AddYears(-1), readRaw: false, ct), StringComparison.Ordinal);

            /* #13514: a removed server (9398, no registry row) and a disabled one (9399) keep their last stored status. */
            await using (var agents = new NpgsqlCommand($"""
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                VALUES (9399, 's9399', 's9399', FALSE, 16, TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}', TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}');
                INSERT INTO collect.agent_status (collection_id, collection_time, server_id, server_name, agent_running)
                SELECT id, TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}', id, 's' || id, id = {Watched}
                FROM unnest(ARRAY[{Watched}, 9398, 9399]) AS id;
                """, connection))
            {
                await agents.ExecuteNonQueryAsync(ct);
            }

            Assert.Equal(Watched, Assert.Single(await viewer.GetAgentStatusAsync(cancellationToken: ct)).ServerId);

            /* #13537: an empty answer under a filter says that nothing matched, not that no job ran. */
            Assert.StartsWith("No job runs match", JobHistoryTab.EmptyNote(Watched, null, null, filtered: true), StringComparison.Ordinal);

            int[] cardIds = [Watched, Stopped, Failed];
            var sqlCards = await viewer.ReadCardsWatchedAsync(cardIds, new HashSet<int>(), end, ct);
            var postgresCards = await viewer.ReadCardsWatchedAsync(cardIds, cardIds.ToHashSet(), end, ct);
            foreach (var (id, job, procedures, zero, flagsRead) in new (int, string, string?, string, bool)[]
            {
                (Watched, NoJobs, null, "0", true),
                (Stopped, "Only ", "Only ", "--", true),
                (Failed, "The job_history collector ran 24 times in this range and no run succeeded", "The {0} collector ran 24 times in this range and no run succeeded", "--", false),
            })
            {
                var note = JobHistoryTab.EmptyNote(id, null, await viewer.JobHistoryEmptyClaimAsync(id, null, start, end, ct));
                Assert.StartsWith(job, note, StringComparison.Ordinal);

                foreach (var collector in new[] { "procedure_stats", "query_stats", "query_store" })
                {
                    var claim = await viewer.EmptyRangeClaimAsync(id, collector, start, end, readRaw: false, ct);
                    if (procedures is null)
                    {
                        Assert.Null(claim);
                    }
                    else
                    {
                        Assert.StartsWith(procedures.Replace("{0}", collector, StringComparison.Ordinal), claim, StringComparison.Ordinal);
                    }

                    /* These runs stored nothing, so a screen that read raw rows says the same. */
                    Assert.Equal(claim, await viewer.EmptyRangeClaimAsync(id, collector, start, end, readRaw: true, ct));
                }

                /* #13021: Recommendations with no finding, after a fresh pass and after one two days old. */
                static string Minute(DateTime at) => $"{at:yyyy-MM-dd HH:mm}";
                var fresh = await viewer.UnwatchedAnalysisNoteAsync(id, isPostgres: false, new(false, null, end), Minute, ct);
                var stale = await viewer.UnwatchedAnalysisNoteAsync(id, isPostgres: false, new(false, null, end.AddDays(-2)), Minute, ct);
                if (id == Watched)
                {
                    Assert.Null(fresh);
                    Assert.Equal($"The last analysis finished on {Minute(end.AddDays(-2))}, so newer data has not been analyzed.", stale);

                    /* #13040: a pass five hours old is late at the default interval and on time at six hours. */
                    async Task<string?> FiveHoursOldAsync(int minutes)
                    {
                        await using var set = new NpgsqlCommand(
                            "INSERT INTO config.config_alert_settings (id, analysis_interval_minutes) VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET analysis_interval_minutes = EXCLUDED.analysis_interval_minutes", connection);
                        set.Parameters.AddWithValue(minutes);
                        await set.ExecuteNonQueryAsync(ct);
                        return await viewer.UnwatchedAnalysisNoteAsync(id, isPostgres: false, new(false, null, end.AddHours(-5)), Minute, ct);
                    }

                    Assert.StartsWith("The last analysis finished on", await FiveHoursOldAsync(30), StringComparison.Ordinal);
                    Assert.Null(await FiveHoursOldAsync(360));
                    /* A PostgreSQL server is judged on pg_database_stats, which ran in the last hour only. */
                    Assert.StartsWith("Only ", await viewer.UnwatchedAnalysisNoteAsync(id, isPostgres: true, new(false, null, end), Minute, ct), StringComparison.Ordinal);
                }
                else
                {
                    Assert.StartsWith(id == Stopped ? "Only " : "The wait_stats collector ran", fresh, StringComparison.Ordinal);
                    Assert.DoesNotContain("nothing was found", fresh, StringComparison.Ordinal);
                    Assert.Equal(fresh, stale);
                }

                /* #13021: the Block Chain message. */
                var chain = await viewer.NoBlockChainTextAsync(id, 57, pairRows: 0, end.AddHours(-1), end, t => $"{t:yyyy-MM-dd HH:mm}");
                Assert.StartsWith("No reconstructable blocking chain for SPID 57 in this window.", chain, StringComparison.Ordinal);
                Assert.Equal(id == Watched, chain.Contains("The session may not have been blocked", StringComparison.Ordinal));
                Assert.Equal(id == Stopped, chain.Contains("Only ", StringComparison.Ordinal));
                Assert.Equal(id == Failed, chain.Contains("no run succeeded", StringComparison.Ordinal));
                Assert.Contains("The session may not have been blocked", await viewer.NoBlockChainTextAsync(id, 57, pairRows: 3, end.AddHours(-1), end, t => $"{t:HH:mm}"), StringComparison.Ordinal);

                CheckWindows(viewer, id, start, end);

                /* #13021: the web and the tool say it for a range with no vacuum advice. */
                await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
                using var advice = System.Text.Json.JsonDocument.Parse(System.Text.Json.JsonSerializer.Serialize(
                    await PerformanceMonitor.Darling.Service.Mcp.DarlingMcpPgAutovacuumTools.BuildRecommendationsAsync(store, id, start, end, null, ct)));
                Assert.Equal(id == Watched ? "all_clear" : id == Stopped ? "partly_watched" : "every_run_failed",
                    advice.RootElement.GetProperty("window").GetProperty("state").GetString());

                Assert.Equal(flagsRead, await viewer.TraceFlagsEmptyClaimAsync(id, ct) is null);

                foreach (var isPostgres in new[] { false, true })
                {
                    var card = new ServerSummaryItem { ServerId = id, IsPostgres = isPostgres, PgDeadlockIntervals = isPostgres ? 5 : 0, PgBlockingCapturesTotal = isPostgres ? 6 : 0 };
                    (isPostgres ? postgresCards : sqlCards)(card);
                    Assert.Equal(zero, card.DeadlockDisplay);
                    Assert.Equal(isPostgres && zero == "0" ? "0 captures" : zero, card.BlockingDisplay);
                    /* The dot and the rate follow the value on both engines: no green dot beside a "--". */
                    card.BlockingWindow = card.DeadlockWindow = TimeSpan.FromHours(1);
                    var measured = zero == "0";
                    var band = measured ? HealthSeverity.Healthy : HealthSeverity.Unknown;
                    Assert.Equal((band, measured), (card.DeadlockSeverity, card.DeadlockRatePerHour.HasValue));
                    Assert.Equal((band, measured), (card.BlockingSeverity, card.BlockingRatePerHour.HasValue));

                    card.DeadlockCount = 2;
                    Assert.Equal("2", card.DeadlockDisplay);
                }
            }

            /* Blocking Stats, Current Waits and Resource use by tag over the hour the blocking collectors run in. */
            foreach (var (id, count, starts) in new (int, string, string?)[]
            {
                (Watched, "0", null), (Stopped, "--", "Only "), (Failed, "--", "The deadlocks collector ran"),
            })
            {
                static string At(DateTime at) => at.ToString("s");
                var hour = end.AddHours(-1);
                var stats = await viewer.BlockingStatsUnwatchedAsync(id, hasBlocking: false, hasDeadlocks: false, hour, end, At);
                Assert.Equal((count, count), (ViewerServerTab.CountOrUnwatched(0, stats.Blocking), ViewerServerTab.CountOrUnwatched(0, stats.Deadlocks)));
                Assert.Equal("1", ViewerServerTab.CountOrUnwatched(1, stats.Deadlocks));
                Assert.Equal((null, null), await viewer.BlockingStatsUnwatchedAsync(id, hasBlocking: true, hasDeadlocks: true, hour, end, At));

                var waits = await viewer.CurrentWaitsUnwatchedAsync(id, hasDuration: false, hasBlocked: false, start, end, At);
                Assert.Equal(starts is null, waits.Duration is null);
                /* A watched range with nothing blocked says so, and an unwatched one keeps its own reason (#13802). */
                Assert.Equal(waits.Duration ?? PerformanceMonitor.Ui.BlockedSessionsEmptyText.For(databasesPicked: false), waits.Blocked);
                var withRows = await viewer.CurrentWaitsUnwatchedAsync(id, hasDuration: true, hasBlocked: false, start, end, At);
                Assert.Equal((null, waits.Blocked), withRows);

                await using (var tag = new NpgsqlCommand("INSERT INTO config.query_tags (name) SELECT 'fixture' WHERE NOT EXISTS (SELECT 1 FROM config.query_tags)", connection)) await tag.ExecuteNonQueryAsync(ct);
                var byTag = await viewer.GetQueryTagRollupDataAsync([id], hour, end, ct);
                var deadlocks = QueryTagUsageView.Build(byTag, [(id, "s" + id)], allServers: false, tagFilter: null).Tables.Single(t => t.Section == "deadlocks");
                Assert.StartsWith(starts ?? "None in this time range.", deadlocks.Message, StringComparison.Ordinal);
            }

            /* All Servers: the first server that was not watched to the end is named. */
            var servers = new ViewerDataService.JobHistoryServers([new(Watched, "s-watched"), new(Failed, "s-failed")], new HashSet<int>());
            Assert.StartsWith("s-failed: The job_history collector ran", await viewer.JobHistoryEmptyClaimAsync(null, servers, start, end, ct), StringComparison.Ordinal);
            /* Past the first eight, and with a later server also unwatched, the first in list order is still the one named. */
            var many = new ViewerDataService.JobHistoryServers(
                [.. Enumerable.Range(0, 9).Select(i => new JobHistoryFilterChoices.ServerChoice(Watched, "s-watched" + i)), new(Stopped, "s-stopped"), new(Failed, "s-failed")], new HashSet<int>());
            Assert.StartsWith("s-stopped: Only ", await viewer.JobHistoryEmptyClaimAsync(null, many, start, end, ct), StringComparison.Ordinal);
            using (var cancelled = new CancellationTokenSource())
            {
                await cancelled.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => viewer.JobHistoryEmptyClaimAsync(null, many, start, end, cancelled.Token));
            }

            /* A server with no SQL Agent has no collector to judge. */
            Assert.Null(await viewer.JobHistoryEmptyClaimAsync(null, servers with { AzureSqlDatabaseIds = new HashSet<int> { Failed } }, start, end, ct));

            await AssertServiceCardsAsync(connection, scratch.ConnectionString, end, ct);
            await AssertCardStartsAsync(connection, scratch.ConnectionString, end, ct);

            /* A store whose marker cannot be read says so, and a server with no pass yet stays null. */
            Assert.Null(await viewer.GetAnalysisStateAsync(Watched));
            await using (var drop = new NpgsqlCommand("ALTER TABLE collect.analysis_state RENAME TO analysis_state_gone", connection))
            {
                await drop.ExecuteNonQueryAsync(ct);
            }

            Assert.True((await viewer.GetAnalysisStateAsync(Watched))?.ReadFailed);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    /// <summary>#13253: a comparison baseline with no rows says why, and only one that was watched and is held lets a row be NEW.</summary>
    [Fact]
    public async Task AnEmptyBaseline_SaysWhy_AndLetsARowBeNewOnlyWhenWatchedAndHeld()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Viewer empty-baseline cases.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        var start = end.AddHours(-24);
        await SeedAsync(connection, end, ct);
        /* 9304's runs stored rows that are gone. */
        await using (var purged = new NpgsqlCommand($"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            SELECT 9304, 's9304', 's9304', TRUE, 16, created_date, created_date FROM collect.servers WHERE server_id = {Watched};
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT 900000 + log_id, 9304, 's9304', collector_name, collection_time, 10, 'SUCCESS', 5
            FROM collect.collection_log WHERE server_id = {Watched};
            """, connection))
        {
            await purged.ExecuteNonQueryAsync(ct);
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        const string nothingCollected = "no data was collected";
        foreach (var (collector, readStart) in new (string, Func<int, DateTime, DateTime, CancellationToken, Task<DateTime?>>)[]
        {
            ("query_stats", viewer.GetQueryStatsWindowFloorAsync),
            ("procedure_stats", viewer.GetProcedureStatsWindowFloorAsync),
            ("query_store", viewer.GetQueryStoreWindowFloorAsync),
        })
        {
            async Task CheckAsync(int id, int daysBack, Task<DateTime?>? dataStart, string says, bool collectedNothing, bool isNew)
            {
                var baseline = (From: start.AddDays(-daysBack), To: end.AddDays(-daysBack));
                var (verdict, from) = await viewer.JudgeEmptyBaselineAsync(
                    id, collector, baseline.From, baseline.To, dataStart ?? readStart(id, baseline.From, baseline.To, ct), ct);
                var heldFrom = ComparisonBaselineNote.HeldFrom(true, baseline, from, RawWindowFloor.IsTruncated) is { } held ? $"{held:s}" : null;
                var text = ComparisonBaselineNote.EmptyBaseline(verdict, heldFrom);
                Assert.Contains(says, text, StringComparison.Ordinal);
                Assert.Equal((collectedNothing, isNew), (text.Contains(nothingCollected, StringComparison.Ordinal), ComparisonBaselineNote.NewStands(verdict, heldFrom)));
            }

            await CheckAsync(9304, 0, null, "no longer stored", collectedNothing: false, isNew: false);
            await CheckAsync(Watched, 0, null, "was watched", collectedNothing: false, isNew: true);
            await CheckAsync(Stopped, 0, null, "Only ", collectedNothing: false, isNew: false);
            await CheckAsync(Failed, 0, null, "no run succeeded", collectedNothing: true, isNew: false);
            await CheckAsync(Watched, 10, null, "did not run", collectedNothing: true, isNew: false);
            await CheckAsync(Watched, 31, null, "was added on", collectedNothing: true, isNew: false);

            /* A longer kept source holds the baseline, or its last part, for other databases. */
            await CheckAsync(9304, 0, Task.FromResult<DateTime?>(start), "was watched", collectedNothing: false, isNew: true);
            await using (var kept = new NpgsqlCommand($"""
                INSERT INTO collect.{(collector == "query_store" ? "query_store_stats" : collector)} (collection_id, collection_time, server_id, server_name, database_name)
                VALUES (1, $1, 9304, 's9304', 'other')
                """, connection))
            {
                kept.Parameters.AddWithValue(DateTime.SpecifyKind(start.AddHours(16), DateTimeKind.Unspecified));
                await kept.ExecuteNonQueryAsync(ct);
            }

            await CheckAsync(9304, 0, Task.FromResult<DateTime?>(start.AddHours(16)), $"{start.AddHours(16):s}", collectedNothing: false, isNew: false);
            await CheckAsync(9304, 0, Task.FromException<DateTime?>(new InvalidOperationException("planted")), "could not be read", collectedNothing: false, isNew: false);
        }
    }

    /// <summary>#13066: an empty capture-session surface says a watched range lost events, and an unwatched range gives only its own sentence.</summary>
    [Theory]
    [InlineData("blocked_process_report")]
    [InlineData("deadlocks")]
    public async Task AnEmptyCaptureSurface_SaysTheLoss_OnlyOverAWatchedRange(string collector)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live Viewer lost-events cases.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        await SeedAsync(connection, end, ct);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);

        Task<string?> SaidAsync(int id) => viewer.UnwatchedOrLossAsync(id, collector, null, "Nothing here.", end.AddHours(-1), end, at => $"<{at:HH:mm}>");
        async Task PlantAsync(string note)
        {
            await using var set = new NpgsqlCommand(
                "UPDATE collect.collection_log SET error_message = $1 WHERE collector_name = $2 AND status = 'SUCCESS' AND collection_time = $3", connection);
            set.Parameters.AddWithValue(note);
            set.Parameters.AddWithValue(collector);
            set.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end.AddMinutes(-40), DateTimeKind.Unspecified) });
            Assert.Equal(2, await set.ExecuteNonQueryAsync(ct));
        }

        Assert.Null(await SaidAsync(Watched));
        var unwatched = await SaidAsync(Stopped);
        Assert.StartsWith("Only ", unwatched, StringComparison.Ordinal);

        await PlantAsync("ring_buffer_evicted=12 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000");
        Assert.StartsWith("Nothing here, but the ring buffer lost events", await SaidAsync(Watched), StringComparison.Ordinal);
        Assert.Equal(unwatched, await SaidAsync(Stopped));

        await PlantAsync("ring_buffer_loss_unknown=1 ring_buffer_loss_window_s=60 ring_buffer_events_limit=1000");
        Assert.StartsWith($"Nothing here, but the collector run at <{end.AddMinutes(-40):HH:mm}> found", await SaidAsync(Watched), StringComparison.Ordinal);

        /* #14235: a failed lost-events read is no all-clear. */
        await DarlingMcpLossReadFailedLiveTests.BreakNotesAsync(connection, ct);
        Assert.NotNull(await SaidAsync(Watched));
        Assert.Equal(unwatched, await SaidAsync(Stopped));
    }

    /// <summary>#14230: an empty System Events grid or chart over a watched range says that a run read a cut-off ring buffer. Without such a run
    /// it keeps its own state, and an unwatched range gives only its own sentence.</summary>
    [Fact]
    public async Task AnEmptySystemEventsSurface_SaysTheRingBufferWasCutOff_OnlyOverAWatchedRange()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live System Events cut-off cases.");

        /* The judge allows a gap of up to 90 minutes, so the stopped server's runs end two hours back. */
        const int plain = 9311, cutOff = 9312, stopped = 9313;
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var seed = new NpgsqlCommand("""
            WITH s AS (
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, $1 - INTERVAL '30 days', $1 - INTERVAL '30 days'
                FROM unnest(ARRAY[9311, 9312, 9313]) AS id
                RETURNING server_id
            )
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
            SELECT row_number() OVER (), s.server_id, 's' || s.server_id, 'system_health_events', $1 - make_interval(mins => m), 10, 'SUCCESS',
                   CASE WHEN m = 150 AND s.server_id <> 9311 THEN 'ring_buffer_truncated=1 ring_buffer_events_hidden=40 newest_visible_event_age_s=600' END, 0
            FROM s CROSS JOIN generate_series(0, 3000, 5) AS m
            WHERE s.server_id <> 9313 OR m >= 120
            """, connection))
        {
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified) });
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        StaTestThread.Run(async () =>
        {
            var app = System.Windows.Application.Current ?? new System.Windows.Application { ShutdownMode = System.Windows.ShutdownMode.OnExplicitShutdown };
            System.Windows.ResourceDictionary[] theme =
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
                foreach (var id in new[] { plain, cutOff, stopped })
                {
                    var tab = new ViewerServerTab(viewer, new DarlingServer(id, "s" + id, "s" + id, true, 16));
                    try
                    {
                        foreach (var (name, load) in new[]
                        {
                            ("SevereErrors", "LoadSevereErrorsAsync"), ("SystemHealthEntries", "LoadSystemHealthEntriesAsync"), ("CorruptionEvents", "LoadSystemHealthChartsAsync"),
                        })
                        {
                            var message = (System.Windows.Controls.TextBlock)tab.FindName(name + "NoDataMessage");
                            var chart = name == "CorruptionEvents";
                            var own = name == "SevereErrors" ? message.Text : ViewerServerTab.SystemHealthEntriesEmptyText;
                            await (Task)typeof(ViewerServerTab).GetMethod(load, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(tab, [null])!;

                            var at = $"{name} on {id} said: {message.Text}";
                            Assert.True(message.Visibility == (chart && id == plain ? System.Windows.Visibility.Collapsed : System.Windows.Visibility.Visible), at);
                            Assert.True(message.Text.Contains("cut off", StringComparison.Ordinal) == (id == cutOff), at);
                            Assert.True(chart || message.Text == own == (id == plain), at);
                        }

                        if (id == cutOff)
                        {
                            /* A refresh keeps the sentence while its own read of the runs is still out. */
                            var grid = (System.Windows.Controls.DataGrid)tab.FindName("SystemHealthEntriesGrid");
                            var message = (System.Windows.Controls.TextBlock)tab.FindName("SystemHealthEntriesNoDataMessage");
                            var before = grid.ItemsSource;
                            Task refresh;
                            await using (var hold = await connection.BeginTransactionAsync(ct))
                            {
                                await using (var take = new NpgsqlCommand("LOCK TABLE collect.collection_log IN ACCESS EXCLUSIVE MODE", connection, hold))
                                {
                                    await take.ExecuteNonQueryAsync(ct);
                                }

                                refresh = (Task)typeof(ViewerServerTab).GetMethod("LoadSystemHealthEntriesAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(tab, [null])!;
                                await TestWait.UntilAsync(() => !ReferenceEquals(before, grid.ItemsSource), "the refreshed Entries grid", TimeSpan.FromSeconds(20), ct);
                                Assert.False(refresh.IsCompleted);
                                Assert.Contains("cut off", message.Text, StringComparison.Ordinal);
                                await hold.RollbackAsync(ct);
                            }

                            await refresh;
                            Assert.Contains("cut off", message.Text, StringComparison.Ordinal);
                        }
                    }
                    finally
                    {
                        tab.Dispose();
                    }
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
    }

    /// <summary>
    /// #13018: the memory dot is a reading only when a grant snapshot was taken in the card's window. The service card, the Viewer's fleet card
    /// and its one-server card agree, and a server with another calm reading keeps its Healthy band without it.
    /// </summary>
    [Fact]
    public async Task ACardsMemorySeverity_IsAReading_OnlyFromASnapshotInItsWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live memory severity table.");

        const int Quiet = 9321, Waiters = 9322, Stale = 9323, Never = 9324, Postgres = 9325, StaleWaiters = 9326;
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var now = DateTime.UtcNow;
        await using (var seed = new NpgsqlCommand("""
            WITH s AS (
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, engine_kind, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, CASE WHEN id = 9325 THEN 'postgres' END, $1 - INTERVAL '30 days', $1 - INTERVAL '30 days'
                FROM generate_series(9321, 9326) AS id
            ), l AS (
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT row_number() OVER (), id, 's' || id, 'cpu_utilization', $1 - make_interval(mins => m), 10, 'SUCCESS', 1
                FROM generate_series(9321, 9326) AS id, generate_series(1, 60) AS m WHERE id <> 9324
            ), c AS (
                INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
                SELECT id, $1 - INTERVAL '1 minute', id, 's' || id, $1 - INTERVAL '1 minute', 10, 5
                FROM unnest(ARRAY[9321, 9322, 9323, 9326]) AS id
            )
            INSERT INTO collect.memory_grant_stats (collection_id, collection_time, server_id, server_name, resource_semaphore_id, pool_id, granted_memory_mb, waiter_count, timeout_error_count_delta, forced_grant_count_delta)
            SELECT id, $1 - make_interval(mins => mins), id, 's' || id, 0, 1, 100, waiters, 0, 0
            FROM (VALUES (9321, 1, 0), (9322, 1, 3), (9323, 360, 0), (9326, 360, 3)) AS g(id, mins, waiters)
            """, connection))
        {
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(now, DateTimeKind.Unspecified) });
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        int[] ids = [Quiet, Waiters, Stale, Never, Postgres, StaleWaiters];
        var tiers = await viewer.GetDeadlockRateThresholdsAsync(ct);
        var service = await DarlingFleetReader.GetFleetOverviewAsync(postgres, now.AddHours(-1), now, nowUtc: now, cancellationToken: ct);
        var fleet = await viewer.GetServerSummariesAsync(ids.Select(id => new DarlingServer(id, "s" + id, "s" + id, true, null)).ToList(), now, tiers, ct);

        foreach (var (id, expected) in new[]
        {
            (Quiet, HealthSeverity.Healthy), (Waiters, HealthSeverity.Critical), (Stale, HealthSeverity.Unknown),
            (StaleWaiters, HealthSeverity.Unknown), (Never, HealthSeverity.Unknown), (Postgres, HealthSeverity.Unknown),
        })
        {
            var card = service.Cards.Single(c => c.ServerId == id);
            var one = await viewer.GetServerSummaryAsync(id, "s" + id, tiers, ct);
            Assert.Equal((id, expected, expected, expected), (id, card.MemorySeverity, fleet.Cards[id].MemorySeverity, one.MemorySeverity));
            Assert.Equal(expected != HealthSeverity.Unknown, card.MemoryWaiterCount.HasValue);
            double? granted = expected != HealthSeverity.Unknown ? 100 : null;
            Assert.Equal((id, granted, granted, granted), (id, card.GrantedMemoryMb, fleet.Cards[id].GrantedMemoryMb, one.GrantedMemoryMb));
            Assert.Equal(expected != HealthSeverity.Unknown, card.HasMemoryPressure.HasValue);
        }

        Assert.Equal(
            new[] { FleetHealthBand.Healthy, FleetHealthBand.Healthy, FleetHealthBand.Healthy },
            new[] { Quiet, Stale, StaleWaiters }.Select(id => service.Cards.Single(c => c.ServerId == id).Band).ToArray());
    }

    [Fact]
    public void Recommendations_AreAllClear_OnlyAfterAnAnalysisPass()
    {
        Assert.Contains("All clear", RecommendationsViewModel.FromFindings([], "s").EmptyMessage);
        Assert.Contains("No analysis", RecommendationsViewModel.FromFindings([], "s", noPassYet: true).EmptyMessage);
        Assert.Contains("could not be read", RecommendationsViewModel.FromFindings([], "s", stateReadFailed: true).EmptyMessage);
        Assert.Equal("Only a part was watched.", RecommendationsViewModel.FromFindings([], "s", unwatchedNote: "Only a part was watched.").EmptyMessage);
    }

    /// <summary>The fleet cards and get_server_summary call a zero measured only for the server that was watched.</summary>
    private static async Task AssertServiceCardsAsync(NpgsqlConnection connection, string connectionString, DateTime end, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(connectionString);
        /* get_server_summary answers "unavailable" for a server with no reading at all, so the failed one has a CPU row. */
        await using (var cpu = new NpgsqlCommand("""
            INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
            VALUES (1, $1, 9303, 's9303', $1, 10, 5)
            """, connection))
        {
            cpu.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            await cpu.ExecuteNonQueryAsync(ct);
        }

        /* Two PostgreSQL servers with the same flat deadlock counter: one watched to the end, one stopped halfway. */
        await using (var pg = new NpgsqlCommand($"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, engine_kind, created_date, modified_date)
            SELECT id, 's' || id, 's' || id, TRUE, 'postgres', TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - INTERVAL '30 days', TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - INTERVAL '30 days'
            FROM unnest(ARRAY[9305, 9306]) AS id;
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT 950000 + row_number() OVER (), id, 's' || id, 'pg_database_stats', TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - make_interval(mins => m), 10, 'SUCCESS', 1
            FROM unnest(ARRAY[9305, 9306]) AS id, generate_series(0, 60, 5) AS m WHERE id = 9305 OR m >= 30;
            INSERT INTO collect.pg_database_stats (collection_id, collection_time, server_id, server_name, database_name, deadlocks)
            SELECT 950000 + row_number() OVER (), TIMESTAMP '{end:yyyy-MM-dd HH:mm:ss}' - make_interval(mins => m), id, 's' || id, 'app', 12
            FROM unnest(ARRAY[9305, 9306]) AS id, generate_series(0, 60, 5) AS m WHERE id = 9305 OR m >= 30;
            """, connection))
        {
            await pg.ExecuteNonQueryAsync(ct);
        }

        var fleet = await DarlingFleetReader.GetFleetOverviewAsync(postgres, end.AddHours(-1), end, nowUtc: end, cancellationToken: ct);
        Assert.Equal((0L, 0L), ((long)fleet.TotalBlockingEvents, (long)fleet.TotalDeadlocks));
        foreach (var (id, measured) in new[] { (9305, true), (9306, false) })
        {
            var card = fleet.Cards.Single(c => c.ServerId == id);
            Assert.Equal(
                (0, measured, measured ? HealthSeverity.Healthy : HealthSeverity.Unknown, measured),
                (card.DeadlockCount, card.DeadlockMeasured, card.DeadlockSeverity, card.DeadlockRatePerHour.HasValue));
        }

        /* The totals are measured when any card is, and not when none is. */
        Assert.Equal((true, true), (fleet.TotalBlockingMeasured, fleet.TotalDeadlocksMeasured));
        var unwatched = DarlingFleetReader.BuildRollup(
            fleet.Cards.Where(c => c.ServerId is Stopped or Failed or 9306).ToList(), end, end.AddHours(-1), end);
        Assert.Equal((false, false, 0L, 0L), (unwatched.TotalBlockingMeasured, unwatched.TotalDeadlocksMeasured, unwatched.TotalBlockingEvents, unwatched.TotalDeadlocks));

        var mixed = DarlingFleetReader.BuildRollup(
            fleet.Cards.Where(c => c.ServerId is Watched or Stopped or Failed).ToList(), end, end.AddHours(-1), end);
        Assert.Equal((1, 1, 3), (mixed.BlockingServersMeasured, mixed.DeadlockServersMeasured, mixed.TotalServers));

        foreach (var (id, measured) in new[] { (Watched, true), (Stopped, false), (Failed, false) })
        {
            var card = JsonSerializer.SerializeToElement(fleet.Cards.Single(c => c.ServerId == id), McpHelpers.JsonOptions);
            foreach (var metric in new[] { "blocking", "deadlock" })
            {
                Assert.Equal(measured, card.GetProperty(metric + "_measured").GetBoolean());
                Assert.Equal(0, card.GetProperty(metric + "_count").GetInt32());
                Assert.Equal((int)(measured ? HealthSeverity.Healthy : HealthSeverity.Unknown), card.GetProperty(metric + "_severity").GetInt32());
                Assert.Equal(measured, card.TryGetProperty(metric + "_rate_per_hour", out var rate) && rate.ValueKind == JsonValueKind.Number);
            }

            var reply = await DarlingMcpHealthTools.GetServerSummary(postgres, "s" + id, cancellationToken: ct);
            using var summary = JsonDocument.Parse(reply);
            Assert.True(summary.RootElement.TryGetProperty("blocking_measured", out var blockingMeasured), reply);
            Assert.Equal((measured, measured), (blockingMeasured.GetBoolean(), summary.RootElement.GetProperty("deadlocks_measured").GetBoolean()));
        }
    }

    /// <summary>#12948: a card judges a server from the day it was added, and a late first run that caught up counts from the start.</summary>
    private static async Task AssertCardStartsAsync(NpgsqlConnection connection, string connectionString, DateTime end, CancellationToken ct)
    {
        const int Added = 9311, AddedNoRun = 9312, CaughtUp = 9313, SessionLost = 9314, NoRunBefore = 9315, ThresholdOff = 9316, SessionRestarted = 9317;
        await using (var seed = new NpgsqlCommand("""
            WITH s AS (
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, $1 - make_interval(days => CASE WHEN id IN (9311, 9312) THEN 3 ELSE 30 END), $1
                FROM generate_series(9311, 9317) AS id
            ), runs AS (
                SELECT 9311 AS id, h * 60 AS mins, 'SUCCESS' AS status, NULL AS note FROM generate_series(0, 71) AS h
                UNION ALL
                SELECT id, m, 'SUCCESS', CASE WHEN id = 9317 AND m = 25 THEN 'ring_buffer_loss_unknown=1' END FROM generate_series(9313, 9317) AS id, generate_series(0, 25, 5) AS m
                UNION ALL
                SELECT id, 80, 'SUCCESS', NULL FROM unnest(ARRAY[9313, 9314, 9316, 9317]) AS id
                UNION ALL
                SELECT 9314, 78, 'SESSION_MISSING', NULL
                UNION ALL
                SELECT 9316, 78, 'SUCCESS', 'blocked_process_threshold_off=1'
            )
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
            SELECT 950000 + row_number() OVER (), id, 's' || id, 'blocked_process_report', $1 - make_interval(mins => mins), 10, status, note, 0
            FROM runs
            """, connection))
        {
            seed.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(connectionString);
        async Task<int[]> WatchedOverAsync(TimeSpan range, params int[] ids)
        {
            var watched = await CardWatchReader.ReadAsync(postgres, ids, new HashSet<int>(), end - range, end, 30, ct);
            return ids.Where(id => CardWatchReader.BlockingWatched(watched, id, isPostgres: false)).ToArray();
        }

        Assert.Equal(new[] { Added }, await WatchedOverAsync(TimeSpan.FromDays(7), Added, AddedNoRun));
        Assert.Equal(new[] { CaughtUp }, await WatchedOverAsync(TimeSpan.FromHours(1), CaughtUp, SessionLost, NoRunBefore, ThresholdOff, SessionRestarted));
    }

    /// <summary>Hourly runs over the day (both ends) for the range screens, and a run every five minutes for the cards' hour.</summary>
    /// <summary>#13021: the drill-down and history windows with no row say how much of their range was watched, once.</summary>
    private static void CheckWindows(ViewerDataService viewer, int id, DateTime start, DateTime end) => StaTestThread.Run(async () =>
    {
        var app = System.Windows.Application.Current ?? new System.Windows.Application { ShutdownMode = System.Windows.ShutdownMode.OnExplicitShutdown };
        var theme = new System.Windows.ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            foreach (var (window, load, own) in new (System.Windows.Window, string, string)[]
            {
                (new WaitDrillDownWindow(viewer, id, "s", "PAGEIOLATCH_SH", start, end), "LoadDataAsync", "in this window."),
                (new WaitDrillDownWindow(viewer, id, "s", "LCK_M_X", start, end), "LoadDataAsync", "No query-level data found for LCK_M_X in this window."),
                (new WaitDrillDownWindow(viewer, id, "s", "SOS_SCHEDULER_YIELD", start, end), "LoadDataAsync", "No query snapshots found in this window."),
                (new ProcedureHistoryWindow(viewer, id, "Db", "dbo", "p", start, end), "LoadHistoryAsync", "No history data found for this procedure in this window."),
                (new QueryStatsHistoryWindow(viewer, id, "s", "Db", "0x11", "SELECT 1", start, end), "LoadHistoryAsync", "No history data found for this query in this window."),
                (new QueryStoreHistoryWindow(viewer, id, "s", "Db", 11, 22, "SELECT 1", start, end), "LoadHistoryAsync", "No history data found for this query in this window."),
            })
            {
                await (Task)window.GetType().GetMethod(load, System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.Invoke(window, [])!;
                var text = ((System.Windows.Controls.TextBlock)window.FindName("SummaryText")).Text;
                window.Close();
                if (id == Watched)
                {
                    Assert.EndsWith(own, text, StringComparison.Ordinal);
                }
                else
                {
                    Assert.Contains(id == Stopped ? "was watched" : "no run succeeded", text, StringComparison.Ordinal);
                    Assert.DoesNotContain(own, text, StringComparison.Ordinal);
                }
            }
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            WITH s AS (
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, $1 - INTERVAL '30 days', $1 - INTERVAL '30 days'
                FROM unnest(ARRAY[9301, 9302, 9303]) AS id
                RETURNING server_id
            ), runs AS (
                SELECT c AS collector, $1 - make_interval(hours => h) AS at, h >= 12 AS early
                FROM unnest(ARRAY['job_history', 'procedure_stats', 'query_stats', 'query_store', 'trace_flags', 'waiting_tasks', 'query_snapshots', 'pg_autovacuum_stats']) AS c, generate_series(0, 24) AS h
                UNION ALL
                SELECT c, $1 - make_interval(mins => m), m >= 30
                FROM unnest(ARRAY['blocked_process_report', 'dmv_blocking_snapshot', 'deadlocks', 'pg_blocking', 'pg_database_stats']) AS c, generate_series(0, 60, 5) AS m
                UNION ALL
                SELECT 'wait_stats', $1 - make_interval(mins => m), m >= 120 FROM generate_series(0, 300, 5) AS m
            )
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
            SELECT row_number() OVER (), s.server_id, 's' || s.server_id, runs.collector, runs.at, 10,
                   CASE WHEN s.server_id = 9303 THEN 'ERROR' ELSE 'SUCCESS' END, NULL, 0
            FROM s CROSS JOIN runs
            WHERE s.server_id <> 9302 OR runs.early
            """, connection);
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DateTime.SpecifyKind(end, DateTimeKind.Unspecified) });
        await command.ExecuteNonQueryAsync(ct);
    }
}
