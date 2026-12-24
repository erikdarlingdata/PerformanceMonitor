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
using Xunit;

namespace Darling.Tests;

/// <summary>#12948: a Viewer screen with no rows says nothing happened only when the collector behind it watched the range.</summary>
/* #1776 own-store: this fact mints its own scratch database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class ViewerEmptyClaimsLiveTests
{
    private const int Watched = 9301;
    private const int Stopped = 9302;
    private const int Failed = 9303;
    private const string NoJobs = "No job runs recorded in the selected time range";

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

            int[] cardIds = [Watched, Stopped, Failed];
            var sqlCards = await viewer.ReadCardsWatchedAsync(cardIds, new HashSet<int>(), end, ct);
            var postgresCards = await viewer.ReadCardsWatchedAsync(cardIds, cardIds.ToHashSet(), end, ct);
            foreach (var (id, job, procedures, zero, flagsRead) in new (int, string, string?, string, bool)[]
            {
                (Watched, NoJobs, null, "0", true),
                (Stopped, "Only ", null, "--", true),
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

                    /* A screen that read raw rows also says when only part of the range was watched. */
                    var raw = await viewer.EmptyRangeClaimAsync(id, collector, start, end, readRaw: true, ct);
                    Assert.Equal(id == Stopped ? "Only " : claim, id == Stopped ? raw?[..5] : raw);
                }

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
                Assert.Equal((starts is null, starts is null), (waits.Duration is null, waits.Blocked is null));
                var withRows = await viewer.CurrentWaitsUnwatchedAsync(id, hasDuration: true, hasBlocked: false, start, end, At);
                Assert.Equal((null, waits.Blocked), withRows);

                await using (var tag = new NpgsqlCommand("INSERT INTO config.query_tags (name) SELECT 'fixture' WHERE NOT EXISTS (SELECT 1 FROM config.query_tags)", connection)) await tag.ExecuteNonQueryAsync(ct);
                var byTag = await viewer.GetQueryTagRollupDataAsync([id], hour, end, ct);
                var deadlocks = QueryTagUsageView.Build(byTag, [(id, "s" + id)], allServers: false, tagFilter: null).Tables.Single(t => t.Section == "deadlocks");
                Assert.StartsWith(starts ?? "No deadlock graphs in the window.", deadlocks.Message, StringComparison.Ordinal);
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
            Assert.Equal(expected != HealthSeverity.Unknown, card.HasMemoryPressure.HasValue);
        }

        Assert.Equal(
            new[] { FleetHealthBand.Healthy, FleetHealthBand.Healthy, FleetHealthBand.Healthy },
            new[] { Quiet, Stale, StaleWaiters }.Select(id => service.Cards.Single(c => c.ServerId == id).Band).ToArray());
    }

    [Fact]
    public void Recommendations_AreAllClear_OnlyAfterAnAnalysisPass()
    {
        Assert.Equal("All clear. No current recommendations.", RecommendationsViewModel.FromFindings([], "s").EmptyMessage);
        Assert.Equal("No analysis has finished yet.", RecommendationsViewModel.FromFindings([], "s", noPassYet: true).EmptyMessage);
        Assert.Equal("The analysis state could not be read.", RecommendationsViewModel.FromFindings([], "s", stateReadFailed: true).EmptyMessage);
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
        const int Added = 9311, AddedNoRun = 9312, CaughtUp = 9313, SessionLost = 9314, NoRunBefore = 9315, ThresholdOff = 9316;
        await using (var seed = new NpgsqlCommand("""
            WITH s AS (
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
                SELECT id, 's' || id, 's' || id, TRUE, 16, $1 - make_interval(days => CASE WHEN id IN (9311, 9312) THEN 3 ELSE 30 END), $1
                FROM generate_series(9311, 9316) AS id
            ), runs AS (
                SELECT 9311 AS id, h * 60 AS mins, 'SUCCESS' AS status, NULL AS note FROM generate_series(0, 71) AS h
                UNION ALL
                SELECT id, m, 'SUCCESS', NULL FROM generate_series(9313, 9316) AS id, generate_series(0, 25, 5) AS m
                UNION ALL
                SELECT id, 80, 'SUCCESS', NULL FROM unnest(ARRAY[9313, 9314, 9316]) AS id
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
        Assert.Equal(new[] { CaughtUp }, await WatchedOverAsync(TimeSpan.FromHours(1), CaughtUp, SessionLost, NoRunBefore, ThresholdOff));
    }

    /// <summary>Hourly runs over the day (both ends) for the range screens, and a run every five minutes for the cards' hour.</summary>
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
                FROM unnest(ARRAY['job_history', 'procedure_stats', 'query_stats', 'query_store', 'trace_flags', 'waiting_tasks']) AS c, generate_series(0, 24) AS h
                UNION ALL
                SELECT c, $1 - make_interval(mins => m), m >= 30
                FROM unnest(ARRAY['blocked_process_report', 'dmv_blocking_snapshot', 'deadlocks', 'pg_blocking', 'pg_database_stats']) AS c, generate_series(0, 60, 5) AS m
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
