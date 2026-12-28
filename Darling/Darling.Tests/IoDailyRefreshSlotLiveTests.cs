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
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13613: the two io dailies refresh at a fixed UTC time with a one-hour end offset, so a finished day is in the
/// summary the same night. Run against the real policy jobs of a scratch store.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test here goes through
   ScratchPostgres.CreateAsync, which reaches DARLING_TEST_PG only to CREATE and DROP its own database and then
   works entirely inside it, so it cannot race the live collection. */
public sealed class IoDailyRefreshSlotLiveTests
{
    private const int ServerId = -1361301;
    private const string ServerName = "io-daily-slot";
    private const long Hour = 3600L;
    private const long Day = 86400L;

    private const string QueryDaily = TimescaleSupport.QueryStatsIoDailyView;
    private const string ProcedureDaily = TimescaleSupport.ProcedureStatsIoDailyView;

    /// <summary>A new policy is due at once, and after the scheduler has run it the next run is on the slot.</summary>
    [Fact]
    public async Task ANewStore_RunsBothIoDailiesAtOnce_AndThenOnTheirFixedSlots()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #13613 tests need TimescaleDB.");

            await AssertOnSlotAsync(connection, QueryDaily, new TimeSpan(1, 34, 0), ct);
            await AssertOnSlotAsync(connection, ProcedureDaily, new TimeSpan(1, 44, 0), ct);

            var other = await JobAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, ct);
            Assert.Equal(Day, other.EndOffsetSeconds);
            Assert.False(other.FixedSchedule);

            var now = await NowAsync(connection, ct);
            foreach (var view in new[] { QueryDaily, ProcedureDaily })
            {
                var job = await JobAsync(connection, view, ct);
                Assert.True(job.NextStart is null || job.NextStart <= now, $"{view} is first due at {job.NextStart:u}, now is {now:u}");
            }

            // Only these two jobs run, so the scheduler has nothing else to do in this store.
            await ExecuteAsync(connection, $"SELECT alter_job(job_id, scheduled => false) FROM timescaledb_information.jobs WHERE hypertable_name IS NULL OR hypertable_name NOT IN ('{QueryDaily}', '{ProcedureDaily}')", ct);
            await ScratchPostgres.StartSchedulerAsync(connection, ct);
            foreach (var view in new[] { QueryDaily, ProcedureDaily })
            {
                await TestWait.UntilAsync(
                    async () => await JobAsync(connection, view, ct) is { SuccessfulRuns: > 0, NextStart: { } next } && next > now,
                    $"the scheduler to finish the first run of {view}", TimeSpan.FromSeconds(120), ct);
                var next = (await JobAsync(connection, view, ct)).NextStart!.Value;
                Assert.Equal(TimescaleSupport.DailyRefreshStartTimeFor(view), next.TimeOfDay);
                Assert.True(next - await NowAsync(connection, ct) <= TimeSpan.FromDays(1), $"{view} is next due at {next:u}");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store made before #13613 has both jobs on a one-day end offset with no fixed schedule. The converge moves them
    /// once, leaves a paused one paused, and the ensure after it finds a matching policy.</summary>
    [Fact]
    public async Task TheConverge_MovesAnOldJobOntoItsSlotOnce_AndLeavesAPausedJobPaused()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #13613 tests need TimescaleDB.");

            foreach (var view in new[] { QueryDaily, ProcedureDaily })
            {
                var scheduled = view == QueryDaily ? "true" : "false";
                await ExecuteAsync(connection, $"SELECT alter_job(job_id, scheduled => {scheduled}, fixed_schedule => false, config => jsonb_set(config, '{{end_offset}}', to_jsonb('1 day'::text))) FROM timescaledb_information.jobs WHERE hypertable_name = '{view}' AND proc_name = '{TimescaleSupport.RefreshPolicyProcName}'", ct);
                var old = await JobAsync(connection, view, ct);
                Assert.Equal(Day, old.EndOffsetSeconds);
                Assert.False(old.FixedSchedule);
            }

            var otherBefore = await JobAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, ct);

            Assert.Equal(2, await TimescaleSupport.ConvergeDailyChildRefreshWindowAsync(connection, null, ct));
            await AssertOnSlotAsync(connection, QueryDaily, new TimeSpan(1, 34, 0), ct);
            await AssertOnSlotAsync(connection, ProcedureDaily, new TimeSpan(1, 44, 0), ct);
            var moved = await JobAsync(connection, QueryDaily, ct);
            Assert.True(moved.Scheduled);
            Assert.True(moved.NextStart > await NowAsync(connection, ct), $"the converge made the job due at {moved.NextStart:u}");
            Assert.False((await JobAsync(connection, ProcedureDaily, ct)).Scheduled, "the converge must never arm a paused job");
            Assert.Equal(otherBefore, await JobAsync(connection, TimescaleSupport.QueryStoreStatsDailyView, ct));
            Assert.Equal(0, await TimescaleSupport.ConvergeDailyChildRefreshWindowAsync(connection, null, ct));

            // A fixed schedule at another hour is stale too, although its minute is the shipped one.
            await ExecuteAsync(connection, $"SELECT alter_job(job_id, initial_start => initial_start + INTERVAL '5 hours') FROM timescaledb_information.jobs WHERE hypertable_name = '{QueryDaily}' AND proc_name = '{TimescaleSupport.RefreshPolicyProcName}'", ct);
            Assert.Equal(1, await TimescaleSupport.ConvergeDailyChildRefreshWindowAsync(connection, null, ct));
            await AssertOnSlotAsync(connection, QueryDaily, new TimeSpan(1, 34, 0), ct);

            var log = new CapturingTestLogger();
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, log, ct);
            Assert.DoesNotContain("setup failed", log.Joined, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The policy's own job materializes the newest finished day whole, and not the day after it. From 01:00 UTC on that day is
    /// yesterday. Before 01:00 the one-hour end offset still holds yesterday back, so it is the day before.
    /// </summary>
    [Fact]
    public async Task ThePolicysOwnRun_HoldsTheNewestFinishedDay_AndNotTheDayAfterIt()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #13613 tests need TimescaleDB.");

            var finished = NewestFinishedDay(await NowAsync(connection, ct));
            await SeedTwoDaysAsync(connection, finished, ct);
            await using (var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection))
            {
                refresh.Parameters.AddWithValue(finished);
                refresh.Parameters.AddWithValue(finished.AddDays(2));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            var job = await JobAsync(connection, QueryDaily, ct);
            await ExecuteAsync(connection, $"CALL run_job({job.JobId})", ct);

            Assert.Equal(24L, await SamplesAsync(connection, finished, ct));

            // A run that began before 01:00 UTC and ended after it may have seen one day more.
            if (NewestFinishedDay(await NowAsync(connection, ct)) == finished)
            {
                Assert.Equal(0L, await SamplesAsync(connection, finished.AddDays(1), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The daily ran while its hourly still lacked the day's last hour. The day then counts as not held: before and after the
    /// hourly has caught up, and until the daily has run again. The Daily Summary takes that day's queries from the hours,
    /// also when the day is old enough to have a stored count that was made from the short day.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(8)]
    public async Task ADayBuiltBeforeItsLastHour_CountsAsNotHeld_UntilTheDailyRunsAgain(int daysOld)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            Assert.SkipWhen(!await PrepareAsync(connection, scratch.ConnectionString, ct), "The live #13613 tests need TimescaleDB.");

            var day = NewestFinishedDay(await NowAsync(connection, ct)).AddDays(-daysOld);
            var next = day.AddDays(1);
            await SeedTwoDaysAsync(connection, day.AddDays(-1), ct);
            await using (var late = new NpgsqlCommand(@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES (1361300100, $1, $2, $3, 'db', 'LAST_HOUR_ONLY', '0x02', 10, 10, 1, 120)", connection))
            {
                late.Parameters.AddWithValue(next.AddMinutes(-20));
                late.Parameters.AddWithValue(ServerId);
                late.Parameters.AddWithValue(ServerName);
                await late.ExecuteNonQueryAsync(ct);
            }

            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, day.AddDays(-1), next.AddHours(-1), ct);
            await RefreshAsync(connection, QueryDaily, day.AddDays(-1), next, ct);
            await QueryStatsIoDailyCountPerDayReadLiveTests.InsertStoredAsync(connection, ServerId, day.AddDays(-1), 7, ct);
            await QueryStatsIoDailyCountPerDayReadLiveTests.InsertStoredAsync(connection, ServerId, day, 1, ct);
            var early = await CoverageAsync(scratch, ct);
            Assert.Equal(day, early.WholeThrough(QueryDaily));
            Assert.Equal(2L, await UniqueQueriesAsync(connection, early, day, next, ct));

            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, next.AddHours(-1), next, ct);
            var behind = await CoverageAsync(scratch, ct);
            Assert.Equal(day, behind.WholeThrough(QueryDaily));
            Assert.Equal(2L, await UniqueQueriesAsync(connection, behind, day, next, ct));
            Assert.Equal(daysOld > 0 ? 7L : 1L, await UniqueQueriesAsync(connection, behind, day.AddDays(-1), day, ct));

            await RefreshAsync(connection, QueryDaily, day.AddDays(-1), next, ct);
            await ExecuteAsync(connection, "DELETE FROM collect.query_stats_io_daily_cnt", ct);
            var whole = await CoverageAsync(scratch, ct);
            Assert.Equal(next, whole.WholeThrough(QueryDaily));
            Assert.Equal(2L, await UniqueQueriesAsync(connection, whole, day, next, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The probe of the refresh log can fail on its own. The end of the hourly is still known then.</summary>
    [Fact]
    public void WithoutTheRefreshLog_ADayTheHourlyDoesNotReachTheEndOf_IsStillNotHeld()
    {
        var day = new DateTime(2026, 1, 15, 0, 0, 0, DateTimeKind.Utc);
        DateTime? Through(DateTime hoursEnd) => new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoHourlyView] = day.AddDays(-3), [QueryDaily] = day.AddDays(-9) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All,
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsIoHourlyView] = hoursEnd, [QueryDaily] = day.AddDays(1) }).WholeThrough(QueryDaily);

        Assert.Equal(day, Through(day.AddHours(23)));
        Assert.Equal(day.AddDays(1), Through(day.AddDays(1)));
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<RollupCoverage> CoverageAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
    }

    /// <summary>The Daily Summary's unique queries of <paramref name="day"/>, over the hourly rollup.</summary>
    private static async Task<long> UniqueQueriesAsync(NpgsqlConnection connection, RollupCoverage coverage, DateTime day, DateTime end, CancellationToken ct)
    {
        await ExecuteAsync(connection, "DROP TABLE IF EXISTS pg_temp.slot_days; DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, $"PREPARE slot_days_q({DailySummaryRunBinder.PrepareTypes}) AS {DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, day)}", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE slot_days AS EXECUTE slot_days_q({await DailySummaryRunBinder.ExecuteArgsAsync(connection, ServerId, day, end, ct)})", ct);
        await using var read = new NpgsqlCommand("SELECT coalesce(sum(unique_queries), 0)::bigint FROM slot_days", connection);
        return Convert.ToInt64(await read.ExecuteScalarAsync(ct));
    }

    private static DateTime NewestFinishedDay(DateTime nowUtc) => nowUtc.AddHours(-1).Date.AddDays(-1);

    private static string BaseConnectionString()
    {
        var value = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(value),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #13613 tests.");
        return value!;
    }

    /// <summary>UTC session, as the store's own connections have: the refresh window of a timestamp column follows the session zone.</summary>
    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecuteAsync(connection, "SET timezone = 'UTC'", ct);
        return connection;
    }

    /// <summary>Migrates, enables TimescaleDB and builds every aggregate with its real policy while the scheduler is stopped.
    /// False when TimescaleDB is not available.</summary>
    private static async Task<bool> PrepareAsync(NpgsqlConnection connection, string connectionString, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);

        /* #1922: CREATE EXTENSION can end the backend it runs on, so it runs on the probe's own connection. */
        if (!await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            return false;
        }

        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return true;
    }

    /// <summary>One row an hour for <paramref name="day"/> and for the day after it.</summary>
    private static async Task SeedTwoDaysAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 1361300000 + h, $1::timestamp + (h * interval '1 hour') + interval '30 minutes', $2::int, $3::text, 'db', 'H1', '0x01', 10, 10, 1, 120
FROM generate_series(0, 47) AS h", connection);
        seed.Parameters.AddWithValue(day);
        seed.Parameters.AddWithValue(ServerId);
        seed.Parameters.AddWithValue(ServerName);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> SamplesAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, QueryDaily, ct);
        Assert.NotNull(materialization);
        await using var read = new NpgsqlCommand(
            $"SELECT coalesce(sum(sample_count), 0)::bigint FROM \"{materialization.Value.Schema}\".\"{materialization.Value.Name}\" WHERE server_id = $1 AND bucket = $2", connection);
        read.Parameters.AddWithValue(ServerId);
        read.Parameters.AddWithValue(day);
        return Convert.ToInt64(await read.ExecuteScalarAsync(ct));
    }

    private static async Task AssertOnSlotAsync(NpgsqlConnection connection, string view, TimeSpan startTime, CancellationToken ct)
    {
        var job = await JobAsync(connection, view, ct);
        Assert.Equal(Hour, job.EndOffsetSeconds);
        Assert.Equal(4 * Day, job.StartOffsetSeconds);
        Assert.Equal(Day, job.ScheduleSeconds);
        Assert.Equal(1, job.BucketsPerBatch);
        Assert.True(job.FixedSchedule, $"{view} has no fixed schedule");
        Assert.Equal(startTime, job.InitialStart?.TimeOfDay);
    }

    private static async Task<DateTime> NowAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand("SELECT clock_timestamp() AT TIME ZONE 'UTC'", connection);
        return (DateTime)(await read.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private sealed record JobState(
        int JobId, long? StartOffsetSeconds, long? EndOffsetSeconds, long ScheduleSeconds, int? BucketsPerBatch, bool FixedSchedule,
        DateTime? InitialStart, bool Scheduled, DateTime? NextStart, long SuccessfulRuns);

    /// <summary>The view's refresh job. Times are UTC, and a <c>next_start</c> of <c>-infinity</c> (due at once) reads as null.</summary>
    private static async Task<JobState> JobAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var read = new NpgsqlCommand(@"
SELECT j.job_id,
       EXTRACT(EPOCH FROM (j.config->>'start_offset')::interval)::bigint,
       EXTRACT(EPOCH FROM (j.config->>'end_offset')::interval)::bigint,
       EXTRACT(EPOCH FROM j.schedule_interval)::bigint,
       (j.config->>'buckets_per_batch')::int,
       j.fixed_schedule, j.initial_start AT TIME ZONE 'UTC', j.scheduled,
       CASE WHEN isfinite(j.next_start) THEN j.next_start AT TIME ZONE 'UTC' END,
       coalesce(s.total_successes, 0)::bigint
FROM timescaledb_information.jobs AS j
LEFT JOIN timescaledb_information.job_stats AS s ON s.job_id = j.job_id
WHERE j.proc_name = 'policy_refresh_continuous_aggregate' AND j.hypertable_schema = 'collect' AND j.hypertable_name = $1", connection);
        read.Parameters.AddWithValue(view);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct), $"{view} has no refresh policy job");
        return new JobState(
            Convert.ToInt32(reader.GetValue(0)),
            reader.IsDBNull(1) ? null : reader.GetInt64(1),
            reader.IsDBNull(2) ? null : reader.GetInt64(2),
            reader.GetInt64(3),
            reader.IsDBNull(4) ? null : reader.GetInt32(4),
            reader.GetBoolean(5),
            reader.IsDBNull(6) ? null : reader.GetDateTime(6),
            reader.GetBoolean(7),
            reader.IsDBNull(8) ? null : reader.GetDateTime(8),
            reader.GetInt64(9));
    }
}
