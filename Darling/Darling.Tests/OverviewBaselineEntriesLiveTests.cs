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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10435: the stored Overview baselines. The service's hourly writer stores the day's CPU and I/O lane entries, and the Viewer draws
/// the band from the entry when there is one it can use and computes as before when there is not. Every fact runs on a fixed clock
/// (<see cref="Now"/>, or a clock the test moves itself for the budget) against a real store.
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <c>ScratchPostgres</c>, dropped
/// when the test ends, so nothing is left in the shared <c>live-postgres</c> store.</para>
/// </summary>
public sealed class OverviewBaselineEntriesLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to run the stored Overview baseline live tests (each mints its own scratch database).";

    private const int ServerA = -1043501;
    private const int ServerB = -1043502;

    /// <summary>Rows that end three days before <see cref="Now"/>: no rows in the last day, so the writer has no entry to write for it.</summary>
    private const int ServerQuiet = -1043503;

    /// <summary>06:00 UTC on the key day, past the writer's 00:15 margin.</summary>
    private static readonly DateTime Now = new(2026, 3, 20, 6, 0, 0, DateTimeKind.Unspecified);

    private static readonly DateTime KeyDay = Now.Date;

    private static readonly string[] Metrics = [MetricNames.IoLatencyChart, MetricNames.Cpu];

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheWriter_WritesEachMissingEntryOnce_FromTheMargin_AndSkipsWhatIsWritten()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, KeyDay.AddDays(3), ct);
        await SeedAsync(connection, ServerB, KeyDay.AddDays(3), ct);
        await SeedAsync(connection, ServerQuiet, KeyDay.AddDays(-3), ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var provider = new PgBaselineProvider(postgres);

        var early = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, KeyDay.AddMinutes(10), TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(false, 0, 0, 0, 0), early);
        Assert.Equal(0L, await ScalarAsync(connection, ct, "SELECT count(*) FROM collect.overview_baseline_entries"));

        var first = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, Now, TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 4, 0, 0, 0), first);
        Assert.Equal(4L, await EntryCountAsync(connection, KeyDay, ct));
        Assert.Equal(0L, await ScalarAsync(connection, ct, "SELECT count(*) FROM collect.overview_baseline_entries WHERE server_id = $1", ServerQuiet));
        Assert.Equal(4L, await ScalarAsync(connection, ct,
            "SELECT count(*) FROM collect.overview_baseline_entries WHERE key_day = $1 AND window_start = $2 AND compute_version = $3 " +
            "AND cardinality(hour_of_day) = 193 AND cardinality(mad_value) = 193",
            KeyDay, KeyDay.AddDays(-BaselineMath.BaselineWindowDays), OverviewBaselineEntries.ComputeVersion));

        var again = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, Now.AddHours(1), TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 0, 4, 0, 0), again);

        /* A service down for a day and a half: the first tick after it writes that day's entries, and the day it missed has none. */
        var later = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, KeyDay.AddDays(2).AddHours(3), TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 4, 0, 0, 0), later);
        Assert.Equal(4L, await EntryCountAsync(connection, KeyDay.AddDays(2), ct));
        Assert.Equal(0L, await EntryCountAsync(connection, KeyDay.AddDays(1), ct));
    }

    /// <summary>
    /// The clock moves 25 seconds each time the writer reads it: the budget check before the first entry reads 25 s, before the second
    /// 50 s, before the third 75 s, so a 60 s budget starts two entries and leaves two. The next tick skips the two and writes the rest.
    /// </summary>
    [Fact]
    public async Task ATick_StopsStartingEntriesAtTheBudget_AndTheNextTickCarriesOn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);
        await SeedAsync(connection, ServerB, Now, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var provider = new PgBaselineProvider(postgres);

        var first = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, Now, new StepClock(TimeSpan.FromSeconds(25)), ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 2, 0, 0, 2), first);
        Assert.Equal(2L, await EntryCountAsync(connection, KeyDay, ct));
        Assert.Equal(2L, await ScalarAsync(connection, ct,
            "SELECT count(*) FROM collect.overview_baseline_entries WHERE metric_name = $1", MetricNames.IoLatencyChart));

        var next = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, Now.AddHours(1), new StepClock(TimeSpan.FromSeconds(25)), ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 2, 2, 0, 0), next);
        Assert.Equal(4L, await EntryCountAsync(connection, KeyDay, ct));
    }

    /// <summary>
    /// The first entry's compute ends the writer's store session, so its upsert fails on a closed connection. That entry alone fails:
    /// the writer reopens the connection and writes the three after it, and the next tick writes the one that failed.
    /// </summary>
    [Fact]
    public async Task AnEntryThatBreaksTheConnection_FailsAlone_AndTheNextTickWritesIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);
        await SeedAsync(connection, ServerB, Now, ct);

        /* The writer's source carries the service's name, so its pass connection takes the step name and can be found by it. */
        await using var writerSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { ApplicationName = StoreSessionNames.ServicePrefix }.ConnectionString);
        await using var computeSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var provider = new PgBaselineProvider(computeSource);
        var calls = 0;
        var terminated = -1L;
        async Task<PgBaselineProvider.CachedBaseline?> BreakingFirst(int serverId, string metric, DateTime at, CancellationToken token)
        {
            if (Interlocked.Increment(ref calls) == 1)
            {
                terminated = await ScalarAsync(connection, token,
                    "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, 10000)) FROM pg_stat_activity " +
                    "WHERE datname = current_database() AND application_name = $1", StoreSessionNames.OverviewBaselines);
            }

            return await provider.ComputeEntryToStoreAsync(serverId, metric, at, token);
        }

        var broken = await TickAsync(writerSource, BreakingFirst, Now, TimeProvider.System, ct);
        Assert.Equal(1L, terminated);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 3, 0, 1, 0), broken);
        Assert.Equal(3L, await EntryCountAsync(connection, KeyDay, ct));

        var next = await TickAsync(writerSource, provider.ComputeEntryToStoreAsync, Now.AddHours(1), TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 1, 3, 0, 0), next);
        Assert.Equal(4L, await EntryCountAsync(connection, KeyDay, ct));
    }

    /// <summary>
    /// #10521: the first entry's compute ends the writer's store session and the store stops taking logins for the writer's role, so the
    /// reopen fails too. The tick ends there: the entry that broke the connection is failed and the three behind it are deferred, not run on pool
    /// connections to fail one by one. Once the store takes connections again, the next tick writes all four.
    /// </summary>
    [Fact]
    public async Task AFailedReopen_EndsTheTick_AndTheRestAreDeferredNotFailed()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);
        await SeedAsync(connection, ServerB, Now, ct);

        /* The writer logs in as its own role, so the store can refuse that role alone (NOLOGIN) while the compute's connection, the
           test's and the other sessions go on. Roles are cluster-wide, so the role is dropped in the finally. */
        var role = "ob_reopen_" + Guid.NewGuid().ToString("N")[..12];
        await ExecAsync(connection, ct, $"CREATE ROLE {role} LOGIN PASSWORD 'p' IN ROLE pg_read_all_data, pg_write_all_data");
        try
        {
            await using var writerSource = NpgsqlDataSource.Create(
                new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
                {
                    ApplicationName = StoreSessionNames.ServicePrefix, Username = role, Password = "p",
                }.ConnectionString);
            await using var computeSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var provider = new PgBaselineProvider(computeSource);
            var calls = 0;
            var terminated = -1L;
            async Task<PgBaselineProvider.CachedBaseline?> BreakingFirstAndRefusing(int serverId, string metric, DateTime at, CancellationToken token)
            {
                var entry = await provider.ComputeEntryToStoreAsync(serverId, metric, at, token);
                if (Interlocked.Increment(ref calls) == 1)
                {
                    await ExecAsync(connection, token, $"ALTER ROLE {role} NOLOGIN");
                    terminated = await ScalarAsync(connection, token,
                        "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid, 10000)) FROM pg_stat_activity " +
                        "WHERE datname = current_database() AND application_name = $1", StoreSessionNames.OverviewBaselines);
                }

                return entry;
            }

            var broken = await TickAsync(writerSource, BreakingFirstAndRefusing, Now, TimeProvider.System, ct);
            Assert.Equal(1L, terminated);
            Assert.Equal(new OverviewBaselineWriter.TickResult(true, 0, 0, 1, 3), broken);
            Assert.Equal(0L, await EntryCountAsync(connection, KeyDay, ct));

            await ExecAsync(connection, ct, $"ALTER ROLE {role} LOGIN");
            var next = await TickAsync(writerSource, provider.ComputeEntryToStoreAsync, Now.AddHours(1), TimeProvider.System, ct);
            Assert.Equal(new OverviewBaselineWriter.TickResult(true, 4, 0, 0, 0), next);
            Assert.Equal(4L, await EntryCountAsync(connection, KeyDay, ct));
        }
        finally
        {
            await ExecAsync(connection, CancellationToken.None, $"DROP ROLE IF EXISTS {role}");
        }
    }

    /// <summary>
    /// The Viewer's band from the stored entry is the band the compute draws. With the raw rows deleted the compute has nothing left to
    /// read, and the Viewer still draws the same band: it read the entry.
    /// </summary>
    [Fact]
    public async Task TheViewer_DrawsTheComputesBand_FromTheEntry()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);
        await WriteEntriesAsync(scratch, Now, ct);

        var expected = new Dictionary<string, IReadOnlyList<BaselineBand.HourStep>>();
        foreach (var metric in Metrics)
        {
            expected[metric] = await ComputedStepsAsync(scratch, ServerA, metric, Now, ct);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            AssertSameSteps(expected[metric], await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }

        await ExecAsync(connection, ct, "DELETE FROM collect.file_io_stats WHERE server_id = $1", ServerA);
        await ExecAsync(connection, ct, "DELETE FROM collect.cpu_utilization_stats WHERE server_id = $1", ServerA);
        foreach (var metric in Metrics)
        {
            Assert.Empty(await ComputedStepsAsync(scratch, ServerA, metric, Now, ct));
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            AssertSameSteps(expected[metric], await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }
    }

    [Fact]
    public async Task TheViewer_Computes_WhenThereIsNoEntry()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);
        Assert.Equal(0L, await ScalarAsync(connection, ct, "SELECT count(*) FROM collect.overview_baseline_entries"));

        foreach (var metric in Metrics)
        {
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            AssertSameSteps(await ComputedStepsAsync(scratch, ServerA, metric, Now, ct),
                await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }
    }

    /// <summary>
    /// A store as V333 left it has no entry table. The Viewer's schema gate reads the store's version as 333 and never reads the table,
    /// so the band is the compute's and no error is raised and caught on the way.
    /// </summary>
    [Fact]
    public async Task AStoreOlderThanTheTable_IsNeverReadForAnEntry_AndTheViewerComputes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now, ct);

        await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 333, ct);
        await ExecAsync(connection, ct, "DELETE FROM darling_schema_version WHERE version >= " + OverviewBaselineEntries.Version);
        Assert.Null(await ScalarObjectAsync(connection, ct, "SELECT to_regclass('collect.overview_baseline_entries')::text"));

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        Assert.Equal(333, await viewer.GetStoreSchemaVersionAsync(ct));
        foreach (var metric in Metrics)
        {
            AssertSameSteps(await ComputedStepsAsync(scratch, ServerA, metric, Now, ct),
                await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }
    }

    /// <summary>
    /// The entry's means are overwritten with 9999, so a band drawn from it is told apart from the compute's. The Viewer draws the
    /// 9999 band at the entry's own key, and computes for a time on another day, for an entry whose window is not the 30 days before
    /// its key day, and for an entry of a compute version this build does not know.
    /// </summary>
    [Fact]
    public async Task AnEntryWhoseKeyWindowOrVersionDoesNotMatch_IsNotRead_AndTheViewerComputes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SeedAsync(connection, ServerA, Now.AddDays(1), ct);
        await WriteEntriesAsync(scratch, Now, ct);
        await ExecAsync(connection, ct,
            "UPDATE collect.overview_baseline_entries SET mean_value = array_fill(9999::double precision, ARRAY[cardinality(mean_value)])");
        var metric = MetricNames.Cpu;

        await using (var viewer = new ViewerDataService(scratch.ConnectionString))
        {
            var stored = await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct);
            Assert.NotEmpty(stored);
            Assert.All(stored, step => Assert.Equal(9999, step.Mean, 6));

            var tomorrow = Now.AddDays(1);
            AssertSameSteps(await ComputedStepsAsync(scratch, ServerA, metric, tomorrow, ct),
                await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, tomorrow.AddHours(-4), tomorrow, tomorrow, ct));
        }

        await ExecAsync(connection, ct, "UPDATE collect.overview_baseline_entries SET window_start = window_start - interval '1 day'");
        await using (var viewer = new ViewerDataService(scratch.ConnectionString))
        {
            AssertSameSteps(await ComputedStepsAsync(scratch, ServerA, metric, Now, ct),
                await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }

        await ExecAsync(connection, ct, "UPDATE collect.overview_baseline_entries SET window_start = window_start + interval '1 day'");
        /* Version 1 counted a CPU sample in the hour it was collected. */
        foreach (var version in new[] { (short)1, (short)(OverviewBaselineEntries.ComputeVersion + 1) })
        {
            await ExecAsync(connection, ct, "UPDATE collect.overview_baseline_entries SET compute_version = $1", version);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            AssertSameSteps(await ComputedStepsAsync(scratch, ServerA, metric, Now, ct),
                await viewer.GetBaselineStepsForLaneAsync(ServerA, metric, Now.AddHours(-4), Now, Now, ct));
        }
    }

    /// <summary>
    /// The retention sweep keeps the last two key days of entries and drops the older ones. The seed and the sweep read one instant, so a
    /// run across a UTC midnight cannot move the cutoff past yesterday's key day.
    /// </summary>
    [Fact]
    public async Task TheRetentionSweep_DropsKeyDaysPastTwoDays_AndKeepsTheRecentOnes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        var sweepNow = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var today = sweepNow.Date;
        foreach (var keyDay in new[] { today, today.AddDays(-1), today.AddDays(-3), today.AddDays(-9) })
        {
            await ExecAsync(connection, ct,
                "INSERT INTO collect.overview_baseline_entries (server_id, metric_name, key_day, compute_version, window_start, " +
                "hour_of_day, day_of_week, mean_value, stddev_value, sample_count, distinct_days, median_value, mad_value) " +
                "VALUES ($1, $2, $3, $4, $3 - interval '30 days', ARRAY[]::integer[], ARRAY[]::integer[], ARRAY[]::double precision[], " +
                "ARRAY[]::double precision[], ARRAY[]::bigint[], ARRAY[]::bigint[], ARRAY[]::double precision[], ARRAY[]::double precision[])",
                ServerA, MetricNames.Cpu, keyDay, OverviewBaselineEntries.ComputeVersion);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct, nowUtc: sweepNow);

        Assert.Equal(2L, await ScalarAsync(connection, ct, "SELECT count(*) FROM collect.overview_baseline_entries"));
        Assert.Equal(2L, await ScalarAsync(connection, ct,
            "SELECT count(*) FROM collect.overview_baseline_entries WHERE key_day IN ($1, $2)", today, today.AddDays(-1)));
    }

    private static Task<OverviewBaselineWriter.TickResult> TickAsync(
        NpgsqlDataSource postgres, OverviewBaselineWriter.EntryCompute compute, DateTime nowUtc, TimeProvider clock, CancellationToken ct)
        => OverviewBaselineWriter.RunTickAsync(postgres, compute, nowUtc, OverviewBaselineWriter.TickBudget, clock, NullLogger.Instance, ct);

    private static async Task WriteEntriesAsync(ScratchPostgres scratch, DateTime nowUtc, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var provider = new PgBaselineProvider(postgres);
        var tick = await TickAsync(postgres, provider.ComputeEntryToStoreAsync, nowUtc, TimeProvider.System, ct);
        Assert.Equal(new OverviewBaselineWriter.TickResult(true, 2, 0, 0, 0), tick);
    }

    /// <summary>The band a fresh provider computes from the raw rows, through the Viewer's own step conversion.</summary>
    private static async Task<IReadOnlyList<BaselineBand.HourStep>> ComputedStepsAsync(
        ScratchPostgres scratch, int serverId, string metric, DateTime at, CancellationToken ct)
    {
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var provider = new PgBaselineProvider(postgres);
        var steps = await provider.GetBaselineStepsSharedAsync(serverId, metric, at.AddHours(-4), at, at, ct);
        return ViewerDataService.ToBandSteps(steps, at.AddHours(-4), at);
    }

    private static void AssertSameSteps(IReadOnlyList<BaselineBand.HourStep> expected, IReadOnlyList<BaselineBand.HourStep> actual)
    {
        Assert.NotEmpty(expected);
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            Assert.Equal(expected[i].FromX, actual[i].FromX, 9);
            Assert.Equal(expected[i].ToX, actual[i].ToX, 9);
            Assert.Equal(expected[i].Mean, actual[i].Mean, 9);
            Assert.Equal(expected[i].Lower, actual[i].Lower, 9);
            Assert.Equal(expected[i].Upper, actual[i].Upper, 9);
        }
    }

    private static async Task<NpgsqlConnection> OpenStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TimescaleSupport.EnsureBaselineFallbackViewsAsync(connection, null, ct);
        return connection;
    }

    /// <summary>
    /// A registered server with file I/O and CPU rows every 10 minutes from 35 days before <see cref="Now"/> to <paramref name="until"/>.
    /// CPU is 20 plus twice the hour, 10 above or below in turn; read latency is 2 to 6 ms by hour and collection.
    /// </summary>
    private static async Task SeedAsync(NpgsqlConnection connection, int serverId, DateTime until, CancellationToken ct)
    {
        var name = "overview-baseline-" + (-serverId);
        var from = Now.AddDays(-35);
        await ExecAsync(connection, ct,
            "INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date) " +
            "VALUES ($1, $2, $2, TRUE, 16, $3, $3)", serverId, name, from);
        var idBase = (long)(-serverId) * 100_000L;
        await ExecAsync(connection, ct,
            "INSERT INTO file_io_stats (collection_id, collection_time, server_id, server_name, database_name, file_name, delta_reads, delta_writes, delta_stall_read_ms) " +
            "SELECT $5 + n, ts, $1, $2, 'D', 'data', 100, 0, 100 * (2 + EXTRACT(HOUR FROM ts)::integer % 5 + n % 3) " +
            "FROM (SELECT row_number() OVER (ORDER BY ts) AS n, ts FROM generate_series($3::timestamp, $4::timestamp, interval '10 minutes') AS ts) AS x",
            serverId, name, from, until, idBase);
        await ExecAsync(connection, ct,
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) " +
            "SELECT $5 + n, ts, $1, $2, ts, 20 + 2 * EXTRACT(HOUR FROM ts)::integer + CASE WHEN n % 2 = 0 THEN -10 ELSE 10 END, 0 " +
            "FROM (SELECT row_number() OVER (ORDER BY ts) AS n, ts FROM generate_series($3::timestamp, $4::timestamp, interval '10 minutes') AS ts) AS x",
            serverId, name, from, until, idBase);
    }

    private static Task<long> EntryCountAsync(NpgsqlConnection connection, DateTime keyDay, CancellationToken ct)
        => ScalarAsync(connection, ct, "SELECT count(*) FROM collect.overview_baseline_entries WHERE key_day = $1", keyDay);

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] values)
        => Convert.ToInt64(await ScalarObjectAsync(connection, ct, sql, values), System.Globalization.CultureInfo.InvariantCulture);

    private static async Task<object?> ScalarObjectAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        var result = await command.ExecuteScalarAsync(ct);
        return result is DBNull ? null : result;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql, params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var value in values)
        {
            command.Parameters.AddWithValue(value);
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A clock that moves <c>step</c> each time it is read, so a budget runs out after a known number of reads.</summary>
    private sealed class StepClock(TimeSpan step) : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Add(ref _ticks, step.Ticks);
    }
}
