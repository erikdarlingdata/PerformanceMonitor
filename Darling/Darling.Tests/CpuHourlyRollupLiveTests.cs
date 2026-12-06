/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10530: the hourly CPU rollups (<see cref="CpuHourlyRollup"/>) and their reader (<see cref="CpuHourlyRollupReader"/>). A minute lands in
/// the hour it measures even when a later poll stores it, the combined hour's mean, max and p95 match a hand-computed hour, a minute stored
/// twice shows in the over-count flag, the CPU count is joined per sample hour, both rollups keep 13 months through the registry's retention
/// list, and the plain view a store without TimescaleDB holds answers the rows the aggregate holds.
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/> and
/// drops it whole.</para>
/// </summary>
public sealed class CpuHourlyRollupLiveTests
{
    private const int SqlServerId = 10530;
    private const int PostgresServerId = 10531;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10530 tests.";

    /// <summary>The hour the tests read, and the one after it. Fixed, so no test reads the wall clock.</summary>
    private static readonly DateTime H1 = new(2026, 11, 2, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime H2 = H1.AddHours(1);

    [Fact]
    public async Task ACaughtUpPoll_LandsEarlierMinutesInTheirSampleHour_AndEachHourReportsItsTrueMinuteCount()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* H1's minutes 0 to 39 are polled each minute. Minutes 40 of H1 to 19 of H2 are missed and written by one caught-up poll at H2 + 20,
           then H2's minutes 20 to 59 are polled each minute. Every minute is stored once. */
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 120; minute++)
        {
            var sample = H1.AddMinutes(minute);
            var collected = minute is >= 40 and < 80 ? H1.AddMinutes(80) : sample.AddSeconds(5);
            rows.Add((collected, sample, 30, 2));
        }

        await SeedSqlServerAsync(connection, rows, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(new[] { H1, H2 }, hours.Select(h => h.SampleHourUtc).ToArray());
        Assert.Equal(60L, hours[0].SampleCount);
        Assert.Equal(60L, hours[1].SampleCount);
        Assert.False(hours[0].OverCounted);
        Assert.False(hours[1].OverCounted);

        /* The caught-up poll's 40 minutes sit in the collection hour H2, so H1 is held in two rollup rows and the reader added them. */
        Assert.Equal(2L, await ScalarAsync<long>(connection,
            $"SELECT count(*) FROM collect.{CpuHourlyRollup.SqlServerView} WHERE server_id = {SqlServerId} AND sample_hour = '{Ts(H1)}'", ct));
    }

    [Fact]
    public async Task TheCombinedMeanMaxAndP95_MatchAHandComputedHour_HeldInTwoRollupRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* 54 minutes at 20, 3 at 50 and 3 at 80. Sorted, positions 1 to 54 are 20, 55 to 57 are 50, 58 to 60 are 80. percentile_disc(0.95)
           takes position ceil(0.95 x 60) = 57: 50. Mean (54 x 20 + 3 x 50 + 3 x 80) / 60 = 1470 / 60 = 24.5. Max 80. The last 20 minutes,
           holding all six high values, are written by a poll in the next collection hour. Other-process CPU is 4 on even minutes and 6 on
           odd ones, NULL on minute 0: 59 values, sum 4 x 29 + 6 x 30 = 296, mean 296 / 59, max 6. */
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 60; minute++)
        {
            var cpu = minute switch { >= 54 and < 57 => 50, >= 57 => 80, _ => 20 };
            var collected = minute >= 40 ? H2.AddMinutes(1) : H1.AddMinutes(minute).AddSeconds(5);
            rows.Add((collected, H1.AddMinutes(minute), cpu, minute == 0 ? null : minute % 2 == 0 ? 4 : 6));
        }

        await SeedSqlServerAsync(connection, rows, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hour = Assert.Single(await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2, ct));
        Assert.Equal(60L, hour.SampleCount);
        Assert.Equal(24.5, hour.MeanCpu, 9);
        Assert.Equal(80.0, hour.MaxCpu);
        Assert.Equal(50.0, hour.P95Cpu);
        Assert.Equal(59L, hour.OtherSampleCount);
        Assert.Equal(296.0 / 59.0, hour.MeanOtherCpu!.Value, 9);
        Assert.Equal(6.0, hour.MaxOtherCpu);

        /* The same hour read from raw by percentile_disc, the backtest's statement. */
        Assert.Equal(50, Convert.ToInt32(await ScalarAsync<object>(connection,
            $"SELECT percentile_disc(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) FROM collect.cpu_utilization_stats WHERE server_id = {SqlServerId}", ct), CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task TheCpuCount_IsJoinedPerSampleHour_SoCoresUsedFollowAChangeMidLookback()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 120; minute++)
        {
            rows.Add((H1.AddMinutes(minute).AddSeconds(5), H1.AddMinutes(minute), 50, null));
        }

        await SeedSqlServerAsync(connection, rows, ct);

        /* Four CPUs through H1, eight from ten minutes into H2. */
        await SeedSchedulerAsync(connection, H1.AddMinutes(-30), 4, ct);
        await SeedSchedulerAsync(connection, H1.AddMinutes(30), 4, ct);
        await SeedSchedulerAsync(connection, H2.AddMinutes(10), 8, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.Equal(4, hours[0].CpuCount);
        Assert.Equal(2.0, hours[0].MeanCoresUsed!.Value, 9);
        Assert.Equal(2.0, hours[0].P95CoresUsed!.Value, 9);
        Assert.Equal(8, hours[1].CpuCount);
        Assert.Equal(4.0, hours[1].MeanCoresUsed!.Value, 9);
        Assert.Equal(4.0, hours[1].P95CoresUsed!.Value, 9);
        Assert.Null(hours[0].MeanOtherCpu);

        /* An hour before any stored CPU count has none, and no cores used. */
        await SeedSqlServerAsync(connection, new[] { (H1.AddHours(-5).AddSeconds(5), H1.AddHours(-5), 10, (int?)null) }, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);
        var early = Assert.Single(await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1.AddHours(-5), H1.AddHours(-4), ct));
        Assert.Null(early.CpuCount);
        Assert.Null(early.MeanCoresUsed);
    }

    [Fact]
    public async Task AMinuteStoredTwice_IsCountedTwice_AndShowsInTheOverCountFlag()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 120; minute++)
        {
            rows.Add((H1.AddMinutes(minute).AddSeconds(5), H1.AddMinutes(minute), 10, null));
        }

        /* H1's minute 59 stored again by a poll at H2 + 2 (a clock step past the watermark tolerance), at a different value. */
        rows.Add((H2.AddMinutes(2), H1.AddMinutes(59), 70, null));
        await SeedSqlServerAsync(connection, rows, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(61L, hours[0].SampleCount);
        Assert.True(hours[0].OverCounted, "61 rows in one sample hour means a minute stored twice");
        Assert.Equal(70.0, hours[0].MaxCpu);
        Assert.Equal(60L, hours[1].SampleCount);
        Assert.False(hours[1].OverCounted);
    }

    [Fact]
    public async Task ThePostgresRollup_PlacesFiveMinutePollsInTheirSampleHour_AndHasNoCpuCount()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* Each poll at a five minute mark carries the five minutes before it, so H1's minutes 55 to 59 are collected in H2. Values: 12.5
           on 57 minutes, 90.25 on 3. Mean (57 x 12.5 + 3 x 90.25) / 60 = 983.25 / 60. Position 57 is 12.5, which the histogram reads as 12. */
        var rows = new List<(DateTime Collected, DateTime Sample, double Cpu)>();
        for (var minute = 0; minute < 60; minute++)
        {
            var sample = H1.AddMinutes(minute);
            rows.Add((H1.AddMinutes((minute / 5 + 1) * 5), sample, minute >= 57 ? 90.25 : 12.5));
        }

        await SeedPostgresAsync(connection, rows, ct);
        await RefreshAsync(connection, CpuHourlyRollup.PostgresView, ct);

        var hour = Assert.Single(await CpuHourlyRollupReader.ReadPostgresAsync(connection, PostgresServerId, H1, H2.AddHours(1), ct));
        Assert.Equal(H1, hour.SampleHourUtc);
        Assert.Equal(60L, hour.SampleCount);
        Assert.Equal(983.25 / 60.0, hour.MeanCpu, 9);
        Assert.Equal(90.25, hour.MaxCpu);
        Assert.Equal(12.0, hour.P95Cpu);
        Assert.Null(hour.CpuCount);
        Assert.Null(hour.MeanCoresUsed);
        Assert.Equal(0L, hour.OtherSampleCount);
    }

    [Fact]
    public async Task BothRollups_AreAggregatesWithTheRefreshPolicy_AndKeep13MonthsThroughTheRegistry()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);
        await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, TimescaleSupport.RetentionSweepPass.Startup, ct);

        foreach (var view in new[] { CpuHourlyRollup.SqlServerView, CpuHourlyRollup.PostgresView })
        {
            Assert.True(await ScalarAsync<bool>(connection, TimescaleSupport.BaselineRelationIsContinuousAggregateSql(view), ct), $"{view} is a continuous aggregate");

            await using (var refresh = new NpgsqlCommand(
                "SELECT schedule_interval::text, config->>'start_offset', config->>'end_offset' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{view}' AND proc_name = 'policy_refresh_continuous_aggregate'", connection))
            await using (var reader = await refresh.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct), $"{view} has its refresh policy");
                Assert.Equal("01:00:00", reader.GetString(0));
                Assert.Equal("4 days", reader.GetString(1));
                Assert.Equal("01:00:00", reader.GetString(2));
            }

            /* The retention job's drop_after: 396 days, the first whole day past 13 months of 30.44 days, so at least 13 months by
               PostgreSQL's own interval comparison too. */
            Assert.Equal("396 days", await ScalarAsync<string>(connection,
                "SELECT config->>'drop_after' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{view}' AND proc_name = 'policy_retention'", ct));
            Assert.True(await ScalarAsync<bool>(connection,
                "SELECT (config->>'drop_after')::interval >= interval '13 months' FROM timescaledb_information.jobs " +
                $"WHERE hypertable_schema = 'collect' AND hypertable_name = '{view}' AND proc_name = 'policy_retention'", ct), $"{view} keeps 13 months");
            Assert.Contains(TimescaleSupport.RetentionPolicies, p => p.Relation == view && p.Coverage.SequenceEqual(new[] { view }));
        }
    }

    [Fact]
    public async Task ThePlainView_AnswersTheRowsTheAggregateHolds_AndAPlainStoreReadsTheSameHour()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        var sqlRows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        var pgRows = new List<(DateTime Collected, DateTime Sample, double Cpu)>();
        for (var minute = 0; minute < 180; minute++)
        {
            var sample = H1.AddMinutes(minute);
            var collected = minute % 17 == 0 ? sample.AddMinutes(25) : sample.AddSeconds(5);
            sqlRows.Add((collected, sample, (minute * 37) % 101, minute % 3 == 0 ? null : minute % 7));
            pgRows.Add((H1.AddMinutes((minute / 5 + 1) * 5), sample, ((minute * 53) % 400) / 4.0));
        }

        /* On a TimescaleDB store: the fallback view's text under a temp name, EXCEPT both ways against the refreshed aggregate. */
        await using (var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct))
        await using (var connection = await BuildTimescaleStoreAsync(scratch, ct))
        {
            await SeedSqlServerAsync(connection, sqlRows, ct);
            await SeedPostgresAsync(connection, pgRows, ct);
            foreach (var (view, _, _, fallbackSql) in CpuHourlyRollup.Rollups)
            {
                await RefreshAsync(connection, view, ct);
                await ExecuteAsync(connection, fallbackSql.Replace($"CREATE OR REPLACE VIEW collect.{view} AS", "CREATE TEMP VIEW fallback_twin AS", StringComparison.Ordinal), ct);
                var aggregate = $"SELECT * FROM collect.{view}";
                Assert.True(await ScalarAsync<long>(connection, $"SELECT count(*) FROM ({aggregate}) AS x", ct) >= 4, $"{view} holds rows");
                Assert.Equal(0L, await ScalarAsync<long>(connection, $"SELECT count(*) FROM (({aggregate}) EXCEPT (SELECT * FROM fallback_twin)) AS x", ct));
                Assert.Equal(0L, await ScalarAsync<long>(connection, $"SELECT count(*) FROM ((SELECT * FROM fallback_twin) EXCEPT ({aggregate})) AS x", ct));
                await ExecuteAsync(connection, "DROP VIEW fallback_twin", ct);
            }
        }

        /* On a store without hypertables the rung creates the plain views, and the reader answers the hour the aggregate store answers. */
        IReadOnlyList<CpuHourlyRollupHour> fromAggregate;
        IReadOnlyList<CpuHourlyRollupHour> fromAggregatePg;
        await using (var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct))
        await using (var connection = await BuildTimescaleStoreAsync(scratch, ct))
        {
            await SeedSqlServerAsync(connection, sqlRows, ct);
            await SeedPostgresAsync(connection, pgRows, ct);
            await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);
            await RefreshAsync(connection, CpuHourlyRollup.PostgresView, ct);
            fromAggregate = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H1.AddHours(3), ct);
            fromAggregatePg = await CpuHourlyRollupReader.ReadPostgresAsync(connection, PostgresServerId, H1, H1.AddHours(3), ct);
        }

        await using (var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true))
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.False(await ScalarAsync<bool>(connection, TimescaleSupport.BaselineRelationIsContinuousAggregateSql(CpuHourlyRollup.SqlServerView), ct), "a plain table here, so the relation is the plain view");
            await SeedSqlServerAsync(connection, sqlRows, ct);
            await SeedPostgresAsync(connection, pgRows, ct);
            var plain = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H1.AddHours(3), ct);
            var plainPg = await CpuHourlyRollupReader.ReadPostgresAsync(connection, PostgresServerId, H1, H1.AddHours(3), ct);
            Assert.Equal(3, fromAggregate.Count);
            Assert.Equal(fromAggregate, plain);
            Assert.Equal(3, fromAggregatePg.Count);
            Assert.Equal(fromAggregatePg, plainPg);
        }
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static Task RefreshAsync(NpgsqlConnection connection, string view, CancellationToken ct)
        => ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', '{Ts(H1.AddDays(-1))}', '{Ts(H1.AddDays(1))}')", ct);

    private static async Task SeedSqlServerAsync(NpgsqlConnection connection, IEnumerable<(DateTime Collected, DateTime Sample, int Cpu, int? Other)> rows, CancellationToken ct)
    {
        var id = await ScalarAsync<long>(connection, "SELECT COALESCE(max(collection_id), 0)::bigint FROM collect.cpu_utilization_stats", ct);
        foreach (var (collected, sample, cpu, other) in rows)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization) " +
                "VALUES ($1, $2, $3, 'cpu-hourly-server', $4, $4, $5, $6)", connection);
            command.Parameters.AddWithValue(++id);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(SqlServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(sample, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(cpu);
            command.Parameters.AddWithValue(NpgsqlDbType.Integer, (object?)other ?? DBNull.Value);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task SeedPostgresAsync(NpgsqlConnection connection, IEnumerable<(DateTime Collected, DateTime Sample, double Cpu)> rows, CancellationToken ct)
    {
        var id = await ScalarAsync<long>(connection, "SELECT COALESCE(max(collection_id), 0)::bigint FROM collect.pg_cpu_utilization", ct);
        foreach (var (collected, sample, cpu) in rows)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) VALUES ($5, $1, $2, 'cpu-hourly-pg', $3, $4)", connection);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(PostgresServerId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(sample, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(cpu);
            command.Parameters.AddWithValue(++id);
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task SeedSchedulerAsync(NpgsqlConnection connection, DateTime collected, int cpuCount, CancellationToken ct)
    {
        var id = await ScalarAsync<long>(connection, "SELECT (COALESCE(max(collection_id), 0) + 1)::bigint FROM collect.cpu_scheduler_stats", ct);
        await using var command = new NpgsqlCommand(
            """
            INSERT INTO collect.cpu_scheduler_stats
                (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
                 total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count,
                 runnable_percent)
            VALUES ($1, $2, $3, 'cpu-hourly-server', 960, $4, $4, 0, 0, 20, 0, 0)
            """, connection);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(SqlServerId);
        command.Parameters.AddWithValue(cpuCount);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<NpgsqlConnection> BuildTimescaleStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10530 tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        return connection;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }
}
