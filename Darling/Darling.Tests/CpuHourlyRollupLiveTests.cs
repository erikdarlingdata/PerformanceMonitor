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
        Assert.Equal(50.0, hour.P95Cpu!.Value);
        Assert.Equal(59L, hour.OtherSampleCount);
        Assert.Equal(296.0 / 59.0, hour.MeanOtherCpu!.Value, 9);
        Assert.Equal(6.0, hour.MaxOtherCpu);

        /* The same hour read from raw by percentile_disc, the backtest's statement. */
        Assert.Equal(50, Convert.ToInt32(await ScalarAsync<object>(connection,
            $"SELECT percentile_disc(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization) FROM collect.cpu_utilization_stats WHERE server_id = {SqlServerId}", ct), CultureInfo.InvariantCulture));
    }

    [Fact]
    public async Task EveryWholePercent_ReadsThePercentileDiscOfItsRawRows_AndAFractionalPostgresHourReadsTheWholePercentBelow()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* Hour v (v from 0 to 100) holds 57 minutes at v and 3 at 100, so its p95 (position 57 of 60) is v. The PostgreSQL hour v holds
           v + 0, v + 0.25, v + 0.5 and v + 0.75 in turn, at most 100, so its p95 is fractional or whole by hour. */
        await ExecuteAsync(connection, $"""
            INSERT INTO collect.cpu_utilization_stats
                (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
            SELECT v * 60 + m + 1, t + interval '5 seconds', {SqlServerId}, 'cpu-hourly-server', t, t, CASE WHEN m < 57 THEN v ELSE 100 END, NULL
            FROM generate_series(0, 100) AS v
            CROSS JOIN generate_series(0, 59) AS m
            CROSS JOIN LATERAL (SELECT timestamp '{Ts(H1)}' + v * interval '1 hour' + m * interval '1 minute' AS t) AS x;
            INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent)
            SELECT v * 60 + m + 1, t + interval '5 seconds', {PostgresServerId}, 'cpu-hourly-pg', t, LEAST(v + (m % 4) * 0.25, 100)
            FROM generate_series(0, 100) AS v
            CROSS JOIN generate_series(0, 59) AS m
            CROSS JOIN LATERAL (SELECT timestamp '{Ts(H1)}' + v * interval '1 hour' + m * interval '1 minute' AS t) AS x;
            """, ct);
        var to = H1.AddHours(101);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, H1.AddDays(-1), to.AddDays(1), ct);
        await RefreshAsync(connection, CpuHourlyRollup.PostgresView, H1.AddDays(-1), to.AddDays(1), ct);

        var rawSql = await RawP95Async(connection,
            $"SELECT date_trunc('hour', sample_time_utc), percentile_disc(0.95) WITHIN GROUP (ORDER BY sqlserver_cpu_utilization)::double precision FROM collect.cpu_utilization_stats WHERE server_id = {SqlServerId} GROUP BY 1", ct);
        var rawPg = await RawP95Async(connection,
            $"SELECT date_trunc('hour', sample_time), percentile_disc(0.95) WITHIN GROUP (ORDER BY cpu_percent)::double precision FROM collect.pg_cpu_utilization WHERE server_id = {PostgresServerId} GROUP BY 1", ct);

        var sqlHours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, to, ct);
        Assert.Equal(101, sqlHours.Count);
        var sqlMisses = sqlHours.Where(h => h.P95Cpu != rawSql[h.SampleHourUtc]).Select(h => $"{rawSql[h.SampleHourUtc]} read {h.P95Cpu}").ToList();
        Assert.True(sqlMisses.Count == 0, "SQL Server p95 off percentile_disc: " + string.Join(", ", sqlMisses));
        Assert.Equal(Enumerable.Range(0, 101).Select(v => (double?)v), sqlHours.Select(h => h.P95Cpu));

        var pgHours = await CpuHourlyRollupReader.ReadPostgresAsync(connection, PostgresServerId, H1, to, ct);
        Assert.Equal(101, pgHours.Count);
        var pgMisses = pgHours.Where(h => h.P95Cpu != Math.Floor(rawPg[h.SampleHourUtc])).Select(h => $"{rawPg[h.SampleHourUtc]} read {h.P95Cpu}").ToList();
        Assert.True(pgMisses.Count == 0, "PostgreSQL p95 not the whole percent at or below percentile_disc: " + string.Join(", ", pgMisses));
        Assert.Contains(rawPg.Values, p => p != Math.Floor(p));
    }

    [Fact]
    public async Task AnEmptyOrNullHistogram_GivesNoP95_AndTheHourStillReadsItsMeanAndMax()
    {
        Assert.Null(CpuHourlyRollupReader.PercentileDisc(new long[CpuHourlyRollup.HistogramSlots], 0.95));

        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        /* A plain store whose rollup relation holds one hour with a NULL histogram: the reader keeps the hour and gives it no p95. */
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await ExecuteAsync(connection, $"""
            DROP VIEW collect.{CpuHourlyRollup.SqlServerView};
            CREATE TABLE collect.{CpuHourlyRollup.SqlServerView} AS
            SELECT {SqlServerId} AS server_id, timestamp '{Ts(H1)}' AS bucket, timestamp '{Ts(H1)}' AS sample_hour, 60::bigint AS sample_count,
                   1200::bigint AS cpu_sum, 30 AS cpu_max, NULL::integer[] AS cpu_histogram,
                   0::bigint AS other_sample_count, NULL::bigint AS other_cpu_sum, NULL::integer AS other_cpu_max;
            """, ct);
        await SeedPropertiesAsync(connection, H1.AddMinutes(-30), OnPremisesEdition, 4, null, ct);

        var hour = Assert.Single(await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2, ct));
        Assert.Null(hour.P95Cpu);
        Assert.Null(hour.P95CoresUsed);
        Assert.Equal(20.0, hour.MeanCpu, 9);
        Assert.Equal(30.0, hour.MaxCpu);
        Assert.Equal(0.8, hour.MeanCoresUsed!.Value, 9);
    }

    [Fact]
    public async Task TheCpuCount_ComesFromTheNewestSnapshotBeforeTheHourEnds_SoCoresUsedFollowAChangeMidLookback()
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

        /* Four CPUs through H1, eight from ten minutes into H2, where an instance restart wrote a new snapshot. */
        await SeedPropertiesAsync(connection, H1.AddMinutes(-30), OnPremisesEdition, 4, null, ct);
        await SeedPropertiesAsync(connection, H2.AddMinutes(10), OnPremisesEdition, 8, null, ct);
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

        /* An hour before the server's first snapshot has no count, and no cores used. */
        await SeedSqlServerAsync(connection, new[] { (H1.AddHours(-5).AddSeconds(5), H1.AddHours(-5), 10, (int?)null) }, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);
        var early = Assert.Single(await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1.AddHours(-5), H1.AddHours(-4), ct));
        Assert.Null(early.CpuCount);
        Assert.Null(early.MeanCoresUsed);
    }

    [Fact]
    public async Task AnHourWithNoSnapshotOfItsOwn_TakesTheNewestEarlierSnapshot_EvenOneBeforeTheWindowStarts()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* Three hours of CPU and one snapshot, written at a service load three days before the window: no hour has a snapshot of its own. */
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 180; minute++)
        {
            rows.Add((H1.AddMinutes(minute).AddSeconds(5), H1.AddMinutes(minute), 25, null));
        }

        await SeedSqlServerAsync(connection, rows, ct);
        await SeedPropertiesAsync(connection, H1.AddDays(-3), OnPremisesEdition, 16, null, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H1.AddHours(3), ct);
        Assert.Equal(3, hours.Count);
        Assert.All(hours, hour =>
        {
            Assert.Equal(16, hour.CpuCount);
            Assert.Equal(4.0, hour.MeanCoresUsed!.Value, 9);
        });
    }

    [Fact]
    public async Task TheCountResolvesThroughOwnCpuCount_AzureReadsItsVcores_ADtuOrPoolDatabaseReadsNone_OnPremisesReadsItsCpus()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 180; minute++)
        {
            rows.Add((H1.AddMinutes(minute).AddSeconds(5), H1.AddMinutes(minute), 50, null));
        }

        await SeedSqlServerAsync(connection, rows, ct);

        /* H1: an Azure SQL Database on 2 vCores, whose cpu_count (8) is the host's and not its own. H1 + 1: a DTU objective or an
           elastic pool database, edition 5 with no vCores, so it has no CPU count of its own. H1 + 2: an on-premises instance with 16. */
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), AzureSqlDatabaseEdition, 8, 2, ct);
        await SeedPropertiesAsync(connection, H1.AddHours(1).AddMinutes(5), AzureSqlDatabaseEdition, 8, null, ct);
        await SeedPropertiesAsync(connection, H1.AddHours(2).AddMinutes(5), OnPremisesEdition, 16, null, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H1.AddHours(3), ct);
        Assert.Equal(3, hours.Count);
        Assert.Equal(2, hours[0].CpuCount);
        Assert.Equal(1.0, hours[0].MeanCoresUsed!.Value, 9);
        Assert.Null(hours[1].CpuCount);
        Assert.Null(hours[1].MeanCoresUsed);
        Assert.Null(hours[1].P95CoresUsed);
        Assert.Equal(16, hours[2].CpuCount);
        Assert.Equal(8.0, hours[2].MeanCoresUsed!.Value, 9);
    }

    [Fact]
    public async Task TheRung_MovesServerPropertiesRetentionAtTheOld365DayDefaultTo396_AndKeepsAnOperatorsOwnValue()
    {
        /* A store with no schedule row reads the shared default. */
        Assert.Equal(CpuHourlyRollup.ServerPropertiesRetentionDays, DarlingRetentionHorizons.ResolveFleetRetentionDays("server_properties", null));
        Assert.Equal(396, CpuHourlyRollup.ServerPropertiesRetentionDays);

        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        /* A store one rung behind: the fleet row still holds the old default, one server's row an operator's 730, a second server's row
           the old default, and job_history's fleet row 365, which is not server_properties. Then V337 runs. */
        await ExecuteAsync(connection, """
            DELETE FROM config.config_collector_schedules;
            INSERT INTO config.config_collector_schedules (server_id, collector_name, retention_days) VALUES
                (NULL, 'server_properties', 365),
                (7, 'server_properties', 730),
                (8, 'server_properties', 365),
                (NULL, 'job_history', 365);
            """, ct);
        await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {CpuHourlyRollup.Version}", ct);
        await PgMigrations.MigrateAsync(connection, ct);

        Assert.Equal(396, await ScalarAsync<int>(connection, "SELECT retention_days FROM config.config_collector_schedules WHERE server_id IS NULL AND collector_name = 'server_properties'", ct));
        Assert.Equal(730, await ScalarAsync<int>(connection, "SELECT retention_days FROM config.config_collector_schedules WHERE server_id = 7", ct));
        Assert.Equal(396, await ScalarAsync<int>(connection, "SELECT retention_days FROM config.config_collector_schedules WHERE server_id = 8", ct));
        Assert.Equal(365, await ScalarAsync<int>(connection, "SELECT retention_days FROM config.config_collector_schedules WHERE collector_name = 'job_history'", ct));

        /* An operator's fleet value other than 365 stays as they set it. */
        await ExecuteAsync(connection, """
            UPDATE config.config_collector_schedules SET retention_days = 90 WHERE server_id IS NULL AND collector_name = 'server_properties';
            """, ct);
        await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {CpuHourlyRollup.Version}", ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(90, await ScalarAsync<int>(connection, "SELECT retention_days FROM config.config_collector_schedules WHERE server_id IS NULL AND collector_name = 'server_properties'", ct));
    }

    [Fact]
    public async Task AnAzureSqlDatabaseHour_Of240FifteenSecondRows_IsNotOverCounted_AndItsLiteralZeroOtherCpuReadsAsNotMeasured()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* sys.dm_db_resource_stats holds one row per 15 seconds, so a healthy Azure SQL Database hour stores 240 rows, each with the
           collector's literal 0 for other-process CPU. H2 holds one row more, a 15 second sample stored twice. */
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var sample = 0; sample < 480; sample++)
        {
            rows.Add((H1.AddSeconds(15 * sample).AddSeconds(5), H1.AddSeconds(15 * sample), 30, 0));
        }

        rows.Add((H2.AddMinutes(30).AddSeconds(7), H2.AddMinutes(30), 30, 0));
        await SeedSqlServerAsync(connection, rows, ct);
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), AzureSqlDatabaseEdition, 8, 2, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.Equal(240L, hours[0].SampleCount);
        Assert.False(hours[0].OverCounted, "240 rows is one Azure SQL Database hour at one row per 15 seconds");
        Assert.Equal(0L, hours[0].OtherSampleCount);
        Assert.Null(hours[0].MeanOtherCpu);
        Assert.Null(hours[0].MaxOtherCpu);
        Assert.Equal(2, hours[0].CpuCount);
        Assert.Equal(241L, hours[1].SampleCount);
        Assert.True(hours[1].OverCounted, "241 rows in one Azure SQL Database hour means a sample stored twice");
    }

    [Fact]
    public async Task ALaterSnapshotWithNoEngineEdition_KeepsTheAzureSqlDatabaseEngine_SoItsHourIsNotOverCounted_AndCountsTheVcores()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        await SeedSqlServerAsync(connection, AzureFifteenSecondRows(), ct);

        /* An Azure SQL Database on 2 vCores, then a scale to 4 vCores whose snapshot recorded no engine edition. The server's engine did
           not change, so H2 still reads as an Azure SQL Database: 240 rows is a healthy hour, the literal 0 is not measured, and the
           count is the 4 vCores, not the host's 8. */
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), AzureSqlDatabaseEdition, 8, 2, ct);
        await SeedPropertiesAsync(connection, H2.AddMinutes(10), null, 8, 4, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.Equal(2, hours[0].CpuCount);
        Assert.Equal(240L, hours[1].SampleCount);
        Assert.False(hours[1].OverCounted, "the NULL engine snapshot keeps the Azure SQL Database bound of 240 rows");
        Assert.Equal(0L, hours[1].OtherSampleCount);
        Assert.Null(hours[1].MeanOtherCpu);
        Assert.Null(hours[1].MaxOtherCpu);
        Assert.Equal(4, hours[1].CpuCount);
        Assert.Equal(1.2, hours[1].MeanCoresUsed!.Value, 9);
    }

    [Fact]
    public async Task AFirstSnapshotWithNoEngineEdition_ReadsTheAzureSqlDatabaseEngineBackwardFromALaterSnapshot()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        await SeedSqlServerAsync(connection, AzureFifteenSecondRows(), ct);

        /* The snapshot H1 takes recorded no engine edition, and the next one, ten minutes into H2, names Azure SQL Database. The engine
           reads backward, so H1 is an Azure SQL Database hour too and its count is that snapshot's 2 vCores. */
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), null, 8, 2, ct);
        await SeedPropertiesAsync(connection, H2.AddMinutes(10), AzureSqlDatabaseEdition, 8, 2, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.All(hours, hour =>
        {
            Assert.Equal(240L, hour.SampleCount);
            Assert.False(hour.OverCounted, "240 rows is one Azure SQL Database hour at one row per 15 seconds");
            Assert.Equal(0L, hour.OtherSampleCount);
            Assert.Null(hour.MeanOtherCpu);
            Assert.Null(hour.MaxOtherCpu);
            Assert.Equal(2, hour.CpuCount);
        });
    }

    [Fact]
    public async Task ANewestPreWindowSnapshotWithNoEngineEdition_TakesTheEngineFromAnOlderRow_AndKeepsItsOwnVcores()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        await SeedSqlServerAsync(connection, AzureFifteenSecondRows(), ct);

        /* An Azure SQL Database on 2 vCores three days before the window, then a scale to 4 vCores twenty minutes before it whose snapshot
           recorded no engine edition, and no snapshot inside the window. The older row gives the engine and only the engine: both hours
           read as Azure SQL Database hours, and their count is the newer row's 4 vCores. */
        await SeedPropertiesAsync(connection, H1.AddDays(-3), AzureSqlDatabaseEdition, 8, 2, ct);
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), null, 8, 4, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.All(hours, hour =>
        {
            Assert.Equal(240L, hour.SampleCount);
            Assert.False(hour.OverCounted, "the older row's Azure SQL Database engine gives the bound of 240 rows");
            Assert.Equal(0L, hour.OtherSampleCount);
            Assert.Null(hour.MeanOtherCpu);
            Assert.Null(hour.MaxOtherCpu);
            Assert.Equal(4, hour.CpuCount);
        });
    }

    [Fact]
    public async Task EveryStoredSnapshotWithNoEngineEdition_KeepsTheNotAzureFallback_The60RowBoundAndTheStoredCpuCount()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        await SeedSqlServerAsync(connection, AzureFifteenSecondRows(), ct);

        /* The same rows, and no stored snapshot names an engine. The engine is unknown, so each hour reads as not an Azure SQL Database:
           240 rows is over the 60-row bound, the other-process value reads as measured, and the count is the stored cpu_count. */
        await SeedPropertiesAsync(connection, H1.AddDays(-3), null, 8, 2, ct);
        await SeedPropertiesAsync(connection, H1.AddMinutes(-20), null, 8, 4, ct);
        await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);

        var hours = await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, H1, H2.AddHours(1), ct);
        Assert.Equal(2, hours.Count);
        Assert.All(hours, hour =>
        {
            Assert.Equal(240L, hour.SampleCount);
            Assert.True(hour.OverCounted, "with no engine named, the hour takes the 60-row bound");
            Assert.Equal(240L, hour.OtherSampleCount);
            Assert.Equal(0.0, hour.MeanOtherCpu!.Value, 9);
            Assert.Equal(0.0, hour.MaxOtherCpu!.Value, 9);
            Assert.Equal(8, hour.CpuCount);
        });
    }

    /// <summary>Two hours, H1 and H2, of Azure SQL Database CPU at one row per 15 seconds: 30 percent, other-process the collector's literal 0.</summary>
    private static List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)> AzureFifteenSecondRows()
    {
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var sample = 0; sample < 480; sample++)
        {
            rows.Add((H1.AddSeconds(15 * sample).AddSeconds(5), H1.AddSeconds(15 * sample), 30, 0));
        }

        return rows;
    }

    [Fact]
    public async Task TheRung_WritesTheRefillMarker_WhenItCreatesARollupOverARawTableThatHoldsRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* A store upgraded with TimescaleDB: both raw tables are hypertables holding rows, and V337 has not run, so neither rollup exists.
           The rung creates both WITH NO DATA, and the ensure sweep that follows finds them standing. */
        await SeedSqlServerAsync(connection, new[] { (H1.AddSeconds(5), H1, 20, (int?)null) }, ct);
        await SeedPostgresAsync(connection, new[] { (H1.AddSeconds(5), H1, 20.5) }, ct);
        await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{CpuHourlyRollup.SqlServerView}", ct);
        await ExecuteAsync(connection, $"DROP MATERIALIZED VIEW collect.{CpuHourlyRollup.PostgresView}", ct);
        await ExecuteAsync(connection, "DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = 'rebuilt_rollup_refill'", ct);
        await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {CpuHourlyRollup.Version}", ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var markers = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, ct);
        Assert.Contains(CpuHourlyRollup.SqlServerView, markers);
        Assert.Contains(CpuHourlyRollup.PostgresView, markers);

        /* A rung run again over rollups that stand writes nothing: the refill pass deletes the marker once the rollup holds its history. */
        await ExecuteAsync(connection, "DELETE FROM collect.collector_state WHERE server_id = 0 AND collector_name = 'rebuilt_rollup_refill'", ct);
        await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {CpuHourlyRollup.Version}", ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Empty(await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, ct));
    }

    /// <summary>
    /// #10585: both rollups keep 396 days, so the ensure sweep holds their materialization at 30 days, where one day left about 396 chunks
    /// for a 13 month read to open. Every other off-grid aggregate keeps one day (#3893). The width is set before a refresh can create the
    /// first chunk, so that chunk is already 30 days wide, and a second sweep changes nothing.
    /// </summary>
    [Fact]
    public async Task BothRollups_MaterializeAtThirtyDays_WhileAnotherOffGridAggregateKeepsOneDay_AndASecondSweepChangesNothing()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        var bodySucceeded = false;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            var oneDay = (long)TimeSpan.FromDays(1).TotalSeconds;
            string[] views = [CpuHourlyRollup.SqlServerView, CpuHourlyRollup.PostgresView, TimescaleSupport.WaitStatsHourlyView];

            var afterSetup = await WidthsAsync(connection, views, ct);
            Assert.Equal(thirtyDays, afterSetup[CpuHourlyRollup.SqlServerView]);
            Assert.Equal(thirtyDays, afterSetup[CpuHourlyRollup.PostgresView]);
            Assert.Equal(oneDay, afterSetup[TimescaleSupport.WaitStatsHourlyView]);

            /* The first materialized chunk of each rollup is as wide as the setting, not the store's ten raw chunks. */
            await SeedSqlServerAsync(connection, new[] { (H1.AddSeconds(5), H1, 20, (int?)null) }, ct);
            await SeedPostgresAsync(connection, new[] { (H1.AddSeconds(5), H1, 20.5) }, ct);
            await RefreshAsync(connection, CpuHourlyRollup.SqlServerView, ct);
            await RefreshAsync(connection, CpuHourlyRollup.PostgresView, ct);
            Assert.Equal(thirtyDays, await ScalarAsync<long>(connection, ChunkSpanSql(CpuHourlyRollup.SqlServerView), ct));
            Assert.Equal(thirtyDays, await ScalarAsync<long>(connection, ChunkSpanSql(CpuHourlyRollup.PostgresView), ct));

            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.Equal(afterSetup, await WidthsAsync(connection, views, ct));

            /* Unchanged widths do not show the gate skipped the call: a gate that compared against one day would re-issue
               set_chunk_time_interval on every start and land on the same width. The gate's own statement returns a row only
               when it calls, so on this settled store it returns none. */
            foreach (var view in new[] { CpuHourlyRollup.SqlServerView, CpuHourlyRollup.PostgresView })
            {
                await using var gate = new NpgsqlCommand(TimescaleSupport.SetOffGridMaterializationChunkIntervalSql(view), connection);
                await using var reader = await gate.ExecuteReaderAsync(ct);
                Assert.False(await reader.ReadAsync(ct), $"{view} is settled at 30 days, so the gate must skip set_chunk_time_interval");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10585 review: the catalog holds the bare view name, so a <c>collect.</c>-qualified argument must reach the same row. Left
    /// qualified, the statement matched nothing and the width stayed where it was.
    /// </summary>
    [Fact]
    public async Task ACollectQualifiedViewName_SetsTheCpuRollupBackToThirtyDays()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        var bodySucceeded = false;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            var oneDay = (long)TimeSpan.FromDays(1).TotalSeconds;
            string[] views = [CpuHourlyRollup.SqlServerView];

            var materialization = await ScalarAsync<string>(connection, $@"
SELECT format('%I.%I', ca.materialization_hypertable_schema, ca.materialization_hypertable_name)
FROM timescaledb_information.continuous_aggregates AS ca
WHERE ca.view_schema = 'collect' AND ca.view_name = '{CpuHourlyRollup.SqlServerView}'", ct);
            await ExecuteAsync(connection, $"SELECT set_chunk_time_interval('{materialization}'::regclass, INTERVAL '1 day')", ct);
            Assert.Equal(oneDay, (await WidthsAsync(connection, views, ct))[CpuHourlyRollup.SqlServerView]);

            await using (var set = new NpgsqlCommand(TimescaleSupport.SetOffGridMaterializationChunkIntervalSql("collect." + CpuHourlyRollup.SqlServerView), connection))
            await using (var reader = await set.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct), "the qualified name must match the catalog row and call set_chunk_time_interval");
            }

            Assert.Equal(thirtyDays, (await WidthsAsync(connection, views, ct))[CpuHourlyRollup.SqlServerView]);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10634: a store upgraded to V337 gets the CPU hourly aggregates at TimescaleDB's default chunk width, and only the service's start
    /// sweep sets the width. The store is built the upgrade's way (V336, hypertables, then V337), raw rows are seeded, and
    /// <c>--backfill-rollups</c> runs with no sweep before it. The chunks it makes are as wide as the service sets, not 10 days.
    /// </summary>
    [Fact]
    public async Task ABackfillOnAStoreUpgradedToV337WithNoSweep_MakesBothRollupsChunksAtThirtyDays()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        var configPath = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"darling-10634-{Guid.NewGuid():N}.json");
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            string[] views = [CpuHourlyRollup.SqlServerView, CpuHourlyRollup.PostgresView];

            /* The state the issue describes: the rung made both aggregates, and no sweep has set their width. */
            foreach (var width in (await WidthsAsync(connection, views, ct)).Values)
            {
                Assert.NotEqual(thirtyDays, width);
            }

            await System.IO.File.WriteAllTextAsync(
                configPath,
                $$"""{"postgres":{"managed":false,"connectionString":{{System.Text.Json.JsonSerializer.Serialize(scratch.ConnectionString)}}},"servers":[]}""", ct);
            var output = new System.IO.StringWriter();
            var error = new System.IO.StringWriter();
            var exit = await PerformanceMonitor.Darling.Service.DarlingCliCommands.BackfillRollupsAsync(
                configPath, dryRun: false, output, error, ct, freeSpaceBytes: 200L * 1024 * 1024 * 1024);
            Assert.True(exit == 0, $"the verb must finish.\nSTDOUT:\n{output}\nSTDERR:\n{error}");

            foreach (var view in views)
            {
                var (chunks, narrowest) = await ChunkCountAndNarrowestSpanAsync(connection, view, ct);
                Assert.True(chunks > 0, $"{view} must hold materialization chunks after the backfill.\nSTDOUT:\n{output}");
                Assert.True(narrowest == thirtyDays, $"{view}'s chunks must be as wide as the service sets, 30 days; the narrowest is {narrowest / 86400.0} days across {chunks} chunk(s).");
            }

            bodySucceeded = true;
        }
        finally
        {
            if (System.IO.File.Exists(configPath))
            {
                System.IO.File.Delete(configPath);
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10634 review: a width that cannot be set for one rollup skips that rollup and the verb goes on, because the rollups are independent.
    /// Another connection holds a row lock on the blocked rollup's materialization time dimension, which excludes set_chunk_time_interval
    /// but not a read, and the verb's connection gives up on a lock after half a second. Before the catch the failure left the verb unhandled, so the
    /// other rollup was never backfilled and no summary printed. The blocked rollup makes no chunk at the default width, the other is
    /// backfilled at the service's width, and the output names the shortfall. Both orders are covered, so each rollup is first once.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ABackfillWhoseWidthCannotBeSetForOneRollup_SkipsIt_AndStillBackfillsTheOther(bool blockTheSqlServerRollup)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        var configPath = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"darling-10634-{Guid.NewGuid():N}.json");
        NpgsqlConnection? holder = null;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            var blocked = blockTheSqlServerRollup ? CpuHourlyRollup.SqlServerView : CpuHourlyRollup.PostgresView;
            var other = blockTheSqlServerRollup ? CpuHourlyRollup.PostgresView : CpuHourlyRollup.SqlServerView;

            var materializationId = await ScalarAsync<int>(connection, $@"
SELECT mat_hypertable_id FROM _timescaledb_catalog.continuous_agg
WHERE user_view_schema = 'collect' AND user_view_name = '{blocked}'", ct);

            /* set_chunk_time_interval updates the hypertable's time dimension row under a tuple lock, so a row lock held here makes it wait
               while reads of the rollup (the verb's probes) answer as before. */
            holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await holder.BeginTransactionAsync(ct);
            await ExecuteAsync(holder, $"SELECT 1 FROM _timescaledb_catalog.dimension WHERE hypertable_id = {materializationId} FOR UPDATE", ct);

            var verbConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=500" }.ConnectionString;
            await System.IO.File.WriteAllTextAsync(
                configPath,
                $$"""{"postgres":{"managed":false,"connectionString":{{System.Text.Json.JsonSerializer.Serialize(verbConnectionString)}}},"servers":[]}""", ct);
            var output = new System.IO.StringWriter();
            var error = new System.IO.StringWriter();
            var exit = await PerformanceMonitor.Darling.Service.DarlingCliCommands.BackfillRollupsAsync(
                configPath, dryRun: false, output, error, ct, freeSpaceBytes: 200L * 1024 * 1024 * 1024);
            var text = $"STDOUT:\n{output}\nSTDERR:\n{error}";

            Assert.True(exit == 1, $"the blocked rollup is a shortfall, so the verb ends INCOMPLETE.\n{text}");
            Assert.True(error.ToString().Contains($"[FAILED] {blocked}", StringComparison.Ordinal), $"the failed width step is named.\n{text}");
            Assert.True(error.ToString().Contains($"- {blocked} was not backfilled: its chunk width could not be set", StringComparison.Ordinal), $"the shortfall is listed.\n{text}");
            Assert.True(error.ToString().Contains("INCOMPLETE.", StringComparison.Ordinal), $"the summary prints.\n{text}");

            var (blockedChunks, _) = await ChunkCountAndNarrowestSpanAsync(connection, blocked, ct);
            Assert.True(blockedChunks == 0, $"{blocked} must make no chunk without its width.\n{text}");

            var (otherChunks, otherNarrowest) = await ChunkCountAndNarrowestSpanAsync(connection, other, ct);
            Assert.True(otherChunks > 0, $"{other} is independent of the blocked rollup and must still be backfilled.\n{text}");
            Assert.True(otherNarrowest == thirtyDays, $"{other}'s chunks must be as wide as the service sets, 30 days; the narrowest is {otherNarrowest / 86400.0} days.");

            bodySucceeded = true;
        }
        finally
        {
            /* Closing the holder rolls its transaction back and frees the lock before the scratch store is dropped. */
            if (holder is not null)
            {
                await holder.DisposeAsync();
            }

            if (System.IO.File.Exists(configPath))
            {
                System.IO.File.Delete(configPath);
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10654, #10663: a lock timeout on the rebuilt-rollup refill's own width step defers that rollup alone. Another connection holds a row
    /// lock on the blocked rollup's materialization time dimension, and the refill's connection gives up on a lock after half a second. The
    /// blocked rollup runs no slice, makes no chunk, keeps its marker and the stored refill width seeded here (three buckets, not the default
    /// six), counts as a lock deferral rather than a failure, and the other rollup is refilled at the service's width and loses its marker. Once
    /// the lock is gone the next pass refills the blocked rollup, and its first slice is three buckets wide. Both orders are covered, so each
    /// rollup is first once. The per-target loop has always gone on to the other rollup after a 55P03 here, so this case pins the deferral, the
    /// kept width and the resumed slice. The disk estimate a deferred rollup used to leave behind is
    /// <see cref="TheRefillWhoseWidthCannotBeSet_DoesNotCountItsEstimateAgainstTheNextRollupsDiskPreflight"/>'s.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheRefillWhoseWidthCannotBeSetForOneRollup_SkipsIt_KeepsItsMarker_AndStillRefillsTheOther(bool blockTheSqlServerRollup)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? refillConnection = null;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            var blocked = blockTheSqlServerRollup ? CpuHourlyRollup.SqlServerView : CpuHourlyRollup.PostgresView;
            var other = blockTheSqlServerRollup ? CpuHourlyRollup.PostgresView : CpuHourlyRollup.SqlServerView;

            var markers = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, ct);
            Assert.True(markers.SetEquals([blocked, other]), $"the rung must mark both rollups for the refill; the markers are {string.Join(", ", markers)}");

            const int seededWidth = 3;
            Assert.NotEqual(TimescaleSupport.RebuiltRollupRefillInitialWidthBuckets, seededWidth);
            await SeedRefillWidthAsync(connection, blocked, seededWidth, ct);

            holder = await HoldDimensionLockAsync(scratch, connection, blocked, ct);
            refillConnection = await OpenRefillConnectionAsync(scratch, "-c lock_timeout=500", ct);

            var log = new CapturingTestLogger();
            var warnings = new RebuiltRollupRefillWarnings();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                refillConnection, log, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null)), TimeSpan.FromMinutes(5), ct, warnings);

            Assert.True(
                summary.Deferred == 1 && summary.Completed == 1 && summary.Failures == 0,
                $"the blocked rollup defers on the lock and the other completes; deferred {summary.Deferred}, completed {summary.Completed}, failures {summary.Failures}. {log.Joined}");
            /* The pass counted the deferral as one on a lock, so this call is the second in the blocked rollup's run. */
            Assert.True(warnings.DeferredOnALock(blocked) == 2, $"the width step's lock timeout counts in {blocked}'s run of lock deferrals. {log.Joined}");

            var after = await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, ct);
            Assert.True(after.Keys.ToHashSet().SetEquals([blocked]), $"the blocked rollup keeps its marker and the other's is deleted; the markers are {string.Join(", ", after.Keys)}");
            Assert.True(after[blocked] == seededWidth, $"the deferred pass keeps {blocked}'s stored refill width {seededWidth}; it reads {after[blocked]}.");

            var (blockedChunks, _) = await ChunkCountAndNarrowestSpanAsync(connection, blocked, ct);
            Assert.True(blockedChunks == 0, $"{blocked} must make no chunk without its width. {log.Joined}");

            var (otherChunks, otherNarrowest) = await ChunkCountAndNarrowestSpanAsync(connection, other, ct);
            Assert.True(otherChunks > 0, $"{other} is independent of the blocked rollup and must still be refilled. {log.Joined}");
            Assert.True(otherNarrowest == thirtyDays, $"{other}'s chunks must be as wide as the service sets, 30 days; the narrowest is {otherNarrowest / 86400.0} days.");

            /* The lock is gone: the next pass sets the width and resumes the blocked rollup at the width it kept. */
            await holder.DisposeAsync();
            holder = null;
            var slices = new List<(string View, DateTime Start, DateTime End)>();
            summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                refillConnection, log, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null)), TimeSpan.FromMinutes(5), ct, warnings,
                beforeSlice: (view, start, end) => slices.Add((view, start, end)));

            Assert.True(summary.Completed == 1 && summary.Failures == 0, $"the next pass refills {blocked}. {log.Joined}");
            var first = slices.First(s => string.Equals(s.View, blocked, StringComparison.Ordinal));
            Assert.True(
                first.End - first.Start == TimeSpan.FromHours(seededWidth),
                $"{blocked}'s first resumed slice must be its stored {seededWidth} buckets wide; it spans {first.Start:O} to {first.End:O}.");
            var (resumedChunks, resumedNarrowest) = await ChunkCountAndNarrowestSpanAsync(connection, blocked, ct);
            Assert.True(resumedChunks > 0 && resumedNarrowest == thirtyDays, $"{blocked}'s chunks must be 30 days wide; {resumedChunks} chunk(s), the narrowest {resumedNarrowest / 86400.0} days.");

            bodySucceeded = true;
        }
        finally
        {
            /* Closing the holder rolls its transaction back and frees the lock before the scratch store is dropped. */
            if (holder is not null)
            {
                await holder.DisposeAsync();
            }

            if (refillConnection is not null)
            {
                await refillConnection.DisposeAsync();
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10654, #10663: a rollup whose width cannot be set adds nothing to a later rollup's disk preflight. The blocked rollup is the refill's
    /// first CPU target, and the free space fits either rollup's estimate alone but not both. The width step runs before the rollup counts as
    /// cleared, so the second rollup's preflight sees only its own estimate and it is refilled. With the width step after the rollup counted as
    /// cleared, the blocked rollup's estimate stayed in the pass's pending bytes and the second rollup was refused on disk.
    /// </summary>
    [Fact]
    public async Task TheRefillWhoseWidthCannotBeSet_DoesNotCountItsEstimateAgainstTheNextRollupsDiskPreflight()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? refillConnection = null;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            var cpuTargets = RollupBackfill.TargetsFor(await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, ct))
                .Where(t => t.View is CpuHourlyRollup.SqlServerView or CpuHourlyRollup.PostgresView)
                .ToList();
            Assert.Equal(2, cpuTargets.Count);
            var blocked = cpuTargets[0].View;
            var other = cpuTargets[1].View;

            /* Each rollup's estimate as the refill's own preflight computes it, on the same untouched store. */
            var estimates = new Dictionary<string, long>(StringComparer.Ordinal);
            foreach (var target in cpuTargets)
            {
                var probe = await TimescaleSupport.RebuiltRollupRefillProbeAsync(connection, target, ct);
                var rawBytes = await RollupBackfill.RawBytesAsync(connection, target.RawTable, ct);
                var plan = RollupBackfill.Plan(
                    target.View, probe.SourceOldestUtc, probe.CoverageOldestUtc, probe.MaterializedBuckets, probe.MaterializedBytes, rawBytes, target.BucketWidth);
                Assert.True(!plan.IsComplete && plan.EstimatedBytes > 0, $"{target.View} must have a refill to plan; complete {plan.IsComplete}, estimate {plan.EstimatedBytes}, refusal {plan.Refusal}.");
                estimates[target.View] = plan.EstimatedBytes;
            }

            var freeBytes = Math.Max(RollupBackfill.RequiredBytes(estimates[blocked]), RollupBackfill.RequiredBytes(estimates[other]));
            Assert.True(RollupBackfill.HasRoom(estimates[blocked], freeBytes) && RollupBackfill.HasRoom(estimates[other], freeBytes), "the free space fits either estimate alone");
            Assert.False(RollupBackfill.HasRoom(estimates[blocked] + estimates[other], freeBytes), "the free space does not fit both estimates");

            holder = await HoldDimensionLockAsync(scratch, connection, blocked, ct);
            refillConnection = await OpenRefillConnectionAsync(scratch, "-c lock_timeout=500", ct);

            var log = new CapturingTestLogger();
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                refillConnection, log, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((freeBytes, (string?)null)), TimeSpan.FromMinutes(5), ct);

            Assert.True(
                summary.Completed == 1 && summary.Deferred == 1,
                $"{blocked} defers on its width and {other} fits the free space on its own estimate and is refilled; completed {summary.Completed}, deferred {summary.Deferred}. {log.Joined}");
            var after = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, ct);
            Assert.True(after.SetEquals([blocked]), $"only the blocked rollup keeps its marker; the markers are {string.Join(", ", after)}");
            var (otherChunks, otherNarrowest) = await ChunkCountAndNarrowestSpanAsync(connection, other, ct);
            Assert.True(otherChunks > 0 && otherNarrowest == thirtyDays, $"{other} must be refilled at 30 days; {otherChunks} chunk(s), the narrowest {otherNarrowest / 86400.0} days. {log.Joined}");

            bodySucceeded = true;
        }
        finally
        {
            if (holder is not null)
            {
                await holder.DisposeAsync();
            }

            if (refillConnection is not null)
            {
                await refillConnection.DisposeAsync();
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10663: a width step that fails for a reason other than a lock timeout counts as the refill's failure, as any other failure in the
    /// rollup's work does, and only a lock timeout is a deferral. The refill's connection waits on locks with no lock timeout and stops a
    /// statement after two seconds, so the held dimension row lock ends the width step with a statement timeout (57014). Only the blocked
    /// rollup is marked, so no slice runs under that timeout. It counts as one failure, runs no slice, makes no chunk and keeps its marker and
    /// its stored width.
    /// </summary>
    [Fact]
    public async Task TheRefillWidthStepThatFailsWithoutALockTimeout_CountsAsAFailure_AndKeepsTheMarker()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? refillConnection = null;
        try
        {
            var blocked = CpuHourlyRollup.SqlServerView;
            await ExecuteAsync(connection, $@"
DELETE FROM collect.collector_state
WHERE server_id = 0 AND collector_name = '{TimescaleSupport.RebuiltRollupRefillOwner}' AND state_key = '{CpuHourlyRollup.PostgresView}'", ct);
            const int seededWidth = 3;
            await SeedRefillWidthAsync(connection, blocked, seededWidth, ct);
            var before = await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, ct);
            Assert.True(before.Count == 1 && before[blocked] == seededWidth, $"only {blocked} is marked, at width {seededWidth}; the markers are {string.Join(", ", before)}");

            holder = await HoldDimensionLockAsync(scratch, connection, blocked, ct);
            refillConnection = await OpenRefillConnectionAsync(scratch, "-c lock_timeout=0 -c statement_timeout=2000", ct);

            var log = new CapturingTestLogger();
            var slices = 0;
            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                refillConnection, log, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null)), TimeSpan.FromMinutes(5), ct,
                beforeSlice: (_, _, _) => slices++);

            Assert.True(
                summary.Failures == 1 && summary.Deferred == 0 && summary.Completed == 0 && slices == 0,
                $"a width step that ends on a statement timeout is a failure, not a deferral; failures {summary.Failures}, deferred {summary.Deferred}, completed {summary.Completed}, slices {slices}. {log.Joined}");
            var after = await TimescaleSupport.ReadRebuiltRollupWidthsAsync(connection, ct);
            Assert.True(after.Count == 1 && after[blocked] == seededWidth, $"{blocked} keeps its marker and its stored width {seededWidth}; the markers are {string.Join(", ", after)}");
            var (blockedChunks, _) = await ChunkCountAndNarrowestSpanAsync(connection, blocked, ct);
            Assert.True(blockedChunks == 0, $"{blocked} must make no chunk without its width. {log.Joined}");

            bodySucceeded = true;
        }
        finally
        {
            if (holder is not null)
            {
                await holder.DisposeAsync();
            }

            if (refillConnection is not null)
            {
                await refillConnection.DisposeAsync();
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The stored refill slice width of <paramref name="view"/>'s marker, as a pass that learned it writes it.</summary>
    private static Task SeedRefillWidthAsync(NpgsqlConnection connection, string view, int width, CancellationToken ct) => ExecuteAsync(connection, $@"
UPDATE collect.collector_state
SET state_value = '{width}'
WHERE server_id = 0 AND collector_name = '{TimescaleSupport.RebuiltRollupRefillOwner}' AND state_key = '{view}'", ct);

    /// <summary>
    /// A transaction on its own connection that holds a row lock on the view's materialization time dimension. set_chunk_time_interval
    /// updates that row under a tuple lock, so it waits, while reads of the rollup (the refill's probes) answer as before.
    /// </summary>
    private static async Task<NpgsqlConnection> HoldDimensionLockAsync(ScratchPostgres scratch, NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materializationId = await ScalarAsync<int>(connection, $@"
SELECT mat_hypertable_id FROM _timescaledb_catalog.continuous_agg
WHERE user_view_schema = 'collect' AND user_view_name = '{view}'", ct);
        var holder = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await holder.OpenAsync(ct);
            await holder.BeginTransactionAsync(ct);
            await ExecuteAsync(holder, $"SELECT 1 FROM _timescaledb_catalog.dimension WHERE hypertable_id = {materializationId} FOR UPDATE", ct);
            return holder;
        }
        catch
        {
            await holder.DisposeAsync();
            throw;
        }
    }

    private static async Task<NpgsqlConnection> OpenRefillConnectionAsync(ScratchPostgres scratch, string options, CancellationToken ct)
    {
        var refill = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = options }.ConnectionString);
        try
        {
            await refill.OpenAsync(ct);
            return refill;
        }
        catch
        {
            await refill.DisposeAsync();
            throw;
        }
    }

    /// <summary>
    /// #10634: the refill V337's marker starts runs on the same store, with no sweep before it. Its first slice makes chunks as wide as the
    /// service sets.
    /// </summary>
    [Fact]
    public async Task TheRefillV337Starts_OnAStoreWithNoSweep_MakesBothRollupsChunksAtThirtyDays()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct, emptyStore: true);
        await using var connection = await BuildStoreAtV337WithNoSweepAsync(scratch, ct);

        var bodySucceeded = false;
        try
        {
            var thirtyDays = (long)TimeSpan.FromDays(30).TotalSeconds;
            string[] views = [CpuHourlyRollup.SqlServerView, CpuHourlyRollup.PostgresView];

            var markers = await TimescaleSupport.ReadRebuiltRollupMarkersAsync(connection, ct);
            Assert.True(markers.SetEquals(views), $"the rung must mark both rollups for the refill; the markers are {string.Join(", ", markers)}");
            foreach (var width in (await WidthsAsync(connection, views, ct)).Values)
            {
                Assert.NotEqual(thirtyDays, width);
            }

            var summary = await TimescaleSupport.RefillRebuiltRollupsAsync(
                connection, null, TimescaleSupport.RebuiltRollupRefillSlicesPerPass,
                _ => Task.FromResult((200L * 1024 * 1024 * 1024, (string?)null)), TimeSpan.FromMinutes(5), ct);
            Assert.True(summary.SlicesRun > 0, "the refill must have run slices");

            foreach (var view in views)
            {
                var (chunks, narrowest) = await ChunkCountAndNarrowestSpanAsync(connection, view, ct);
                Assert.True(chunks > 0, $"{view} must hold materialization chunks after the refill");
                Assert.True(narrowest == thirtyDays, $"{view}'s chunks must be as wide as the service sets, 30 days; the narrowest is {narrowest / 86400.0} days across {chunks} chunk(s).");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A store as an upgrade leaves it: the ladder to V336 on plain tables, the raw tables converted to hypertables, raw rows seeded (several
    /// 30-day ranges apart, so a 10-day chunk shows), then V337 creates the aggregates WITH NO DATA and marks them for the refill. No
    /// ensure sweep runs, so nothing has set the aggregates' chunk width.
    /// </summary>
    private static async Task<NpgsqlConnection> BuildStoreAtV337WithNoSweepAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        /* #10634 review: a skip or a throw in the setup below returns no connection for the caller's await using to close, so the
           setup closes it itself. */
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #10634 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);

            /* A plain store's V337 made plain views. An upgraded store has none: V337 meets a hypertable and no relation by the aggregate's name. */
            await ExecuteAsync(connection, $"DROP VIEW collect.{CpuHourlyRollup.SqlServerView}; DROP VIEW collect.{CpuHourlyRollup.PostgresView};", ct);

            var newest = LiveClock.AnchoredEndNotAfterNow().AddDays(-2);
            var sqlRows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
            var pgRows = new List<(DateTime Collected, DateTime Sample, double Cpu)>();
            foreach (var daysBack in new[] { 0, 12, 24, 36 })
            {
                var sample = newest.AddDays(-daysBack);
                sqlRows.Add((sample.AddSeconds(5), sample, 20 + daysBack, 3));
                pgRows.Add((sample.AddSeconds(5), sample, 10.5 + daysBack));
            }

            await SeedSqlServerAsync(connection, sqlRows, ct);
            await SeedPostgresAsync(connection, pgRows, ct);

            await ExecuteAsync(connection, $"DELETE FROM darling_schema_version WHERE version >= {CpuHourlyRollup.Version}", ct);
            await PgMigrations.MigrateAsync(connection, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    private static async Task<(long Chunks, long NarrowestSeconds)> ChunkCountAndNarrowestSpanAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($@"
SELECT count(*), min(EXTRACT(EPOCH FROM c.range_end - c.range_start))::bigint
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        return (reader.GetInt64(0), reader.IsDBNull(1) ? 0 : reader.GetInt64(1));
    }

    private static string ChunkSpanSql(string view) => $@"
SELECT max(EXTRACT(EPOCH FROM c.range_end - c.range_start))::bigint
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.chunks AS c
  ON  c.hypertable_schema = ca.materialization_hypertable_schema
  AND c.hypertable_name = ca.materialization_hypertable_name
WHERE ca.view_schema = 'collect' AND ca.view_name = '{view}'";

    private static async Task<Dictionary<string, long>> WidthsAsync(NpgsqlConnection connection, string[] views, CancellationToken ct)
    {
        var widths = new Dictionary<string, long>();
        await using var command = new NpgsqlCommand(@"
SELECT ca.view_name, EXTRACT(EPOCH FROM d.time_interval)::bigint
FROM timescaledb_information.continuous_aggregates AS ca
JOIN timescaledb_information.dimensions AS d
  ON  d.hypertable_schema = ca.materialization_hypertable_schema
  AND d.hypertable_name = ca.materialization_hypertable_name
  AND d.dimension_type = 'Time'
WHERE ca.view_schema = 'collect' AND ca.view_name = ANY(@views)", connection);
        command.Parameters.AddWithValue("views", views);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            widths.Add(reader.GetString(0), reader.GetInt64(1));
        }

        Assert.Equal(views.Length, widths.Count);
        return widths;
    }

    [Fact]
    public async Task TheBackfillProbe_AimsAtTheOldestRowTheRollupAdmits_SoAStoreWithPreV134RowsConverges()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* Rows stored before V134 carry no sample_time_utc, so the rollup never admits them. The oldest row it admits is an hour ten days
           before H1. */
        var old = H1.AddDays(-10);
        await ExecuteAsync(connection, $"""
            INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sample_time_utc, sqlserver_cpu_utilization, other_process_cpu_utilization)
            VALUES (900001, '{Ts(old.AddDays(-5))}', {SqlServerId}, 'cpu-hourly-server', '{Ts(old.AddDays(-5))}', NULL, 25, NULL);
            """, ct);
        var rows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        for (var minute = 0; minute < 60; minute++)
        {
            rows.Add((old.AddMinutes(minute).AddSeconds(5), old.AddMinutes(minute), 40, null));
        }

        await SeedSqlServerAsync(connection, rows, ct);
        var target = Assert.Single(RollupBackfill.Targets, t => t.View == CpuHourlyRollup.SqlServerView);
        var disclosure = new RefreshDisclosure(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));
        await RollupBackfill.RunSliceAsync(connection, target.View, old.Date, old.Date.AddDays(1), disclosure, ct);

        var probe = await RollupBackfill.ProbeAsync(connection, target.View, target.Source, target.SourceTimeColumn, ct);
        Assert.Equal(old.AddSeconds(5), probe.SourceOldestUtc);
        Assert.Equal(old, probe.CoverageOldestUtc);
        Assert.Equal(
            old.AddSeconds(5),
            await RollupBackfill.OldestInstantAsync(connection, target.Source, target.SourceTimeColumn, ct, RollupBackfill.SourceOldestFilterFor(target.View)));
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
        Assert.Equal(12.0, hour.P95Cpu!.Value);
        Assert.Null(hour.CpuCount);
        Assert.Null(hour.MeanCoresUsed);
        Assert.Equal(0L, hour.OtherSampleCount);
    }

    [Fact]
    public async Task TheBackfillPlan_RollsUpRawCpuHistoryOlderThanTheRefreshWindow_OnBothEngines()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildTimescaleStoreAsync(scratch, ct);

        /* An existing store's raw history: one hour per engine ten days before H1, which a four day refresh window never reaches. Each
           backfill target of --backfill-rollups for a CPU rollup refreshes its slice, and the reader then answers the hour. */
        var old = H1.AddDays(-10);
        var sqlRows = new List<(DateTime Collected, DateTime Sample, int Cpu, int? Other)>();
        var pgRows = new List<(DateTime Collected, DateTime Sample, double Cpu)>();
        for (var minute = 0; minute < 60; minute++)
        {
            sqlRows.Add((old.AddMinutes(minute).AddSeconds(5), old.AddMinutes(minute), 40, null));
            pgRows.Add((old.AddMinutes(minute).AddSeconds(5), old.AddMinutes(minute), 40.5));
        }

        await SeedSqlServerAsync(connection, sqlRows, ct);
        await SeedPostgresAsync(connection, pgRows, ct);
        var disclosure = new RefreshDisclosure(message => Assert.Fail($"the refresh degraded unexpectedly: {message}"));
        foreach (var target in RollupBackfill.Targets.Where(t => t.View is CpuHourlyRollup.SqlServerView or CpuHourlyRollup.PostgresView))
        {
            await RollupBackfill.RunSliceAsync(connection, target.View, old.Date, old.Date.AddDays(1), disclosure, ct);
        }

        var sqlHour = Assert.Single(await CpuHourlyRollupReader.ReadSqlServerAsync(connection, SqlServerId, old, old.AddHours(1), ct));
        Assert.Equal(60L, sqlHour.SampleCount);
        Assert.Equal(40.0, sqlHour.MeanCpu, 9);
        var pgHour = Assert.Single(await CpuHourlyRollupReader.ReadPostgresAsync(connection, PostgresServerId, old, old.AddHours(1), ct));
        Assert.Equal(60L, pgHour.SampleCount);
        Assert.Equal(40.5, pgHour.MeanCpu, 9);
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

            /* The retention job keeps at least 13 months by PostgreSQL's own interval comparison. */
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
        => RefreshAsync(connection, view, H1.AddDays(-1), H1.AddDays(1), ct);

    private static Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
        => ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}', '{Ts(from)}', '{Ts(to)}')", ct);

    private static async Task<Dictionary<DateTime, double>> RawP95Async(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        var byHour = new Dictionary<DateTime, double>();
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            byHour.Add(reader.GetDateTime(0), reader.GetDouble(1));
        }

        return byHour;
    }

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

    private const int OnPremisesEdition = 3;
    private const int AzureSqlDatabaseEdition = 5;

    private static async Task SeedPropertiesAsync(
        NpgsqlConnection connection, DateTime collected, int? engineEdition, int? cpuCount, int? vcoreCount, CancellationToken ct)
    {
        var id = await ScalarAsync<long>(connection, "SELECT (COALESCE(max(collection_id), 0) + 1)::bigint FROM collect.server_properties", ct);
        await using var command = new NpgsqlCommand(
            """
            INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, engine_edition, cpu_count, vcore_count)
            VALUES ($1, $2, $3, 'cpu-hourly-server', $4, $5, $6)
            """, connection);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(collected, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(SqlServerId);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)engineEdition ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)cpuCount ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = (object?)vcoreCount ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<NpgsqlConnection> BuildTimescaleStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        /* #10634 review: a skip or a throw in the setup below returns no connection for the caller's await using to close, so the
           setup closes it itself. */
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #10530 tests need TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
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
