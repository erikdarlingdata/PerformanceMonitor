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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10226: the frozen query interval rollups do not end a read at the freeze. On an upgraded store the frozen interval hourly and daily hold the
/// history and the io hourly holds only its last days, so a window that starts before the io hourly's floor reads the frozen interval rollup below
/// that floor and the io rollup from it up. Each fact reads the relation and the ceiling the hourly and daily readers share
/// (<see cref="RollupCoverage.IoServedHourlyFor"/>, <see cref="RollupCoverage.HourlyEndCeiling"/>, <see cref="RollupCoverage.IoServedDailyFor"/> and
/// <see cref="RollupCoverage.StitchedRelationSql"/>), and counts the buckets it answers before and after the freeze.
///
/// <para><b>#1776 own-store</b>: the fact mints a scratch database because it materializes continuous aggregates. The TimescaleDB scheduler is
/// stopped, so only the fact's own calls move a watermark.</para>
/// </summary>
public sealed class IoFreezeReadEndLiveTests
{
    private const int ServerId = -1022615;
    private const string ServerName = "a10226-io-read-end";

    /// <summary>Fixed anchor date (never wall clock): the frozen interval rollups' first day.</summary>
    private static readonly DateTime D0 = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task FrozenIntervalRollupsHoldThirtyDays_IoHourlyTwo_SevenDayHourlyAndHundredTwentyDayDailyReadsHoldTheRowsAfterTheFreeze()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 read-end tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareStoreAsync(connection, ct);

            var freeze = D0.AddDays(30);
            var ioDaily = TimescaleSupport.IoDailyOf(TimescaleSupport.QueryStatsIntervalDailyView)!;
            int[] plantedDays = [0, 10, 20, 28, 29];
            foreach (var day in plantedDays)
            {
                await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, D0.AddDays(day));
            }

            /* The frozen interval rollups hold the 30 days up to the freeze, the io hourly and io daily the last 2 of them. */
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, D0, freeze, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, D0, freeze, ct);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, freeze.AddDays(-2), freeze, ct);

            /* After the freeze raw gains the next hours and the io hourly and io daily refresh over them. The frozen interval rollups do not. */
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, freeze);
            var newEnd = freeze.AddHours(IoRollupOracleSeed.Hours + 1);
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, freeze, newEnd, ct);
            await RefreshAsync(connection, ioDaily, freeze.AddDays(-2), freeze.AddDays(1), ct);
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIntervalHourlyView} WHERE bucket >= {Literal(freeze)}", ct));
            Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{TimescaleSupport.QueryStatsIoHourlyView} WHERE bucket < {Literal(freeze.AddDays(-2))}", ct));

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);

            /* Hourly tier: a 7-day window starts 5 days before the io hourly's floor. */
            var hourStart = newEnd.AddDays(-7);
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, hourStart);
            var ceiling = coverage.HourlyEndCeiling(served, hourStart);
            var hourlyFrom = coverage.StitchedRelationSql(served, "f", hourStart, RollupCoverage.StitchTier.Hourly);
            var ceilingBound = ceiling is DateTime c ? " AND f.bucket < " + Literal(c) : string.Empty;
            var hourlyBefore = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {hourlyFrom} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(hourStart)} AND f.bucket < {Literal(freeze)}{ceilingBound}", ct);
            var hourlyAfter = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {hourlyFrom} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(freeze)}{ceilingBound}", ct);
            Assert.True(hourlyBefore == 2 * IoRollupOracleSeed.Hours,
                $"the 7-day hourly read must hold the planted hours before the freeze ({2 * IoRollupOracleSeed.Hours}), found {hourlyBefore} (relation {served}, ceiling {ceiling:O})");
            Assert.True(hourlyAfter > 0,
                $"the 7-day hourly read must hold the hours after the freeze, found {hourlyAfter} (relation {served}, ceiling {ceiling:O})");

            /* Daily tier: a 120-day window starts before every daily's floor. */
            var dayStart = freeze.AddDays(-119);
            var dailyServed = coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, dayStart);
            var dailyFrom = coverage.StitchedRelationSql(dailyServed, "f", dayStart, RollupCoverage.StitchTier.Daily);
            var dailyBefore = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {dailyFrom} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(dayStart)} AND f.bucket < {Literal(freeze)}", ct);
            var dailyAfter = await ScalarAsync(connection,
                $"SELECT count(*) FROM {dailyFrom} WHERE f.server_id = {ServerId} AND f.bucket = {Literal(freeze)}", ct);
            Assert.True(dailyBefore == plantedDays.Length,
                $"the 120-day daily read must hold every planted day before the freeze ({plantedDays.Length}), found {dailyBefore} (relation {dailyServed})");
            Assert.True(dailyAfter > 0,
                $"the 120-day daily read must hold the day after the freeze, found {dailyAfter} row(s) (relation {dailyServed})");

            /* Daily Summary daily tier: two more days after the freeze reach the io hourly, the io daily rolls up the second only, and raw
               ages out from the freeze. The calendar counts the freeze day and the second day from the io daily, the frozen interval daily's
               days below the boundary, and carries the day the io daily lacks as a NULL count, the day days_missing lists. */
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, freeze.AddDays(1));
            await IoRollupOracleSeed.PlantAsync(connection, ct, ServerId, ServerName, freeze.AddDays(2));
            await RefreshAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, freeze.AddDays(1), freeze.AddDays(3), ct);
            await RefreshAsync(connection, ioDaily, freeze.AddDays(2), freeze.AddDays(3), ct);
            await ExecuteAsync(connection, $"DELETE FROM collect.query_stats WHERE server_id = {ServerId} AND collection_time >= {Literal(freeze)}", ct);
            var summaryCoverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var summaryEnd = freeze.AddDays(3);
            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Daily, summaryCoverage, dayStart), dayStart, summaryEnd, ct);
            DateTime[] expectedDays = [.. plantedDays.Select(d => D0.AddDays(d)), freeze, freeze.AddDays(1), freeze.AddDays(2)];
            Assert.Equal(expectedDays, calendar.Select(r => r.Day).ToArray());
            var missing = calendar.Where(r => r.UniqueQueries is null).Select(r => r.Day).ToArray();
            Assert.Equal(new[] { freeze.AddDays(1) }, missing);
            var frozenDayCount = calendar.Single(r => r.Day == D0.AddDays(29)).UniqueQueries;
            Assert.True(frozenDayCount > 0, $"the frozen interval daily's last day must hold a count, found {frozenDayCount}");
            Assert.Equal(frozenDayCount, calendar.Single(r => r.Day == freeze).UniqueQueries);
            Assert.Equal(frozenDayCount, calendar.Single(r => r.Day == freeze.AddDays(2)).UniqueQueries);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, NoScheduler);
        }
    }

    /// <summary>Migrates the scratch store, makes the rollups, stops the TimescaleDB scheduler and registers the server.</summary>
    private static async Task PrepareStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.True(timescaleEnabled, "The #10226 read-end tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

    private static string Literal(DateTime at) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'");

    private sealed record CalendarRow(DateTime Day, long? UniqueQueries);

    /// <summary>The Daily Summary range read for the server over [<paramref name="from"/>, <paramref name="to"/>): each day's date and query count.</summary>
    private static async Task<List<CalendarRow>> ReadCalendarAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
    {
        var rows = new List<CalendarRow>();
        await using var read = new NpgsqlCommand(sql, connection);
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        await DailySummaryRunBinder.BindAsync(connection, read, ServerId, from, to, cancellationToken: ct);
        await using var reader = await read.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new CalendarRow(
                reader.GetDateTime(0),
                reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture)));
        }

        return rows;
    }

    private static async Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
        refresh.Parameters.AddWithValue(from);
        refresh.Parameters.AddWithValue(to);
        await refresh.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task NoScheduler(NpgsqlConnection cleanup, CancellationToken cleanupCt)
    {
        await using var probe = new NpgsqlCommand(
            "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
            "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
        Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), CultureInfo.InvariantCulture));
    }
}
