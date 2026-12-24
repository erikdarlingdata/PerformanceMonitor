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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10226: the hourly reads over a store whose interval hourly and interval daily are frozen behind the io hourly and the io daily.
///
/// <para>An hourly window that starts below the frozen interval hourly's floor, while the legacy hourly holds the oldest hours, reads all three hourlies:
/// the legacy hourly below the interval hourly's floor, the interval hourly up to the io hourly's floor and the io hourly from it. The reader path the
/// Viewer's and the MCP's Top Queries hourly reads share (<see cref="RollupCoverage.IoServedHourlyFor"/> into <see cref="RollupCoverage.StitchedRelationSql"/>,
/// <see cref="RollupCoverage.HourlyEndCeiling"/> and <see cref="RollupCoverage.GetHourlyFirstBucketAsync"/>) and the Daily Summary hourly tier hold every
/// seeded hour.</para>
///
/// <para>The Daily Summary hourly tier counts the io hourly's closed days from the daily stitched like it: the frozen interval daily below the io daily's
/// boundary and the io daily from it, so the closed days after the freeze come from the io daily.</para>
///
/// <para><b>#1776 own-store</b>: each fact mints a scratch database. The TimescaleDB scheduler is stopped, so nothing refreshes or drops the seeded rows.</para>
/// </summary>
public sealed class IoHourlyThreeWayStitchLiveTests
{
    private const int ServerId = -1022621;
    private const int OtherServerId = -1022622;

    /* The fixed anchor every seeded bucket is placed from, so no run depends on the clock. */
    private static readonly DateTime D0 = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);
    private const string ServerName = "a10226-io-hourly-three-way";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AnHourlyWindowBelowTheIntervalHourlysFloor_ReadsTheLegacyHourly_TheFrozenIntervalHourly_AndTheIoHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Every bucket below is a whole day or hour off the fixed anchor D0, so a run that crosses midnight reads the same buckets. One hour a day,
               each relation overlapping the next as an upgraded store's do: the legacy hourly holds days 60 to 30 before D0, the frozen interval hourly
               and daily 30 to 3, the io hourly 3 to 0 and the io daily 2 to 0. The window is the 45 days before D0's end. */
            var today = D0;
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 30, lastDaysAgo: 60, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 3, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 0, lastDaysAgo: 2, hourOffset: 0, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-45);
            const int seededHours = 45;

            /* The reader path the Viewer's and the MCP's Top Queries hourly reads share: the name, the FROM item, the end ceiling and the first bucket. */
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var ceiling = coverage.HourlyEndCeiling(served, start);
            var hours = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            Assert.True(hours == seededHours,
                $"the 45-day hourly read must hold every seeded hour of the legacy, interval and io hourlies ({seededHours}), found {hours} (relation {served}, from {from})");

            /* Each seam's hour is seeded on both sides of it (day 30 in the legacy and interval hourlies, day 3 in the interval and io hourlies), so a row
               read from both sides shows here and not in the distinct count above. */
            var rows = await ScalarAsync(connection,
                $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            Assert.True(rows == seededHours, $"the 45-day hourly read must hold each seeded hour once ({seededHours} rows), found {rows} (from {from})");
            Assert.Equal(1L, await ScalarAsync(connection, $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket = {Literal(today.AddHours(1))}", ct));
            Assert.NotNull(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView));
            Assert.True(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView) == ceiling,
                $"the 45-day hourly read must end at the io hourly's ceiling ({coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView):O}), ended at {ceiling:O}");
            Assert.Equal(start.AddHours(1), await coverage.GetHourlyFirstBucketAsync(dataSource, served, ServerId, start, end, ceiling, 30, ct));

            /* The MCP's Top Queries read names the same hourly tier, ceiling and first bucket. */
            var mcp = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                dataSource, ServerId, start, end, 10, DatabaseFilter.One(null), cancellationToken: ct, nowUtc: end);
            Assert.Equal(RetentionTier.Hourly, mcp.Tier);
            Assert.Equal(ceiling, mcp.HourlyCeiling);
            Assert.Equal(start.AddHours(1), mcp.HourlyFirstBucket);

            /* A server whose rows start after the frozen interval hourly's last hour has its first bucket in the io hourly. */
            var ioMaterialization = await MaterializationAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await ExecuteAsync(connection, $"UPDATE {ioMaterialization} SET server_id = {OtherServerId} WHERE bucket = {Literal(today.AddDays(-2).AddHours(1))}", ct);
            var otherFirst = await coverage.GetHourlyFirstBucketAsync(dataSource, served, OtherServerId, start, end, ceiling, 30, ct);
            Assert.True(otherFirst == today.AddDays(-2).AddHours(1), $"a server with rows only in the io hourly must start at its first io hour, found {otherFirst:O}");
            await ExecuteAsync(connection, $"UPDATE {ioMaterialization} SET server_id = {ServerId} WHERE server_id = {OtherServerId}", ct);

            /* The Daily Summary hourly tier counts every seeded day once, the last four from the io hourly, and lists no day as missing. */
            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            var expected = Enumerable.Range(0, seededHours).Select(d => start.AddDays(d)).ToArray();
            Assert.True(expected.SequenceEqual(calendar.Select(r => r.Day)),
                $"the 45-day Daily Summary hourly tier must list every seeded day ({seededHours}), found {calendar.Count}, last {(calendar.Count == 0 ? "none" : calendar[^1].Day.ToString("O", CultureInfo.InvariantCulture))}");
            Assert.All(calendar, r => Assert.Equal(1L, r.UniqueQueries));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDailySummaryHourlyTier_OverTheIoHourly_CountsTheClosedDaysAfterTheFreezeFromTheIoDaily()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Every bucket is a whole day or hour off the fixed anchor D0. One hour a day: the frozen interval hourly and daily hold days 10 to 3 before
               D0, the io hourly 4 to 0 (it reaches back to raw's floor) and the io daily 2 to 0 (it starts at its first refresh). */
            var today = D0;
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 4, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 0, lastDaysAgo: 2, hourOffset: 0, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-11);
            const int seededDays = 11;
            Assert.Equal(TimescaleSupport.QueryStatsIoHourlyView, coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start));

            /* The held days come from the daily the io hourly pairs with: the frozen interval daily below the io daily's first day, the io daily from it. */
            var sql = DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start);
            var held = sql[sql.IndexOf("queries_daily_pairs AS (", StringComparison.Ordinal)..sql.IndexOf("queries_daily_days AS (", StringComparison.Ordinal)];
            Assert.True(held.Contains($"collect.{TimescaleSupport.QueryStatsIoDailyView}", StringComparison.Ordinal)
                    && held.Contains($"collect.{TimescaleSupport.QueryStatsIntervalDailyView}", StringComparison.Ordinal),
                $"the Daily Summary hourly tier over the io hourly must count its closed days from the interval daily stitched to the io daily, read {held.Trim()}");

            var calendar = await ReadCalendarAsync(connection, sql, start, end, ct);
            var expected = Enumerable.Range(0, seededDays).Select(d => start.AddDays(d)).ToArray();
            Assert.True(expected.SequenceEqual(calendar.Select(r => r.Day)),
                $"the 11-day Daily Summary hourly tier must list every seeded day ({seededDays}), found {calendar.Count}, last {(calendar.Count == 0 ? "none" : calendar[^1].Day.ToString("O", CultureInfo.InvariantCulture))}");
            Assert.All(calendar, r => Assert.Equal(1L, r.UniqueQueries));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnHourlyWindowBelowTheIntervalHourlysFloor_WhereTheIoHourlyReachesAsFarBack_ReadsTheLegacyHourly_AndTheIoHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Fact 1's store, but the io hourly reaches back as far as the frozen interval hourly (days 30 to 0 before D0), as it does where both floors sit
               at the retention edge or the io hourly was backfilled to the interval hourly's floor. */
            var today = D0;
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 30, lastDaysAgo: 60, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 30, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 0, lastDaysAgo: 2, hourOffset: 0, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-45);
            const int seededHours = 45;

            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var ceiling = coverage.HourlyEndCeiling(served, start);
            var rows = await ScalarAsync(connection,
                $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            var hours = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            Assert.True(hours == seededHours && rows == seededHours,
                $"the 45-day hourly read must hold every seeded hour of the legacy and io hourlies once ({seededHours}), found {hours} hours in {rows} rows (relation {served}, from {from})");
            Assert.Contains($"collect.{TimescaleSupport.QueryStatsIoHourlyView} ", from, StringComparison.Ordinal);
            Assert.NotNull(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView));
            Assert.True(coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView) == ceiling,
                $"the 45-day hourly read must end at the io hourly's ceiling ({coverage.CeilingOf(TimescaleSupport.QueryStatsIoHourlyView):O}), ended at {ceiling:O}");
            Assert.Equal(start.AddHours(1), await coverage.GetHourlyFirstBucketAsync(dataSource, served, ServerId, start, end, ceiling, 30, ct));

            var mcp = await DarlingDataReader.GetTopQueriesByCpuRoutedAsync(
                dataSource, ServerId, start, end, 10, DatabaseFilter.One(null), cancellationToken: ct, nowUtc: end);
            Assert.Equal(RetentionTier.Hourly, mcp.Tier);
            Assert.Equal(ceiling, mcp.HourlyCeiling);
            Assert.Equal(start.AddHours(1), mcp.HourlyFirstBucket);

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            var expected = Enumerable.Range(0, seededHours).Select(d => start.AddDays(d)).ToArray();
            Assert.True(expected.SequenceEqual(calendar.Select(r => r.Day)),
                $"the 45-day Daily Summary hourly tier must list every seeded day ({seededHours}), found {calendar.Count}, last {(calendar.Count == 0 ? "none" : calendar[^1].Day.ToString("O", CultureInfo.InvariantCulture))}");
            Assert.All(calendar, r => Assert.Equal(1L, r.UniqueQueries));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDailySummaryHourlyTier_CutsTheIntervalAndIoHourliesAtTheIoFloorHour_AsTheTopQueriesGridDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* The freeze and the io floor fall on the same day X, two days before D0: the frozen interval hourly holds days 10 to 3 at 01:00 and day X at 01:00
               and 13:00, the io hourly day X at 10:00 and 14:00 (a second query at 14:00) and days 1 to 0 at 01:00. The legacy hourly holds days 20 to 10. */
            var today = D0;
            var dayX = today.AddDays(-2);
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, dayX, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, dayX, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 13, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, dayX, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 10, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, dayX, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 14, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 1, hourOffset: 1, ct);
            var ioMaterialization = await MaterializationAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, ct);
            await ExecuteAsync(connection, $"UPDATE {ioMaterialization} SET query_hash = '0x02' WHERE bucket = {Literal(dayX.AddHours(14))}", ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-21);
            Assert.Equal(dayX.AddHours(10), coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start)?.Boundary);

            /* The Top Queries grid's read: each day's distinct queries from the FROM item the Viewer's and the MCP's hourly reads share. */
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var grid = new List<CalendarRow>();
            await using (var read = new NpgsqlCommand(
                $"SELECT date_trunc('day', f.bucket), count(DISTINCT f.query_hash) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)} GROUP BY 1 ORDER BY 1",
                connection))
            {
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    grid.Add(new CalendarRow(reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.Contains(new CalendarRow(dayX, 2L), grid);

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            Assert.True(calendar.Any(r => r.Day == dayX), "the Daily Summary hourly tier must list day X, the day the io hourly starts");
            Assert.True(grid.SequenceEqual(calendar),
                "the Daily Summary hourly tier must count each day's queries from the hours the Top Queries grid reads, grid "
                + string.Join(", ", grid.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}")))
                + ", Daily Summary " + string.Join(", ", calendar.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}"))));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AProcedureHourlyWindowBelowTheIntervalHourlysFloor_ReadsTheLegacyHourly_TheFrozenIntervalHourly_AndTheIoHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Fact 1's seed on the procedure hourlies: the legacy hourly days 60 to 30, the frozen interval hourly 30 to 3, the io hourly 3 to 0. */
            var today = D0;
            await SeedAsync(connection, TimescaleSupport.ProcedureStatsHourlyView, today, firstDaysAgo: 30, lastDaysAgo: 60, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.ProcedureStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 3, hourOffset: 1, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-45);
            const int seededHours = 45;

            var served = coverage.IoServedHourlyFor(TimescaleSupport.ProcedureStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var rows = await ScalarAsync(connection,
                $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            var hours = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)}", ct);
            Assert.True(hours == seededHours && rows == seededHours,
                $"the 45-day procedure hourly read must hold every seeded hour of the legacy, interval and io hourlies once ({seededHours}), found {hours} hours in {rows} rows (relation {served}, from {from})");
            Assert.NotNull(coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoHourlyView));
            Assert.Equal(coverage.CeilingOf(TimescaleSupport.ProcedureStatsIoHourlyView), coverage.HourlyEndCeiling(served, start));
            Assert.Equal(start.AddHours(1), await coverage.GetHourlyFirstBucketAsync(dataSource, served, ServerId, start, end, coverage.HourlyEndCeiling(served, start), 30, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// The Viewer's Top Queries and Top Procedures grids over a window older than the io hourly's first hour: the hours only
    /// the legacy and frozen interval hourlies hold are in the totals. A read that names the io hourly alone counts the newest
    /// few hours and shows nothing wrong on the screen.
    /// </summary>
    [Fact]
    public async Task TheViewersTopQueriesAndTopProcedures_CountTheHoursHeldInTheOlderRollups()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            foreach (var (legacy, interval, io) in new[]
            {
                (TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView),
                (TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView),
            })
            {
                await SeedAsync(connection, legacy, D0, firstDaysAgo: 30, lastDaysAgo: 60, hourOffset: 1, ct);
                await SeedAsync(connection, interval, D0, firstDaysAgo: 3, lastDaysAgo: 30, hourOffset: 1, ct);
                await SeedAsync(connection, io, D0, firstDaysAgo: 0, lastDaysAgo: 3, hourOffset: 1, ct);
            }

            /* 45 days, one seeded hour each with one execution. D0 is old enough that the grids read the hourly tier. */
            var end = D0.AddDays(1);
            var start = end.AddDays(-45);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            var (queries, queriesTier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, start, end, cancellationToken: ct);
            Assert.Equal("hourly", queriesTier);
            Assert.Equal(45L, Assert.Single(queries).TotalExecutions);

            var (procedures, proceduresTier) = await viewer.GetTopProceduresByCpuTierAsync(ServerId, start, end, cancellationToken: ct);
            Assert.Equal("hourly", proceduresTier);
            Assert.Equal(45L, Assert.Single(procedures).TotalExecutions);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnHourlyWindowBelowTheIntervalHourlysFloor_WhereTheIoHourlyReachesAsFarBack_ButLacksAnHourTheIntervalHourlyHolds_ReadsThatHourFromTheIntervalHourly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* The io hourly starts where the frozen interval hourly does (day 10 before D0) but lacks day 5's hour, which the interval hourly holds. The legacy
               hourly holds days 20 to 10 (it holds the interval hourly's first day whole), the interval hourly days 10 to 3 and the io hourly days 10 to 6 and
               4 to 0, all at 01:00. */
            var today = D0;
            var dayFive = today.AddDays(-5);
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 6, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 4, hourOffset: 1, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-21);
            Assert.True(coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView) <= coverage.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView),
                "the fixture needs the io hourly's floor at or below the interval hourly's");

            /* The Top Queries grid's read: each day's distinct queries from the FROM item the Viewer's and the MCP's hourly reads share. */
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var grid = new List<CalendarRow>();
            await using (var read = new NpgsqlCommand(
                $"SELECT date_trunc('day', f.bucket), count(DISTINCT f.query_hash) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)} GROUP BY 1 ORDER BY 1",
                connection))
            {
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    grid.Add(new CalendarRow(reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.True(grid.Contains(new CalendarRow(dayFive, 1L)) && grid.Count == 21,
                $"the 21-day hourly read must hold day 5's hour, which only the interval hourly holds, and every seeded day (21), found {grid.Count} days (from {from})");

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            Assert.True(grid.SequenceEqual(calendar),
                "the Daily Summary hourly tier must list day 5 and count each day's queries from the hours the Top Queries grid reads, grid "
                + string.Join(", ", grid.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}")))
                + ", Daily Summary " + string.Join(", ", calendar.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}"))));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDailySummaryHourlyTier_WhereTheIoRollupsReachAsFarBack_CountsADayTheGridReadsFromTheIntervalHourly_FromTheIntervalDaily()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Every rollup holds one query a day at 01:00 (each daily at 00:00): the legacy hourly and daily days 20 to 10, the interval hourly and daily
               days 10 to 3, the io hourly and daily days 10 to 0. Day 5 also holds a second query at 02:00 in the interval hourly (and its daily), an hour
               the io hourly lacks, so the io daily's day 5 holds one query. */
            var today = D0;
            var dayFive = today.AddDays(-5);
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, dayFive, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 2, ct, queryHash: "0x02");
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, dayFive, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 0, ct, queryHash: "0x02");
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 0, lastDaysAgo: 10, hourOffset: 0, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-21);
            Assert.True(coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView) <= coverage.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView),
                "the fixture needs the io hourly's floor at or below the interval hourly's");

            /* The Top Queries grid's read: each day's distinct queries from the FROM item the Viewer's and the MCP's hourly reads share. */
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var grid = new List<CalendarRow>();
            await using (var read = new NpgsqlCommand(
                $"SELECT date_trunc('day', f.bucket), count(DISTINCT f.query_hash) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)} GROUP BY 1 ORDER BY 1",
                connection))
            {
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    grid.Add(new CalendarRow(reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.True(grid.Contains(new CalendarRow(dayFive, 2L)) && grid.Count == 21,
                $"the 21-day hourly read must count day 5's two queries from the interval hourly, and list every seeded day (21), found {grid.Count} days (from {from})");

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            Assert.True(grid.SequenceEqual(calendar),
                "the Daily Summary hourly tier must count day 5's queries from the daily built from the hourly the grid reads, grid "
                + string.Join(", ", grid.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}")))
                + ", Daily Summary " + string.Join(", ", calendar.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}"))));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheDailySummaryHourlyTier_WhereTheIntervalDailyEndsADayBeforeTheHourlyCut_CountsTheDayBetweenFromTheIntervalHourly_AsTheGridDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 hourly three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PrepareAsync(connection, ct);

            /* Every rollup holds one query a day at 01:00 (each daily at 00:00): the legacy hourly and daily days 20 to 10, the interval hourly days 10 to
               3, the interval daily days 10 to 5 (a day short of the interval hourly's cut day, day 3), the io hourly and daily days 10 to 0. Day 4 also
               holds a second query at 02:00 in the interval hourly only, so the io daily's day 4 holds one query. */
            var today = D0;
            var dayFour = today.AddDays(-4);
            await SeedAsync(connection, TimescaleSupport.QueryStatsHourlyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, firstDaysAgo: 10, lastDaysAgo: 20, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 3, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, dayFour, firstDaysAgo: 0, lastDaysAgo: 0, hourOffset: 2, ct, queryHash: "0x02");
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 5, lastDaysAgo: 10, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 0, lastDaysAgo: 10, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 0, lastDaysAgo: 10, hourOffset: 0, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var end = today.AddDays(1);
            var start = end.AddDays(-21);
            Assert.True(coverage.FloorOf(TimescaleSupport.QueryStatsIoHourlyView) <= coverage.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView),
                "the fixture needs the io hourly's floor at or below the interval hourly's");
            var hourlyCut = coverage.HourlyStitchIoLegOf(TimescaleSupport.QueryStatsHourlyView, start)?.Boundary;
            var dailyCut = coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start)?.Boundary;
            Assert.True(hourlyCut?.Date == today.AddDays(-3) && dailyCut == dayFour,
                FormattableString.Invariant($"the fixture needs the hourly cut on day 3 and the daily tier's cut on day 4, found {hourlyCut:MM-dd HH:mm} and {dailyCut:MM-dd HH:mm}"));

            /* The Top Queries grid's read: each day's distinct queries from the FROM item the Viewer's and the MCP's hourly reads share. */
            var served = coverage.IoServedHourlyFor(TimescaleSupport.QueryStatsHourlyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Hourly);
            var grid = new List<CalendarRow>();
            await using (var read = new NpgsqlCommand(
                $"SELECT date_trunc('day', f.bucket), count(DISTINCT f.query_hash) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(end)} GROUP BY 1 ORDER BY 1",
                connection))
            {
                await using var reader = await read.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    grid.Add(new CalendarRow(reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.True(grid.Contains(new CalendarRow(dayFour, 2L)) && grid.Count == 21,
                $"the 21-day hourly read must count day 4's two queries from the interval hourly, and list every seeded day (21), found {grid.Count} days (from {from})");

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Hourly, coverage, start), start, end, ct);
            Assert.True(grid.SequenceEqual(calendar),
                "the Daily Summary hourly tier must count day 4's queries from the interval hourly the grid reads, grid "
                + string.Join(", ", grid.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}")))
                + ", Daily Summary " + string.Join(", ", calendar.Select(r => FormattableString.Invariant($"{r.Day:MM-dd}={r.UniqueQueries}"))));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task PrepareAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #10226 hourly three-way stitch test needs TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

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

    /* One row per day from firstDaysAgo to lastDaysAgo days before today, hourOffset hours past midnight, into the view's materialization. The INSERT
       names every column: the grouping columns by name, every number 1, every hash and handle one value, anything else NULL. */
    private static async Task<string> MaterializationAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, string view, DateTime today, int firstDaysAgo, int lastDaysAgo, int hourOffset, CancellationToken ct, string? queryHash = null)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        var relation = $"\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"";
        var columns = new List<string>();
        var values = new List<string>();
        await using (var command = new NpgsqlCommand(
            "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position", connection))
        {
            command.Parameters.AddWithValue(materialization.Value.Schema);
            command.Parameters.AddWithValue(materialization.Value.Name);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var column = reader.GetString(0);
                var type = reader.GetString(1);
                columns.Add("\"" + column + "\"");
                values.Add(column switch
                {
                    "server_id" => ServerId.ToString(CultureInfo.InvariantCulture),
                    "server_name" => "'" + ServerName + "'",
                    "database_name" => "'db'",
                    "bucket" => "$1::timestamp - make_interval(days => g) + make_interval(hours => $2)",
                    "query_hash" when queryHash is not null => "'" + queryHash + "'",
                    _ when type is "bytea" => "'\\x01'::bytea",
                    _ when type is "text" or "character varying" => "'0x01'",
                    _ when type is "integer" or "bigint" or "smallint" or "numeric" or "double precision" or "real" => "1",
                    _ => "NULL",
                });
            }
        }

        Assert.Contains("\"bucket\"", columns);
        await using var seed = new NpgsqlCommand(
            $"INSERT INTO {relation} ({string.Join(", ", columns)}) SELECT {string.Join(", ", values)} FROM generate_series({firstDaysAgo}, {lastDaysAgo}) AS g", connection);
        seed.Parameters.AddWithValue(today);
        seed.Parameters.AddWithValue(hourOffset);
        Assert.Equal(lastDaysAgo - firstDaysAgo + 1, await seed.ExecuteNonQueryAsync(ct));
    }

    private static string Literal(DateTime at) => string.Create(CultureInfo.InvariantCulture, $"TIMESTAMP '{at:yyyy-MM-dd HH:mm:ss}'");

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
}
