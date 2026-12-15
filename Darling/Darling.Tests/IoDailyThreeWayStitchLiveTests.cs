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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10226: a daily window that starts below the frozen interval daily's floor, on a store whose legacy daily holds the oldest days, whose interval daily
/// holds the days up to the freeze and whose io daily holds the days after it. The daily stitch reads all three: the legacy daily below the interval
/// daily's floor, the interval daily up to the io daily's floor and the io daily from it. The reader path the Viewer's and the MCP's daily reads share
/// (<see cref="RollupCoverage.IoServedDailyFor"/> into <see cref="RollupCoverage.StitchedRelationSql"/>) and the Daily Summary daily tier both hold
/// every day of the three spans.
///
/// <para><b>#1776 own-store</b>: the fact mints a scratch database. The TimescaleDB scheduler is stopped, so nothing refreshes or drops the seeded rows.</para>
/// </summary>
public sealed class IoDailyThreeWayStitchLiveTests
{
    private const int ServerId = -1022618;
    private const string ServerName = "a10226-io-daily-three-way";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ADailyWindowBelowTheIntervalDailysFloor_ReadsTheLegacyDaily_TheFrozenIntervalDaily_AndTheIoDaily()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #10226 three-way stitch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #10226 three-way stitch test needs TimescaleDB on DARLING_TEST_PG.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* One clock read: every bucket below is a whole day or hour off this midnight. The legacy daily holds days 200 to 121 ago, the frozen interval
               daily (and the interval hourly it is built from) 120 to 4 ago, the io daily (and its io hourly) the last 3. */
            var today = LiveClock.Now().Date;
            await SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, firstDaysAgo: 121, lastDaysAgo: 200, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalDailyView, today, firstDaysAgo: 4, lastDaysAgo: 120, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 4, lastDaysAgo: 120, hourOffset: 1, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 1, ct);

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
            var start = today.AddDays(-200);
            const int seededDays = 200;

            /* The reader path the Viewer's and the MCP's daily reads share. */
            var served = coverage.IoServedDailyFor(TimescaleSupport.QueryStatsDailyView, start);
            var from = coverage.StitchedRelationSql(served, "f", start, RollupCoverage.StitchTier.Daily);
            var days = await ScalarAsync(connection,
                $"SELECT count(DISTINCT f.bucket) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket >= {Literal(start)} AND f.bucket < {Literal(today)}", ct);
            Assert.True(days == seededDays,
                $"the 200-day daily read must hold every day of the legacy, interval and io dailies ({seededDays}), found {days} (relation {served}, from {from})");
            Assert.Equal(1L, await ScalarAsync(connection, $"SELECT count(*) FROM {from} WHERE f.server_id = {ServerId} AND f.bucket = {Literal(today.AddDays(-1))}", ct));

            /* The Daily Summary daily tier counts every seeded day, the last one from the io daily, and lists no day as missing. */
            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start), start, today, ct);
            var expected = Enumerable.Range(1, seededDays).Select(d => today.AddDays(-d)).OrderBy(d => d).ToArray();
            Assert.True(expected.SequenceEqual(calendar.Select(r => r.Day)),
                $"the 200-day Daily Summary daily tier must list every seeded day ({seededDays}), found {calendar.Count}, last {(calendar.Count == 0 ? "none" : calendar[^1].Day.ToString("O", CultureInfo.InvariantCulture))}");
            Assert.DoesNotContain(calendar, r => r.UniqueQueries is null);
            Assert.All(calendar, r => Assert.Equal(1L, r.UniqueQueries));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11787: a store whose legacy and interval query rollups are empty (frozen since #10226, so only the io rollups fill) and whose raw keeps three days. The
    /// tier floors are the io floors, so a 120-day window routes to the daily tier and the Daily Summary range read counts each day below the raw cut from the
    /// io daily, with the unique-query count the io daily holds for the day. Without the io floors the router answers raw and those days are not read at all.
    /// </summary>
    [Fact]
    public async Task AStoreWithEmptyLegacyAndIntervalRollups_ReadsTheIoDailyCounts_ForTheDaysBelowTheRawCut()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #11787 io tier floor test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #11787 io tier floor test needs TimescaleDB on DARLING_TEST_PG.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

            /* The io daily and io hourly hold days 130 to 1 ago, one hash a day except day 50 (two) and day 7 (three). The legacy and interval rollups
               hold nothing. Raw holds days 3 to 1 ago. */
            var today = LiveClock.Now().Date;
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 1, lastDaysAgo: 130, hourOffset: 0, ct);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 50, lastDaysAgo: 50, hourOffset: 0, ct, hash: HashTwo);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 7, lastDaysAgo: 7, hourOffset: 0, ct, hash: HashTwo);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoDailyView, today, firstDaysAgo: 7, lastDaysAgo: 7, hourOffset: 0, ct, hash: HashThree);
            await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 130, hourOffset: 1, ct);
            for (var daysAgo = 1; daysAgo <= 3; daysAgo++)
            {
                await PlantRawAsync(connection, today.AddDays(-daysAgo).AddHours(2), ct);
            }

            await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
            Assert.True(rollups.QueryGrainHourly && rollups.QueryGrainDaily, "the legacy query rollups exist on the store, though they hold no row");
            var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
            Assert.Null(coverage.FloorOf(TimescaleSupport.QueryStatsHourlyView));
            Assert.Null(coverage.FloorOf(TimescaleSupport.QueryStatsIntervalHourlyView));
            Assert.NotNull(coverage.FloorOf(TimescaleSupport.QueryStatsIoDailyView));

            var start = today.AddDays(-120);
            var tier = RetentionTierRouter.Resolve(
                LiveClock.Now(), start, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
                coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
            Assert.True(tier == RetentionTier.Daily, $"the 120-day window of a store whose io daily holds it routes to the daily tier, not {tier}");

            var rawCut = today.AddDays(-3);
            var expected = new List<(DateTime Day, long? UniqueQueries)>();
            await using (var counts = new NpgsqlCommand(
                $"SELECT bucket, count(DISTINCT query_hash) FROM collect.{TimescaleSupport.QueryStatsIoDailyView} WHERE server_id = {ServerId} AND bucket >= {Literal(start)} AND bucket < {Literal(rawCut)} GROUP BY bucket ORDER BY bucket",
                connection))
            await using (var reader = await counts.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    expected.Add((reader.GetDateTime(0), reader.GetInt64(1)));
                }
            }

            Assert.Equal(117, expected.Count);
            Assert.Contains(expected, e => e.UniqueQueries == 2);
            Assert.Contains(expected, e => e.UniqueQueries == 3);

            var calendar = await ReadCalendarAsync(connection, DailySummarySql.RangeSqlFor(tier, coverage, start), start, today, ct);
            var read = calendar.Where(r => r.Day < rawCut).Select(r => (r.Day, r.UniqueQueries)).ToList();
            Assert.True(expected.SequenceEqual(read), $"the days below the raw cut must carry the io daily's counts ({expected.Count} days), the read returned {read.Count} days");

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>One raw query_stats row for the seeded server at <paramref name="at"/>, so raw holds a day the rollups also hold.</summary>
    private static async Task PlantRawAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
VALUES ($1, $2, $3, $4, 'db', $5, $6, 1000, 1000, 10, 3600)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(at));
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue("A11787Q1");
        insert.Parameters.AddWithValue("0xA11787Q1");
        await insert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// #11247: the daily tier's count over a stitched window counts the DISTINCT hashes of each day from the relation that holds the day, each relation on
    /// its own side of the io cut. The seed (see <see cref="OpenSeededStoreAsync"/>) gives each day a known count, and each window below returns exactly
    /// the days it holds: one that opens and closes at midday, one that straddles the cut, and one that sits one second either side of it.
    /// </summary>
    [Fact]
    public async Task ADailyWindowThatOpensMidday_StraddlesTheIoCut_OrSitsASecondEitherSideOfIt_CountsEachDayFromItsOwnRelation()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #11247 daily count window test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            var (today, sql, cut) = await OpenSeededStoreAsync(connection, scratch, ct);
            Assert.Equal(today.AddDays(-3), cut);

            /* Opens at midday of day -6 and closes at 06:00 of day -1: day -6's midnight bucket is below the window, day -1's is inside it. */
            var midday = await CountsAsync(connection, sql, today.AddDays(-6).AddHours(12), today.AddDays(-1).AddHours(6), ct);
            Assert.Equal(
                new[] { (today.AddDays(-5), 1L), (today.AddDays(-4), 3L), (today.AddDays(-3), 2L), (today.AddDays(-2), 0L), (today.AddDays(-1), 1L) },
                midday);

            /* Day -4 is the last interval day (three hashes), day -3 the first io day (two): each is read from its own side of the cut. */
            var straddle = await CountsAsync(connection, sql, today.AddDays(-4), today.AddDays(-2), ct);
            Assert.Equal(new[] { (today.AddDays(-4), 3L), (today.AddDays(-3), 2L) }, straddle);

            /* Opens at midday of the cut day and closes at midday of day -1. */
            var cutDayMidday = await CountsAsync(connection, sql, today.AddDays(-3).AddHours(12), today.AddDays(-1).AddHours(12), ct);
            Assert.Equal(new[] { (today.AddDays(-2), 0L), (today.AddDays(-1), 1L) }, cutDayMidday);

            /* One second below the cut to one second above it holds only the io day's midnight bucket. */
            var aroundCut = await CountsAsync(connection, sql, cut.AddSeconds(-1), cut.AddSeconds(1), ct);
            Assert.Equal(new[] { (cut, 2L) }, aroundCut);

            /* One second below the cut to the cut itself holds no bucket: the interval day's midnight is below the window and the io day's is not below its end. */
            var endsAtCut = await CountsAsync(connection, sql, cut.AddSeconds(-1), cut, ct);
            Assert.Empty(endsAtCut);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11247: a day whose rows hold only NULL hashes keeps its row with a count of 0, in the interval daily and in the io daily. A NULL hash beside a real
    /// one adds nothing to the count.
    /// </summary>
    [Fact]
    public async Task ADayOfOnlyNullQueryHashes_KeepsItsRowWithACountOfZero_OnBothSidesOfTheCut()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #11247 NULL hash count test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            var (today, sql, _) = await OpenSeededStoreAsync(connection, scratch, ct);

            /* Day -30 (interval daily) and day -2 (io daily) hold only NULL hashes. Day -1 holds one real hash and one NULL. */
            Assert.Equal(new[] { (today.AddDays(-31), 1L), (today.AddDays(-30), 0L), (today.AddDays(-29), 1L) },
                await CountsAsync(connection, sql, today.AddDays(-31), today.AddDays(-28), ct));
            Assert.Equal(new[] { (today.AddDays(-2), 0L), (today.AddDays(-1), 1L) },
                await CountsAsync(connection, sql, today.AddDays(-2), today, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #11247: the stitched successor's ceiling is the larger of the interval daily's newest bucket and the io daily's, per server. A server that holds
    /// only interval rows, one that holds only io rows and one that holds none each read from the ceiling their own rows give: the ceiling lets a
    /// day with an hourly rollup but no daily row list as a day with an unknown count, and a server with no rows has no ceiling and lists nothing.
    /// </summary>
    [Fact]
    public async Task TheSuccessorCeiling_IsPerServer_WhenOneRelationIsEmptyOrBothAre()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the #11247 successor ceiling test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            var (today, sql, _) = await OpenSeededStoreAsync(connection, scratch, ct);

            /* Interval rows only, days -10 to -4 with the daily row of day -8 missing though its hourly is there: the ceiling is day -4, so day -8 lists
               with no count. The server has no io rows, so days -3 to -1 list nothing. */
            var intervalOnly = await ReadCalendarAsync(connection, sql, today.AddDays(-10), today, ct, IntervalOnlyServerId);
            Assert.Equal(
                new[] { (today.AddDays(-10), 1L), (today.AddDays(-9), 1L), (today.AddDays(-8), (long?)null), (today.AddDays(-7), 1L), (today.AddDays(-6), 1L), (today.AddDays(-5), 1L), (today.AddDays(-4), 1L) },
                intervalOnly.Select(r => (r.Day, r.UniqueQueries)).ToArray());

            /* Io rows only, days -3 and -1 with the hourly of day -2 beside them: the ceiling is day -1, so day -2 lists with no count. */
            var ioOnly = await ReadCalendarAsync(connection, sql, today.AddDays(-10), today, ct, IoOnlyServerId);
            Assert.Equal(
                new[] { (today.AddDays(-3), 1L), (today.AddDays(-2), (long?)null), (today.AddDays(-1), 1L) },
                ioOnly.Select(r => (r.Day, r.UniqueQueries)).ToArray());

            /* No rows in either relation: no ceiling, no rows. */
            Assert.Empty(await ReadCalendarAsync(connection, sql, today.AddDays(-10), today, ct, EmptyServerId));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private const int IntervalOnlyServerId = -1022619;
    private const int IoOnlyServerId = -1022620;
    private const int EmptyServerId = -1022621;
    private const string HashTwo = "'\\x02'::bytea";
    private const string HashThree = "'\\x03'::bytea";

    /// <summary>
    /// The three-way store the #11247 tests read. Server <see cref="ServerId"/> holds the legacy daily (days 200 to 121 ago), the interval daily (120 to 4)
    /// and the io daily (3 to 1), one hash (0x01) a day, except: day -4 (interval daily) holds three hashes, day -3 (io daily) two, days -30 (interval
    /// daily) and -2 (io daily) hold only NULL hashes, and day -1 (io daily) holds one real hash and a NULL. Days -4 and -3 hold their first hash in two
    /// rows (a daily rollup holds a row per database and handle, so a hash repeats within a day) and count it once. The cut is day -3. Returns the Daily
    /// tier's range SQL for a window that starts below the interval daily's floor.
    /// </summary>
    private static async Task<(DateTime Today, string Sql, DateTime Cut)> OpenSeededStoreAsync(NpgsqlConnection connection, ScratchPostgres scratch, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #11247 daily count tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var today = LiveClock.Now().Date;
        var intervalDaily = TimescaleSupport.QueryStatsIntervalDailyView;
        var ioDaily = TimescaleSupport.QueryStatsIoDailyView;
        await SeedAsync(connection, TimescaleSupport.QueryStatsDailyView, today, firstDaysAgo: 121, lastDaysAgo: 200, hourOffset: 0, ct);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 29, hourOffset: 0, ct);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 30, lastDaysAgo: 30, hourOffset: 0, ct, hash: "NULL");
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 31, lastDaysAgo: 120, hourOffset: 0, ct);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 4, hourOffset: 0, ct, hash: HashTwo);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 4, hourOffset: 0, ct, hash: HashThree);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 4, hourOffset: 0, ct);
        await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 4, lastDaysAgo: 120, hourOffset: 1, ct);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 3, lastDaysAgo: 3, hourOffset: 0, ct);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 3, lastDaysAgo: 3, hourOffset: 0, ct);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 3, lastDaysAgo: 3, hourOffset: 0, ct, hash: HashTwo);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 2, lastDaysAgo: 2, hourOffset: 0, ct, hash: "NULL");
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 1, lastDaysAgo: 1, hourOffset: 0, ct);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 1, lastDaysAgo: 1, hourOffset: 0, ct, hash: "NULL");
        await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 1, ct);

        /* An interval-only server, with the daily row of day -8 missing though its hourly is there, and an io-only server, with the same gap on day -2. */
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 4, lastDaysAgo: 7, hourOffset: 0, ct, IntervalOnlyServerId);
        await SeedAsync(connection, intervalDaily, today, firstDaysAgo: 9, lastDaysAgo: 10, hourOffset: 0, ct, IntervalOnlyServerId);
        await SeedAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, today, firstDaysAgo: 4, lastDaysAgo: 10, hourOffset: 1, ct, IntervalOnlyServerId);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 3, lastDaysAgo: 3, hourOffset: 0, ct, IoOnlyServerId);
        await SeedAsync(connection, ioDaily, today, firstDaysAgo: 1, lastDaysAgo: 1, hourOffset: 0, ct, IoOnlyServerId);
        await SeedAsync(connection, TimescaleSupport.QueryStatsIoHourlyView, today, firstDaysAgo: 1, lastDaysAgo: 3, hourOffset: 1, ct, IoOnlyServerId);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
        var start = today.AddDays(-200);
        var leg = coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start);
        Assert.NotNull(leg);

        return (today, DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start), leg.Value.Boundary);
    }

    /// <summary>The Daily Summary range read's (day, unique queries) rows for the seeded server over [<paramref name="from"/>, <paramref name="to"/>) that carry a count.</summary>
    private static async Task<(DateTime Day, long Count)[]> CountsAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct)
        => (await ReadCalendarAsync(connection, sql, from, to, ct))
            .Where(r => r.UniqueQueries is not null)
            .Select(r => (r.Day, r.UniqueQueries!.Value))
            .ToArray();

    private sealed record CalendarRow(DateTime Day, long? UniqueQueries);

    /// <summary>The Daily Summary range read for the server over [<paramref name="from"/>, <paramref name="to"/>): each day's date and query count.</summary>
    private static async Task<List<CalendarRow>> ReadCalendarAsync(NpgsqlConnection connection, string sql, DateTime from, DateTime to, CancellationToken ct, int serverId = ServerId)
    {
        var rows = new List<CalendarRow>();
        await using var read = new NpgsqlCommand(sql, connection);
        read.Parameters.Add(new NpgsqlParameter<int> { TypedValue = serverId });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = from });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = to });
        read.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = EventWindowFloor.For(from) });
        await DailySummaryRunBinder.BindAsync(connection, read, serverId, from, to, cancellationToken: ct);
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
    internal static async Task SeedAsync(NpgsqlConnection connection, string view, DateTime today, int firstDaysAgo, int lastDaysAgo, int hourOffset, CancellationToken ct,
        int serverId = ServerId, string? hash = null)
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
                    "server_id" => serverId.ToString(CultureInfo.InvariantCulture),
                    "query_hash" when hash is not null => hash,
                    "server_name" => "'" + ServerName + "'",
                    "database_name" => "'db'",
                    "bucket" => "$1::timestamp - make_interval(days => g) + make_interval(hours => $2)",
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
