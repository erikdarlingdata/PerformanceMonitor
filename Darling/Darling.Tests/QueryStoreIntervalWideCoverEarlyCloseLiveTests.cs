/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.QueryStoreIntervalRetentionTestKit;

namespace Darling.Tests;

/// <summary>
/// #10111: the covering index on a day leaf of <c>collect.query_store_interval_wide</c> is built once the clock is the store's longest
/// Query Store interval, plus the catch-up cap, plus an hour of clock slack, past the leaf's upper bound, not 26 hours past it. At
/// 60-minute intervals that is 03:00 the day after, so yesterday's leaf reads index-only from then on and today's leaf never carries
/// it. An unknown interval length keeps the 26-hour rule. The expected reaches and clocks are written out, not computed from the
/// product's rule, so a change of the margin fails here and has to be argued for.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every live test reaches DARLING_TEST_PG only to CREATE and DROP its
   own database through ScratchPostgres and works entirely inside it, so it cannot race live collection. */
public sealed class QueryStoreIntervalWideCoverEarlyCloseLiveTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the #10111 live test.";

    /* Now is 2026-10-08 14:55: the 7th is yesterday's leaf (upper bound the 8th 00:00) and the 8th is today's. */
    private static readonly DateTime Yesterday = new(2026, 10, 7);

    private static readonly DateTime Today = new(2026, 10, 8);

    private static string Leaf(DateTime day) => QueryStoreIntervalPartitions.Wide.DayPartition(day);

    private static QueryStoreIntervalPartitions.PartitionInfo DayLeaf(DateTime day) =>
        new(Leaf(day), false, day, day.AddDays(1), false);

    private static DateTime At(int day, int hour, int minute) => new(2026, 10, day, hour, minute, 0, DateTimeKind.Utc);

    private static async Task<bool> HasCoverAsync(NpgsqlConnection connection, DateTime day, CancellationToken ct) =>
        await ExistsAsync(connection, QueryStoreIntervalWideCoverIndex.IndexName(Leaf(day)), ct);

    /* One health row: what the collector writes for one database at one capture. */
    private static Task HealthAsync(
        NpgsqlConnection connection, int serverId, string database, long intervalMinutes, string actualState, DateTime captured, CancellationToken ct) =>
        ExecAsync(connection, string.Create(CultureInfo.InvariantCulture, $@"
INSERT INTO collect.query_store_health (config_id, capture_time, server_id, server_name, database_name, actual_state, interval_length_minutes)
VALUES ((SELECT COALESCE(MAX(config_id), 0) + 1 FROM collect.query_store_health), timestamp '{captured:yyyy-MM-dd HH:mm:ss}', {serverId}, 'srv{serverId}', '{database}', '{actualState}', {intervalMinutes})"), ct);

    /* A database's captures from the 5th 12:00 through the 8th 02:00, so they reach a day or more below the oldest leaf the early
       reach can close at every clock the tests use (the 7th's leaf through the 9th 01:59, the 8th's from the 9th 02:00). */
    private static async Task HealthHistoryAsync(NpgsqlConnection connection, int serverId, string database, long intervalMinutes, CancellationToken ct)
    {
        await HealthAsync(connection, serverId, database, intervalMinutes, "READ_WRITE", At(5, 12, 0), ct);
        await HealthAsync(connection, serverId, database, intervalMinutes, "READ_WRITE", At(6, 12, 0), ct);
        await HealthAsync(connection, serverId, database, intervalMinutes, "READ_WRITE", At(8, 2, 0), ct);
    }

    /* A migrated store promoted as of twelve days ago, with a day leaf for every day from the retention floor through three days ahead
       of Now, and two servers' rows round-robin on every leaf from the oldest closed day through today. It names no Viewer type, so the
       Linux build compiles it. */
    private static async Task<NpgsqlConnection> OpenSeededStoreAsync(ScratchPostgres scratch, ILogger logger, CancellationToken ct)
    {
        var connection = await OpenStoreAsync(scratch, ct);
        await PromoteAsync(connection, QueryStoreIntervalPartitions.Wide, Now.AddDays(-12), logger, ct);
        await QueryStoreIntervalPartitions.CreateAheadAsync(connection, QueryStoreIntervalPartitions.Wide, Now, logger, ct);
        foreach (var day in new[] { new DateTime(2026, 9, 28), Yesterday.AddDays(-1), Yesterday, Today })
        {
            Assert.True(await ExistsAsync(connection, Leaf(day), ct), $"{Leaf(day)} must exist: the test's days are the store's leaves");
        }

        await ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
     avg_physical_io_reads, runtime_stats_interval_id, interval_start_time_utc)
SELECT f + interval '30 minutes', (g % 2) + 1, 'db', g / 2, g / 2, 'Regular', f, f,
       'x', md5((g / 2)::text), 1, 1000, 500, 10, 1, 1, g, date_trunc('hour', f)
FROM (SELECT d.day + g * interval '36 minutes' AS f, g
      FROM generate_series(timestamp '2026-09-28', timestamp '2026-10-08', interval '1 day') AS d(day)
      CROSS JOIN generate_series(0, 39) AS g) AS s", ct);
        return connection;
    }

    /* Runs the step until it has nothing left, as the hourly passes would; returns the passes that did work. */
    private static async Task<int> BuildAllAsync(NpgsqlConnection connection, DateTime clock, ILogger logger, CancellationToken ct)
    {
        for (var pass = 1; pass <= 10; pass++)
        {
            /* The step picks a leaf by its inserts since the last vacuum. PostgreSQL publishes a backend's insert counts up to a second
               late, so counts from the seed can land after the step's VACUUM reset them and give a vacuumed leaf another pass. The flush
               publishes them first, so the pass counts the tests assert are the step's own (#10111). */
            await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
            var step = await QueryStoreIntervalWideCoverIndex.EnsureAsync(connection, QueryStoreIntervalPartitions.Wide, clock, logger, ct);
            if (step.Outcome == QueryStoreIntervalPartitions.StepOutcome.NothingToDo)
            {
                return pass - 1;
            }
        }

        throw new InvalidOperationException("the covering index step did not converge in ten passes");
    }

    [Fact]
    public void TheReach_IsTheLongestIntervalPlusTheCatchUpCapPlusAnHourOfSlack_AndADayWhenTheLengthIsUnknown()
    {
        Assert.Equal(TimeSpan.FromHours(3), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromMinutes(60)));
        Assert.Equal(TimeSpan.FromMinutes(135), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromMinutes(15)));
        Assert.Equal(TimeSpan.FromHours(6), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromMinutes(240)));
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromMinutes(1440)));

        /* Unknown, or out of Query Store's range: a day of interval, so the 26-hour rule. */
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(null));
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.Zero));
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromDays(3)));

        /* The purge's margin and the two-argument rule are 26 hours. */
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWide.PurgeEdgeMargin);
        Assert.Equal(TimeSpan.FromHours(26), QueryStoreIntervalWideCoverIndex.UpsertReach);
        Assert.False(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Yesterday), At(9, 1, 59)));
        Assert.True(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Yesterday), At(9, 2, 0)));
    }

    [Theory]
    [InlineData(60, 3)]
    [InlineData(240, 6)]
    [InlineData(1440, 26)]
    public void AtTheBoundary_YesterdaysLeafIsOpenAMinuteBefore_ClosedAtTheReach_AndTodaysLeafStaysOpen(int intervalMinutes, int reachHours)
    {
        var reach = QueryStoreIntervalWideCoverIndex.EarlyCloseReach(TimeSpan.FromMinutes(intervalMinutes));
        var closesAt = new DateTime(2026, 10, 8, 0, 0, 0, DateTimeKind.Utc).AddHours(reachHours);

        Assert.False(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Yesterday), closesAt.AddMinutes(-1), reach));
        Assert.True(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Yesterday), closesAt, reach));

        /* Today's leaf, at any clock of today, is open on every reach. */
        Assert.False(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Today), closesAt, reach));
        Assert.False(QueryStoreIntervalWideCoverIndex.IsClosed(DayLeaf(Today), At(8, 23, 59), reach));
    }

    [Fact]
    public async Task At60MinuteIntervals_ThePassCoversYesterdaysLeafAt0300_NotAMinuteBefore_AndNeverTodaysLeaf()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var logger = new ListLogger();

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        await using var connection = await OpenSeededStoreAsync(scratch, logger, ct);
        await HealthHistoryAsync(connection, 1, "db", 60, ct);
        await HealthHistoryAsync(connection, 2, "db", 60, ct);

        Assert.Equal(TimeSpan.FromMinutes(60), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, At(8, 3, 0), ct));

        /* 02:59: only the leaves the 26-hour rule closes (the 6th and older). */
        await BuildAllAsync(connection, At(8, 2, 59), logger, ct);
        Assert.True(await HasCoverAsync(connection, Yesterday.AddDays(-1), ct));
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));

        /* 03:00: yesterday's leaf, built and vacuumed in one pass. */
        Assert.Equal(1, await BuildAllAsync(connection, At(8, 3, 0), logger, ct));
        Assert.True(await HasCoverAsync(connection, Yesterday, ct));
        Assert.False(await HasCoverAsync(connection, Today, ct));

        /* Late today: nothing more, today's leaf stays plain. */
        Assert.Equal(0, await BuildAllAsync(connection, At(8, 23, 59), logger, ct));
        Assert.False(await HasCoverAsync(connection, Today, ct));
        Assert.DoesNotContain(logger.Lines, line => line.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task AServerOnA1440MinuteInterval_KeepsYesterdaysLeafOpenUntil0200TheDayAfter_ForTheWholeStore()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var logger = new ListLogger();

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        await using var connection = await OpenSeededStoreAsync(scratch, logger, ct);
        await HealthHistoryAsync(connection, 1, "db", 60, ct);
        await HealthHistoryAsync(connection, 2, "db", 1440, ct);

        Assert.Equal(TimeSpan.FromMinutes(1440), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, At(8, 3, 0), ct));

        /* The 60-minute reach would close the 7th at 03:00. The longest interval is a day, so it closes at upper + 1440 minutes +
           the catch-up cap + the hour of slack: the 9th 02:00. */
        await BuildAllAsync(connection, At(8, 3, 0), logger, ct);
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));
        Assert.Equal(0, await BuildAllAsync(connection, At(9, 1, 59), logger, ct));
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));
        Assert.Equal(1, await BuildAllAsync(connection, At(9, 2, 0), logger, ct));
        Assert.True(await HasCoverAsync(connection, Yesterday, ct));
        Assert.False(await HasCoverAsync(connection, Today, ct));
        Assert.DoesNotContain(logger.Lines, line => line.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task AnUnknownIntervalLength_FallsBackToADay_AndThePassKeepsThe26HourRule()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var logger = new ListLogger();
        var clock = At(8, 3, 0);

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        await using var connection = await OpenSeededStoreAsync(scratch, logger, ct);

        /* No health row at all. */
        Assert.Null(await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));

        /* Both servers report 60 minutes, but only from the 8th 02:00: the captures do not reach a day below the 7th, the oldest leaf
           the early reach can close, so an interval that began under a setting no capture saw may still be re-read. */
        await HealthAsync(connection, 1, "db", 60, "READ_WRITE", At(8, 2, 0), ct);
        await HealthAsync(connection, 2, "db", 60, "READ_WRITE", At(8, 2, 0), ct);
        Assert.Null(await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));

        /* A capture before the range, two days below the 7th (the 5th 00:00), does not count. One at the 5th 12:00 reaches back. */
        await HealthAsync(connection, 1, "db", 60, "READ_WRITE", At(4, 23, 0), ct);
        Assert.Null(await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));
        await HealthAsync(connection, 1, "db", 60, "READ_WRITE", At(5, 12, 0), ct);
        Assert.Equal(TimeSpan.FromMinutes(60), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));

        /* Server 1's second database has rows on yesterday's leaf and no health row, while its other database has one: unknown. */
        await ExecAsync(connection, @"
INSERT INTO collect.query_store_interval_wide
    (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_text, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads, avg_logical_io_writes,
     avg_physical_io_reads, runtime_stats_interval_id, interval_start_time_utc)
SELECT f + interval '30 minutes', 1, 'db2', g, g, 'Regular', f, f, 'x', md5(g::text), 1, 1000, 500, 10, 1, 1, g, date_trunc('hour', f)
FROM (SELECT timestamp '2026-10-07' + g * interval '36 minutes' AS f, g FROM generate_series(0, 9) AS g) AS s", ct);
        Assert.Null(await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));

        /* The pass at 03:00 keeps yesterday's leaf plain. */
        await BuildAllAsync(connection, clock, logger, ct);
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));
        Assert.True(await HasCoverAsync(connection, Yesterday.AddDays(-1), ct));
        await HealthAsync(connection, 1, "db2", 60, "READ_WRITE", At(8, 2, 0), ct);
        Assert.Equal(TimeSpan.FromMinutes(60), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));

        /* A length lowered inside the range still counts: server 2 reported 1440 minutes on the 7th and 60 since, so an interval of a
           day that began on yesterday's leaf may still be re-read, the reach stays 26 hours and the pass keeps yesterday's leaf plain. */
        await HealthAsync(connection, 2, "db", 1440, "READ_WRITE", At(7, 2, 0), ct);
        Assert.Equal(TimeSpan.FromMinutes(1440), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));
        Assert.Equal(0, await BuildAllAsync(connection, clock, logger, ct));
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));

        /* A database with Query Store OFF and no length bounds nothing; one that is on and reports no length is unknown. */
        await HealthAsync(connection, 1, "tempdb", 0, "OFF", At(8, 2, 0), ct);
        Assert.Equal(TimeSpan.FromMinutes(1440), await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));
        await HealthAsync(connection, 2, "other", 0, "READ_WRITE", At(8, 2, 0), ct);
        Assert.Null(await QueryStoreIntervalWideCoverIndex.ResolveLongestIntervalAsync(connection, clock, ct));
        Assert.Equal(0, await BuildAllAsync(connection, clock, logger, ct));
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));
        Assert.DoesNotContain(logger.Lines, line => line.Level >= LogLevel.Warning);
    }

    [Fact]
    public async Task AFailedLengthRead_IsOneWarning_AndThePassStillCoversTheLeavesThe26HourRuleCloses()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), SkipText);
        var ct = TestContext.Current.CancellationToken;
        var logger = new ListLogger();

        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct, emptyStore: true);
        await using var connection = await OpenSeededStoreAsync(scratch, logger, ct);
        await HealthHistoryAsync(connection, 1, "db", 60, ct);
        await HealthHistoryAsync(connection, 2, "db", 60, ct);

        /* The read fails with 42P01 and the connection stays open. Read, it would close yesterday's leaf at 03:00. */
        await ExecAsync(connection, "ALTER TABLE collect.query_store_health RENAME TO query_store_health_moved", ct);

        var step = await QueryStoreIntervalWideCoverIndex.EnsureAsync(connection, QueryStoreIntervalPartitions.Wide, At(8, 3, 0), logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, step.Outcome);
        Assert.True(await HasCoverAsync(connection, Yesterday.AddDays(-1), ct));
        Assert.False(await HasCoverAsync(connection, Yesterday, ct));
        Assert.Equal(System.Data.ConnectionState.Open, connection.State);
        var warning = Assert.Single(logger.Lines, line => line.Level >= LogLevel.Warning);
        Assert.Contains("SQLSTATE 42P01", warning.Message, StringComparison.Ordinal);
        Assert.Contains("26-hour rule", warning.Message, StringComparison.Ordinal);
    }
}
