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
using PerformanceMonitor.Darling.Tests;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11722: the Daily Summary range statement's raw wait read and its hourly query stats rollup reads take the longest run of days the daily rollups hold as
/// plain timestamp parameters, read before the statement in the transaction that holds it (<see cref="DailySummaryRangeRead.ReadBoundsAsync"/>), so TimescaleDB
/// prunes the chunks inside the run when the statement is planned. The run is a bound only because every day in it is a day the daily tier holds: a day the
/// daily rollups lack, a hole inside their span, the day a rollup is stitched at, still reads raw (the wait part) or from the hourly rollup (the query stats part).
/// Each test seeds the rollups and raw rows directly and compares the bound statement with the values the seed gives, and with the self-contained text.
///
/// <para><b>#1776 own-store</b>: each test mints a scratch database. The TimescaleDB scheduler is stopped, so nothing refreshes or drops the seeded rows.</para>
/// </summary>
public sealed class DailySummaryPlanTimeBoundsLiveTests
{
    private const int WaitServer = 117221;
    private const int QueryServerLegacyRun = 117222;
    private const int QueryServerIntervalRun = 117223;
    private const int QueryServerOther = 117224;
    private const int QueryServerNoDaily = 117225;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11722 tests.";

    private static readonly RollupAvailability DailyOnly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true);
    private static readonly RollupAvailability DailyAndHourly = new(false, false, false, false, false, false, false, false, WaitStatsDaily: true, WaitStatsHourly: true);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>
    /// A day the daily wait rollup lacks inside its coverage reads raw: the day shows the sum of its raw rows, not 0. The seed holds days 20 to 1 back but day 10,
    /// whose raw rows (one of them zero, which no sum counts) give 10 seconds. Raw rows sit on held days too, huge, and no total counts them. The longest run is the
    /// ten days 20 to 11 back, so the run is bound and the raw read keeps day 10 and every day after it.
    /// </summary>
    [Fact]
    public async Task AHoleDayInsideTheDailyWaitCoverage_ShowsItsRawWaitTotal_NotZero()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await OpenStoreAsync(connection, ct);
            var today = LiveClock.Now().Date;
            var daily = new Dictionary<DateTime, long>();
            for (var back = 20; back >= 1; back--)
            {
                if (back != 10)
                {
                    daily[today.AddDays(-back)] = 1000L * back;
                }
            }

            var raw = new List<(DateTime At, string Type, long Ms)>
            {
                (today.AddDays(-10).AddHours(3), "WRITELOG", 4000),
                (today.AddDays(-10).AddHours(15), "LCK_M_X", 6000),
                (today.AddDays(-10).AddHours(16), "LCK_M_X", 0),
                (today.AddDays(-15).AddHours(2), "WRITELOG", 900_000),
                (today.AddDays(-5).AddHours(2), "WRITELOG", 900_000),
                (today.AddHours(1), "WRITELOG", 2500),
            };
            await SeedWaitAsync(connection, WaitServer, daily, raw, ct);

            var start = today.AddDays(-20);
            var end = today.AddDays(1);
            foreach (var availability in new[] { DailyOnly, DailyAndHourly })
            {
                var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, Coverage(availability), start);
                var run = await RunAsync(connection, read, WaitServer, start, end, ct);

                Assert.Equal(start, run.Bounds.WaitRunLo);
                Assert.Equal(today.AddDays(-10), run.Bounds.WaitRunHi);
                AssertWaitTotals(run.Rows, start, end, daily, raw);
                Assert.Equal(10m, run.Rows.Single(r => r.Day == today.AddDays(-10)).WaitSec);

                await AssertSameAsSelfContainedAsync(connection, read, DailySummarySql.RangeSqlFor(RetentionTier.Daily, Coverage(availability), start), WaitServer, start, end, ct);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// Two runs of held days: the daily wait rollup holds days 40 to 31 back (ten) and 28 to 17 back (twelve), and lacks the two days between them and every day
    /// from 16 back. The longer run is the one skipped, so the shorter run's days stay on the rollup, the two days between the runs read raw before the bound
    /// (the head arm), and the days after it read raw from the bound (the tail arm). The window is read twice, once opening and closing at midnight and once
    /// opening and closing inside a day, where the first day's rollup row is not a whole day of the window and reads raw clipped to the window.
    /// </summary>
    [Fact]
    public async Task TwoRunsOfHeldWaitDays_SkipTheLongerRaw_AndReadTheShorterRunsDaysAndTheHoleBetweenCorrectly()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await OpenStoreAsync(connection, ct);
            var today = LiveClock.Now().Date;
            var daily = new Dictionary<DateTime, long>();
            foreach (var back in Enumerable.Range(31, 10).Concat(Enumerable.Range(17, 12)))
            {
                daily[today.AddDays(-back)] = 3000L + back;
            }

            var raw = new List<(DateTime At, string Type, long Ms)>
            {
                (today.AddDays(-40).AddHours(3), "WRITELOG", 11_000),
                (today.AddDays(-40).AddHours(9), "WRITELOG", 13_000),
                (today.AddDays(-35).AddHours(4), "LCK_M_X", 777_000),
                (today.AddDays(-30).AddHours(5), "WRITELOG", 5_000),
                (today.AddDays(-30).AddHours(6), "LCK_M_X", 7_000),
                (today.AddDays(-29).AddHours(7), "WRITELOG", 9_000),
                (today.AddDays(-20).AddHours(8), "LCK_M_X", 888_000),
                (today.AddDays(-14).AddHours(1), "WRITELOG", 3_000),
                (today.AddDays(-12).AddHours(2), "WRITELOG", 1_500),
                (today.AddDays(-3).AddHours(3), "LCK_M_X", 800),
                (today.AddDays(-1).AddHours(4), "WRITELOG", 1_200),
                (today.AddHours(2), "WRITELOG", 2_500),
                (today.AddHours(14), "WRITELOG", 9_000),
            };
            await SeedWaitAsync(connection, WaitServer, daily, raw, ct);

            var windows = new (DateTime Start, DateTime End)[]
            {
                (today.AddDays(-40), today.AddDays(1)),
                (today.AddDays(-40).AddHours(7).AddMinutes(30), today.AddHours(10)),
            };
            foreach (var availability in new[] { DailyOnly, DailyAndHourly })
            {
                foreach (var (start, end) in windows)
                {
                    var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, Coverage(availability), start);
                    var run = await RunAsync(connection, read, WaitServer, start, end, ct);

                    Assert.Equal(today.AddDays(-28), run.Bounds.WaitRunLo);
                    Assert.Equal(today.AddDays(-16), run.Bounds.WaitRunHi);
                    AssertWaitTotals(run.Rows, start, end, daily, raw);
                    Assert.Equal(12m, run.Rows.Single(r => r.Day == today.AddDays(-30)).WaitSec);
                    Assert.Equal(9m, run.Rows.Single(r => r.Day == today.AddDays(-29)).WaitSec);
                    Assert.Equal(1.5m, run.Rows.Single(r => r.Day == today.AddDays(-12)).WaitSec);

                    await AssertSameAsSelfContainedAsync(connection, read, DailySummarySql.RangeSqlFor(RetentionTier.Daily, Coverage(availability), start), WaitServer, start, end, ct);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A server with no daily wait rollup rows reads every day raw, as the self-contained text does: no run is held, so both bounds are the window start and the
    /// head arm is empty. The same holds for the hourly query stats read of a server that holds no daily query stats row, whose days list from its hourly rows.
    /// </summary>
    [Fact]
    public async Task AServerWithNoDailyCoverage_ReadsRawAndHourlyForEveryDay_AsTheSelfContainedTextDoes()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await OpenStoreAsync(connection, ct);
            var today = LiveClock.Now().Date;
            var raw = new List<(DateTime At, string Type, long Ms)>
            {
                (today.AddDays(-9).AddHours(3), "WRITELOG", 4_000),
                (today.AddDays(-6).AddHours(5), "LCK_M_X", 6_500),
                (today.AddDays(-2).AddHours(6), "WRITELOG", 2_000),
            };
            await SeedWaitAsync(connection, WaitServer, new Dictionary<DateTime, long>(), raw, ct);

            /* Another server holds the daily rollups, so the store has them and the stitched route is the one the store would use. */
            await SeedWaitAsync(connection, WaitServer + 100, new Dictionary<DateTime, long> { [today.AddDays(-5)] = 1_000 }, [], ct);
            await SeedWaitAsync(connection, QueryServerNoDaily, new Dictionary<DateTime, long>(), raw, ct);
            await SeedQueryStoreAsync(connection, today, ct);

            var start = today.AddDays(-200);
            var end = today;
            var coverage = await DetectCoverageAsync(scratch.ConnectionString, ct);
            var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, coverage, start);
            var self = DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start);
            Assert.Contains("$13::timestamp", read.Sql, StringComparison.Ordinal);
            Assert.Contains("$11::timestamp", read.Sql, StringComparison.Ordinal);

            foreach (var server in new[] { WaitServer, QueryServerNoDaily })
            {
                var run = await RunAsync(connection, read, server, start, end, ct);
                Assert.Equal(start, run.Bounds.WaitRunLo);
                Assert.Equal(start, run.Bounds.WaitRunHi);
                Assert.Equal(start, run.Bounds.QueryRunLo);
                Assert.Equal(start, run.Bounds.QueryRunHi);
                await AssertSameAsSelfContainedAsync(connection, read, self, server, start, end, ct);
            }

            var waits = await RunAsync(connection, read, WaitServer, start, end, ct);
            AssertWaitTotals(waits.Rows, start, end, new Dictionary<DateTime, long>(), raw);
            Assert.Equal(4m, waits.Rows.Single(r => r.Day == today.AddDays(-9)).WaitSec);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// A day an hourly rollup answers because the stitched daily rollups lack it still lists, with no count, when the longest run of held days is bound: the interval
    /// daily's first day and the io daily's first day (the days the stitch cuts at, which the relation on the other side may hold a row of), and a hole inside each
    /// relation's coverage. Two servers carry the runs: one whose longest run is the interval daily's below the stitch (so a legacy row on its first day must not join it), and one
    /// whose longest run is the interval daily's (so the io cut day, which it also holds an interval row for, must not join it), with a hole in the io daily's days
    /// too. A third server holds the cut days, so the cuts sit where the store puts them.
    /// </summary>
    [Fact]
    public async Task AHoleInTheStitchedDailyCoverage_AndEachCutDay_ListWithNoCount_BecauseTheHourlyRollupAnswersThem()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await OpenStoreAsync(connection, ct);
            var today = LiveClock.Now().Date;
            await SeedQueryStoreAsync(connection, today, ct);

            var start = today.AddDays(-200);
            var end = today;
            var coverage = await DetectCoverageAsync(scratch.ConnectionString, ct);
            var leg = coverage.DailyStitchIoLegOf(TimescaleSupport.QueryStatsDailyView, start);
            Assert.NotNull(leg);
            Assert.Equal(today.AddDays(-19), leg.Value.Boundary);

            var read = DailySummarySql.RangeReadFor(RetentionTier.Daily, coverage, start);
            var self = DailySummarySql.RangeSqlFor(RetentionTier.Daily, coverage, start);

            /* The interval daily 118 to 60 back is the longest run (59 days). 119 back, the first day the stitch reads the interval daily for, holds a legacy row that is
               not read, so the day does not join the run. 120 back holds an interval hourly row and no daily row, and lists nothing: the day is below the stitch, which reads
               the legacy hourly there. */
            var legacyRun = await RunAsync(connection, read, QueryServerLegacyRun, start, end, ct);
            Assert.Equal(today.AddDays(-118), legacyRun.Bounds.QueryRunLo);
            Assert.Equal(today.AddDays(-59), legacyRun.Bounds.QueryRunHi);
            var expectedLegacy = new SortedDictionary<DateTime, long?>();
            AddDays(expectedLegacy, today, 200, 150, 1);
            AddDays(expectedLegacy, today, 118, 60, 1);
            Assert.Equal(expectedLegacy.Select(p => (p.Key, p.Value)), legacyRun.Rows.Select(r => (r.Day, r.Unique)));
            await AssertSameAsSelfContainedAsync(connection, read, self, QueryServerLegacyRun, start, end, ct);

            /* Interval daily 119 to 20 back is the longest run (100 days, 20 back is its last day below the io cut). 19 back, the io cut day, holds an interval row
               and no io row, and 10 back is a hole inside the io daily's days. */
            var intervalRun = await RunAsync(connection, read, QueryServerIntervalRun, start, end, ct);
            Assert.Equal(today.AddDays(-119), intervalRun.Bounds.QueryRunLo);
            Assert.Equal(today.AddDays(-19), intervalRun.Bounds.QueryRunHi);
            var expectedInterval = new SortedDictionary<DateTime, long?>();
            AddDays(expectedInterval, today, 200, 190, 1);
            AddDays(expectedInterval, today, 119, 20, 1);
            AddDays(expectedInterval, today, 19, 19, null);
            AddDays(expectedInterval, today, 18, 11, 1);
            AddDays(expectedInterval, today, 10, 10, null);
            AddDays(expectedInterval, today, 9, 1, 1);
            Assert.Equal(expectedInterval.Select(p => (p.Key, p.Value)), intervalRun.Rows.Select(r => (r.Day, r.Unique)));
            await AssertSameAsSelfContainedAsync(connection, read, self, QueryServerIntervalRun, start, end, ct);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static void AddDays(SortedDictionary<DateTime, long?> expected, DateTime today, int firstBack, int lastBack, long? count)
    {
        for (var back = firstBack; back >= lastBack; back--)
        {
            expected[today.AddDays(-back)] = count;
        }
    }

    /// <summary>
    /// The query stats store the stitched tests read. The interval hourly's first row is 120 back plus an hour, so the stitch reads the legacy daily below 119 back
    /// and the interval daily from it, and the io daily starts 20 back with the interval daily's newest day 19 back, so the stitch reads the io daily from 19 back
    /// (the interval daily keeps the io daily's first day while it holds it). <see cref="QueryServerLegacyRun"/> holds the legacy daily 200 to 150 back and 119 back
    /// (a day the stitch reads the interval daily for, so the legacy row is not read), the interval daily 118 to 60 back and an interval hourly row for 120 back (the
    /// store's first, which sets the stitch day). <see cref="QueryServerIntervalRun"/> holds the legacy daily 200 to 190 back, the interval
    /// daily 119 to 19 back (the last day beyond the io cut), the io daily 18 to 11 and 9 to 1 back, the interval hourly 119 to 19 back and the io hourly 20 to 1 back.
    /// <see cref="QueryServerOther"/> holds the interval daily 120 to 19 back and the io daily 20 to 1 back. <see cref="QueryServerNoDaily"/> holds hourly rows and no daily row.
    /// </summary>
    private static async Task SeedQueryStoreAsync(NpgsqlConnection connection, DateTime today, CancellationToken ct)
    {
        var legacy = TimescaleSupport.QueryStatsDailyView;
        var interval = TimescaleSupport.QueryStatsIntervalDailyView;
        var intervalHourly = TimescaleSupport.QueryStatsIntervalHourlyView;
        var io = TimescaleSupport.QueryStatsIoDailyView;
        var ioHourly = TimescaleSupport.QueryStatsIoHourlyView;
        async Task Seed(string view, int first, int last, int hourOffset, int server)
            => await IoDailyThreeWayStitchLiveTests.SeedAsync(connection, view, today, first, last, hourOffset, ct, server);

        await Seed(legacy, 150, 200, 0, QueryServerLegacyRun);
        await Seed(legacy, 119, 119, 0, QueryServerLegacyRun);
        await Seed(interval, 60, 118, 0, QueryServerLegacyRun);
        await Seed(intervalHourly, 120, 120, 1, QueryServerLegacyRun);

        await Seed(legacy, 190, 200, 0, QueryServerIntervalRun);
        await Seed(interval, 19, 119, 0, QueryServerIntervalRun);
        await Seed(io, 11, 18, 0, QueryServerIntervalRun);
        await Seed(io, 1, 9, 0, QueryServerIntervalRun);
        await Seed(intervalHourly, 19, 119, 1, QueryServerIntervalRun);
        await Seed(ioHourly, 1, 20, 1, QueryServerIntervalRun);

        await Seed(interval, 19, 120, 0, QueryServerOther);
        await Seed(io, 1, 20, 0, QueryServerOther);

        await Seed(intervalHourly, 30, 32, 1, QueryServerNoDaily);
    }

    private static async Task OpenStoreAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "The #11722 tests need TimescaleDB on DARLING_TEST_PG.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        foreach (var server in new[] { WaitServer, WaitServer + 100, QueryServerLegacyRun, QueryServerIntervalRun, QueryServerOther, QueryServerNoDaily })
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, server, "a11722-server-" + server.ToString(CultureInfo.InvariantCulture), ct);
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

    private static async Task<RollupCoverage> DetectCoverageAsync(string connectionString, CancellationToken ct)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        return await TimescaleSupport.DetectRollupCoverageAsync(dataSource, await TimescaleSupport.DetectRollupsAsync(dataSource, ct), ct);
    }

    private static RollupCoverage Coverage(RollupAvailability availability)
        => new(new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal), availability);

    private sealed record DayRow(DateTime Day, decimal WaitSec, long? Unique);

    private sealed record RunResult(List<DayRow> Rows, DailySummaryRangeBounds Bounds);

    /// <summary>The statement as the product runs it: the stored run, the bounds and the statement in one repeatable-read transaction.</summary>
    private static async Task<RunResult> RunAsync(NpgsqlConnection connection, DailySummaryRangeRead read, int server, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var transaction = await CollectionLogDaily.BeginReadAsync(connection, ct);
        var run = await CollectionLogDaily.ReadRunAsync(connection, transaction, server, start, end, DateTime.UtcNow, ct);
        var bounds = await read.ReadBoundsAsync(connection, transaction, read.Sql, server, start, end, ct);
        await using var command = new NpgsqlCommand(read.Sql, connection, transaction);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = start });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = end });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = EventWindowFloor.For(start) });
        CollectionLogDaily.BindRun(command.Parameters, run, false);
        DailySummaryRangeRead.Bind(command.Parameters, read.Sql, bounds);

        var rows = new List<DayRow>();
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add(new DayRow(
                    reader.GetDateTime(0),
                    Convert.ToDecimal(reader.GetValue(1), CultureInfo.InvariantCulture),
                    reader.IsDBNull(3) ? null : Convert.ToInt64(reader.GetValue(3), CultureInfo.InvariantCulture)));
            }
        }

        await transaction.CommitAsync(ct);
        return new RunResult(rows, bounds);
    }

    /// <summary>The bound statement returns the rows the self-contained text (no value bound, every bound read inside the statement) returns.</summary>
    private static async Task AssertSameAsSelfContainedAsync(NpgsqlConnection connection, DailySummaryRangeRead read, string selfContained, int server, DateTime start, DateTime end, CancellationToken ct)
    {
        var values = await DailySummaryRunBinder.ValuesAsync(connection, server, start, end, cancellationToken: ct);
        var bounds = await read.ReadBoundsAsync(connection, null, read.Sql, server, start, end, ct);
        var rows = await StoreQueryDifferential.AssertSameRowsAsync(
            connection,
            selfContained, command => AddValues(command, values),
            read.Sql, command =>
            {
                AddValues(command, values);
                DailySummaryRangeRead.Bind(command.Parameters, read.Sql, bounds);
            },
            cancellationToken: ct);
        Assert.True(rows > 0, "the seed gives the statement rows to compare");
    }

    private static void AddValues(NpgsqlCommand command, object?[] values)
    {
        foreach (var value in values)
        {
            command.Parameters.Add(new NpgsqlParameter { Value = value ?? DBNull.Value });
        }
    }

    /// <summary>Each day of the window carries the total the seed gives: the rollup's sum on a day it holds whole inside the window, else the raw rows of the day inside the window.</summary>
    private static void AssertWaitTotals(List<DayRow> rows, DateTime start, DateTime end, IReadOnlyDictionary<DateTime, long> daily, IReadOnlyList<(DateTime At, string Type, long Ms)> raw)
    {
        for (var day = start.Date; day < end; day = day.AddDays(1))
        {
            var expected = ExpectedWaitMs(day, start, end, daily, raw) / 1000m;
            var actual = rows.SingleOrDefault(r => r.Day == day)?.WaitSec ?? 0m;
            Assert.True(expected == actual, $"day {day:yyyy-MM-dd}: the seed gives {expected} seconds of waits, the statement returned {actual}");
        }
    }

    private static long ExpectedWaitMs(DateTime day, DateTime start, DateTime end, IReadOnlyDictionary<DateTime, long> daily, IReadOnlyList<(DateTime At, string Type, long Ms)> raw)
    {
        if (day >= start && day.AddDays(1) <= end && daily.TryGetValue(day, out var held))
        {
            return held;
        }

        var from = day > start ? day : start;
        var to = day.AddDays(1) < end ? day.AddDays(1) : end;
        return raw.Where(r => r.At >= from && r.At < to && r.Ms > 0).Sum(r => r.Ms);
    }

    private static async Task SeedWaitAsync(NpgsqlConnection connection, int server, IReadOnlyDictionary<DateTime, long> daily, IReadOnlyList<(DateTime At, string Type, long Ms)> raw, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        Assert.NotNull(materialization);
        foreach (var (day, ms) in daily)
        {
            await using var command = new NpgsqlCommand(
                $"INSERT INTO \"{materialization.Value.Schema}\".\"{materialization.Value.Name}\" (server_id, bucket, wait_type, delta_wait_time_ms) VALUES ($1, $2, 'WRITELOG', $3)", connection);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = day });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = ms });
            await command.ExecuteNonQueryAsync(ct);
        }

        var id = 1172200000000L + server * 1000L;
        foreach (var (at, type, ms) in raw)
        {
            await using var command = new NpgsqlCommand(
                "INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds) "
                + "VALUES ($1, $2, $3, 'a11722', $4, 5, $5, 300)", connection);
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = ++id });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = at });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = server });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = type });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = ms });
            await command.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
