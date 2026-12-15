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
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The hourly ANALYZE of the current day partition (#7353) without a store: which partition holds the clock, and a step
/// that throws never stops the other table, the BRIN summarize, or the next pass.
/// </summary>
public sealed class QueryStoreCurrentPartitionAnalyzeTests
{
    private static DateTime Day(int month, int day) => new(2026, month, day, 0, 0, 0, DateTimeKind.Unspecified);

    private static QueryStoreIntervalPartitions.PartitionInfo DayPartition(string name, DateTime lower) =>
        new(name, false, lower, lower.AddDays(1), false);

    [Fact]
    public void TheCurrentPartition_IsTheDayPartitionWhoseBoundsHoldTheClock_NeverTheLegacyOrTheDefault()
    {
        var legacy = new QueryStoreIntervalPartitions.PartitionInfo("collect.t_legacy", false, null, Day(11, 5), false);
        var unbounded = new QueryStoreIntervalPartitions.PartitionInfo("collect.t_old", false, null, null, true);
        var def = new QueryStoreIntervalPartitions.PartitionInfo("collect.t_default", true, null, null, false);
        var d5 = DayPartition("collect.t_p5", Day(11, 5));
        var d6 = DayPartition("collect.t_p6", Day(11, 6));
        var all = new[] { legacy, unbounded, def, d6, d5 };

        Assert.Equal("collect.t_p5", QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 5).AddHours(7))?.Name);

        /* The lower bound is inclusive and the upper bound is exclusive. */
        Assert.Equal("collect.t_p5", QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 5))?.Name);
        Assert.Equal("collect.t_p5", QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 6).AddTicks(-1))?.Name);
        Assert.Equal("collect.t_p6", QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 6))?.Name);

        /* A clock in the legacy table's range, or past the last day partition, has no day partition: the legacy table (the 91 GB
           one) and the DEFAULT are never picked. */
        Assert.Null(QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 4).AddHours(23)));
        Assert.Null(QueryStoreIntervalPartitions.CurrentPartition(all, Day(11, 7)));
        Assert.Null(QueryStoreIntervalPartitions.CurrentPartition(Array.Empty<QueryStoreIntervalPartitions.PartitionInfo>(), Day(11, 5)));
    }

    [Fact]
    public void TheNextBackgroundPass_RunsAMinuteAfterMidnight_WhenTheDayChangesBeforeTheHourIsUp()
    {
        var hour = TimeSpan.FromHours(1);
        DateTime At(int h, int m, int s) => new(2026, 11, 5, h, m, s, DateTimeKind.Utc);

        /* A pass that ends at 23:40 waits 21 minutes, not an hour, so the new day's partition is analyzed a minute into the day. */
        Assert.Equal(TimeSpan.FromMinutes(21), QueryStoreIntervalPartitions.NextPassDelay(At(23, 40, 0), hour));
        Assert.Equal(TimeSpan.FromSeconds(30), QueryStoreIntervalPartitions.NextPassDelay(At(0, 0, 30), hour));

        /* Every other time of day keeps the hourly interval, including the instant the grace ends and a pass that ends at 23:00. */
        Assert.Equal(hour, QueryStoreIntervalPartitions.NextPassDelay(At(12, 0, 0), hour));
        Assert.Equal(hour, QueryStoreIntervalPartitions.NextPassDelay(At(0, 1, 0), hour));
        Assert.Equal(hour, QueryStoreIntervalPartitions.NextPassDelay(At(0, 30, 0), hour));
        Assert.Equal(TimeSpan.FromMinutes(60), QueryStoreIntervalPartitions.NextPassDelay(At(23, 0, 0), hour));

        /* A short test interval is never lengthened. */
        Assert.Equal(TimeSpan.FromMilliseconds(20), QueryStoreIntervalPartitions.NextPassDelay(At(23, 59, 59), TimeSpan.FromMilliseconds(20)));
    }

    [Fact]
    public async Task AnalyzeStepThatThrows_IsLoggedAndNeverStopsTheOtherTable_TheSummarize_OrTheNextPass()
    {
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var nothing = new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "test");
        var analyzeCalls = new List<string>();
        var summarized = 0;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        await QueryStoreIntervalPartitions.RunDelayedAsync(
            logger,
            TimeSpan.Zero,
            TimeSpan.FromMilliseconds(20),
            QueryStoreIntervalPartitions.All,
            (_, _) => Task.FromResult(nothing),
            (_, _) => Task.FromResult(nothing),
            _ => Task.CompletedTask,
            cts.Token,
            (_, _) =>
            {
                Interlocked.Increment(ref summarized);
                return Task.FromResult(nothing);
            },
            (table, _) =>
            {
                lock (analyzeCalls)
                {
                    analyzeCalls.Add(table.Name);
                    if (analyzeCalls.Count(x => x == QueryStoreIntervalPartitions.Latest.Name) >= 2)
                    {
                        cts.Cancel();
                    }
                }

                return table == QueryStoreIntervalPartitions.Wide
                    ? throw new InvalidOperationException("the ANALYZE was refused")
                    : Task.FromResult(new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.Done, "analyzed"));
            });

        /* Two passes reached both tables, so the first table's throw stopped neither the second table nor the next pass. */
        Assert.True(analyzeCalls.Count(x => x == QueryStoreIntervalPartitions.Wide.Name) >= 2);
        Assert.True(analyzeCalls.Count(x => x == QueryStoreIntervalPartitions.Latest.Name) >= 2);

        /* The first pass still ran the BRIN summarize for both tables after the throw. */
        Assert.True(Volatile.Read(ref summarized) >= 2);
        Assert.True(logger.Has(LogLevel.Warning, "current partition analyze step failed (the ANALYZE was refused)"));
    }

    /* #11220: the daily table is promoted by the loop and is not an interval table, so the daily parent ANALYZE runs on it and no BRIN or current-partition step does. */
    [Fact]
    public async Task TheDailyTable_IsPromotedAndParentAnalyzedByTheLoop_AndNeverSummarizedOrCurrentAnalyzed()
    {
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var nothing = new QueryStoreIntervalPartitions.StepResult(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, "test");
        var promoted = new List<string>();
        var otherSteps = new List<string>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));

        Task<QueryStoreIntervalPartitions.StepResult> Record(string step, QueryStoreIntervalPartitions.IntervalTable table)
        {
            lock (otherSteps)
            {
                otherSteps.Add(step + ":" + table.Name);
            }

            return Task.FromResult(nothing);
        }

        await QueryStoreIntervalPartitions.RunDelayedAsync(
            logger,
            TimeSpan.Zero,
            TimeSpan.FromMilliseconds(20),
            QueryStoreIntervalPartitions.All,
            (table, _) =>
            {
                lock (promoted)
                {
                    promoted.Add(table.Name);
                    if (promoted.Count >= QueryStoreIntervalPartitions.DayPartitioned.Count)
                    {
                        cts.Cancel();
                    }
                }

                return Task.FromResult(nothing);
            },
            (table, _) => Record("analyze", table),
            _ => Task.CompletedTask,
            cts.Token,
            (table, _) => Record("brin", table),
            (table, _) => Record("current", table),
            QueryStoreIntervalPartitions.DayPartitioned);

        Assert.Equal(new[] { QueryStoreIntervalPartitions.Wide.Name, QueryStoreIntervalPartitions.Latest.Name, QueryStoreIntervalPartitions.Daily.Name }, promoted);
        Assert.Equal(7, otherSteps.Count);
        Assert.Equal(new[] { "analyze:" + QueryStoreIntervalPartitions.Daily.Name }, otherSteps.Where(step => step.EndsWith(QueryStoreIntervalPartitions.Daily.Name, StringComparison.Ordinal)).ToArray());
    }
}

/// <summary>
/// The hourly ANALYZE of the current day partition (#7353) on a real store: a partition with no statistics is analyzed, and
/// only that one. Both interval tables are plain declarative partitions on every store, TimescaleDB or not, so one path
/// covers both store kinds.
/// </summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test reaches DARLING_TEST_PG only to
   CREATE and DROP its own database through ScratchPostgres and works entirely inside it, so it cannot race
   live collection. The role the refusal test creates is cluster-wide, so it is dropped in a finally. */
public sealed class QueryStoreCurrentPartitionAnalyzeLiveTests
{
    private static readonly TimeSpan NoDelay = TimeSpan.FromMilliseconds(50);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /* Each test reads the clock once and passes that one value to every step, so a run that crosses 00:00 UTC cannot split its seeded days. */
    private static DateTime DayOf(DateTime now) => DateTime.SpecifyKind(now.Date, DateTimeKind.Unspecified);

    private static async Task<NpgsqlConnection> OpenStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, sql, ct);

    private static async Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) =>
        Convert.ToInt64(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, sql, ct), CultureInfo.InvariantCulture);

    /* The planner's view of one partition: reltuples is -1 (PostgreSQL 14 and later) or 0 until an ANALYZE, and pg_stats has no
       column row for it. */
    private static async Task<(double RelTuples, long ColumnStats)> StatsAsync(NpgsqlConnection connection, string partition, CancellationToken ct)
    {
        var reltuples = Convert.ToDouble(
            await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, $"SELECT reltuples FROM pg_class WHERE oid = '{partition}'::regclass", ct),
            CultureInfo.InvariantCulture);
        var stats = await CountAsync(
            connection, $"SELECT count(*) FROM pg_stats WHERE schemaname = 'collect' AND tablename = '{partition["collect.".Length..]}'", ct);
        return (reltuples, stats);
    }

    /* A promoted table whose two day partitions, today + 2 and today + 3, were dropped and made again, so they are new and have never
       been analyzed on any PostgreSQL version (before 18 the promotion's ANALYZE of the parent samples every leaf), and each holds
       20 rows. Under the 50 rows of autovacuum's analyze threshold, so autovacuum leaves them alone too. */
    private static async Task<(string Current, string Next)> SeedFreshDaysAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, DateTime now, ILogger logger, CancellationToken ct)
    {
        await QueryStoreIntervalPartitions.RunPromotionAsync(connection, table, now, logger, NoDelay, NoDelay, ct);
        var first = DayOf(now).AddDays(2);
        foreach (var day in new[] { first, first.AddDays(1) })
        {
            await ExecAsync(connection, $"DROP TABLE {table.DayPartition(day)};", ct);
            await ExecAsync(connection, QueryStoreIntervalPartitions.CreateDaySql(table, day), ct);
        }

        for (var i = 0; i < 20; i++)
        {
            await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, first.AddMinutes(i), i, ct);
            await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, first.AddDays(1).AddMinutes(i), 100 + i, ct);
        }

        return (table.DayPartition(first), table.DayPartition(first.AddDays(1)));
    }

    [Fact]
    public async Task ACurrentPartitionWithNoStatistics_IsAnalyzed_AndNoOtherPartition_OnBothIntervalTables()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        foreach (var table in QueryStoreIntervalPartitions.All)
        {
            var (current, next) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
            var clock = DayOf(now).AddDays(2).AddHours(5).AddMinutes(30);

            /* The legacy table holds the rows of today, and the step must leave it alone (a 91 GB table on a real store). */
            for (var i = 0; i < 40; i++)
            {
                await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, DayOf(now).AddMinutes(i), 500 + i, ct);
            }

            var legacyBefore = await StatsAsync(connection, table.Legacy, ct);

            var before = await StatsAsync(connection, current, ct);
            Assert.True(before.RelTuples <= 0, $"{table.Name}: reltuples was {before.RelTuples} before the step");
            Assert.Equal(0L, before.ColumnStats);

            var result = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);

            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, result.Outcome);
            Assert.Contains(current, result.Detail, StringComparison.Ordinal);
            var after = await StatsAsync(connection, current, ct);
            Assert.Equal(20d, after.RelTuples);
            Assert.True(after.ColumnStats > 0, $"{table.Name}: the current partition has no column statistics after the step");

            /* Tomorrow's partition and the legacy table were not touched. */
            var tomorrow = await StatsAsync(connection, next, ct);
            Assert.True(tomorrow.RelTuples <= 0 && tomorrow.ColumnStats == 0, $"{table.Name}: the next day's partition was analyzed");
            Assert.Equal(legacyBefore, await StatsAsync(connection, table.Legacy, ct));

            /* A clock inside the legacy table's range holds no day partition, and nothing is analyzed. */
            var none = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, DayOf(now).AddHours(3), logger, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NothingToDo, none.Outcome);
            Assert.Equal(legacyBefore, await StatsAsync(connection, table.Legacy, ct));
        }
    }

    [Fact]
    public async Task ARoleThatMayNotAnalyze_IsSkippedAndLoggedOnce_AndMaintainOnPostgres17Admits()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        var (current, _) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var clock = DayOf(now).AddDays(2).AddHours(5);
        QueryStoreIntervalPartitions.ResetNotPermittedWarnings();

        var role = "qsp_noanalyze_" + Guid.NewGuid().ToString("N")[..12];
        await ExecAsync(connection, $"CREATE ROLE {role} NOLOGIN NOSUPERUSER", ct);
        try
        {
            await ExecAsync(connection, $"GRANT USAGE ON SCHEMA collect TO {role}", ct);
            await ExecAsync(connection, $"SET ROLE {role}", ct);

            /* ANALYZE by this role would skip the partition with a WARNING and succeed, so the step must not call that Done. */
            var first = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            var second = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NotReady, first.Outcome);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NotReady, second.Outcome);
            Assert.Contains("may not ANALYZE", first.Detail, StringComparison.Ordinal);
            Assert.Equal(1, logger.Lines.Count(l => l.Level == LogLevel.Warning && l.Message.Contains("may not ANALYZE", StringComparison.Ordinal)));

            await ExecAsync(connection, "RESET ROLE", ct);
            Assert.Equal(0L, (await StatsAsync(connection, current, ct)).ColumnStats);

            var version = Convert.ToInt32(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, "SELECT current_setting('server_version_num')::int", ct), CultureInfo.InvariantCulture);
            if (version >= 170000)
            {
                await ExecAsync(connection, $"GRANT MAINTAIN ON {current} TO {role}", ct);
                await ExecAsync(connection, $"SET ROLE {role}", ct);
                var admitted = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
                await ExecAsync(connection, "RESET ROLE", ct);
                Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, admitted.Outcome);
                Assert.True((await StatsAsync(connection, current, ct)).ColumnStats > 0);
            }
        }
        finally
        {
            await ExecAsync(connection, "RESET ROLE", CancellationToken.None);
            await ExecAsync(connection, $"DROP OWNED BY {role}", CancellationToken.None);
            await ExecAsync(connection, $"DROP ROLE {role}", CancellationToken.None);
        }
    }

    [Fact]
    public async Task ALockOnThePartition_IsRetryLaterNotAnError_AndTheNextTryAnalyzes()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        var (current, _) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var clock = DayOf(now).AddDays(2).AddHours(5);

        /* A lock held from a normal backend. The wait is bounded by half of deadlock_timeout (#5594): with deadlock_timeout at 4 s the
           lock timeout is 2 s, so the step gives up before the deadlock check could cancel an autovacuum worker holding the lock, where
           the old fixed 5 s lock timeout waited past it. The step reports the wait it set, so the test asserts on that and not on a clock. */
        await ExecAsync(connection, "SET deadlock_timeout = '4s'", ct);
        var allowedMs = QueryStoreIntervalBrin.SummarizeLockTimeoutMs(4000);
        Assert.InRange(allowedMs, 1, 3999);
        await using (var hold = await blocker.BeginTransactionAsync(ct))
        {
            await ExecAsync(blocker, $"LOCK TABLE {current} IN SHARE UPDATE EXCLUSIVE MODE", ct);
            var blocked = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, blocked.Outcome);
            Assert.Contains($"after at most {allowedMs} ms", blocked.Detail, StringComparison.Ordinal);
            Assert.Equal(0L, (await StatsAsync(connection, current, ct)).ColumnStats);
            await hold.RollbackAsync(ct);
        }

        await ExecAsync(connection, "RESET deadlock_timeout", ct);
        var retried = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, retried.Outcome);
        Assert.True((await StatsAsync(connection, current, ct)).ColumnStats > 0);
    }

    /* ---- #11493: the closed day partitions of the wide table, analyzed after their late rows land. ---- */

    /* PostgreSQL 15 and later keep a backend's row counters pending for up to a second. The step reads n_mod_since_analyze from another
       session's view of them, so a test forces the flush at the end of the next command. */
    private static async Task FlushStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
    }

    private static async Task<DateTime?> LastAnalyzeAsync(NpgsqlConnection connection, string partition, CancellationToken ct) =>
        await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(
            connection, $"SELECT GREATEST(last_analyze, last_autoanalyze) FROM pg_stat_user_tables WHERE relid = '{partition}'::regclass", ct) is DateTime at ? at : null;

    private static Task<long> ModsAsync(NpgsqlConnection connection, string partition, CancellationToken ct) =>
        CountAsync(connection, $"SELECT n_mod_since_analyze FROM pg_stat_user_tables WHERE relid = '{partition}'::regclass", ct);

    /* The 20 rows SeedFreshDaysAsync put in the partition were analyzed by hand, then 5 more land: the late tail. */
    private static async Task AnalyzeThenLandLateRowsAsync(
        NpgsqlConnection connection, QueryStoreIntervalPartitions.IntervalTable table, string partition, DateTime day, long firstQuery, int lateRows, CancellationToken ct)
    {
        /* The seed's own pending counters are flushed first: an ANALYZE does not reset a counter its backend still holds, so the
           seeded rows would count as changed since it. */
        await FlushStatsAsync(connection, ct);
        await ExecAsync(connection, $"ANALYZE {partition}", ct);
        for (var i = 0; i < lateRows; i++)
        {
            await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, day.AddHours(12).AddMinutes(i), firstQuery + i, ct);
        }

        await FlushStatsAsync(connection, ct);
    }

    private static async Task SkipBeforeStatsFlushAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var version = Convert.ToInt32(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(connection, "SELECT current_setting('server_version_num')::int", ct), CultureInfo.InvariantCulture);
        Assert.SkipWhen(version < 150000, "pg_stat_force_next_flush needs PostgreSQL 15 or later.");
    }

    [Fact]
    public async Task AClosedPartitionWithRowsAfterItsLastAnalyze_InsideTheMargin_IsAnalyzed_OnEveryIntervalTable()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        foreach (var table in QueryStoreIntervalPartitions.All)
        {
            var (closed, current) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
            var clock = DayOf(now).AddDays(3).AddHours(5);

            await AnalyzeThenLandLateRowsAsync(connection, table, closed, DayOf(now).AddDays(2), 700, 5, ct);
            var before = await LastAnalyzeAsync(connection, closed, ct);
            Assert.NotNull(before);
            Assert.Equal(5L, await ModsAsync(connection, closed, ct));

            var result = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            await FlushStatsAsync(connection, ct);

            /* The current partition was analyzed as before, and the closed one too: its last ANALYZE moved and no change is left since it. */
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, result.Outcome);
            Assert.Contains(current, result.Detail, StringComparison.Ordinal);
            Assert.Contains(closed, result.Detail, StringComparison.Ordinal);
            Assert.True(await LastAnalyzeAsync(connection, closed, ct) > before, $"{table.Name}: the closed partition was not analyzed after its late rows");
            Assert.Equal(0L, await ModsAsync(connection, closed, ct));
            Assert.Equal(25d, (await StatsAsync(connection, closed, ct)).RelTuples);

            /* Nothing changed since, so the next pass leaves it alone. */
            var after = await LastAnalyzeAsync(connection, closed, ct);
            await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            Assert.Equal(after, await LastAnalyzeAsync(connection, closed, ct));
        }
    }

    [Fact]
    public async Task AClosedPartitionWithNoRowsChangedSinceItsLastAnalyze_IsNotAnalyzed()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var wide = QueryStoreIntervalPartitions.Wide;
        var (closed, _) = await SeedFreshDaysAsync(connection, wide, now, logger, ct);
        var clock = DayOf(now).AddDays(3).AddHours(5);

        await AnalyzeThenLandLateRowsAsync(connection, wide, closed, DayOf(now).AddDays(2), 700, 0, ct);
        var before = await LastAnalyzeAsync(connection, closed, ct);
        Assert.NotNull(before);
        Assert.Equal(0L, await ModsAsync(connection, closed, ct));

        await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, wide, clock, logger, ct);
        Assert.Equal(before, await LastAnalyzeAsync(connection, closed, ct));
    }

    [Fact]
    public async Task ANeverAnalyzedClosedPartitionWithChangedRows_IsAnalyzedOnce_AndNotAgainAfterItsMarginHasPassed_AndAResetCounterIsSkipped()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        await QueryStoreIntervalPartitions.RunPromotionAsync(connection, table, now, logger, NoDelay, NoDelay, ct);

        /* Days long enough ago that their upper bound plus the margin is before the database's now: detach the legacy table that holds
           every earlier day, so the days can be made. */
        await ExecAsync(connection, $"ALTER TABLE {table.Parent} DETACH PARTITION {table.Legacy}", ct);
        var oldDay = DayOf(now).AddDays(-6);
        var resetDay = DayOf(now).AddDays(-7);
        Assert.True(oldDay.AddDays(1) + QueryStoreIntervalWide.PurgeEdgeMargin < now, "the day must be past its margin");
        foreach (var day in new[] { oldDay, resetDay })
        {
            await ExecAsync(connection, QueryStoreIntervalPartitions.CreateDaySql(table, day), ct);
            for (var i = 0; i < 20; i++)
            {
                await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, day.AddMinutes(i), (day.Day * 100) + i, ct);
            }
        }

        var old = table.DayPartition(oldDay);
        var reset = table.DayPartition(resetDay);

        /* A partition with no ANALYZE at all (last_analyze and last_autoanalyze both NULL) and changed rows is owed one, whatever its age. */
        await FlushStatsAsync(connection, ct);
        await ExecAsync(connection, $"SELECT pg_stat_reset_single_table_counters('{reset}'::regclass)", ct);
        await FlushStatsAsync(connection, ct);
        Assert.Null(await LastAnalyzeAsync(connection, old, ct));
        Assert.Equal(20L, await ModsAsync(connection, old, ct));

        /* A reset of the counters leaves no changed row and no ANALYZE: it is never asked for, so nothing can loop on it. */
        Assert.Null(await LastAnalyzeAsync(connection, reset, ct));
        Assert.Equal(0L, await ModsAsync(connection, reset, ct));

        var clock = DayOf(now).AddHours(5);
        var first = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        await FlushStatsAsync(connection, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, first.Outcome);
        Assert.Contains(old, first.Detail, StringComparison.Ordinal);
        Assert.DoesNotContain(reset, first.Detail, StringComparison.Ordinal);
        var analyzedAt = await LastAnalyzeAsync(connection, old, ct);
        Assert.NotNull(analyzedAt);
        Assert.Null(await LastAnalyzeAsync(connection, reset, ct));

        /* Analyzed now, which is after its upper bound plus the margin, and then more rows change: the margin has passed, so none are owed. */
        for (var i = 0; i < 5; i++)
        {
            await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, oldDay.AddHours(12).AddMinutes(i), 9000 + i, ct);
        }

        await FlushStatsAsync(connection, ct);
        Assert.Equal(5L, await ModsAsync(connection, old, ct));
        var second = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.DoesNotContain(old, second.Detail, StringComparison.Ordinal);
        Assert.Equal(analyzedAt, await LastAnalyzeAsync(connection, old, ct));
        Assert.Equal(5L, await ModsAsync(connection, old, ct));
    }

    [Fact]
    public async Task ALockTimeoutOnOneClosedPartition_LeavesTheOtherAnalyzed_AndTheNextPassAnalyzesTheFirst()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        /* The seeded store has two day partitions, today + 2 and today + 3, and a clock at 05:00 of today + 4 closes both. No day
           partition holds that clock, so the step's outcome is the closed partitions'. */
        var (older, newer) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var olderDay = DayOf(now).AddDays(2);
        var clock = DayOf(now).AddDays(4).AddHours(5);

        await AnalyzeThenLandLateRowsAsync(connection, table, older, olderDay, 650, 5, ct);
        await AnalyzeThenLandLateRowsAsync(connection, table, newer, olderDay.AddDays(1), 700, 5, ct);
        var olderBefore = await LastAnalyzeAsync(connection, older, ct);
        var newerBefore = await LastAnalyzeAsync(connection, newer, ct);

        /* The newer closed partition is held, as a vacuum or an index build would. The step waits half of deadlock_timeout on it and goes on. */
        await ExecAsync(connection, "SET deadlock_timeout = '4s'", ct);
        await using (var hold = await blocker.BeginTransactionAsync(ct))
        {
            await ExecAsync(blocker, $"LOCK TABLE {newer} IN SHARE UPDATE EXCLUSIVE MODE", ct);
            var blocked = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            await FlushStatsAsync(connection, ct);

            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, blocked.Outcome);
            Assert.Contains(older, blocked.Detail, StringComparison.Ordinal);
            Assert.True(await LastAnalyzeAsync(connection, older, ct) > olderBefore, "the free closed partition was not analyzed");
            Assert.Equal(newerBefore, await LastAnalyzeAsync(connection, newer, ct));
            Assert.Equal(5L, await ModsAsync(connection, newer, ct));
            await hold.RollbackAsync(ct);
        }

        await ExecAsync(connection, "RESET deadlock_timeout", ct);
        await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.True(await LastAnalyzeAsync(connection, newer, ct) > newerBefore, "the next pass did not analyze the partition that timed out");
    }

    [Fact]
    public async Task ARoleThatMayNotAnalyzeAClosedPartition_KeepsTheEarlierPartitionsInTheResult_AndNamesTheRefusal()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11493 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        var (older, newer) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var olderDay = DayOf(now).AddDays(2);
        QueryStoreIntervalPartitions.ResetNotPermittedWarnings();

        /* Both closed partitions owe an ANALYZE: it ran, then 5 rows landed. The service role owns the newer partition and not the older one,
           which is the superuser's, so it may ANALYZE the one and not the other. */
        await AnalyzeThenLandLateRowsAsync(connection, table, older, olderDay, 650, 5, ct);
        await AnalyzeThenLandLateRowsAsync(connection, table, newer, olderDay.AddDays(1), 700, 5, ct);
        var olderBefore = await LastAnalyzeAsync(connection, older, ct);
        var newerBefore = await LastAnalyzeAsync(connection, newer, ct);

        var role = "qsp_ownsnewer_" + Guid.NewGuid().ToString("N")[..12];
        await ExecAsync(connection, $"CREATE ROLE {role} NOLOGIN NOSUPERUSER", ct);
        try
        {
            await ExecAsync(connection, $"GRANT USAGE ON SCHEMA collect TO {role}", ct);
            await ExecAsync(connection, $"ALTER TABLE {newer} OWNER TO {role}", ct);
            await ExecAsync(connection, $"SET ROLE {role}", ct);

            /* The clock is in the newer day, so it is the current partition and the role may ANALYZE it. The older day is closed and refused.
               The refusal does not make the step NotReady, because the current partition's work was done. */
            var clock = DayOf(now).AddDays(3).AddHours(5);
            var withCurrent = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
            await ExecAsync(connection, "RESET ROLE", ct);
            await FlushStatsAsync(connection, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, withCurrent.Outcome);
            Assert.Contains($"may not ANALYZE {older}", withCurrent.Detail, StringComparison.Ordinal);
            Assert.True(await LastAnalyzeAsync(connection, newer, ct) > newerBefore, "the current partition was not analyzed");
            Assert.Equal(olderBefore, await LastAnalyzeAsync(connection, older, ct));
            Assert.Equal(1, logger.Lines.Count(l => l.Level == LogLevel.Warning && l.Message.Contains("may not ANALYZE", StringComparison.Ordinal)));

            /* A later clock closes the newer partition too, and 5 more rows land in it. No day partition holds the clock, so the step's outcome is
               the closed partitions'. The newer one goes first and is analyzed, the older one is refused, and the step keeps what it did: Done
               with the newer partition in the detail and the count, not the NotReady of the refusal alone. */
            for (var i = 0; i < 5; i++)
            {
                await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, olderDay.AddDays(1).AddHours(14).AddMinutes(i), 800 + i, ct);
            }

            await FlushStatsAsync(connection, ct);
            Assert.Equal(5L, await ModsAsync(connection, newer, ct));
            var newerAfterFirst = await LastAnalyzeAsync(connection, newer, ct);
            await ExecAsync(connection, $"SET ROLE {role}", ct);
            var closedOnly = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, DayOf(now).AddDays(4).AddHours(5), logger, ct);
            await ExecAsync(connection, "RESET ROLE", ct);
            await FlushStatsAsync(connection, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, closedOnly.Outcome);
            Assert.Equal(1, closedOnly.Count);
            Assert.Contains(newer, closedOnly.Detail, StringComparison.Ordinal);
            Assert.Contains($"may not ANALYZE {older}", closedOnly.Detail, StringComparison.Ordinal);
            Assert.True(await LastAnalyzeAsync(connection, newer, ct) > newerAfterFirst, "the closed partition the role may ANALYZE was not analyzed");
            Assert.Equal(0L, await ModsAsync(connection, newer, ct));
            Assert.Equal(olderBefore, await LastAnalyzeAsync(connection, older, ct));
        }
        finally
        {
            await ExecAsync(connection, "RESET ROLE", CancellationToken.None);
            await ExecAsync(connection, $"DROP OWNED BY {role}", CancellationToken.None);
            await ExecAsync(connection, $"DROP ROLE {role}", CancellationToken.None);
        }
    }

    [Fact]
    public async Task ThreeOwedClosedPartitions_AreAnalyzedNewestTwoFirst_AndTheOldestOnTheNextPass()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #11758 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await SkipBeforeStatsFlushAsync(connection, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        /* The seeded store has day partitions today + 2 and today + 3. The promotion stops at today + 3, so today + 4 is made here, and a
           clock at 05:00 of today + 5 closes all three. */
        var (oldest, middle) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var oldestDay = DayOf(now).AddDays(2);
        var newestDay = oldestDay.AddDays(2);
        await ExecAsync(connection, QueryStoreIntervalPartitions.CreateDaySql(table, newestDay), ct);
        for (var i = 0; i < 20; i++)
        {
            await QueryStoreIntervalPartitionsLiveTests.InsertAsync(connection, table, newestDay.AddMinutes(i), 200 + i, ct);
        }

        var newest = table.DayPartition(newestDay);
        var clock = DayOf(now).AddDays(5).AddHours(5);
        await AnalyzeThenLandLateRowsAsync(connection, table, oldest, oldestDay, 650, 5, ct);
        await AnalyzeThenLandLateRowsAsync(connection, table, middle, oldestDay.AddDays(1), 700, 5, ct);
        await AnalyzeThenLandLateRowsAsync(connection, table, newest, newestDay, 750, 5, ct);
        var oldestBefore = await LastAnalyzeAsync(connection, oldest, ct);
        var middleBefore = await LastAnalyzeAsync(connection, middle, ct);
        var newestBefore = await LastAnalyzeAsync(connection, newest, ct);

        /* One pass asks for a lock on at most two closed partitions, newest first (#11493), so the oldest waits for the next pass instead of
           making the first pass over a store with many owed days long (#11758). */
        var first = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        await FlushStatsAsync(connection, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, first.Outcome);
        Assert.Equal(2, first.Count);
        Assert.Contains(newest, first.Detail, StringComparison.Ordinal);
        Assert.Contains(middle, first.Detail, StringComparison.Ordinal);
        Assert.True(await LastAnalyzeAsync(connection, newest, ct) > newestBefore, "the newest closed partition was not analyzed");
        Assert.True(await LastAnalyzeAsync(connection, middle, ct) > middleBefore, "the middle closed partition was not analyzed");
        Assert.Equal(oldestBefore, await LastAnalyzeAsync(connection, oldest, ct));
        Assert.Equal(5L, await ModsAsync(connection, oldest, ct));

        var second = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        await FlushStatsAsync(connection, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, second.Outcome);
        Assert.Equal(1, second.Count);
        Assert.Contains(oldest, second.Detail, StringComparison.Ordinal);
        Assert.True(await LastAnalyzeAsync(connection, oldest, ct) > oldestBefore, "the next pass did not analyze the oldest closed partition");
        Assert.Equal(0L, await ModsAsync(connection, oldest, ct));
    }

    [Fact]
    public async Task ALockOnTheParent_MakesTheDailyAnalyzeRetryLaterWithinHalfOfDeadlockTimeout_OnEveryVersion()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        await SeedFreshDaysAsync(connection, table, now, logger, ct);

        /* The daily parent ANALYZE: before PostgreSQL 18 it recurses into every partition and analyzes each under SHARE UPDATE EXCLUSIVE, so
           it can be the waiter that cancels a regular autovacuum on the current partition (#5594). It takes the current partition's rule: wait
           at most half of deadlock_timeout. The parent is held here, so the wait happens on every version, and the step reports the wait it
           set, so the test asserts on that and not on a clock. The old fixed 5 s lock timeout reported no bound. */
        await ExecAsync(connection, "SET deadlock_timeout = '4s'", ct);
        var allowedMs = QueryStoreIntervalBrin.SummarizeLockTimeoutMs(4000);
        Assert.InRange(allowedMs, 1, 3999);
        await using (var hold = await blocker.BeginTransactionAsync(ct))
        {
            await ExecAsync(blocker, $"LOCK TABLE ONLY {table.Parent} IN SHARE UPDATE EXCLUSIVE MODE", ct);
            var blocked = await QueryStoreIntervalPartitions.AnalyzeAsync(connection, table, logger, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, blocked.Outcome);
            Assert.Contains($"after at most {allowedMs} ms", blocked.Detail, StringComparison.Ordinal);
            await hold.RollbackAsync(ct);
        }

        /* A deadlock_timeout too short to wait below is NotReady, as for the current partition. */
        await ExecAsync(connection, $"SET deadlock_timeout = '{QueryStoreIntervalBrin.MinimumDeadlockTimeoutMs - 100}ms'", ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.NotReady, (await QueryStoreIntervalPartitions.AnalyzeAsync(connection, table, logger, ct)).Outcome);

        await ExecAsync(connection, "RESET deadlock_timeout", ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, (await QueryStoreIntervalPartitions.AnalyzeAsync(connection, table, logger, ct)).Outcome);
    }

    /// <summary>
    /// A manual VACUUM in a second session, throttled to one page per 100 ms so it is still running when the step asks. It shows in
    /// pg_stat_progress_vacuum as an autovacuum worker would. A real autovacuum cannot be started on demand without changing the
    /// cluster's autovacuum settings, which every other test shares, so the skip decision is exercised with this look-alike: the step
    /// reads the same progress row, by relation, for either. Disposing cancels it and waits for it to end.
    /// </summary>
    private sealed class SlowVacuum : IAsyncDisposable
    {
        private readonly NpgsqlConnection _connection;
        private readonly CancellationTokenSource _cancel = new();
        private readonly Task _run;

        private SlowVacuum(NpgsqlConnection connection, string table)
        {
            _connection = connection;
            _run = Task.Run(
                async () =>
                {
                    try
                    {
                        await QueryStoreIntervalWideBrinIndexLiveTests.ExecAsync(connection, "SET vacuum_cost_delay = 100; SET vacuum_cost_limit = 1;", CancellationToken.None);
                        await using var vacuum = new NpgsqlCommand($"VACUUM {table}", connection) { CommandTimeout = 300 };
                        await vacuum.ExecuteNonQueryAsync(_cancel.Token);
                    }
                    catch (OperationCanceledException)
                    {
                    }
                    catch (PostgresException)
                    {
                    }
                });
        }

        public static async Task<SlowVacuum> StartAsync(ScratchPostgres scratch, NpgsqlConnection probe, string table, CancellationToken ct)
        {
            var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            var vacuum = new SlowVacuum(connection, table);
            for (var attempt = 0; attempt < 300; attempt++)
            {
                if (await CountAsync(probe, $"SELECT count(*) FROM pg_stat_progress_vacuum WHERE relid = '{table}'::regclass AND pid = {connection.ProcessID}", ct) > 0)
                {
                    return vacuum;
                }

                await Task.Delay(100, ct);
            }

            await vacuum.DisposeAsync();
            throw new InvalidOperationException($"the throttled VACUUM of {table} never showed in pg_stat_progress_vacuum");
        }

        public async ValueTask DisposeAsync()
        {
            await _cancel.CancelAsync();
            await _run;
            await _connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task APartitionBeingVacuumed_IsSkippedAsRetryLater_WithoutAskingForALock_AndTheNextTryAnalyzes()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        var (current, _) = await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var clock = DayOf(now).AddDays(2).AddHours(5);

        /* Enough pages that the throttled VACUUM is still running when the step asks. */
        await ExecAsync(connection, $"ALTER TABLE {current} SET (autovacuum_enabled = false)", ct);
        await ExecAsync(
            connection,
            $"INSERT INTO {current} (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time, "
            + "query_text, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc) "
            + $"SELECT t, 1, 'db', g, g, 'Regular', t, t, repeat('select 1 ', 20), 1, 1000, 1, t FROM (SELECT g, timestamp '{DayOf(now).AddDays(2):yyyy-MM-dd} 01:00:00' + g * interval '1 second' AS t FROM generate_series(1000, 21000) AS g) AS s",
            ct);

        QueryStoreIntervalPartitions.StepResult step;
        await using (var vacuum = await SlowVacuum.StartAsync(scratch, connection, current, ct))
        {
            step = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        }

        /* Skipped without a lock request (a request would have ended as a lock timeout, not as "being vacuumed"), and nothing was analyzed. */
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.RetryLater, step.Outcome);
        Assert.Contains("being vacuumed", step.Detail, StringComparison.Ordinal);
        Assert.Equal(0L, (await StatsAsync(connection, current, ct)).ColumnStats);

        var retried = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, retried.Outcome);
        Assert.True((await StatsAsync(connection, current, ct)).ColumnStats > 0);
    }

    private static readonly DateTime PanelStart = new(2026, 10, 1, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheGuardCountsTheFleetTailAtHalfOnlyWhileTheCurrentPartitionHasFreshStatistics_OnARealStore()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        await SeedFreshDaysAsync(connection, table, now, logger, ct);
        var clock = DayOf(now).AddDays(2).AddHours(5);

        /* The 210-server load-test figures: a 24 hour panel whose newest 6 hours are the raw tail, the other 18 served by the fleet
           table. At the 0.5 tail weight it is 6.5 M to 6.8 M rows, under the one-scan limit; at 1.0 it is over. */
        var estimate = new QueryStoreWideReadGuard.Estimate(42_720_000, 210);
        var end = PanelStart.AddDays(1);
        var through = end.AddHours(-6);
        string? RefusalFor(QueryStoreWideReadGuard.FleetServing served) =>
            QueryStoreWideReadGuard.Refusal(
                estimate, PanelStart, end, QueryStoreWideReadGuard.LimitFor(false), through, served with { Hours = 18, Rows = 4_333_333 });

        /* The partition holding the clock has never been analyzed: the weight falls back to 1.0 and the panel is refused. */
        var unanalyzed = await QueryStoreWideReadGuard.FleetServingAsync(source, PanelStart, through, null, 30, ct, clock);
        Assert.False(unanalyzed!.Value.TailAnalyzed);
        Assert.NotNull(RefusalFor(unanalyzed.Value));

        /* The hourly ANALYZE ran: the same panel is admitted. */
        var analyze = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, analyze.Outcome);
        var analyzed = await QueryStoreWideReadGuard.FleetServingAsync(source, PanelStart, through, null, 30, ct, clock);
        Assert.True(analyzed!.Value.TailAnalyzed);
        Assert.Null(RefusalFor(analyzed.Value));

        /* A clock in the next day's partition, which was never analyzed (a new day before the first pass), is stale again. */
        var tomorrow = await QueryStoreWideReadGuard.FleetServingAsync(source, PanelStart, through, null, 30, ct, clock.AddDays(1));
        Assert.False(tomorrow!.Value.TailAnalyzed);
        Assert.NotNull(RefusalFor(tomorrow.Value));

        /* A clock that no day partition holds has no statistics to rely on. */
        var none = await QueryStoreWideReadGuard.FleetServingAsync(source, PanelStart, through, null, 30, ct, DayOf(now).AddYears(-1));
        Assert.False(none!.Value.TailAnalyzed);
    }

    [Fact]
    public async Task AFaultInTheStatisticsStepAlone_KeepsTheFleetFigure_AndCountsTheTailAtOne_OnARealStore()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var through = PanelStart.AddDays(1).AddHours(-6);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

        /* The fleet read finds no hours here, so the fleet figure is 0 hours and 0 rows: what must survive is that it is not null. */
        var faulted = await QueryStoreWideReadGuard.FleetServingAsync(
            source, PanelStart, through, logger, 30, ct, now,
            (_, _, _, _) => throw new NpgsqlException("pg_inherits timed out"));
        Assert.NotNull(faulted);
        Assert.False(faulted!.Value.TailAnalyzed);
        Assert.Equal(0, faulted.Value.Hours);

        /* A cancellation is still the caller's: it is not swallowed as a fault of the statistics step. */
        await Assert.ThrowsAsync<OperationCanceledException>(() => QueryStoreWideReadGuard.FleetServingAsync(
            source, PanelStart, through, logger, 30, ct, now,
            (_, _, _, _) => throw new OperationCanceledException()));
    }

    [Fact]
    public async Task TheStatisticsAgeBound_IsFreshAtTwoHoursAndStaleJustPast_OnARealStore()
    {
        var baseCs = BaseConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to a Postgres connection string to run the #7353 live tests.");
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        await using var connection = await OpenStoreAsync(scratch, ct);
        var logger = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
        var table = QueryStoreIntervalPartitions.Wide;
        var current = (await SeedFreshDaysAsync(connection, table, now, logger, ct)).Current;
        var clock = DayOf(now).AddDays(2).AddHours(5);
        var analyze = await QueryStoreIntervalPartitions.AnalyzeCurrentPartitionAsync(connection, table, clock, logger, ct);
        Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, analyze.Outcome);

        /* The age is measured from the database's own last-analyze time, so the three clocks below are exact: one second past the bound,
           exactly on it, and a minute inside it. */
        var analyzedAt = (DateTime)(await QueryStoreIntervalWideBrinIndexLiveTests.ScalarAsync(
            connection, $"SELECT GREATEST(last_analyze, last_autoanalyze) FROM pg_stat_user_tables WHERE relid = '{current}'::regclass", ct))!;
        var bound = TimeSpan.FromSeconds(QueryStoreIntervalPartitions.FreshStatisticsSeconds);
        Task<bool> FreshAt(DateTime ageClock) =>
            QueryStoreIntervalPartitions.CurrentPartitionHasFreshStatisticsAsync(connection, table, clock, ct, ageClock);

        Assert.False(await FreshAt(analyzedAt + bound + TimeSpan.FromSeconds(1)));
        Assert.True(await FreshAt(analyzedAt + bound));
        Assert.True(await FreshAt(analyzedAt + bound - TimeSpan.FromMinutes(1)));
    }
}
