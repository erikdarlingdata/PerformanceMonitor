/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The upkeep of the day-partitioned Query Store rollups (#10222) is the interval tables' (#5571): a VALIDATE never starts when S is closer than the
/// validate deadline plus the re-arm window, a promotion that hits its lock timeout is tried again <see cref="QueryStoreRollupPartitions.PromoteRetries"/>
/// times by the background loop (and once by the hourly tick), and the planner's statistics are kept current by the daily ANALYZE of the parent and the
/// hourly ANALYZE of the day partition that holds the clock (#5594, #7353). The clocks are explicit, so no test depends on timing.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsUpkeepLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup upkeep live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<string> TextAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.TextAsync(connection, sql, ct);

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static Task<string> BoundAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        TextAsync(connection, $"SELECT pg_get_expr(c.relpartbound, c.oid) FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    private static int LockWaits(QueryStoreIntervalPartitionsLiveTests.ListLogger logger) =>
        logger.Lines.Count(l => l.Message.Contains("hit a lock wait", StringComparison.Ordinal));

    /* Pending counters are flushed by this session at the end of the next statement, so the last-analyze times below are current. */
    private static async Task FlushStatsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await ExecAsync(connection, "SELECT pg_stat_force_next_flush()", ct);
        await ExecAsync(connection, "SELECT 1", ct);
    }

    private static Task<string> LastAnalyzeAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        TextAsync(connection, $"SELECT COALESCE((SELECT s.last_analyze::text FROM pg_stat_user_tables AS s WHERE s.relid = to_regclass('{relation}')), 'never')", ct);

    [Fact]
    public void TheSettings_AreTheIntervalTablesOwn_AndAValidateNeedsTheDeadlinePlusTheReArmWindow()
    {
        var intervalRetries = QueryStoreIntervalPartitions.PromoteRetries;
        var rollupRetries = QueryStoreRollupPartitions.PromoteRetries;
        Assert.Equal(intervalRetries, rollupRetries);
        Assert.Equal(QueryStoreIntervalPartitions.PromoteRetryDelay, QueryStoreRollupPartitions.PromoteRetryDelay);
        Assert.Equal(QueryStoreIntervalPartitions.ReArmWithin, QueryStoreRollupPartitions.ReArmWithin);
        Assert.Equal(QueryStoreIntervalPartitions.ValidateGuard, QueryStoreRollupPartitions.ValidateGuard);
        Assert.Equal(TimeSpan.FromSeconds(QueryStoreRollupPartitions.ValidateTimeoutSeconds) + QueryStoreRollupPartitions.ReArmWithin, QueryStoreRollupPartitions.ValidateGuard);

        var s = new DateTime(2026, 12, 13);
        var guard = QueryStoreRollupPartitions.ValidateGuard;
        Assert.True(QueryStoreRollupPartitions.CanStartValidate(s, s - guard));
        Assert.True(QueryStoreRollupPartitions.CanStartValidate(s, s - guard - TimeSpan.FromTicks(1)));
        Assert.False(QueryStoreRollupPartitions.CanStartValidate(s, s - guard + TimeSpan.FromTicks(1)));
        Assert.False(QueryStoreRollupPartitions.CanStartValidate(s, s));
    }

    [Fact]
    public async Task AValidate_NeverStartsWhenSIsCloserThanItsDeadlinePlusTheReArmWindow_AndStartsAtTheGuard()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var aMinuteInside = s0 - QueryStoreRollupPartitions.ValidateGuard + TimeSpan.FromMinutes(1);
            var atTheGuard = s0 - QueryStoreRollupPartitions.ValidateGuard;
            Assert.True(s0 - aMinuteInside >= QueryStoreRollupPartitions.ReArmWithin, "the clock is outside the re-arm window, so only the guard decides");

            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* The hourly tick arms the CHECK and leaves the VALIDATE to the background loop. */
                var armed = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, armed.Outcome);
                var armedState = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(armedState.CheckPresent);
                Assert.False(armedState.CheckValid);
                Assert.Equal(s0, armedState.CheckBound);

                /* A minute inside the guard: no VALIDATE runs, the CHECK stays as it was, and the result says to arm again first. */
                var tooClose = await QueryStoreRollupPartitions.ConvertAsync(connection, table, aMinuteInside, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.ReArmFirst, tooClose.Outcome);
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.False(state.CheckValid);
                Assert.Equal(s0, state.CheckBound);

                /* At the guard the VALIDATE starts and, with the table promotable, the pass ends promoted. */
                var promoted = await QueryStoreRollupPartitions.ConvertAsync(connection, table, atTheGuard, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, promoted.Outcome);
                Assert.Equal($"FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s0)}')", await BoundAsync(connection, table.Legacy, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AValidateThatHitsItsStatementTimeout_IsReportedAsATimeoutToRetry_LeavesTheBoundArmed_AndValidatesOnTheNextPass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var armed = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, armed.Outcome);

                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                QueryStoreRollupPartitions.StepResult held;
                await using (var hold = await blocker.BeginTransactionAsync(ct))
                {
                    /* The hold is SHARE UPDATE EXCLUSIVE on the legacy table, the lock a VALIDATE needs, and lasts until the VALIDATE has ended. The VALIDATE waits for it
                       under a one second statement timeout, which is shorter than the lock timeout, so the server cancels it at the statement timeout every time. */
                    await ExecAsync(blocker, $"LOCK TABLE ONLY {table.Legacy} IN SHARE UPDATE EXCLUSIVE MODE", ct);
                    held = await QueryStoreRollupPartitions.ValidateAsync(connection, table, log, 1, ct);
                    await hold.RollbackAsync(ct);
                }

                /* A timeout of the step: a retry that names the seconds, logged as a warning with the table and the seconds, and not a failed step or a lock wait. */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, held.Outcome);
                Assert.Equal("validate timed out after 1 s", held.Detail);
                Assert.Contains(log.Lines, line => line.Level == LogLevel.Warning && line.Message.Contains(table.Parent, StringComparison.Ordinal) && line.Message.Contains("timed out after 1 s", StringComparison.Ordinal));
                Assert.DoesNotContain(log.Lines, line => line.Message.Contains("lock wait", StringComparison.Ordinal));

                /* The transaction rolled back: the bound is still armed, not valid, and at the same S. */
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(state.CheckPresent);
                Assert.False(state.CheckValid);
                Assert.Equal(s0, state.CheckBound);

                /* The next pass, with the hold gone, validates and promotes. */
                var next = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next.Outcome);
                Assert.Equal($"FOR VALUES FROM (MINVALUE) TO ('{QueryStoreIntervalPartitions.Literal(s0)}')", await BoundAsync(connection, table.Legacy, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task APromotionThatHitsItsLockTimeout_IsTriedPromoteRetriesMoreTimesByTheBackgroundLoop_OnceByTheTick_AndPromotesWhenTheHoldEnds()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var blocker = new NpgsqlConnection(scratch.ConnectionString);
        await blocker.OpenAsync(ct);
        var bodySucceeded = false;
        try
        {
            var shortLockTimeout = TimeSpan.FromMilliseconds(150);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* The tick arms the CHECK (not valid yet); the first background pass below validates it, and only the promotion waits on the hold. */
                var armed = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, armed.Outcome);
                var armedState = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(armedState.CheckPresent);
                Assert.False(armedState.CheckValid);
                Assert.Equal(QueryStoreRollupPartitions.ArmBound(T0), armedState.CheckBound);

                var background = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                var tick = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                await using (var hold = await blocker.BeginTransactionAsync(ct))
                {
                    /* A read of the parent holds ACCESS SHARE, so the promotion's ACCESS EXCLUSIVE waits out its lock timeout every time. */
                    await ExecAsync(blocker, $"LOCK TABLE ONLY {table.Parent} IN ACCESS SHARE MODE", ct);

                    var viaBackground = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, background, TimeSpan.Zero, shortLockTimeout, ct);
                    Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, viaBackground.Outcome);
                    Assert.Equal(QueryStoreRollupPartitions.PromoteRetries + 1, LockWaits(background));

                    var viaTick = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, tick, TimeSpan.Zero, shortLockTimeout, ct);
                    Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, viaTick.Outcome);
                    Assert.Equal(1, LockWaits(tick));

                    await hold.RollbackAsync(ct);
                }

                /* The CHECK is valid and S is days away, so the held passes did not re-arm it; the next pass promotes. */
                var held = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(held.CheckValid);
                Assert.Equal(QueryStoreRollupPartitions.ArmBound(T0), held.CheckBound);
                var next = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next.Outcome);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheBackgroundPass_AnalyzesTheParentOnceADay_AndTheDayPartitionThatHoldsTheClockEveryPass()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            /* The ANALYZE due check reads the database's own last-analyze time, so the clocks start at the real now and move from it. */
            var clock = DateTime.UtcNow;
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var composeTables = QueryStoreRollupPartitions.InGroup(QueryStoreRollupPartitions.RollupGroup.Compose);
            var hourlyTables = QueryStoreRollupPartitions.All.Where(table => table.Group != QueryStoreRollupPartitions.RollupGroup.Compose).ToArray();
            Assert.Equal(QueryStoreRollupPartitions.All.Count, composeTables.Count + hourlyTables.Length);

            /* The background loop's pass: the first ANALYZE of every parent that has no statistics (one step a table, before any convert), then the compose
               group with its drop step (six steps a table: convert, create ahead, drop expired, analyze, vacuum and analyze the current partition, vacuum
               the closed partition), then the hourly groups without one (five a table), whose drops run in their own prunes after the ledger prune. */
            async Task<List<(QueryStoreRollupPartitions.RollupTable Table, QueryStoreRollupPartitions.StepResult Analyze, QueryStoreRollupPartitions.StepResult Current)>> BackgroundPassAsync(DateTime at)
            {
                var compose = await QueryStoreRollupPartitions.MaintainAsync(connection, at, RetentionDays, log, validate: true, ct);
                var hourly = await QueryStoreRollupPartitions.MaintainAsync(connection, hourlyTables, at, dropFloor: null, RetentionDays, log, validate: true, ct);
                Assert.Equal(composeTables.Count + 6 * composeTables.Count, compose.Count);
                Assert.Equal(hourlyTables.Length + 5 * hourlyTables.Length, hourly.Count);
                var rows = new List<(QueryStoreRollupPartitions.RollupTable, QueryStoreRollupPartitions.StepResult, QueryStoreRollupPartitions.StepResult)>();
                for (var i = 0; i < composeTables.Count; i++)
                {
                    rows.Add((composeTables[i], compose[composeTables.Count + i * 6 + 3], compose[composeTables.Count + i * 6 + 4]));
                }

                for (var i = 0; i < hourlyTables.Length; i++)
                {
                    rows.Add((hourlyTables[i], hourly[hourlyTables.Length + i * 5 + 2], hourly[hourlyTables.Length + i * 5 + 3]));
                }

                return rows;
            }

            /* Pass 1 converts and promotes, which analyzes each parent once. */
            var first = await BackgroundPassAsync(clock);
            await FlushStatsAsync(connection, ct);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.NotEqual("never", await LastAnalyzeAsync(connection, table.Parent, ct));
            }

            Assert.Equal(QueryStoreRollupPartitions.All.Count, first.Count);

            /* An hour later the parent is not due, and no day partition holds the clock yet (the legacy table does, and is never analyzed here). */
            foreach (var (_, analyze, current) in await BackgroundPassAsync(clock.AddHours(1)))
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, analyze.Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, current.Outcome);
            }

            /* The hourly tick runs no ANALYZE step: three steps a compose table (convert, create ahead, drop expired) and two for an hourly table (the
               drop runs in its prune), against the background pass's six and five. */
            var s = QueryStoreRollupPartitions.ArmBound(clock);
            var later = clock.AddDays(QueryStoreRollupPartitions.ArmDays);
            var composeTick = await QueryStoreRollupPartitions.MaintainAsync(connection, later, RetentionDays, log, validate: false, ct);
            Assert.Equal(3 * composeTables.Count, composeTick.Count);
            var hourlyTick = await QueryStoreRollupPartitions.MaintainAsync(connection, hourlyTables, later, dropFloor: null, RetentionDays, log, validate: false, ct);
            Assert.Equal(2 * hourlyTables.Length, hourlyTick.Count);

            /* The background pass at that clock: the parent is due again (three days on), and the day partition that holds the clock is analyzed by name. */
            foreach (var (table, analyze, current) in await BackgroundPassAsync(later))
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, analyze.Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, current.Outcome);
                Assert.Contains(table.DayPartition(s), current.Detail, StringComparison.Ordinal);
            }

            await FlushStatsAsync(connection, ct);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.NotEqual("never", await LastAnalyzeAsync(connection, table.DayPartition(s), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* One hour of hash rows on the given day: the rows land in that day's partition through the parent. */
    private static string HashRowsSql(DateTime day, int rows) =>
        "INSERT INTO collect.query_store_hash_hourly (hour, wide_rows, mem_max, server_id, query_hash, ec_sum, cpu_wsum, dur_wsum, reads_wsum, writes_wsum) "
        + $"SELECT TIMESTAMP '{day:yyyy-MM-dd} 01:00:00', 12, 4096, 1, 'hash' || k, 1, 1, 1, 1, 1 FROM generate_series(1, {rows}) AS k";

    [Fact]
    public async Task TheDailyStep_AnalyzesADayPartitionThatChanged_NotOneThatDidNot_AndRefreshesTheParentOnceADay()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var clock = DateTime.UtcNow;
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var table = QueryStoreRollupPartitions.All.Single(t => t.Name == "query_store_hash_hourly");
            var interval = table.AsIntervalTable(RetentionDays);
            var changedDay = QueryStoreRollupPartitions.ArmBound(clock);
            var untouchedDay = changedDay.AddDays(1);
            var changed = table.DayPartition(changedDay);
            var untouched = table.DayPartition(untouchedDay);

            /* The first pass promotes the table, the second one creates its day partitions from the armed bound on (the first pass leaves the legacy
               table to hold the clock). One ANALYZE of the parent then leaves every partition and the parent analyzed, with no change counted since. */
            await QueryStoreRollupPartitions.MaintainAsync(connection, [table], clock, dropFloor: null, RetentionDays, log, validate: true, ct);
            await QueryStoreRollupPartitions.MaintainAsync(connection, [table], clock.AddDays(QueryStoreRollupPartitions.ArmDays), dropFloor: null, RetentionDays, log, validate: true, ct);
            await ExecAsync(connection, HashRowsSql(changedDay, 20), ct);
            await ExecAsync(connection, HashRowsSql(untouchedDay, 20), ct);

            /* The session's own change counts reach the statistics system before the ANALYZE, which resets them: a count that arrives after it would
               read as a change since. */
            await FlushStatsAsync(connection, ct);
            await ExecAsync(connection, $"ANALYZE {table.Parent}", ct);
            await FlushStatsAsync(connection, ct);
            var parentBefore = await LastAnalyzeAsync(connection, table.Parent, ct);
            var changedBefore = await LastAnalyzeAsync(connection, changed, ct);
            var untouchedBefore = await LastAnalyzeAsync(connection, untouched, ct);
            Assert.NotEqual("never", changedBefore);
            Assert.NotEqual("never", untouchedBefore);

            /* A late write into one partition, an hour later: the background pass's analyze step (the fourth result of a one-table pass, after the first
               analyze, convert and create ahead) analyzes that partition and nothing else, and the parent is not due. */
            await ExecAsync(connection, HashRowsSql(changedDay, 1), ct);
            await FlushStatsAsync(connection, ct);
            var pass = await QueryStoreRollupPartitions.MaintainAsync(connection, [table], clock.AddHours(1), dropFloor: null, RetentionDays, log, validate: true, ct);
            await FlushStatsAsync(connection, ct);
            Assert.Equal(6, pass.Count);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, pass[3].Outcome);
            Assert.Equal(1, pass[3].Count);
            Assert.NotEqual(changedBefore, await LastAnalyzeAsync(connection, changed, ct));
            Assert.Equal(untouchedBefore, await LastAnalyzeAsync(connection, untouched, ct));
            Assert.Equal(parentBefore, await LastAnalyzeAsync(connection, table.Parent, ct));

            /* Nothing changed since: the step has nothing to do. */
            var quiet = await QueryStoreRollupPartitions.MaintainAsync(connection, [table], clock.AddHours(1), dropFloor: null, RetentionDays, log, validate: true, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, quiet[3].Outcome);
            Assert.Equal(untouchedBefore, await LastAnalyzeAsync(connection, untouched, ct));

            /* Two days on the parent is due: its statistics are refreshed. */
            var due = await QueryStoreIntervalPartitions.AnalyzeRollupIfDueAsync(connection, interval, clock.AddDays(2), log, ct);
            await FlushStatsAsync(connection, ct);
            Assert.Equal(QueryStoreIntervalPartitions.StepOutcome.Done, due.Outcome);
            Assert.NotEqual(parentBefore, await LastAnalyzeAsync(connection, table.Parent, ct));
            Assert.True(await InheritedStatisticsRowsAsync(connection, table, ct) > 0);

            /* The partition that holds the clock is the hourly step's: with the clock in the first partition, a change there is left alone and one in
               the next partition is analyzed. */
            await ExecAsync(connection, HashRowsSql(changedDay, 1), ct);
            await ExecAsync(connection, HashRowsSql(untouchedDay, 1), ct);
            await FlushStatsAsync(connection, ct);
            var changedAt = await LastAnalyzeAsync(connection, changed, ct);
            var untouchedAt = await LastAnalyzeAsync(connection, untouched, ct);
            var held = await QueryStoreIntervalPartitions.AnalyzeChangedLeavesAsync(connection, interval, changedDay.AddHours(1), log, ct);
            await FlushStatsAsync(connection, ct);
            Assert.Equal(1, held);
            Assert.Equal(changedAt, await LastAnalyzeAsync(connection, changed, ct));
            Assert.NotEqual(untouchedAt, await LastAnalyzeAsync(connection, untouched, ct));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<long> InheritedStatisticsRowsAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct) =>
        long.Parse(
            await TextAsync(connection, $"SELECT count(*) FROM pg_stats WHERE schemaname = 'collect' AND tablename = '{table.Name}' AND inherited", ct),
            System.Globalization.CultureInfo.InvariantCulture);

    /* The names of the columns that the parent holds inherited statistics for, in byte order. */
    private static async Task<string> InheritedStatisticsColumnsAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct) =>
        await TextAsync(
            connection,
            $"SELECT COALESCE(string_agg(attname, ', ' ORDER BY attname COLLATE \"C\"), '') FROM pg_stats WHERE schemaname = 'collect' AND tablename = '{table.Name}' AND inherited",
            ct);

    [Fact]
    public async Task TheParentAnalyze_BeforePostgres18_WritesInheritedStatisticsForExactlyTheNamedColumns_AndPostgres18ForEveryColumn()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.False(string.IsNullOrWhiteSpace(table.AnalyzeColumns), table.Parent);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-3)), ct);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-2)), ct);
                Assert.Equal(string.Empty, await InheritedStatisticsColumnsAsync(connection, table, ct));
            }

            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var pass = await QueryStoreRollupPartitions.MaintainAsync(connection, QueryStoreRollupPartitions.All, T0, dropFloor: null, RetentionDays, log, validate: true, ct);
            for (var i = 0; i < QueryStoreRollupPartitions.All.Count; i++)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, pass[i].Outcome);
            }

            var before18 = connection.PostgreSqlVersion.Major < QueryStoreIntervalPartitions.AnalyzeOnlyMajorVersion;
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var named = table.AnalyzeColumns!.Split(',', StringSplitOptions.TrimEntries).Order(StringComparer.Ordinal).ToArray();
                var inherited = (await InheritedStatisticsColumnsAsync(connection, table, ct)).Split(", ", StringSplitOptions.RemoveEmptyEntries);
                if (before18)
                {
                    /* Before 18 the parent's ANALYZE names its columns, so no other column gets a row. */
                    Assert.Equal(string.Join(", ", named), string.Join(", ", inherited));
                }
                else
                {
                    /* From 18 the statement is ANALYZE ONLY over every column, so each named column has a row among the others. */
                    Assert.All(named, column => Assert.Contains(column, inherited));
                    Assert.True(inherited.Length > named.Length, table.Parent);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* Cancels the pass at the first line the first convert step logs, and keeps how many parents had been analyzed by then. */
    private sealed class FirstConvertLogger(CancellationTokenSource stop) : ILogger
    {
        private int _analyzed;

        public int AnalyzedBeforeTheFirstConvert { get; private set; } = -1;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var message = formatter(state, exception);
            if (message.Contains("analyzed the parent in", StringComparison.Ordinal))
            {
                _analyzed++;
            }
            else if (AnalyzedBeforeTheFirstConvert < 0 && message.Contains("armed the legacy bound", StringComparison.Ordinal))
            {
                AnalyzedBeforeTheFirstConvert = _analyzed;
                stop.Cancel();
            }
        }
    }

    [Fact]
    public async Task TheFirstBackgroundPass_GivesEveryParentItsStatistics_BeforeAnyConvertStep_WhateverItsConvertState_AndTheNextPassLeavesThemAlone()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                /* Two rows below S for the ANALYZE to sample, and one row an hour after S, which the VALIDATE of the bound finds and refuses: no table is promoted. */
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-3)), ct);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-2)), ct);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, s.AddHours(1)), ct);
                Assert.Equal(0, await InheritedStatisticsRowsAsync(connection, table, ct));
            }

            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var count = QueryStoreRollupPartitions.All.Count;
            var first = await QueryStoreRollupPartitions.MaintainAsync(connection, QueryStoreRollupPartitions.All, T0, dropFloor: null, RetentionDays, log, validate: true, ct);

            /* One first ANALYZE a table, ahead of the five steps of each (convert, create ahead, analyze, vacuum and analyze the current partition, vacuum the closed partition). */
            Assert.Equal(count + (5 * count), first.Count);
            for (var i = 0; i < count; i++)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, first[i].Outcome);
            }

            /* The tables are not converted, yet every parent has statistics. */
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.True((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).LegacyUnbounded, table.Parent);
                Assert.True(await InheritedStatisticsRowsAsync(connection, table, ct) > 0, table.Parent);
            }

            /* Every parent was analyzed before the first convert step of any table, so no VALIDATE of the pass delayed one. */
            int lastAnalyzed;
            int firstArmed;
            lock (log.Lines)
            {
                lastAnalyzed = log.Lines.FindLastIndex(line => line.Message.Contains("analyzed the parent in", StringComparison.Ordinal));
                firstArmed = log.Lines.FindIndex(line => line.Message.Contains("armed the legacy bound", StringComparison.Ordinal));
            }

            Assert.True(lastAnalyzed >= 0 && firstArmed > lastAnalyzed, $"the last first-analyze line is {lastAnalyzed}, the first convert line {firstArmed}");

            /* The next pass finds the statistics there. */
            var next = await QueryStoreRollupPartitions.MaintainAsync(connection, QueryStoreRollupPartitions.All, T0.AddHours(1), dropFloor: null, RetentionDays, log, validate: true, ct);
            for (var i = 0; i < count; i++)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, next[i].Outcome);
            }

            /* The hourly tick takes no ANALYZE step at all. */
            var tick = await QueryStoreRollupPartitions.MaintainAsync(connection, QueryStoreRollupPartitions.All, T0.AddHours(2), dropFloor: null, RetentionDays, log, validate: false, ct);
            Assert.Equal(2 * count, tick.Count);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task TheBackgroundLoop_AnalyzesTheParentsOfEveryGroup_BeforeTheFirstConvertStepOfAnyGroup()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-3)), ct);
                await ExecAsync(connection, QueryStoreRollupPartitionsLiveTests.InsertSql(table, T0.AddHours(-2)), ct);
            }

            /* The pass ends on its own log: the first line of the first convert step cancels it, so nothing waits and nothing is timed. The compose
               group's pass alone has analyzed its own four parents by then, so eight means the pass analyzed the hourly groups' parents first too. */
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var log = new FirstConvertLogger(stop);
            await QueryStoreRollupPartitions.RunDelayedAsync(source, log, TimeSpan.Zero, RetentionDays, stop.Token);
            Assert.Equal(QueryStoreRollupPartitions.All.Count, log.AnalyzedBeforeTheFirstConvert);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.True(await InheritedStatisticsRowsAsync(connection, table, ct) > 0, table.Parent);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
