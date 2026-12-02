/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
            const int StepsPerTable = 5;
            const int AnalyzeStep = 3;
            const int CurrentPartitionStep = 4;

            /* Pass 1 converts and promotes, which analyzes each parent once. */
            var first = await QueryStoreRollupPartitions.MaintainAsync(connection, clock, RetentionDays, log, validate: true, ct);
            Assert.Equal(StepsPerTable * QueryStoreRollupPartitions.All.Count, first.Count);
            await FlushStatsAsync(connection, ct);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                Assert.NotEqual("never", await LastAnalyzeAsync(connection, table.Parent, ct));
            }

            /* An hour later the parent is not due, and no day partition holds the clock yet (the legacy table does, and is never analyzed here). */
            var second = await QueryStoreRollupPartitions.MaintainAsync(connection, clock.AddHours(1), RetentionDays, log, validate: true, ct);
            for (var i = 0; i < QueryStoreRollupPartitions.All.Count; i++)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, second[i * StepsPerTable + AnalyzeStep].Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, second[i * StepsPerTable + CurrentPartitionStep].Outcome);
            }

            /* The hourly tick runs no ANALYZE step: three steps a table (convert, create ahead, drop expired) against the background pass's five. */
            var s = QueryStoreRollupPartitions.ArmBound(clock);
            var later = clock.AddDays(QueryStoreRollupPartitions.ArmDays);
            var tick = await QueryStoreRollupPartitions.MaintainAsync(connection, later, RetentionDays, log, validate: false, ct);
            Assert.Equal(3 * QueryStoreRollupPartitions.All.Count, tick.Count);

            /* The background pass at that clock: the parent is due again (three days on), and the day partition that holds the clock is analyzed by name. */
            var third = await QueryStoreRollupPartitions.MaintainAsync(connection, later, RetentionDays, log, validate: true, ct);
            for (var i = 0; i < QueryStoreRollupPartitions.All.Count; i++)
            {
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, third[i * StepsPerTable + AnalyzeStep].Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, third[i * StepsPerTable + CurrentPartitionStep].Outcome);
                Assert.Contains(QueryStoreRollupPartitions.All[i].DayPartition(s), third[i * StepsPerTable + CurrentPartitionStep].Detail, StringComparison.Ordinal);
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
}
