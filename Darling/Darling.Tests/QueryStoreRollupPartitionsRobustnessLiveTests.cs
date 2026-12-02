/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The upkeep of the day-partitioned Query Store rollups (#10222) under the things that go wrong around it: the clock a table's steps judge by, a writer
/// that commits a DEFAULT row for a day while the day is being created, and a cancellation at any step of a pass, which leaves the table's upkeep lock free
/// and the table in a state the next pass resumes from. The clocks are explicit and every ordering comes from the product's test seam
/// (<see cref="QueryStoreRollupPartitions.StepSeam"/>) or a held lock, so no test depends on timing.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsRobustnessLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup robustness live facts (each test mints its own scratch database).";

    private const int RetentionDays = 3;

    private static readonly DateTime T0 = new(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);

    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.ExecAsync(connection, sql, ct);

    private static Task<long> CountAsync(NpgsqlConnection connection, string sql, CancellationToken ct) => ComposeStampLiveSupport.CountAsync(connection, sql, ct);

    private static string InsertSql(QueryStoreRollupPartitions.RollupTable table, DateTime at) => QueryStoreRollupPartitionsLiveTests.InsertSql(table, at);

    private static async Task<NpgsqlConnection> MigratedAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        return connection;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static Task<long> RelationCountAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    private static Task<long> RowsAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM {relation}", ct);

    /* What a second service does at the start of its own pass over the table: asks for the upkeep lock without waiting. */
    private static async Task<bool> TryTakeUpkeepLockAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(QueryStoreRollupPartitions.TryUpkeepLockSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreRollupPartitions.UpkeepLockClass });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = table.Parent });
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ReleaseUpkeepLockAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(QueryStoreRollupPartitions.ReleaseUpkeepLockSql, connection);
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreRollupPartitions.UpkeepLockClass });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = table.Parent });
        await command.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task EachTable_TakesTheTimeWhenItsOwnStepsStart_SoALaterTableJudgesItsValidateOnALaterTime()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
            var tables = QueryStoreRollupPartitions.All;
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var atTheGuard = s0 - QueryStoreRollupPartitions.ValidateGuard;
            Assert.True(s0 - atTheGuard >= QueryStoreRollupPartitions.ReArmWithin, "the clock stays outside the re-arm window, so only the validate guard decides");

            /* The tick arms every table's CHECK at S0 and leaves the VALIDATE to the background pass. */
            foreach (var table in tables)
            {
                var armed = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, armed.Outcome);
            }

            /* A clock that moves on a minute at every reading. The pass's first reading is the compose group's drop floor and each later one belongs to one
               table, in the order the pass runs them, which is the order of All. The first table's reading is at the guard, so it may validate. The second
               table's is a minute inside it, so it may not: a pass that took one reading for every table would validate all eight. */
            var readings = new List<DateTime>();
            DateTime Clock()
            {
                var reading = atTheGuard.AddMinutes(readings.Count - 1);
                readings.Add(reading);
                return reading;
            }

            await QueryStoreRollupPartitions.RunPassAsync(connection, Clock, RetentionDays, log, ct);

            Assert.Equal(1 + tables.Count, readings.Count);
            Assert.True(QueryStoreRollupPartitions.CanStartValidate(s0, readings[1]));
            Assert.False(QueryStoreRollupPartitions.CanStartValidate(s0, readings[2]));
            for (var index = 0; index < tables.Count; index++)
            {
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, tables[index], ct);
                if (index == 0)
                {
                    Assert.False(state.LegacyUnbounded, $"{tables[index].Parent}: its own reading allows the VALIDATE, so it validated and was promoted");
                }
                else
                {
                    Assert.True(state.LegacyUnbounded, $"{tables[index].Parent}: its own reading is inside the guard, so the VALIDATE did not start");
                    Assert.False(state.CheckValid);
                    Assert.Equal(s0, state.CheckBound);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADefaultRowThatArrivesWhileADayIsBeingCreated_IsARetryThatRollsTheDayBack_AndTheNextPassDrainsIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var writer = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var prepared = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, prepared, ct)).Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(3), RetentionDays, prepared, ct)).Outcome);

                /* The creation job did not run for a few days, so a writer reaches a day that has no partition and its row falls into DEFAULT. */
                var drained = T0.Date.AddDays(9);
                var missed = drained.AddHours(2);
                var arrived = drained.AddHours(3);
                await ExecAsync(connection, InsertSql(table, missed), ct);
                Assert.Equal(1, await RowsAsync(connection, table.Default, ct));

                /* The pass drains the day: the standalone table takes the row and is about to be attached, and another connection commits a second row of the
                   same day. The row lands in DEFAULT, and the ATTACH's check of DEFAULT finds it and fails with 23514. */
                var race = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                QueryStoreRollupPartitions.StepResult raced;
                QueryStoreRollupPartitions.StepSeam.Value = async (point, token) =>
                {
                    if (point == "drain-before-attach")
                    {
                        await ExecAsync(writer, InsertSql(table, arrived), token);
                    }
                };
                try
                {
                    raced = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(6), RetentionDays, race, ct);
                }
                finally
                {
                    QueryStoreRollupPartitions.StepSeam.Value = null;
                }

                /* A retry that names the table and the day, and not a refusal or a failed step. */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, raced.Outcome);
                var dayText = drained.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
                Assert.Contains(race.Lines, line => line.Level == LogLevel.Warning && line.Message.Contains(table.Parent, StringComparison.Ordinal) && line.Message.Contains(dayText, StringComparison.Ordinal));
                Assert.DoesNotContain(race.Lines, line => line.Message.Contains("step failed", StringComparison.Ordinal));

                /* The day's transaction rolled back whole: no day partition and no standalone table of the day, both rows still in DEFAULT. */
                Assert.Equal(0, await RelationCountAsync(connection, table.DayPartition(drained), ct));
                Assert.Equal(2, await RowsAsync(connection, table.Default, ct));

                /* The next pass drains the day: both rows are in it and DEFAULT is empty. */
                var next = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(6), RetentionDays, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next.Outcome);
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.Equal(2, await RowsAsync(connection, table.DayPartition(drained), ct));

                /* The day after has no row in DEFAULT, so the pass creates it directly, and a row that arrives between the probe of DEFAULT and the CREATE fails
                   the same check: the same retry, and the next pass drains the row. */
                var created = T0.Date.AddDays(10);
                var createRace = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                QueryStoreRollupPartitions.StepSeam.Value = async (point, token) =>
                {
                    if (point == "create-day")
                    {
                        await ExecAsync(writer, InsertSql(table, created.AddHours(4)), token);
                    }
                };
                try
                {
                    raced = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(7), RetentionDays, createRace, ct);
                }
                finally
                {
                    QueryStoreRollupPartitions.StepSeam.Value = null;
                }

                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, raced.Outcome);
                Assert.Contains(createRace.Lines, line => line.Level == LogLevel.Warning && line.Message.Contains(table.Parent, StringComparison.Ordinal));
                Assert.Equal(0, await RelationCountAsync(connection, table.DayPartition(created), ct));
                Assert.Equal(1, await RowsAsync(connection, table.Default, ct));

                var afterCreate = await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(7), RetentionDays, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, afterCreate.Outcome);
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.Equal(1, await RowsAsync(connection, table.DayPartition(created), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /* One pass over the table with a seam that, when the pass reaches the point, looks at the table's upkeep lock from a second session and then cancels
       as a token that fires there would: the pass ends with an OperationCanceledException. Returns whether the second session found the lock taken. */
    private static async Task<bool> PassCancelledAtAsync(
        NpgsqlConnection connection,
        NpgsqlConnection secondService,
        QueryStoreRollupPartitions.RollupTable table,
        string point,
        DateTime utcNow,
        DateTime? dropFloor,
        CancellationToken ct)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var heldAtThePoint = false;
        var reached = false;
        QueryStoreRollupPartitions.StepSeam.Value = async (at, token) =>
        {
            if (!string.Equals(at, point, StringComparison.Ordinal))
            {
                return;
            }

            reached = true;
            if (await TryTakeUpkeepLockAsync(secondService, table, ct))
            {
                await ReleaseUpkeepLockAsync(secondService, table, ct);
            }
            else
            {
                heldAtThePoint = true;
            }

            await cancellation.CancelAsync();
            token.ThrowIfCancellationRequested();
        };
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => QueryStoreRollupPartitions.MaintainAsync(
                    connection, new[] { table }, () => utcNow, dropFloor, RetentionDays, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), validate: true, cancellation.Token));
        }
        finally
        {
            QueryStoreRollupPartitions.StepSeam.Value = null;
        }

        Assert.True(reached, $"{table.Parent}: the pass reached the {point} point");

        /* The second service asks at once, without waiting: the cancelled pass has let go of the table's upkeep lock. */
        Assert.True(await TryTakeUpkeepLockAsync(secondService, table, ct), $"{table.Parent}: the upkeep lock is free after a cancel at {point}");
        await ReleaseUpkeepLockAsync(secondService, table, ct);
        return heldAtThePoint;
    }

    private static async Task<IReadOnlyList<QueryStoreRollupPartitions.StepResult>> ResumeAsync(
        NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, DateTime utcNow, DateTime? dropFloor, CancellationToken ct) =>
        await QueryStoreRollupPartitions.MaintainAsync(
            connection, new[] { table }, () => utcNow, dropFloor, RetentionDays, new QueryStoreIntervalPartitionsLiveTests.ListLogger(), validate: true, ct);

    [Fact]
    public async Task ACancelAtEachStepOfAPass_LeavesTheUpkeepLockFree_AndTheNextPassResumesFromTheStateLeft()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var secondService = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var quiet = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

            /* The server grants the lock and the token fires before the reply is read: the request is the point, and the table is untouched. */
            var table = QueryStoreRollupPartitions.Stamp;
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "upkeep-lock-reply", T0, null, ct), "the session held the lock at the point");
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).CheckPresent);
            var resumed = await ResumeAsync(connection, table, T0, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[0].Outcome);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).LegacyUnbounded);

            /* Arm: the transaction rolls back, so no CHECK is left, and the next pass arms, validates and promotes. */
            table = QueryStoreRollupPartitions.Fleet;
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "arm", T0, null, ct), "the pass held the lock at the point");
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).CheckPresent);
            resumed = await ResumeAsync(connection, table, T0, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[0].Outcome);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).LegacyUnbounded);

            /* Validate: the CHECK stays armed and not valid at the same S, and the next pass validates and promotes. */
            table = QueryStoreRollupPartitions.TopHourly;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, quiet, ct)).Outcome);
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "validate", T0, null, ct), "the pass held the lock at the point");
            var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
            Assert.True(state.CheckPresent);
            Assert.False(state.CheckValid);
            Assert.Equal(s0, state.CheckBound);
            resumed = await ResumeAsync(connection, table, T0, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[0].Outcome);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).LegacyUnbounded);

            /* Promote: the ACCESS EXCLUSIVE lock goes with the transaction, the CHECK stays valid and the table stays unpromoted, and the next pass promotes. */
            table = QueryStoreRollupPartitions.HashHourly;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, quiet, ct)).Outcome);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ValidateAsync(connection, table, quiet, 600, ct)).Outcome);
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "promote", T0, null, ct), "the pass held the lock at the point");
            state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
            Assert.True(state.LegacyUnbounded);
            Assert.True(state.CheckValid);
            resumed = await ResumeAsync(connection, table, T0, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[0].Outcome);
            Assert.False((await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct)).LegacyUnbounded);

            /* Create: no day partition was made, and the next pass makes the two days the clock two days on needs. */
            table = QueryStoreRollupPartitions.ClutterPlan;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, quiet, ct)).Outcome);
            var later = T0.AddDays(2);
            var partitionsBefore = (await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct)).Count;
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "create", later, null, ct), "the pass held the lock at the point");
            Assert.Equal(partitionsBefore, (await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct)).Count);
            resumed = await ResumeAsync(connection, table, later, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[1].Outcome);
            Assert.Equal(2, resumed[1].Count);

            /* Drain: the day's rows stay in DEFAULT whole, and the next pass moves them into the day. */
            table = QueryStoreRollupPartitions.ClutterCollections;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, quiet, ct)).Outcome);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, T0.AddDays(3), RetentionDays, quiet, ct)).Outcome);
            var missedDay = T0.Date.AddDays(8);
            await ExecAsync(connection, InsertSql(table, missedDay.AddHours(2)), ct);
            Assert.Equal(1, await RowsAsync(connection, table.Default, ct));
            var drainClock = T0.AddDays(5);
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "drain-before-attach", drainClock, null, ct), "the pass held the lock at the point");
            Assert.Equal(1, await RowsAsync(connection, table.Default, ct));
            Assert.Equal(0, await RelationCountAsync(connection, table.DayPartition(missedDay), ct));
            resumed = await ResumeAsync(connection, table, drainClock, null, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[1].Outcome);
            Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
            Assert.Equal(1, await RowsAsync(connection, table.DayPartition(missedDay), ct));

            /* Drop: the legacy table and the day at S0 are below the floor. The cancelled DROP leaves both, and the next pass drops both. */
            table = QueryStoreRollupPartitions.Heatmap;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, quiet, ct)).Outcome);
            var floor = s0.AddDays(1);
            Assert.True(await PassCancelledAtAsync(connection, secondService, table, "drop", T0, floor, ct), "the pass held the lock at the point");
            Assert.Equal(1, await RelationCountAsync(connection, table.Legacy, ct));
            resumed = await ResumeAsync(connection, table, T0, floor, ct);
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, resumed[2].Outcome);
            Assert.Equal(2, resumed[2].Count);
            Assert.Equal(0, await RelationCountAsync(connection, table.Legacy, ct));

            /* The upkeep steps that follow the convert (the parent's ANALYZE, the current partition's VACUUM (ANALYZE) and the closed partition's):
               nothing is left half done, and the next pass runs all five of its steps. */
            table = QueryStoreRollupPartitions.HostHourly;
            Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, quiet, ct)).Outcome);
            foreach (var point in new[] { "analyze", "current partition analyze", "closed partition vacuum" })
            {
                Assert.True(await PassCancelledAtAsync(connection, secondService, table, point, T0, null, ct), "the pass held the lock at the point");
                resumed = await ResumeAsync(connection, table, T0, null, ct);
                Assert.Equal(5, resumed.Count);
                Assert.DoesNotContain(resumed, result => result.Outcome == QueryStoreRollupPartitions.StepOutcome.Refused);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
