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
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The group drop against the promote of one table, and the first pass after an outage (#10222). A drop starts by reading the partitions of the parent,
/// and that read waits on the lock a promote holds there, so a drop that starts while a promote holds its lock is held until the promote commits and then
/// lists the promoted table: it neither errors nor loses a day or a row, and the drop at the bound takes the bounded legacy table. A promote that cannot get
/// its lock on the parent (a statement holds the parent, as a partition DROP does while it runs) is a retry that changes nothing and the next call promotes.
/// A drop whose read of the partitions cannot get its lock on the parent within its lock timeout is a retry that drops nothing and the next call drops.
/// After an outage the first pass creates every day it needs, moves the rows that reached DEFAULT into them, and re-arms, validates and promotes a bound
/// the clock has passed. Every interleaving is held by the product's step seam or by a lock the test takes, and the clock is an argument, so no test
/// depends on timing.
/// </summary>
/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */
public sealed class QueryStoreRollupPartitionsRaceLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to run the #10222 rollup race and outage live facts (each test mints its own scratch database).";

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

    private static Task<long> RowsAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM {relation}", ct);

    private static Task<long> ExistsAsync(NpgsqlConnection connection, string relation, CancellationToken ct) =>
        CountAsync(connection, $"SELECT count(*) FROM pg_class AS c WHERE c.oid = to_regclass('{relation}')", ct);

    /* Waits until the backend waits on a lock it has not been granted, the state a held race needs before the holder lets go. */
    private static async Task WaitUntilBlockedAsync(NpgsqlConnection observer, int pid, CancellationToken ct)
    {
        for (var attempt = 0; attempt < 400; attempt++)
        {
            if (await CountAsync(observer, $"SELECT count(*) FROM pg_locks WHERE pid = {pid.ToString(System.Globalization.CultureInfo.InvariantCulture)} AND NOT granted", ct) > 0)
            {
                return;
            }

            await Task.Delay(25, ct);
        }

        Assert.Fail($"backend {pid} never waited on a lock");
    }

    private static async Task<string[]> DayNamesAsync(NpgsqlConnection connection, QueryStoreRollupPartitions.RollupTable table, CancellationToken ct) =>
        (await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct))
            .Where(partition => !partition.IsDefault && !partition.UpperUnbounded && partition.Name != table.Legacy)
            .Select(partition => partition.Name)
            .OrderBy(name => name, StringComparer.Ordinal)
            .ToArray();

    [Fact]
    public async Task AGroupDropThatRunsWhileAPromoteHoldsItsLock_NeitherWaitsNorErrors_AndTheDropAfterTheCommitTakesTheBoundedLegacy_LosingNoDayAndNoRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var promoter = await OpenAsync(scratch, ct);
        await using var observer = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

                /* Armed and validated, not promoted: two legacy rows below S, both below the floor the drop is given (S). */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct)).Outcome);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-5)), ct);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-30)), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ValidateAsync(connection, table, log, 60, ct)).Outcome);

                /* The promote takes its ACCESS EXCLUSIVE lock on the parent and the seam holds it there until the test lets go. */
                var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                QueryStoreRollupPartitions.StepSeam.Value = async (point, token) =>
                {
                    if (point == "promote")
                    {
                        reached.TrySetResult();
                        await release.Task.WaitAsync(token);
                    }
                };
                Task<QueryStoreRollupPartitions.StepResult> promote;
                try
                {
                    promote = QueryStoreRollupPartitions.ConvertAsync(promoter, table, T0, validate: false, log, ct);
                }
                finally
                {
                    QueryStoreRollupPartitions.StepSeam.Value = null;
                }

                var first = await Task.WhenAny(reached.Task, promote);
                Assert.True(ReferenceEquals(first, reached.Task), $"{table.Parent}: the promote ended before it held its lock: {(first == promote ? (await promote).Detail : string.Empty)}");

                /* A drop that starts now reads the partitions of the parent first, and that read waits on the promote's lock: it is held there until the promote commits. */
                var drop = QueryStoreRollupPartitions.DropExpiredAsync(connection, table, s0.AddDays(-1), log, ct);
                await WaitUntilBlockedAsync(observer, connection.ProcessID, ct);
                Assert.False(drop.IsCompleted, $"{table.Parent}: the drop ended while the promote held its lock");

                release.SetResult();
                var promoted = await promote;
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, promoted.Outcome);

                /* Neither side errors. The drop lists the promoted table, whose legacy partition ends at S and is not wholly below a floor a day under S, so it drops nothing and no row is lost. */
                var during = await drop;
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, during.Outcome);
                Assert.Equal(1, await ExistsAsync(connection, table.Legacy, ct));
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));

                /* The promote made the days S through today plus the days ahead. A row at S lands in the day S, and the drop at S takes the legacy table, which is wholly below S. */
                var promotionDays = QueryStoreIntervalPartitions.PromotionDays(s0, T0);
                Assert.Equal(promotionDays.Select(day => table.DayPartition(day)).ToArray(), await DayNamesAsync(connection, table, ct));
                await ExecAsync(connection, InsertSql(table, s0.AddHours(2)), ct);
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));
                Assert.Equal(1, await RowsAsync(connection, table.DayPartition(s0), ct));

                var after = await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, s0, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, after.Outcome);
                Assert.Equal(1, after.Count);
                Assert.Equal(0, await ExistsAsync(connection, table.Legacy, ct));

                /* No day is lost and no row at or after the floor is lost: the days are the promotion's, DEFAULT holds nothing, the row at S is where it was, and only the rows below the floor went with the legacy table. */
                Assert.Equal(promotionDays.Select(day => table.DayPartition(day)).ToArray(), await DayNamesAsync(connection, table, ct));
                Assert.Equal(1, await RowsAsync(connection, table.DayPartition(s0), ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.Equal(1, await RowsAsync(connection, table.Parent, ct));
                Assert.DoesNotContain(log.Lines, line => line.Level >= Microsoft.Extensions.Logging.LogLevel.Warning);
            }

            bodySucceeded = true;
        }
        finally
        {
            QueryStoreRollupPartitions.StepSeam.Value = null;
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task APromoteThatCannotGetItsLockOnTheParent_IsARetryThatChangesNothing_AndTheNextCallPromotes_LosingNoRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct)).Outcome);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-5)), ct);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-30)), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ValidateAsync(connection, table, log, 60, ct)).Outcome);

                /* A statement holds the parent, as a partition DROP does while it runs (the DROP's own lock on the parent is the stronger ACCESS EXCLUSIVE, which also holds every read of the
                   partitions, so a held ACCESS SHARE lets the promote's state reads through and stops only its own lock). The promote waits for the lock under its lock timeout and gives up. */
                QueryStoreRollupPartitions.StepResult blocked;
                await using (var hold = await holder.BeginTransactionAsync(ct))
                {
                    await ExecAsync(holder, $"LOCK TABLE {table.Parent} IN ACCESS SHARE MODE", ct);
                    blocked = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, TimeSpan.Zero, TimeSpan.FromMilliseconds(200), ct);
                    await hold.RollbackAsync(ct);
                }

                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, blocked.Outcome);
                var heldState = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.True(heldState.LegacyUnbounded);
                Assert.True(heldState.CheckValid);
                Assert.Empty(await DayNamesAsync(connection, table, ct));
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));

                /* The next call, with the lock gone, promotes: the legacy table is bounded at S, the days exist and both rows are where they were. */
                var next = await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next.Outcome);
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.False(state.LegacyUnbounded);
                Assert.Equal(QueryStoreIntervalPartitions.PromotionDays(s0, T0).Select(day => table.DayPartition(day)).ToArray(), await DayNamesAsync(connection, table, ct));
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ADropWhoseReadOfThePartitionsCannotGetItsLockOnTheParent_IsARetryThatDropsNothing_AndTheNextCallDrops_LosingNoDayAndNoRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        await using var holder = await OpenAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

                /* Promoted: the legacy table holds the two rows below S and ends at S, so a drop at the floor S takes it, and the row at S + 2 h is in the day S. */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct)).Outcome);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-5)), ct);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-30)), ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ValidateAsync(connection, table, log, 60, ct)).Outcome);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct)).Outcome);
                await ExecAsync(connection, InsertSql(table, s0.AddHours(2)), ct);
                var days = await DayNamesAsync(connection, table, ct);

                /* A session holds ACCESS EXCLUSIVE on the parent, as a promote does until it commits. The drop's read of the partitions waits for the lock under its lock timeout and gives up. */
                QueryStoreRollupPartitions.StepResult blocked;
                await using (var hold = await holder.BeginTransactionAsync(ct))
                {
                    await ExecAsync(holder, $"LOCK TABLE {table.Parent} IN ACCESS EXCLUSIVE MODE", ct);
                    blocked = await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, s0, log, TimeSpan.FromMilliseconds(200), ct);
                    await hold.RollbackAsync(ct);
                }

                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.RetryLater, blocked.Outcome);
                Assert.Equal("lock wait", blocked.Detail);
                Assert.Equal(0, blocked.Count);
                Assert.True(
                    log.Has(Microsoft.Extensions.Logging.LogLevel.Information, $"{table.Parent}: reading its partitions to drop the expired ones hit a lock wait"),
                    $"{table.Parent}: no information line names the lock wait of the partitions read: {string.Join(" | ", log.Lines.Select(l => l.Message))}");
                Assert.DoesNotContain(log.Lines, line => line.Level >= Microsoft.Extensions.Logging.LogLevel.Warning);

                /* The read changed nothing: the legacy table, its rows and every day are where they were. */
                Assert.Equal(1, await ExistsAsync(connection, table.Legacy, ct));
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));
                Assert.Equal(days, await DayNamesAsync(connection, table, ct));

                /* The next call, with the lock gone, reads the partitions and drops the legacy table: the rows below the floor go with it, the row at S + 2 h stays. */
                var next = await QueryStoreRollupPartitions.DropExpiredAsync(connection, table, s0, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, next.Outcome);
                Assert.Equal(1, next.Count);
                Assert.Equal(0, await ExistsAsync(connection, table.Legacy, ct));
                Assert.Equal(days, await DayNamesAsync(connection, table, ct));
                Assert.Equal(1, await RowsAsync(connection, table.DayPartition(s0), ct));
                Assert.Equal(1, await RowsAsync(connection, table.Parent, ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.DoesNotContain(log.Lines, line => line.Level >= Microsoft.Extensions.Logging.LogLevel.Warning);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnOutagePastTheDaysCreatedAhead_IsCaughtUpByTheFirstPass_EveryDayExistsAndTheRowsInDefaultMoveIntoThem()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var t1 = T0.AddDays(6);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

                /* Promoted at T0: the days through T0's day plus the days ahead exist. */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: true, log, ct)).Outcome);
                var newestUpper = QueryStoreIntervalPartitions.NewestUpper(await QueryStoreRollupPartitions.ReadPartitionsAsync(connection, table, ct))!.Value;

                /* The service is down past those days. A writer that is not down puts rows into days that are not partitions yet, so they reach DEFAULT. */
                var missed = new[] { newestUpper.AddHours(2), newestUpper.AddDays(1).AddHours(3), t1.AddHours(-1) };
                foreach (var at in missed)
                {
                    await ExecAsync(connection, InsertSql(table, at), ct);
                }

                Assert.Equal(3, await RowsAsync(connection, table.Default, ct));

                /* The first pass after the outage (the hourly tick's, which never validates). */
                var results = await QueryStoreRollupPartitions.MaintainAsync(connection, new[] { table }, t1, dropFloor: null, RetentionDays, log, validate: false, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, results[0].Outcome);
                var neededDays = QueryStoreIntervalPartitions.CreateAheadDays(newestUpper, t1, RetentionDays);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, results[1].Outcome);
                Assert.Equal(neededDays.Count, results[1].Count);

                /* Every day from the newest bound through today plus the days ahead exists, DEFAULT is empty, and each row is in its own day. */
                var expectedDays = QueryStoreIntervalPartitions.PromotionDays(QueryStoreRollupPartitions.ArmBound(T0), T0).Concat(neededDays).Select(day => table.DayPartition(day)).ToArray();
                Assert.Equal(expectedDays, await DayNamesAsync(connection, table, ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                foreach (var at in missed)
                {
                    Assert.Equal(1, await RowsAsync(connection, table.DayPartition(at.Date), ct));
                }

                Assert.Equal(3, await RowsAsync(connection, table.Parent, ct));

                /* A row written after the pass, for any day it created, lands in that day and not in DEFAULT. */
                await ExecAsync(connection, InsertSql(table, t1.AddDays(2)), ct);
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.Equal(1, await RowsAsync(connection, table.DayPartition(t1.AddDays(2).Date), ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AnOutageThatLeavesTheCheckArmedPastItsBound_IsReArmedValidatedAndPromotedByTheFirstPass_KeepingEveryRow()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct, emptyStore: true);
        await using var connection = await MigratedAsync(scratch, ct);
        var bodySucceeded = false;
        try
        {
            var s0 = QueryStoreRollupPartitions.ArmBound(T0);
            var t1 = s0.AddDays(5).AddHours(3);
            var s1 = QueryStoreRollupPartitions.ArmBound(t1);
            foreach (var table in QueryStoreRollupPartitions.All)
            {
                var log = new QueryStoreIntervalPartitionsLiveTests.ListLogger();

                /* Armed at T0 and never validated: the service was down for the background pass. */
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.ConvertAsync(connection, table, T0, validate: false, log, ct)).Outcome);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-5)), ct);
                await ExecAsync(connection, InsertSql(table, T0.AddHours(-30)), ct);

                /* The clock is past S, so the CHECK refuses the row a writer writes now: it is the wall the first pass has to move. */
                var refused = await Assert.ThrowsAsync<PostgresException>(() => ExecAsync(connection, InsertSql(table, t1), ct));
                Assert.Equal(PostgresErrorCodes.CheckViolation, refused.SqlState);
                Assert.Equal(2, await RowsAsync(connection, table.Parent, ct));

                /* The first background pass: arm again at the new S, validate, promote. */
                var pass = await QueryStoreRollupPartitions.ConvertAsync(connection, table, t1, validate: true, log, ct);
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.Done, pass.Outcome);
                var state = await QueryStoreRollupPartitions.ReadStateAsync(connection, table, ct);
                Assert.False(state.LegacyUnbounded);
                Assert.Equal(QueryStoreIntervalPartitions.PromotionDays(s1, t1).Select(day => table.DayPartition(day)).ToArray(), await DayNamesAsync(connection, table, ct));
                Assert.Equal(2, await RowsAsync(connection, table.Legacy, ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));

                /* The row the CHECK refused is accepted now, and it is in the legacy table's range (below the new S), not in DEFAULT. */
                await ExecAsync(connection, InsertSql(table, t1), ct);
                Assert.Equal(3, await RowsAsync(connection, table.Legacy, ct));
                Assert.Equal(0, await RowsAsync(connection, table.Default, ct));
                Assert.Equal(QueryStoreRollupPartitions.StepOutcome.NothingToDo, (await QueryStoreRollupPartitions.CreateAheadAsync(connection, table, t1, RetentionDays, log, ct)).Outcome);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
