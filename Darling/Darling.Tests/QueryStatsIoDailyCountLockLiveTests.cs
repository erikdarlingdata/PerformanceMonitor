/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact mints a scratch database, because it materializes continuous aggregates. */

/// <summary>
/// #11247: a manual refresh of the io daily takes the count lock (<see cref="QueryStatsIoDailyCount.LockKey"/>) before it deletes any count row. A refused lock behaves
/// like TimescaleDB's concurrent-refresh error: the refresh waits and tries again within the attempts and budget it was given, and when they run out it throws the
/// same 55P03 that ends a concurrent refresh, with every count row still in place. The refresh never waits on the lock with a blocking statement, so a held lock cannot
/// end in a command timeout.
/// </summary>
public sealed class QueryStatsIoDailyCountLockLiveTests
{
    private const string IoDaily = TimescaleSupport.QueryStatsIoDailyView;

    /// <summary>
    /// A second session holds the key exclusively (a count pass cannot, a hand-run refresh can) and then shared (a writer's recount transaction holds it that way).
    /// Each time a refresh with two attempts waits once, ends in 55P03, and leaves the stored count where it was. With the key released the same refresh runs and
    /// deletes the range's count row.
    /// </summary>
    [Fact]
    public Task ARefreshWhileAnotherSessionHoldsTheCountLock_WaitsThenEndsIn55P03_LeavesTheCountRows_AndRunsOnceTheLockIsFree() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-20);
            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, QueryStatsIoDailyCountLiveTests.ServerOne, day.AddHours(3), "0xH1", ct);
            await QueryStatsIoDailyCountLiveTests.RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            var stored = await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct);
            Assert.Single(stored);

            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);

            /* Exclusive, as a concurrent manual refresh holds it. */
            await QueryStatsIoDailyCount.AcquireLockAsync(holder, ct);
            var waits = new List<TimeSpan>();
            var exclusive = await Assert.ThrowsAsync<PostgresException>(() => RefreshAsync(connection, day, waits, ct));
            Assert.Equal(RollupBackfill.ConcurrentRefreshSqlState, exclusive.SqlState);
            Assert.Single(waits);
            Assert.Equal(stored, await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
            await QueryStatsIoDailyCount.ReleaseLockAsync(holder);

            /* Shared, as a writer's recount transaction holds it. */
            waits.Clear();
            await using (var transaction = await holder.BeginTransactionAsync(ct))
            {
                await using (var hold = new NpgsqlCommand("SELECT pg_advisory_xact_lock_shared($1)", holder, transaction))
                {
                    hold.Parameters.AddWithValue(QueryStatsIoDailyCount.LockKey);
                    await hold.ExecuteScalarAsync(ct);
                }

                var shared = await Assert.ThrowsAsync<PostgresException>(() => RefreshAsync(connection, day, waits, ct));
                Assert.Equal(RollupBackfill.ConcurrentRefreshSqlState, shared.SqlState);
                Assert.Single(waits);
                Assert.Equal(stored, await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
                await transaction.RollbackAsync(ct);
            }

            /* Free: the refresh runs, takes the key, deletes the range's rows and gives the key back. */
            waits.Clear();
            await RefreshAsync(connection, day, waits, ct);
            Assert.Empty(waits);
            Assert.Empty(await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
            await QueryStatsIoDailyCount.AcquireLockAsync(holder, ct, attempts: 1);
            await QueryStatsIoDailyCount.ReleaseLockAsync(holder);
        });

    /// <summary>A caller whose time budget is shorter than the wait is not made to wait: the refresh ends in 55P03 at once, without a wait, and the count rows stay.</summary>
    [Fact]
    public Task ARefreshWhoseBudgetIsShorterThanTheWait_EndsIn55P03WithoutWaiting_AndLeavesTheCountRows() =>
        QueryStatsIoDailyCountLiveTests.WithStoreAsync(async (scratch, connection, today, ct) =>
        {
            var day = today.AddDays(-20);
            await QueryStatsIoDailyCountLiveTests.SeedIoHourlyAsync(connection, QueryStatsIoDailyCountLiveTests.ServerOne, day.AddHours(3), "0xH1", ct);
            await QueryStatsIoDailyCountLiveTests.RepairAsync(connection, day, ct);
            await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
            await QueryStatsIoDailyCount.RunPassAsync(source, null, ct);
            var stored = await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct);
            Assert.Single(stored);

            await using var holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await QueryStatsIoDailyCount.AcquireLockAsync(holder, ct);

            var waits = new List<TimeSpan>();
            var thrown = await Assert.ThrowsAsync<PostgresException>(() => RollupBackfill.RunSliceResultAsync(
                connection, IoDaily, day, day.AddDays(1), new RefreshDisclosure(_ => { }), ct,
                concurrentRefreshAttempts: 10, force: true, budgetLeft: () => TimeSpan.FromSeconds(1), concurrentWait: waits.Add));
            Assert.Equal(RollupBackfill.ConcurrentRefreshSqlState, thrown.SqlState);
            Assert.Empty(waits);
            Assert.Equal(stored, await QueryStatsIoDailyCountLiveTests.ReadStoredAsync(connection, ct));
            await QueryStatsIoDailyCount.ReleaseLockAsync(holder);
        });

    private static Task RefreshAsync(NpgsqlConnection connection, DateTime day, List<TimeSpan> waits, System.Threading.CancellationToken ct) =>
        RollupBackfill.RunSliceResultAtAsync(
            connection, IoDaily, day, day.AddDays(1), new RefreshDisclosure(_ => { }), LiveClock.Now(), ct,
            concurrentRefreshAttempts: 2, force: true, concurrentWait: waits.Add);
}
