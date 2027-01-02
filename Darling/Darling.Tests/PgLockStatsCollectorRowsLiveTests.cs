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
using PerformanceMonitor.Collectors;
using Xunit;
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The rows the lock statistics collector returns (#14673), from sessions that hold and wait for locks in a throwaway database.</summary>
/* #1776 own-store: every test makes its own database through ScratchPostgres and drops it. */
[Collection("live-postgres")]
public sealed class PgLockStatsCollectorRowsLiveTests
{
    [Fact]
    public async Task WaitingLocksComeFirst_HeldLocksHaveNoWait_AndLocksOnNoRelationAreListed()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var collector = await OpenAsync(scratch, ct);
        await ExecuteAsync(collector, "CREATE TABLE pm14673_shared (id int); CREATE TABLE pm14673_alone (id int)", ct);
        await using var holderA = await OpenAsync(scratch, ct);
        await using var holderB = await OpenAsync(scratch, ct);
        await using var holderC = await OpenAsync(scratch, ct);
        await using var waiter = await OpenAsync(scratch, ct);
        foreach (var holder in new[] { holderA, holderB, holderC })
        {
            await ExecuteAsync(holder, "BEGIN; LOCK TABLE pm14673_shared IN ACCESS SHARE MODE", ct);
        }

        await ExecuteAsync(holderA, "LOCK TABLE pm14673_alone IN ROW EXCLUSIVE MODE", ct);
        var blocked = ExecuteAsync(waiter, "BEGIN; LOCK TABLE pm14673_shared IN ACCESS EXCLUSIVE MODE", ct);
        try
        {
            await WaitUntilBlockedAsync(collector, waiter.ProcessID, ct);

            var rows = await CollectAsync(PgLockStatsCollector.Instance, collector, collector.PostgreSqlVersion.Major, ct);

            var tables = rows.Where(r => r.RelationName?.StartsWith("pm14673_", StringComparison.Ordinal) == true).ToList();
            Assert.Equal(
                new[]
                {
                    (false, "AccessExclusiveLock", "pm14673_shared", 1L),
                    (true, "AccessShareLock", "pm14673_shared", 3L),
                    (true, "RowExclusiveLock", "pm14673_alone", 1L),
                },
                tables.Select(r => (r.Granted, r.Mode!, r.RelationName!, r.BackendCount)));
            Assert.All(tables.Where(r => r.Granted), r => Assert.Null(r.OldestWaitMs));
            Assert.Contains(rows, r => r.LockType == "virtualxid" && r.DatabaseName is null && r.RelationOid is null && r.BackendCount >= 4);
        }
        finally
        {
            foreach (var holder in new[] { holderA, holderB, holderC })
            {
                await ExecuteAsync(holder, "ROLLBACK", CancellationToken.None);
            }

            await blocked;
        }
    }

    private static async Task WaitUntilBlockedAsync(NpgsqlConnection connection, int pid, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        await using var command = new NpgsqlCommand($"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = {pid} AND NOT granted)", connection);
        while (!(bool)(await command.ExecuteScalarAsync(ct))!)
        {
            Assert.True(DateTime.UtcNow < deadline, "the session never waited for its lock");
            await Task.Delay(50, ct);
        }
    }
}
