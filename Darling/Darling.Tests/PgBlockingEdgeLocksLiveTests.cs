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
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12276 (V391): the blocking collector stores the lock each blocked backend waits for, read against a real server. Session 1 holds an
/// ACCESS EXCLUSIVE lock on a table, session 2 waits for it, and the collector's own query returns the waiter's lock type, mode, relation oid and
/// relation name. Read through a connection to another database the oid stays and the name goes, because pg_class is the connected database's
/// catalog. The rung applies on a store at the previous rung and applies once.
/// </summary>
[Collection("live-postgres")]
public sealed class PgBlockingEdgeLocksLiveTests
{
    private static string RequireLivePostgres()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the blocking edge lock tests.");
        return connectionString!;
    }

    private static async Task<List<PgBlockingCollector.Row>> ReadCollectorAsync(NpgsqlConnection observer, CancellationToken ct, int major = 18)
    {
        var context = new CollectorContext
        {
            ServerId = 1,
            ServerName = "live-store-as-target",
            CollectionTime = DateTime.UtcNow,
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo { Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major },
            ExcludedDatabases = Array.Empty<string>(),
            CurrentDatabaseName = observer.Database,
        };
        await using var command = new NpgsqlCommand(PgBlockingCollector.Instance.BuildQuery(context).Text, observer);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgBlockingCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static async Task<int> PidAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT pg_backend_pid()", connection);
        return (int)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>Waits until the backend is waiting on a lock, which is when pg_blocking_pids has an answer for it.</summary>
    private static async Task WaitForLockWaitAsync(NpgsqlConnection observer, int pid, CancellationToken ct)
    {
        var until = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < until)
        {
            await using var command = new NpgsqlCommand("SELECT count(*) FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'", observer);
            command.Parameters.AddWithValue(pid);
            if ((long)(await command.ExecuteScalarAsync(ct))! == 1)
            {
                return;
            }

            await Task.Delay(100, ct);
        }

        Assert.Fail($"backend {pid} never showed a lock wait");
    }

    /// <summary>#12692: the wait is timed from <c>pg_locks.waitstart</c>, so the time the statement ran before it blocked is not part of it.</summary>
    [Fact]
    public async Task AStatementThatRanBeforeItBlocked_StoresTheLockWait_NotTheQueryDuration()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await using var waiter = new NpgsqlConnection(scratch.ConnectionString);
        await using var observer = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await waiter.OpenAsync(ct);
        await observer.OpenAsync(ct);

        await ExecAsync(observer, "CREATE TABLE public.wait_target_12692 (id int)", ct);
        var waiterPid = await PidAsync(waiter, ct);
        await ExecAsync(holder, "BEGIN", ct);
        await ExecAsync(holder, "LOCK TABLE public.wait_target_12692 IN ACCESS EXCLUSIVE MODE", ct);

        Task? waiting = null;
        try
        {
            /* One statement that runs for 3 seconds and only then asks for the lock. */
            waiting = ExecAsync(waiter, "DO $$ BEGIN PERFORM pg_sleep(3); LOCK TABLE public.wait_target_12692 IN ACCESS SHARE MODE; END $$", CancellationToken.None);
            var until = DateTime.UtcNow.AddSeconds(30);
            await using var started = new NpgsqlCommand("SELECT count(*) FROM pg_locks WHERE pid = $1 AND NOT granted AND waitstart IS NOT NULL", observer);
            started.Parameters.AddWithValue(waiterPid);
            while ((long)(await started.ExecuteScalarAsync(ct))! == 0)
            {
                Assert.True(DateTime.UtcNow < until, $"backend {waiterPid} never showed a wait start");
                await Task.Delay(50, ct);
            }

            var row = Assert.Single(await ReadCollectorAsync(observer, ct), r => r.BlockedPid == waiterPid);
            Assert.NotNull(row.BlockedWaitMs);
            Assert.InRange(row.BlockedWaitMs!.Value, 0, row.BlockedQueryDurationMs - 2900);

            /* The PostgreSQL 13 statement runs too, and measures no wait. */
            Assert.Null(Assert.Single(await ReadCollectorAsync(observer, ct, major: 13), r => r.BlockedPid == waiterPid).BlockedWaitMs);
        }
        finally
        {
            await ExecAsync(holder, "ROLLBACK", CancellationToken.None);
            if (waiting is not null)
            {
                await waiting;
            }
        }
    }

    [Fact]
    public async Task AWaiterOnAnAccessExclusiveTable_StoresItsLockModeAndRelation_AndTheNameOnlyInTheConnectedDatabase()
    {
        var live = RequireLivePostgres();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(live, ct, plainPostgres: true);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await using var waiter = new NpgsqlConnection(scratch.ConnectionString);
        await using var observer = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await waiter.OpenAsync(ct);
        await observer.OpenAsync(ct);

        await ExecAsync(observer, "CREATE TABLE public.lock_target_12276 (id int)", ct);
        await using var oidCommand = new NpgsqlCommand("SELECT 'public.lock_target_12276'::regclass::oid::bigint", observer);
        var relationOid = (long)(await oidCommand.ExecuteScalarAsync(ct))!;

        var holderPid = await PidAsync(holder, ct);
        var waiterPid = await PidAsync(waiter, ct);
        await ExecAsync(holder, "BEGIN", ct);
        await ExecAsync(holder, "LOCK TABLE public.lock_target_12276 IN ACCESS EXCLUSIVE MODE", ct);

        Task? waiting = null;
        try
        {
            waiting = ExecAsync(waiter, "SELECT count(*) FROM public.lock_target_12276", CancellationToken.None);
            await WaitForLockWaitAsync(observer, waiterPid, ct);

            var rows = await ReadCollectorAsync(observer, ct);
            var row = Assert.Single(rows, r => r.BlockedPid == waiterPid);
            Assert.Equal(holderPid, row.BlockingPid);
            Assert.Equal("relation", row.BlockedLockType);
            Assert.Equal("AccessShareLock", row.BlockedLockMode);
            Assert.Equal(relationOid, row.BlockedLockRelationOid);
            Assert.Equal("lock_target_12276", row.BlockedLockRelationName);

            /* The same read from another database of the cluster: pg_class there is a different catalog, so the oid is stored and no name is. */
            var otherDatabase = new NpgsqlConnectionStringBuilder(live) { Pooling = false };
            Assert.NotEqual(scratch.DatabaseName, otherDatabase.Database);
            await using var elsewhere = new NpgsqlConnection(otherDatabase.ConnectionString);
            await elsewhere.OpenAsync(ct);
            var seenFromElsewhere = Assert.Single(await ReadCollectorAsync(elsewhere, ct), r => r.BlockedPid == waiterPid);
            Assert.Equal("relation", seenFromElsewhere.BlockedLockType);
            Assert.Equal("AccessShareLock", seenFromElsewhere.BlockedLockMode);
            Assert.Equal(relationOid, seenFromElsewhere.BlockedLockRelationOid);
            Assert.Null(seenFromElsewhere.BlockedLockRelationName);
        }
        finally
        {
            await ExecAsync(holder, "ROLLBACK", CancellationToken.None);
            if (waiting is not null)
            {
                await waiting.WaitAsync(TimeSpan.FromSeconds(30), CancellationToken.None);
            }
        }
    }

    /* A store that last ran the previous build has the table without the four columns, and V391 adds them empty and applies once. */
    [Fact]
    public async Task AStoreBelowV391_GainsTheLockColumnsFromTheRung_AndTheRungAppliesOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.Equal(391, PgBlockingEdgeLocks.Version);
        Assert.Equal(4, await LockColumnCountAsync(connection, ct));

        await ExecAsync(connection, "ALTER TABLE collect.pg_blocking_edges DROP COLUMN blocked_lock_type, DROP COLUMN blocked_lock_mode, DROP COLUMN blocked_lock_relation_oid, DROP COLUMN blocked_lock_relation_name", ct);
        await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version = 391", ct);
        Assert.Equal(0, await LockColumnCountAsync(connection, ct));

        Assert.Equal(1, await PgMigrations.MigrateAsync(connection, ct));
        Assert.Equal(4, await LockColumnCountAsync(connection, ct));
        Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
    }

    private static async Task<int> LockColumnCountAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = 'pg_blocking_edges' AND column_name LIKE 'blocked_lock_%'", connection);
        return Convert.ToInt32(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }
}
