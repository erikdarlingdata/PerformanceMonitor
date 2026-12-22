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
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#12639: what <c>pg_lock_stats</c> reports for real locks: the wait clock, prepared transactions, sessions and names.</summary>
[Collection("live-postgres")]
public sealed class PgLockStatsWaitLiveTests
{
    private const string SkipReason = "Set DARLING_TEST_PG to a Postgres connection string to run the lock-stats wait tests.";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheWait_DoesNotIncludeTheTimeTheStatementRanBeforeItBlocked()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var collector = await OpenAsync(scratch.ConnectionString, ct);
        var major = await ScalarAsync<int>(collector, "SELECT current_setting('server_version_num')::int / 10000", ct);
        Assert.SkipWhen(major < 14, "pg_locks.waitstart needs PostgreSQL 14.");
        await ExecAsync(collector, "CREATE TABLE pm12639_wait (id int)", ct);

        await using var waiter = await OpenAsync(scratch.ConnectionString, ct);
        await using var holder = await OpenAsync(scratch.ConnectionString, ct);
        await ExecAsync(holder, "BEGIN; LOCK TABLE pm12639_wait IN ACCESS EXCLUSIVE MODE", ct);

        /* One statement that runs for 3 seconds and only then asks for the lock. */
        var blocked = ExecAsync(waiter, "DO $$ BEGIN PERFORM pg_sleep(3); LOCK TABLE pm12639_wait IN ACCESS EXCLUSIVE MODE; END $$", ct);
        try
        {
            await WaitForAsync(collector, $"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = {waiter.ProcessID} AND NOT granted AND waitstart IS NOT NULL)", ct);

            var row = Assert.Single(await CollectAsync(collector, major, ct), r => r.RelationName == "pm12639_wait" && !r.Granted);
            var statementAgeMs = await ScalarAsync<double>(collector,
                $"SELECT (EXTRACT(EPOCH FROM (clock_timestamp() - query_start)) * 1000)::float8 FROM pg_stat_activity WHERE pid = {waiter.ProcessID}", ct);

            /* The statement's age, read after the collector, is at least the wait plus the 3 seconds it ran first. */
            Assert.NotNull(row.OldestWaitMs);
            Assert.InRange(row.OldestWaitMs!.Value, 0, statementAgeMs - 2900);

            /* The PostgreSQL 13 query runs too: the waiting lock is listed, and its wait is not measured. */
            var old = Assert.Single(await CollectAsync(collector, 13, ct), r => r.RelationName == "pm12639_wait" && !r.Granted);
            Assert.Null(old.OldestWaitMs);

            /* Major 0 is a server not probed yet: it gets the newest query, not the one that never measures a wait. */
            var unprobed = Assert.Single(await CollectAsync(collector, 0, ct), r => r.RelationName == "pm12639_wait" && !r.Granted);
            Assert.NotNull(unprobed.OldestWaitMs);
        }
        finally
        {
            /* The waiter must finish before its connection closes, or a failed assert hangs here. */
            await ExecAsync(holder, "ROLLBACK", CancellationToken.None);
            await blocked;
        }
    }

    [Fact]
    public async Task APreparedTransactionsLocks_AreListed_AndEachCountsAsOne()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var collector = await OpenAsync(scratch.ConnectionString, ct);
        Assert.SkipWhen(
            await ScalarAsync<int>(collector, "SELECT current_setting('max_prepared_transactions')::int", ct) < 2,
            "This test needs max_prepared_transactions of at least 2.");
        var major = await ScalarAsync<int>(collector, "SELECT current_setting('server_version_num')::int / 10000", ct);
        await ExecAsync(collector, "CREATE TABLE pm12639_one (id int); CREATE TABLE pm12639_two (id int)", ct);

        var suffix = Guid.NewGuid().ToString("N")[..12];
        var prepared = new List<string>();
        await using var waiter = await OpenAsync(scratch.ConnectionString, ct);
        var blocked = Task.CompletedTask;
        try
        {
            foreach (var (gid, sql) in new[]
            {
                ("pm12639_a_" + suffix, "LOCK TABLE pm12639_one IN ACCESS EXCLUSIVE MODE"),
                ("pm12639_b_" + suffix, "LOCK TABLE pm12639_two IN ROW EXCLUSIVE MODE"),
                ("pm12639_c_" + suffix, "LOCK TABLE pm12639_two IN ROW EXCLUSIVE MODE"),
            })
            {
                await ExecAsync(collector, $"BEGIN; {sql}; PREPARE TRANSACTION '{gid}'", ct);
                prepared.Add(gid);
            }

            blocked = ExecAsync(waiter, "SELECT count(*) FROM pm12639_one", ct);
            await WaitForAsync(collector, $"SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = {waiter.ProcessID} AND NOT granted)", ct);

            var rows = await CollectAsync(collector, major, ct);

            Assert.Single(rows, r => r.RelationName == "pm12639_one" && !r.Granted);
            var held = Assert.Single(rows, r => r.RelationName == "pm12639_one" && r.Granted);
            Assert.Equal("AccessExclusiveLock", held.Mode);
            Assert.Equal(1, held.BackendCount);
            Assert.Null(held.OldestWaitMs);
            Assert.Equal(2, Assert.Single(rows, r => r.RelationName == "pm12639_two" && r.Granted).BackendCount);
        }
        finally
        {
            foreach (var gid in prepared)
            {
                await ExecAsync(collector, $"ROLLBACK PREPARED '{gid}'", CancellationToken.None);
            }

            /* The waiter finishes once nothing prepared holds its table. */
            await blocked;
        }
    }

    [Fact]
    public async Task OneSessionWithSeveralAdvisoryLocks_IsOneBackend()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var collector = await OpenAsync(scratch.ConnectionString, ct);
        await using var holder = await OpenAsync(scratch.ConnectionString, ct);
        var major = await ScalarAsync<int>(collector, "SELECT current_setting('server_version_num')::int / 10000", ct);
        var database = await ScalarAsync<string>(collector, "SELECT current_database()::text", ct);
        await ExecAsync(holder, "SELECT pg_advisory_lock(g) FROM generate_series(1, 5) AS g", ct);
        /* The collector's own session holds one too, and leaves itself out of the count. */
        await ExecAsync(collector, "SELECT pg_advisory_lock(6)", ct);

        var row = Assert.Single(await CollectAsync(collector, major, ct), r => r.DatabaseName == database && r.LockType == "advisory");

        Assert.Equal(1, row.BackendCount);
    }

    [Fact]
    public async Task ALockInAnotherDatabase_IsNotNamedFromTheConnectedOne()
    {
        Assert.SkipWhen(string.IsNullOrWhiteSpace(ConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var suffix = Guid.NewGuid().ToString("N")[..12];
        var source = "pm12639_source_" + suffix;
        var copy = "pm12639_copy_" + suffix;
        string On(string database) => new NpgsqlConnectionStringBuilder(ConnectionString!) { Database = database }.ConnectionString;

        await using var admin = await OpenAsync(ConnectionString!, ct);
        try
        {
            /* template0, because a store image can have TimescaleDB in template1, and its scheduler would then hold a session in the source. */
            await ExecAsync(admin, $"CREATE DATABASE {source} TEMPLATE template0", ct);
            await using (var setup = await OpenAsync(On(source), ct))
            {
                await ExecAsync(setup, "CREATE TABLE pm12639_twin (id int)", ct);
            }

            /* A TEMPLATE copy keeps every OID, so the same OID names a table in both. The source must have no session left. */
            await WaitForAsync(admin, $"SELECT NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = '{source}')", ct);
            await ExecAsync(admin, $"CREATE DATABASE {copy} TEMPLATE {source}", ct);

            await using var collector = await OpenAsync(On(source), ct);
            await using var holder = await OpenAsync(On(copy), ct);
            var major = await ScalarAsync<int>(collector, "SELECT current_setting('server_version_num')::int / 10000", ct);
            await ExecAsync(holder, "BEGIN; LOCK TABLE pm12639_twin IN ACCESS EXCLUSIVE MODE", ct);
            var oid = await ScalarAsync<long>(collector, "SELECT 'pm12639_twin'::regclass::oid::bigint", ct);

            var row = Assert.Single(await CollectAsync(collector, major, ct), r => r.DatabaseName == copy && r.RelationOid == oid);

            Assert.Null(row.RelationName);
        }
        finally
        {
            await ScratchPostgres.QuiesceTimescaleJobsAsync(ConnectionString!, copy, CancellationToken.None);
            await ExecAsync(admin, $"DROP DATABASE IF EXISTS {copy} WITH (FORCE)", CancellationToken.None);
            await ScratchPostgres.QuiesceTimescaleJobsAsync(ConnectionString!, source, CancellationToken.None);
            await ExecAsync(admin, $"DROP DATABASE IF EXISTS {source} WITH (FORCE)", CancellationToken.None);
        }
    }

    private static async Task<List<PgLockStatsCollector.Row>> CollectAsync(NpgsqlConnection source, int major, CancellationToken ct)
    {
        var context = new CollectorContext
        {
            ServerId = -12639,
            ServerName = "pm12639",
            CollectionTime = new DateTime(2031, 6, 10, 12, 0, 0, DateTimeKind.Unspecified),
            Deltas = new CollectorDeltaCalculator(),
            Target = new CollectorTargetInfo
            {
                Engine = CollectorTargetEngine.PostgreSql, PostgresMajorVersion = major, PostgresVersionNum = major * 10000,
            },
        };

        await using var command = new NpgsqlCommand(PgLockStatsCollector.Instance.BuildQuery(context).Text, source);
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await PgLockStatsCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static async Task<NpgsqlConnection> OpenAsync(string connectionString, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(connectionString) { ApplicationName = "pm12639", Pooling = false };
        var connection = new NpgsqlConnection(builder.ConnectionString);
        await connection.OpenAsync(ct);
        return connection;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)Convert.ChangeType((await command.ExecuteScalarAsync(ct))!, typeof(T), CultureInfo.InvariantCulture);
    }

    private static async Task WaitForAsync(NpgsqlConnection connection, string condition, CancellationToken ct)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!await ScalarAsync<bool>(connection, condition, ct))
        {
            Assert.True(DateTime.UtcNow < deadline, "Timed out waiting for: " + condition);
            await Task.Delay(50, ct);
        }
    }
}
