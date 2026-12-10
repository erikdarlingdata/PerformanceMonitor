/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every test mints its own scratch database through ScratchPostgres and touches nothing on the shared one. */

/// <summary>
/// V326 (#10025) on a real store: each payload dimension's stamp table loses its foreign key to the dimension and keeps its
/// primary key, its <c>last_seen</c> index and every stamp, on a store the ladder builds from empty and on a store that holds
/// the keys and stamps at V325. A rung that cannot take its lock gives way with <c>55P03</c>, leaves the store at V325 with
/// both keys, and applies on the next run. A store already stamped V326 that holds a key again reads one version behind and
/// loses the key at the next start, and a start that cannot take that lock stays whole. A store with no stamp tables does not
/// read as V326. The lock is held by a second connection and released by the test, never by a timing.
/// </summary>
public sealed class PayloadDimensionSeenForeignKeyDropLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to run the V326 live tests (they mint their own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task AStoreTheLadderBuildsFromEmpty_HasNoStampForeignKey_KeepsThePrimaryKeysAndStampIndexes_AndTheProbeNamesTheNewestRung()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);

            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.False(await KeyPresentAsync(connection, dimTable, ct), "the key is created at V298 and dropped at V326");
                await AssertKeepsItsKeyAndStampIndexAsync(connection, dimTable, ct);
            }

            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await TopVersionAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreAtV325_HoldingTheKeysAndStamps_LosesTheKeysAtV326_KeepsEveryStamp_AndARerunChangesNothing()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await RewindToV325Async(connection, ct);
            await SeedAsync(connection, ct);

            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.True(await KeyPresentAsync(connection, dimTable, ct), "the store at V325 holds the key");
            }

            Assert.Equal(PayloadDimensionSeenForeignKeyDrop.Version - 1, await ProbedVersionAsync(connection, ct));
            var before = await StampFingerprintAsync(connection, ct);

            var applied = await PgMigrations.MigrateAsync(connection, ct);

            /* V326 and every rung above it run. */
            Assert.Equal(StorageVersion.SchemaVersion - PayloadDimensionSeenForeignKeyDrop.Version + 1, applied);
            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.False(await KeyPresentAsync(connection, dimTable, ct));
                await AssertKeepsItsKeyAndStampIndexAsync(connection, dimTable, ct);
            }

            Assert.Equal(before, await StampFingerprintAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await TopVersionAsync(connection, ct));

            /* The rung runs again on a store that already lacks the keys. */
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + PayloadDimensionSeenForeignKeyDrop.Version, ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.False(await KeyPresentAsync(connection, dimTable, ct));
            }

            Assert.Equal(before, await StampFingerprintAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await TopVersionAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ARungThatCannotTakeItsLock_GivesWayWith55P03_LeavesTheStoreAtV325WithBothKeys_AndTheNextRunAppliesIt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await RewindToV325Async(connection, ct);
            await SeedAsync(connection, ct);
            var before = await StampFingerprintAsync(connection, ct);

            /* A session reads the plan dimension (ACCESS SHARE) and keeps its transaction open. The rung drops the text table's key
               first, then queues for the plan dimension behind that session until the rung's own lock_timeout gives up. */
            await using (var hold = await holder.BeginTransactionAsync(ct))
            {
                await using (var lockDimension = new NpgsqlCommand($"LOCK TABLE collect.{PayloadDimensions.QueryPlanDimTable} IN ACCESS SHARE MODE", holder, hold))
                {
                    await lockDimension.ExecuteNonQueryAsync(ct);
                }

                var log = new CapturingTestLogger();
                var refused = await Assert.ThrowsAsync<PostgresException>(() => PgMigrations.MigrateAsync(connection, log, ct));

                Assert.True(PostgresErrorCodes.LockNotAvailable == refused.SqlState, refused.SqlState + ": " + refused.MessageText + "\n" + log.Joined);

                /* The whole rung rolled back: the text table's key, dropped before the wait, is there again, and the store is not stamped V326. */
                foreach (var dimTable in PayloadDimensions.DimTables)
                {
                    Assert.True(await KeyPresentAsync(connection, dimTable, ct), dimTable + " lost its key in a rung that rolled back");
                }

                Assert.Equal(PayloadDimensionSeenForeignKeyDrop.Version - 1, await TopVersionAsync(connection, ct));

                /* The session that held the lock went on: its transaction is alive and reads the dimension. */
                await using (var read = new NpgsqlCommand($"SELECT count(*) FROM collect.{PayloadDimensions.QueryPlanDimTable}", holder, hold))
                {
                    Assert.Equal(3L, Convert.ToInt64(await read.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
                }

                await hold.RollbackAsync(ct);
            }

            /* The retry of the start: the lock is free and the rung applies. */
            var applied = await PgMigrations.MigrateAsync(connection, ct);

            Assert.Equal(StorageVersion.SchemaVersion - PayloadDimensionSeenForeignKeyDrop.Version + 1, applied);
            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.False(await KeyPresentAsync(connection, dimTable, ct));
            }

            Assert.Equal(before, await StampFingerprintAsync(connection, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreAtTheTopRung_WhoseKeyWasPutBack_ReadsOneVersionBehind_AndLosesTheKeyAtTheNextStart()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await SeedAsync(connection, ct);
            var before = await StampFingerprintAsync(connection, ct);

            /* The store is stamped at the top rung and an operator puts one key back (the admin.md step before a rollback), so the rung does not run again. */
            await ExecAsync(connection, PayloadDimensionSeen.ForeignKeySql(PayloadDimensions.QueryPlanDimTable), ct);
            Assert.True(await KeyPresentAsync(connection, PayloadDimensions.QueryPlanDimTable, ct));
            Assert.False(await KeyPresentAsync(connection, PayloadDimensions.QueryTextDimTable, ct));
            Assert.Equal(PayloadDimensionSeenForeignKeyDrop.Version - 1, await ProbedVersionAsync(connection, ct));

            var log = new CapturingTestLogger();
            var applied = await PgMigrations.MigrateAsync(connection, log, ct);

            Assert.Equal(0, applied);
            Assert.False(await KeyPresentAsync(connection, PayloadDimensions.QueryPlanDimTable, ct), log.Joined);
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            Assert.Equal(before, await StampFingerprintAsync(connection, ct));
            var named = LinesNaming(log);
            Assert.Single(named);
            Assert.StartsWith("Information:", named[0], StringComparison.Ordinal);

            /* A start that finds no key changes nothing and logs nothing. */
            var quiet = new CapturingTestLogger();
            Assert.Equal(0, await PgMigrations.MigrateAsync(connection, quiet, ct));
            Assert.Empty(LinesNaming(quiet));
            Assert.False(await PayloadDimensionSeenForeignKeyDrop.ReassertAsync(connection, logger: null, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AReassertThatCannotTakeItsLock_WarnsAndLeavesTheStartWhole_AndTheNextStartDropsTheKey()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);
            await ExecAsync(connection, PayloadDimensionSeen.ForeignKeySql(PayloadDimensions.QueryTextDimTable), ct);

            /* A session holds ACCESS SHARE on the stamp table (a long read), so the drop's ACCESS EXCLUSIVE queues behind it until the drop's own lock_timeout gives up. */
            await using (var hold = await holder.BeginTransactionAsync(ct))
            {
                await using (var lockStamps = new NpgsqlCommand($"LOCK TABLE {PayloadDimensionSeen.TableName(PayloadDimensions.QueryTextDimTable)} IN ACCESS SHARE MODE", holder, hold))
                {
                    await lockStamps.ExecuteNonQueryAsync(ct);
                }

                var log = new CapturingTestLogger();
                var applied = await PgMigrations.MigrateAsync(connection, log, ct);

                Assert.Equal(0, applied);
                Assert.True(await KeyPresentAsync(connection, PayloadDimensions.QueryTextDimTable, ct), "the drop could not take its lock, so the key stays");
                var named = LinesNaming(log);
                Assert.Single(named);
                Assert.StartsWith("Warning:", named[0], StringComparison.Ordinal);
                Assert.Contains(PayloadDimensionSeenForeignKeyDrop.DropSql, named[0], StringComparison.Ordinal);
                Assert.Equal(1L, Convert.ToInt64(await ScalarAsync(connection, "SELECT 1", ct), CultureInfo.InvariantCulture));
                await hold.RollbackAsync(ct);
            }

            await PgMigrations.MigrateAsync(connection, ct);
            Assert.False(await KeyPresentAsync(connection, PayloadDimensions.QueryTextDimTable, ct));
            Assert.Equal(StorageVersion.SchemaVersion, await ProbedVersionAsync(connection, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task AStoreBelowV298_WithNoStampTablesAndSoNoKeys_DoesNotReadAsV326()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await PgMigrations.MigrateAsync(connection, ct);

            /* A store at V297 has no stamp tables, so it holds no key either: the keys' absence alone does not make it a V326 store. */
            await RungRewindArtifacts.DropSentinelsAboveAsync(connection, 297, ct);
            await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version > 297", ct);
            foreach (var dimTable in PayloadDimensions.DimTables)
            {
                Assert.False((bool)(await ScalarAsync(connection, $"SELECT to_regclass('{PayloadDimensionSeen.TableName(dimTable)}') IS NOT NULL", ct))!);
            }

            Assert.False((bool)(await ScalarAsync(connection, PayloadDimensionSeenForeignKeyDrop.ForeignKeyPresentSql, ct))!);
            Assert.True(await ProbedVersionAsync(connection, ct) < PayloadDimensionSeenForeignKeyDrop.Version, "a store with no stamp tables read as V326");
            Assert.False(await PayloadDimensionSeenForeignKeyDrop.ReassertAsync(connection, logger: null, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store one rung behind: both keys are back and the version rows stop at V325.</summary>
    private static async Task RewindToV325Async(NpgsqlConnection connection, CancellationToken ct)
    {
        await RungRewindArtifacts.DropSentinelsAboveAsync(connection, PayloadDimensionSeenForeignKeyDrop.Version - 1, ct);
        await ExecAsync(connection, "DELETE FROM darling_schema_version WHERE version >= " + PayloadDimensionSeenForeignKeyDrop.Version, ct);
    }

    /// <summary>Three rows in each dimension, which the insert trigger stamps.</summary>
    private static async Task SeedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var dimTable in PayloadDimensions.DimTables)
        {
            await ExecAsync(
                connection,
                $"INSERT INTO collect.{dimTable} (digest, {PayloadDimensions.PayloadColumnOf(dimTable)}, last_seen) "
                + "SELECT sha256(('fk-drop-' || gs)::bytea), 'fk-drop-' || gs, timestamp '2026-11-01 10:00' + gs * interval '1 minute' FROM generate_series(1, 3) AS gs",
                ct);
        }
    }

    /* Every stamp of both tables, in a fixed order, as one string. */
    private static async Task<string> StampFingerprintAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var parts = PayloadDimensions.DimTables.Select(dimTable =>
            $"(SELECT '{dimTable}:' || count(*) || ':' || COALESCE(string_agg(encode(digest, 'hex') || '@' || last_seen, ',' ORDER BY digest), '') FROM {PayloadDimensionSeen.TableName(dimTable)})");
        var fingerprint = (string)(await ScalarAsync(connection, "SELECT " + string.Join(" || ';' || ", parts), ct))!;
        Assert.Contains(":3:", fingerprint, StringComparison.Ordinal);
        return fingerprint;
    }

    private static async Task<bool> KeyPresentAsync(NpgsqlConnection connection, string dimTable, CancellationToken ct) =>
        (bool)(await ScalarAsync(
            connection,
            $"SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE contype = 'f' AND conrelid = '{PayloadDimensionSeen.TableName(dimTable)}'::regclass AND conname = '{PayloadDimensionSeen.ForeignKeyName(dimTable)}')",
            ct))!;

    private static async Task AssertKeepsItsKeyAndStampIndexAsync(NpgsqlConnection connection, string dimTable, CancellationToken ct)
    {
        Assert.True(
            (bool)(await ScalarAsync(
                connection,
                $"SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE contype = 'p' AND conrelid = '{PayloadDimensionSeen.TableName(dimTable)}'::regclass AND conname = '{PayloadDimensionSeen.PrimaryKeyName(dimTable)}')",
                ct))!,
            dimTable + "'s stamp table lost its primary key");
        Assert.True(
            (bool)(await ScalarAsync(connection, $"SELECT to_regclass('collect.{PayloadDimensionSeen.LastSeenIndexName(dimTable)}') IS NOT NULL", ct))!,
            dimTable + "'s stamp table lost its last_seen index");
    }

    /* The log lines of the re-assert: the ones that name a stamp table's foreign key, apart from whatever else a start logs. */
    private static System.Collections.Generic.IReadOnlyList<string> LinesNaming(CapturingTestLogger log) =>
        log.Lines.Where(line => line.Contains("foreign key of a payload dimension stamp table", StringComparison.Ordinal)).ToList();

    private static async Task<int> TopVersionAsync(NpgsqlConnection connection, CancellationToken ct) =>
        Convert.ToInt32(await ScalarAsync(connection, "SELECT max(version) FROM darling_schema_version", ct), CultureInfo.InvariantCulture);

    private static async Task<int> ProbedVersionAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        var method = typeof(ViewerDataService).GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        await using var command = new NpgsqlCommand(ViewerDataService.StoreSchemaProbeSql, connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));

        var sentinels = new object[arity];
        for (var i = 0; i < arity; i++)
        {
            sentinels[i] = reader.GetBoolean(i);
        }

        return (int)method.Invoke(null, sentinels)!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
