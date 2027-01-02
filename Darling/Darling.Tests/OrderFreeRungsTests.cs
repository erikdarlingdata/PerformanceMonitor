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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12180: from V376 on a rung id is a unique id and rungs land in any order. The applier runs every rung the store has no stamp for, the "behind" and "newer"
/// checks work from the SET of stamped ids, and the Viewer reads that set through <c>collect.darling_store_versions()</c> (V385). A store that
/// lacks the function is older than the Viewer, and one that refuses it has an unknown version (#14530).
/// </summary>
[Collection("live-postgres")]
public sealed class OrderFreeRungsTests
{
    private const string SkipText = "Set DARLING_TEST_PG to a Postgres connection string to run the order-free rung tests (each mints its own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static List<PgMigrations.Migration> DenseLadder()
        => PgMigrations.Scripts.Where(m => m.Version <= PgMigrations.DenseLadderTop).ToList();

    private static PgMigrations.Migration FakeRung(int version)
        => new(version, "order-free-fake-" + version, $"CREATE TABLE order_free_v{version} (id integer);");

    /// <summary>
    /// A store holding V1 to V375 and V380 (a rung that landed first) gets V376 to V379 from a ladder that holds V376 to V380, and V380 is not run again.
    /// On the maximum-based applier every one of them is skipped, because the store's maximum is already 380.
    /// </summary>
    [Fact]
    public async Task ARungThatLandedFirst_DoesNotHideTheLowerRungsOfALaterBuild_AndIsNotRunTwice()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var first = DenseLadder();
        first.Add(FakeRung(380));
        var appliedFirst = await PgMigrations.ApplyLadderForTestsAsync(connection, null, first, PgMigrations.MigrationCommandTimeoutSeconds, ct);
        Assert.Equal(first.Count, appliedFirst);

        var later = DenseLadder();
        for (var version = 376; version <= 380; version++)
        {
            later.Add(FakeRung(version));
        }

        var applied = await PgMigrations.ApplyLadderForTestsAsync(connection, null, later, PgMigrations.MigrationCommandTimeoutSeconds, ct);

        /* 380's table exists already, so a second run of its CREATE TABLE would have thrown; the count says it was skipped and the other four ran. */
        Assert.Equal(4, applied);
        var stamped = await ReadStampedAsync(connection, ct);
        Assert.Equal(Enumerable.Range(376, 5), stamped.Where(v => v > PgMigrations.DenseLadderTop).OrderBy(v => v));
        foreach (var version in new[] { 376, 377, 378, 379, 380 })
        {
            Assert.True(await TableExistsAsync(connection, "order_free_v" + version, ct), $"the V{version} rung's table is missing");
        }

        Assert.Equal(0, await PgMigrations.ApplyLadderForTestsAsync(connection, null, later, PgMigrations.MigrationCommandTimeoutSeconds, ct));
    }

    /// <summary>The pending set the lock-timeout path and the Viewer gate share: a store at this build's top id that lacks a lower rung is behind.</summary>
    [Fact]
    public void AStoreAtTheTopIdThatLacksALowerRung_IsBehind_AndAStoreWithAnUnknownIdIsNewer()
    {
        var ladder = new List<PgMigrations.Migration> { new(1, "one", "SELECT 1;"), new(2, "two", "SELECT 1;"), FakeRung(380), FakeRung(385) };

        var topWithoutThe380 = new HashSet<int> { 1, 2, 385 };
        Assert.Equal([380], PgMigrations.PendingRungs(ladder, topWithoutThe380).Select(m => m.Version));
        Assert.Equal(379, PgMigrations.EffectiveStoreVersion(ladder, topWithoutThe380));

        var complete = new HashSet<int> { 1, 2, 380, 385 };
        Assert.Empty(PgMigrations.PendingRungs(ladder, complete));
        Assert.Equal(385, PgMigrations.EffectiveStoreVersion(ladder, complete));

        var withUnknown = new HashSet<int> { 1, 2, 380, 385, 390 };
        Assert.Empty(PgMigrations.PendingRungs(ladder, withUnknown));
        Assert.Equal([390], PgMigrations.UnknownRungIds(withUnknown, ladder));

        /* A legacy store with a hole below its highest stamp keeps today's behaviour: nothing at or below the dense top re-runs. */
        var legacyHole = new HashSet<int> { 2 };
        Assert.Empty(PgMigrations.PendingRungs(new List<PgMigrations.Migration> { new(1, "one", "SELECT 1;"), new(2, "two", "SELECT 1;") }, legacyHole));
    }

    /// <summary>A login with USAGE on the store's schemas, EXECUTE on the function and no table privilege reads the set, and so does the Viewer built on it.</summary>
    [Fact]
    public async Task ALoginWithOnlyTheFunctionGrant_ReadsTheAppliedIds_AndTheViewerGateMapsTheStoreToTheTopVersion()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var owner = new NpgsqlConnection(scratch.ConnectionString);
        await owner.OpenAsync(ct);
        await PgMigrations.MigrateAsync(owner, ct);
        var expected = (await ReadStampedAsync(owner, ct)).OrderBy(v => v).ToList();

        var role = "order_free_" + Guid.NewGuid().ToString("N")[..8];
        const string password = "order-free-test-pw";
        var database = (string)(await ScalarAsync(owner, "SELECT current_database()", ct))!;
        await ExecAsync(owner, $"CREATE ROLE {role} LOGIN PASSWORD '{password}' NOSUPERUSER", ct);
        var bodySucceeded = false;
        try
        {
            await ExecAsync(owner, $"GRANT CONNECT ON DATABASE \"{database}\" TO {role}", ct);
            await ExecAsync(owner, $"GRANT USAGE ON SCHEMA collect, config TO {role}", ct);
            var roleConnectionString = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Username = role, Password = password, Pooling = false }.ConnectionString;

            /* Denied first: PUBLIC has no EXECUTE, so a login without the grant learns nothing about the store's age and is not refused. */
            await using (var denied = new ViewerDataService(roleConnectionString))
            {
                var deniedRead = await denied.ReadStoreVersionAsync(ct);
                Assert.Equal(new ViewerDataService.StoreVersionRead(null, FunctionMissing: false), deniedRead);
                Assert.Null(ViewerDataService.StoreVersionRefusal(deniedRead));
            }

            await ExecAsync(owner, $"GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO {role}", ct);
            await using var viewer = new ViewerDataService(roleConnectionString);
            Assert.Equal(StorageVersion.SchemaVersion, (await viewer.ReadStoreVersionAsync(ct)).Version);

            await using var asRole = new NpgsqlConnection(roleConnectionString);
            await asRole.OpenAsync(ct);
            await using (var ids = new NpgsqlCommand("SELECT * FROM collect.darling_store_versions()", asRole))
            await using (var reader = await ids.ExecuteReaderAsync(ct))
            {
                var read = new List<int>();
                while (await reader.ReadAsync(ct))
                {
                    read.Add(reader.GetInt32(0));
                }

                Assert.Equal(expected, read.OrderBy(v => v).ToList());
            }

            var refused = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync(asRole, "SELECT max(version) FROM collect.darling_schema_version", ct));
            Assert.Equal(PostgresErrorCodes.InsufficientPrivilege, refused.SqlState);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await ExecAsync(cleanup, $"DROP OWNED BY {role}", cleanupCt);
                await ExecAsync(cleanup, $"DROP ROLE IF EXISTS {role}", cleanupCt);
            });
        }
    }

    /// <summary>On a store from before V385 the function is absent, so the store is older than the Viewer and is refused.</summary>
    [Fact]
    public async Task AStoreWithoutTheFunction_IsRefusedAsOlder()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var owner = new NpgsqlConnection(scratch.ConnectionString);
        await owner.OpenAsync(ct);
        await PgMigrations.MigrateAsync(owner, ct);
        await ExecAsync(owner, "DROP FUNCTION collect.darling_store_versions()", ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var read = await viewer.ReadStoreVersionAsync(ct);
        Assert.Equal(new ViewerDataService.StoreVersionRead(null, FunctionMissing: true), read);
        Assert.NotNull(ViewerDataService.StoreVersionRefusal(read));
    }

    /// <summary>The gate refuses only a store it knows to be below the required version.</summary>
    [Fact]
    public void TheVersionGate_RefusesAStoreBelowTheRequiredVersion_AndNoOther()
    {
        var required = ViewerDataService.RequiredStoreSchemaVersion;
        Assert.NotNull(ViewerDataService.StoreVersionRefusal(new ViewerDataService.StoreVersionRead(required - 1, FunctionMissing: false)));
        Assert.Null(ViewerDataService.StoreVersionRefusal(new ViewerDataService.StoreVersionRead(required, FunctionMissing: false)));
        Assert.Null(ViewerDataService.StoreVersionRefusal(new ViewerDataService.StoreVersionRead(required + 1, FunctionMissing: false)));
    }

    /// <summary>
    /// #12180: the lock-wait give-up asks the applier's own question. A store that has V385 stamped but lacks a lower rung above V375 is behind, so the wait throws,
    /// where the old maximum rule read it as current and skipped the migration. A store with every rung reports up to date.
    /// </summary>
    [Fact]
    public async Task LockWaitExpiry_ThrowsForAStoreAtTheTopIdThatLacksALowerRung_AndReturnsFalseForACompleteStore()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var holder = new NpgsqlConnection(scratch.ConnectionString);
        await holder.OpenAsync(ct);
        await PgMigrations.MigrateAsync(holder, ct);
        var lowerRung = PgMigrations.Scripts.Where(m => m.Version > PgMigrations.DenseLadderTop).Min(m => m.Version);
        Assert.True(lowerRung < StorageVersion.SchemaVersion, "the ladder needs a rung above V375 below its top id");

        await using var waiter = new NpgsqlConnection(scratch.ConnectionString);
        await waiter.OpenAsync(ct);

        await using (var take = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", holder))
        {
            take.Parameters.AddWithValue(PgMigrations.MigrationLockKeyForTests);
            Assert.True(await take.ExecuteScalarAsync(ct) is true, "could not take the migration advisory lock to set up contention");
        }

        /* Every rung stamped: nothing to apply, so the give-up returns false instead of throwing. */
        Assert.False(await PgMigrations.TryAcquireMigrationLockForTestsAsync(waiter, logger: null, 1, ct));

        /* The top id stays stamped and one lower rung goes: the maximum is still the top, so only the set check sees the store is behind. */
        await ExecAsync(holder, $"DELETE FROM collect.darling_schema_version WHERE version = {lowerRung}", ct);
        var stamped = await ReadStampedAsync(holder, ct);
        Assert.Contains(StorageVersion.SchemaVersion, stamped);
        Assert.DoesNotContain(lowerRung, stamped);
        await Assert.ThrowsAsync<TimeoutException>(() => PgMigrations.TryAcquireMigrationLockForTestsAsync(waiter, logger: null, 1, ct));
    }

    private static async Task<List<int>> ReadStampedAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT version FROM collect.darling_schema_version", connection);
        await using var reader = await command.ExecuteReaderAsync(ct);
        var stamped = new List<int>();
        while (await reader.ReadAsync(ct))
        {
            stamped.Add(reader.GetInt32(0));
        }

        return stamped;
    }

    private static async Task<bool> TableExistsAsync(NpgsqlConnection connection, string table, CancellationToken ct)
        => (bool)(await ScalarAsync(connection, $"SELECT to_regclass('{table}') IS NOT NULL", ct))!;

    private static async Task<object?> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
