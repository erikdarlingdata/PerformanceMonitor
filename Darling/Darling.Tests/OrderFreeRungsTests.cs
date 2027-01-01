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
/// checks work from the SET of stamped ids, and the Viewer reads that set through <c>collect.darling_store_versions()</c> (V385) and falls back to its
/// frozen sentinel probe where the function is missing or refused.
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

            /* Denied first: PUBLIC has no EXECUTE, so a login without the grant gets null and the Viewer takes its sentinel probe. */
            await using (var denied = new ViewerDataService(roleConnectionString))
            {
                Assert.Null(await denied.TryReadStoreRungsAsync(ct));
                /* The probe tops out at V385 and this store is at V385. Feature gates read the answer as V385 (not null, which they read as "no"),
                   and the connect gate is told the answer is the probe's ceiling. */
                Assert.Equal(PgStoreVersionsFunction.Version, await denied.GetStoreSchemaVersionAsync(ct));
                var deniedRead = await denied.ReadStoreSchemaVersionAsync(ct);
                Assert.Equal(PgStoreVersionsFunction.Version, deniedRead.Version);
                Assert.True(deniedRead.FromProbeCeiling);
            }

            await ExecAsync(owner, $"GRANT EXECUTE ON FUNCTION collect.darling_store_versions() TO {role}", ct);
            await using var viewer = new ViewerDataService(roleConnectionString);
            var read = await viewer.TryReadStoreRungsAsync(ct);
            Assert.NotNull(read);
            Assert.Equal(expected, read!.OrderBy(v => v).ToList());
            Assert.Equal(StorageVersion.SchemaVersion, (await viewer.ReadStoreVersionAsync(ct)).Version);

            await using var asRole = new NpgsqlConnection(roleConnectionString);
            await asRole.OpenAsync(ct);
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

    /// <summary>On a store from before V385 the function is absent, the read says so with null, and the sentinel probe answers with the newest rung below V385 it maps.</summary>
    [Fact]
    public async Task AStoreWithoutTheFunction_FallsBackToTheSentinelProbe()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), SkipText);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct, emptyStore: true);
        await using var owner = new NpgsqlConnection(scratch.ConnectionString);
        await owner.OpenAsync(ct);
        await PgMigrations.MigrateAsync(owner, ct);
        await ExecAsync(owner, "DROP FUNCTION collect.darling_store_versions()", ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        Assert.Null(await viewer.TryReadStoreRungsAsync(ct));

        // The probe map is frozen at V385: each rung below it adds a sentinel and none after it does, so the probe answers the newest rung below V385 the ladder
        // holds. Read it from the ladder so the test holds on every branch that adds a rung below V385, with no per-rung edit.
        var newestProbedRung = PgMigrations.Scripts.Where(m => m.Version < PgStoreVersionsFunction.Version).Max(m => m.Version);
        Assert.Equal(newestProbedRung, await viewer.GetStoreSchemaVersionAsync(ct));
    }

    /// <summary>
    /// A store past a later rung whose function read failed (a timeout, a transient error, or a login with SELECT but no EXECUTE) falls to the sentinel probe,
    /// which cannot see past V385. The probe's ceiling answer stays V385 for the feature gates (a null would read as "no" for every gated feature), and is flagged
    /// so the connect gate does not refuse a fully upgraded store. A function read of V385 against a build that needs V386 is refused, and so is a probe answer
    /// below the ceiling.
    /// </summary>
    [Fact]
    public void TheSentinelProbeCeiling_StaysAVersionForFeatureGates_AndOnlyTheConnectGateLetsItPass()
    {
        var ceiling = ViewerDataService.ProbeAnswer(PgStoreVersionsFunction.Version);
        Assert.Equal(PgStoreVersionsFunction.Version, ceiling.Version);
        Assert.True(ceiling.FromProbeCeiling);

        var below = ViewerDataService.ProbeAnswer(PgHostStatsTable.Version);
        Assert.Equal(PgHostStatsTable.Version, below.Version);
        Assert.False(below.FromProbeCeiling);

        var required = PgStoreVersionsFunction.Version + 1;
        Assert.False(ViewerDataService.StoreIsBehind(ceiling, required), "the probe ceiling cannot tell a store past a later rung from a store at V385");
        Assert.True(ViewerDataService.StoreIsBehind(new ViewerDataService.StoreVersionRead(PgStoreVersionsFunction.Version, false), required), "a function read that says V385 is a store that lacks V386");
        Assert.True(ViewerDataService.StoreIsBehind(below, ViewerDataService.RequiredStoreSchemaVersion), "a store the probe places below the ceiling is refused");
        Assert.False(ViewerDataService.StoreIsBehind(new ViewerDataService.StoreVersionRead(null, false), required), "an unknown version fails open");
        Assert.False(ViewerDataService.StoreIsBehind(ceiling, PgStoreVersionsFunction.Version), "a store at the required version is not behind");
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
