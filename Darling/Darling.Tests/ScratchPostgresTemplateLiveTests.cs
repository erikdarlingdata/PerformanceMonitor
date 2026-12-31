using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: this class mints its own scratch databases through ScratchPostgres and never touches another test's
   rows, so it is deliberately NOT [Collection("live-postgres")]. */

/// <summary>
/// #7097: <see cref="ScratchPostgres.CreateAsync"/> clones a template this process migrated once. A clone must behave
/// like the store a test used to build for itself, and a test that needs an unmigrated database must still get one.
/// </summary>
public sealed class ScratchPostgresTemplateLiveTests
{
    private static string? BaseConnectionString()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live store-template tests (they mint their own scratch databases).");
        return baseConnectionString;
    }

    private static async Task<T> ScalarAsync<T>(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static string AdminOf(ScratchPostgres scratch) =>
        new NpgsqlConnectionStringBuilder(scratch.UnpinnedConnectionString) { Database = "postgres" }.ConnectionString;

    /// <summary>
    /// The state the 1,800 MigrateAsync call sites rely on: nothing left to apply, this build's newest rung in the
    /// journal, the database-default search_path set by the no-op call just as a real migrate sets it, and
    /// bare table names resolving on the next connection.
    /// </summary>
    [Fact]
    public async Task ADefaultStore_IsMigrated_AndItsMigrateAsyncIsANoOp_ThatStillSetsTheSearchPath()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);

        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            Assert.Equal(0, await PgMigrations.MigrateAsync(connection, ct));
        }

        Assert.Equal(
            PgMigrations.Scripts[^1].Version,
            await ScalarAsync<int>(scratch.ConnectionString, "SELECT max(version) FROM darling_schema_version", ct));
        Assert.Equal(
            (long)PgMigrations.Scripts.Count,
            await ScalarAsync<long>(scratch.ConnectionString, "SELECT count(*) FROM darling_schema_version", ct));
    }

    /// <summary>A second is a move inside one chunk, which TimescaleDB itself allows. The refusal names the helper to use.</summary>
    [Fact]
    public async Task AnUpdateOfCollectionTime_IsRefusedAtEveryHour_AndAnotherColumnIsNot()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        if (scratch.TimescaleEnabled)
        {
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
VALUES (1, 1, 'moved', 'wait_stats', TIMESTAMP '2026-01-10 12:00:00', 10, 'SUCCESS', 1)");
        await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.collection_log SET collection_time = collection_time, duration_ms = 20");

        var refused = await Assert.ThrowsAsync<PostgresException>(() =>
            DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE collect.collection_log SET collection_time = collection_time + interval '1 second'"));

        Assert.Equal(PostgresErrorCodes.RaiseException, refused.SqlState);
        Assert.Contains(nameof(DarlingMcpTestData.MoveRowsAsync), refused.MessageText, StringComparison.Ordinal);
    }

    /// <summary>
    /// TimescaleDB starts a scheduler on CREATE EXTENSION, which a clone never runs. Without one, a job the test
    /// schedules on its store would silently never run.
    /// </summary>
    [Fact]
    public async Task ADefaultStore_HasTheSchedulerAFreshStoreHas_SoItsJobsRun()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, scheduler: true);
        Assert.SkipUnless(scratch.TimescaleEnabled, "TimescaleDB is not available on this PostgreSQL.");

        var admin = AdminOf(scratch);
        var sql = $"SELECT count(*) FROM pg_stat_activity WHERE datname = '{scratch.DatabaseName}' AND backend_type = 'TimescaleDB Background Worker Scheduler'";
        var deadline = DateTime.UtcNow.AddSeconds(30);
        long schedulers;
        do
        {
            schedulers = await ScalarAsync<long>(admin, sql, ct);
            if (schedulers == 1)
            {
                break;
            }

            await Task.Delay(100, ct);
        }
        while (DateTime.UtcNow < deadline);

        Assert.Equal(1L, schedulers);
    }

    /// <summary>The opt-out: an unmigrated store really applies the whole ladder, and the plain path stays empty too.</summary>
    [Fact]
    public async Task AnEmptyStore_AppliesTheWholeLadder_AndPlainPostgresIsEmptyToo()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;

        await using (var plain = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, plainPostgres: true))
        {
            Assert.False(plain.TimescaleEnabled);
            Assert.False(await ScalarAsync<bool>(plain.ConnectionString, "SELECT to_regnamespace('collect') IS NOT NULL", ct));
        }

        await using var empty = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(empty.ConnectionString);
        await connection.OpenAsync(ct);
        Assert.Equal(PgMigrations.Scripts.Count, await PgMigrations.MigrateAsync(connection, ct));
    }

    /// <summary>
    /// A template nobody can connect to: a session in the source fails every clone, and the launcher must not start a
    /// scheduler there. An autovacuum worker is the one backend <c>ALLOW_CONNECTIONS false</c> does not keep out, and a
    /// freshly migrated database draws one soon; <c>CREATE DATABASE</c> ends it before it clones, so it is not counted,
    /// while a client session or a scheduler still is. A sweep in another process can drop it, and this process recovers.
    /// The base string carries its own application name, so this test has a template of its own: dropping the one the
    /// tests running beside it clone would prove nothing more and slow them down.
    /// </summary>
    [Fact]
    public async Task TheTemplate_IsClosedAndSessionFree_AndALostTemplateIsRebuilt()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;
        var ownBase = new NpgsqlConnectionStringBuilder(baseConnectionString) { ApplicationName = nameof(ScratchPostgresTemplateLiveTests) }.ConnectionString;

        await using var first = await ScratchPostgres.CreateAsync(ownBase, ct);
        var template = await ScratchPostgres.GetTemplateAsync(ownBase, ct);
        var admin = AdminOf(first);
        Assert.True(ScratchPostgres.IsRemembered(template.Name));
        Assert.True(ScratchDatabaseSweep.IsFactoryName(template.Name));

        Assert.False(await ScalarAsync<bool>(admin, $"SELECT datallowconn FROM pg_database WHERE datname = '{template.Name}'", ct));
        Assert.False(await ScalarAsync<bool>(admin, $"SELECT datistemplate FROM pg_database WHERE datname = '{template.Name}'", ct));
        Assert.Equal(0L, await ScalarAsync<long>(admin, $"SELECT count(*) FROM pg_stat_activity WHERE datname = '{template.Name}' AND backend_type <> 'autovacuum worker'", ct));

        await ScratchPostgres.DropRememberedAsync(template.Name);
        Assert.False(ScratchPostgres.IsRemembered(template.Name));

        await using var second = await ScratchPostgres.CreateAsync(ownBase, ct);
        await using var migrate = new NpgsqlConnection(second.ConnectionString);
        await migrate.OpenAsync(ct);
        Assert.Equal(0, await PgMigrations.MigrateAsync(migrate, ct));

        var rebuilt = await ScratchPostgres.GetTemplateAsync(ownBase, ct);
        Assert.NotEqual(template.Name, rebuilt.Name);
    }

    /// <summary>
    /// A template build that fails is not cached: the next call builds again instead of failing every test left in the
    /// process. The role does not exist, so the build fails at its first connect, on any cluster; the application name
    /// and the role give it a template key of its own. A cached failure would hand back the same exception object, a
    /// second build throws a new one, so nothing here depends on timing.
    /// </summary>
    [Fact]
    public async Task AFailedTemplateBuild_IsNotCached_AndTheNextCallBuildsAgain()
    {
        var baseConnectionString = BaseConnectionString();
        var ct = TestContext.Current.CancellationToken;
        var failing = new NpgsqlConnectionStringBuilder(baseConnectionString)
        {
            Username = "no_such_role_7097",
            ApplicationName = nameof(AFailedTemplateBuild_IsNotCached_AndTheNextCallBuildsAgain),
            Timeout = 5,
        }.ConnectionString;

        try
        {
            var first = await Assert.ThrowsAnyAsync<Exception>(() => ScratchPostgres.GetTemplateAsync(failing, ct));
            var second = await Assert.ThrowsAnyAsync<Exception>(() => ScratchPostgres.GetTemplateAsync(failing, ct));
            Assert.NotSame(first, second);
        }
        finally
        {
            ScratchPostgres.ForgetRememberedFor(failing);
        }
    }
}
