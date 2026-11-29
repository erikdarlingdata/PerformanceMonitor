/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>collect.export_straggler_count</c> against a real store: the start pass creates it, EXECUTE is not open to PUBLIC, the hourly pass
/// re-creates it after a DROP, and a login that is not the owner counts, through the function, the owner's open writing transaction that
/// <c>pg_stat_activity</c> hides from it. Runs in the <c>pg-cluster-roles</c> collection because it creates cluster roles.
/// </summary>
[Collection("pg-cluster-roles")]
public sealed class ExportStragglerCountFunctionLiveTests
{
    private const string StepName = "export straggler count";

    private static readonly string Password = "Sg-" + Convert.ToHexString(RandomNumberGenerator.GetBytes(16));

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static string Function => $"collect.{ExportStragglerCountFunction.FunctionName}({ExportStragglerCountFunction.ArgumentTypes})";

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 120 };
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static string ConnectionFor(string cs, string role, string applicationName) =>
        new NpgsqlConnectionStringBuilder(cs) { Username = role, Password = Password, Pooling = false, ApplicationName = applicationName }.ConnectionString;

    private static DarlingWorker.StoreObjectConvergenceStep Step() => DarlingWorker.StoreObjectConvergence.Single(s => s.Name == StepName);

    private static async Task RunStepAsync(NpgsqlConnection connection, bool hourly, CancellationToken ct)
    {
        var tally = new DarlingWorker.StoreObjectConvergenceTally();
        await DarlingWorker.RunStoreObjectConvergenceStepAsync(connection, Step(), tally, NullLogger.Instance, ct, hourly);
        Assert.True(tally.Failed.Count == 0, "The step failed: " + string.Join(", ", tally.Failed));
    }

    /// <summary>
    /// A scratch store with two logins: <c>owner</c> (not a superuser) owns <c>collect</c> and is the role the start pass runs as, like the
    /// role the collectors write as; <c>export</c> has USAGE on <c>collect</c> and nothing else. Both are dropped in the end.
    /// </summary>
    private static async Task WithStoreAsync(Func<NpgsqlConnection, string, string, string, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the export straggler count tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct, plainPostgres: true);
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var owner = "sg_owner_" + suffix;
        var export = "sg_export_" + suffix;
        var bodySucceeded = false;
        try
        {
            await using (var admin = new NpgsqlConnection(scratch.ConnectionString))
            {
                await admin.OpenAsync(ct);
                await ExecAsync(admin, $"CREATE ROLE {owner} LOGIN NOSUPERUSER PASSWORD '{Password}'", ct);
                await ExecAsync(admin, $"CREATE ROLE {export} LOGIN NOSUPERUSER PASSWORD '{Password}'", ct);
                await ExecAsync(admin, $"CREATE SCHEMA IF NOT EXISTS collect AUTHORIZATION {owner}", ct);
                await ExecAsync(admin, $"GRANT USAGE ON SCHEMA collect TO {export}", ct);
                try
                {
                    await using var asOwner = new NpgsqlConnection(ConnectionFor(scratch.ConnectionString, owner, "darling-test-owner"));
                    await asOwner.OpenAsync(ct);
                    await body(asOwner, scratch.ConnectionString, owner, export, ct);
                    bodySucceeded = true;
                }
                finally
                {
                    await ExecAsync(admin, $"DROP OWNED BY {owner}, {export}", ct);
                    await ExecAsync(admin, $"DROP ROLE {export}", ct);
                    await ExecAsync(admin, $"DROP ROLE {owner}", ct);
                }
            }
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>The start pass creates the function, owned by the role it runs as, and EXECUTE is not granted to PUBLIC.</summary>
    [Fact]
    public async Task TheStartPass_CreatesTheFunction_AndPublicCannotExecuteIt()
    {
        await WithStoreAsync(async (connection, cs, owner, export, ct) =>
        {
            await RunStepAsync(connection, hourly: false, ct);

            Assert.Equal(owner, await ScalarAsync<string>(connection, $"SELECT pg_catalog.pg_get_userbyid(p.proowner)::text FROM pg_catalog.pg_proc AS p WHERE p.oid = '{Function}'::regprocedure", ct));
            Assert.True(await ScalarAsync<bool>(connection, $"SELECT p.prosecdef FROM pg_catalog.pg_proc AS p WHERE p.oid = '{Function}'::regprocedure", ct));
            Assert.Equal(0L, await ScalarAsync<long>(connection,
                $"SELECT count(*) FROM pg_catalog.pg_proc AS p CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) AS a WHERE p.oid = '{Function}'::regprocedure AND a.grantee = 0", ct));
            Assert.False(await ScalarAsync<bool>(connection, $"SELECT has_function_privilege('{export}', '{Function}', 'EXECUTE')", ct));

            await using var denied = new NpgsqlConnection(ConnectionFor(cs, export, "darling-test-export"));
            await denied.OpenAsync(ct);
            var failure = await Assert.ThrowsAsync<PostgresException>(() => ScalarAsync<long>(denied, "SELECT collect.export_straggler_count(now(), 'x')", ct));
            Assert.Equal("42501", failure.SqlState);
        });
    }

    /// <summary>A dropped function comes back on the hourly pass, and a grant the export's deployment made survives a re-run of the step.</summary>
    [Fact]
    public async Task TheHourlyPass_RecreatesADroppedFunction_AndKeepsAnExistingGrant()
    {
        await WithStoreAsync(async (connection, cs, owner, export, ct) =>
        {
            await RunStepAsync(connection, hourly: false, ct);
            await ExecAsync(connection, $"GRANT EXECUTE ON FUNCTION {Function} TO {export}", ct);
            await RunStepAsync(connection, hourly: true, ct);
            Assert.True(await ScalarAsync<bool>(connection, $"SELECT has_function_privilege('{export}', '{Function}', 'EXECUTE')", ct));

            await ExecAsync(connection, $"DROP FUNCTION {Function}", ct);
            Assert.True(await ScalarAsync<bool>(connection, $"SELECT to_regprocedure('{Function}') IS NULL", ct));

            await RunStepAsync(connection, hourly: true, ct);
            Assert.False(await ScalarAsync<bool>(connection, $"SELECT to_regprocedure('{Function}') IS NULL", ct));
        });
    }

    /// <summary>
    /// The bug the function fixes: the export login, granted EXECUTE, counts 0 from <c>pg_stat_activity</c> while the owner holds an open
    /// writing transaction, because the view hides that session's state, backend_xid and xact_start from it. Through the function it counts 1.
    /// </summary>
    [Fact]
    public async Task ALoginGrantedExecute_CountsTheOwnersOpenWrite_ThatItCannotSeeInPgStatActivity()
    {
        await WithStoreAsync(async (connection, cs, owner, export, ct) =>
        {
            await RunStepAsync(connection, hourly: false, ct);
            await ExecAsync(connection, $"GRANT EXECUTE ON FUNCTION {Function} TO {export}", ct);

            await using var writer = new NpgsqlConnection(ConnectionFor(cs, owner, "darling-test-collector"));
            await writer.OpenAsync(ct);
            await using var transaction = await writer.BeginTransactionAsync(ct);
            await using (var write = new NpgsqlCommand("SELECT txid_current()", writer, transaction))
            {
                await write.ExecuteScalarAsync(ct);
            }

            await using var reader = new NpgsqlConnection(ConnectionFor(cs, export, "darling-test-export"));
            await reader.OpenAsync(ct);
            const string direct = """
                SELECT count(*) FROM pg_catalog.pg_stat_activity
                WHERE datname = current_database() AND pid <> pg_backend_pid()
                  AND application_name IS DISTINCT FROM 'darling-test-export'
                  AND backend_type = 'client backend' AND state <> 'idle'
                  AND backend_xid IS NOT NULL AND xact_start < now() + interval '10 minutes'
                """;
            Assert.Equal(0L, await ScalarAsync<long>(reader, direct, ct));
            Assert.Equal(1L, await ScalarAsync<long>(reader, "SELECT collect.export_straggler_count(now() + interval '10 minutes', 'darling-test-export')", ct));

            /* The caller's own application name is excluded, and a cutoff before the write's start counts nothing. */
            Assert.Equal(0L, await ScalarAsync<long>(reader, "SELECT collect.export_straggler_count(now() + interval '10 minutes', 'darling-test-collector')", ct));
            Assert.Equal(0L, await ScalarAsync<long>(reader, "SELECT collect.export_straggler_count(now() - interval '1 hour', 'darling-test-export')", ct));

            await transaction.RollbackAsync(ct);
            Assert.Equal(0L, await ScalarAsync<long>(reader, "SELECT collect.export_straggler_count(now() + interval '10 minutes', 'darling-test-export')", ct));
        });
    }
}
