/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database. */
/// <summary>The block that closes the personal token table to every role but its owner, run on a store.</summary>
public sealed class PersonalTokenRevokeBlockLiveTests
{
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task ARoleNameWithAQuote_StillLosesItsGrant_AndSoDoesEveryoneElse()
    {
        await OnAStoreAsync(async (store, _, ct) =>
        {
            /* Roles belong to the cluster, so the name is this run's own. */
            var role = "tok'" + Guid.NewGuid().ToString("N")[..12];
            await ExecAsync(store, $"CREATE ROLE \"{role}\"", ct);
            try
            {
                await ExecAsync(store, $"GRANT SELECT ON config.mcp_personal_token TO \"{role}\", PUBLIC", ct);
                Assert.Equal(true, await MayReadAsync(store, role, ct));

                await ExecAsync(store, PersonalTokenSchema.ReassertPermissionsSql("config", role, "no_viewer", "no_web", "no_mcp"), ct);

                Assert.Equal(false, await MayReadAsync(store, role, ct));
            }
            finally
            {
                await ExecAsync(store, $"DROP OWNED BY \"{role}\"; DROP ROLE \"{role}\"", CancellationToken.None);
            }
        });
    }

    private static Task<object?> MayReadAsync(NpgsqlConnection store, string role, CancellationToken ct) =>
        ScalarAsync(store, $"SELECT has_table_privilege('{role.Replace("'", "''", StringComparison.Ordinal)}', 'config.mcp_personal_token', 'SELECT')", ct);

    private static async Task OnAStoreAsync(Func<NpgsqlConnection, string, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(ConnectionString!, ct);
        await using var store = new NpgsqlConnection(scratch.ConnectionString);
        await store.OpenAsync(ct);
        await PgMigrations.MigrateAsync(store, ct);

        var bodySucceeded = false;
        try
        {
            await body(store, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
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
