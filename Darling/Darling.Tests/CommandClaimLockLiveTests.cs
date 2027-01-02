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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>Two service instances share one command queue (#14673).</summary>
public sealed class CommandClaimLockLiveTests
{
    public class NoHost : System.Reflection.DispatchProxy
    {
        protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args) => throw new NotSupportedException();
    }

    [Fact]
    public Task AClaim_PassesOverTheRowAnotherInstanceIsClaiming() => RunAsync(async (scratch, connection, ct) =>
    {
        var ids = new long[2];
        for (var i = 0; i < ids.Length; i++)
        {
            await using var insert = new NpgsqlCommand("INSERT INTO config.config_command (command_type, status) VALUES ('reload', 'pending') RETURNING command_id", connection);
            ids[i] = Convert.ToInt64(await insert.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
        }

        await using var otherClaim = await connection.BeginTransactionAsync(ct);
        await using (var hold = new NpgsqlCommand("SELECT 1 FROM config.config_command WHERE command_id = $1 FOR UPDATE", connection, otherClaim))
        {
            hold.Parameters.AddWithValue(ids[0]);
            await hold.ExecuteScalarAsync(ct);
        }

        /* A claim that waits for the held row fails here after two seconds. */
        await using var postgres = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=2000" }.ConnectionString);
        var executor = new DarlingCommandExecutor(postgres, System.Reflection.DispatchProxy.Create<IDarlingCommandHost, NoHost>(), "instance-2");
        Assert.Equal(ids[1], (await executor.ClaimNextAsync(ct))?.CommandId);
        Assert.Null(await executor.ClaimNextAsync(ct));
        await otherClaim.RollbackAsync(ct);

        await using var read = new NpgsqlCommand("SELECT service_instance FROM config.config_command WHERE command_id = $1", connection);
        read.Parameters.AddWithValue(ids[1]);
        Assert.Equal("instance-2", await read.ExecuteScalarAsync(ct));
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }
}
