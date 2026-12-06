/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own source database through ScratchPostgres and never touches the process's store template. */

/// <summary>
/// #10274: a clone that PostgreSQL refuses with 55006 (a session is connected to the source) must say which sessions those
/// were, and when the source is closed (<c>ALLOW_CONNECTIONS false</c>, as a store template is once built) must end them and
/// clone again. The source here is a database the test creates and holds a connection to, so the refusal is on purpose and the
/// process's real template is never involved. PostgreSQL waits about 5 seconds for the holder to leave before it refuses.
/// </summary>
[Collection("timing")]
public sealed class ScratchPostgresTemplateHolderTests
{
    private const string HolderApplicationName = "darling-test-template-holder-10274";

    [Fact]
    public async Task CloneRefusedWith55006_OfAnOpenSource_NamesTheSessionAndLeavesItAlone()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live scratch database tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var source = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var holderString = HolderConnectionString(source);

        var bodySucceeded = false;
        try
        {
            await using (var holder = new NpgsqlConnection(holderString))
            {
                await holder.OpenAsync(ct);

                var reported = new List<string>();
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => ScratchPostgres.MintAsync(baseConnectionString!, source.DatabaseName, "55006 diagnostic test", ct, holderReport: reported.Add));

                Assert.Contains("55006", ex.Message);
                Assert.Contains(HolderApplicationName, ex.Message);
                var inner = Assert.IsType<PostgresException>(ex.InnerException);
                Assert.Equal(PostgresErrorCodes.ObjectInUse, inner.SqlState);
                Assert.Contains(HolderApplicationName, Assert.Single(reported));

                /* An open source is another test's live database: its session is never ended. */
                await using var still = new NpgsqlCommand("SELECT 1", holder);
                Assert.Equal(1, await still.ExecuteScalarAsync(ct));
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(source.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task CloneRefusedWith55006_OfAClosedSource_EndsTheSessionAndClonesAgain()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live scratch database tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var source = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var holderString = HolderConnectionString(source);

        var bodySucceeded = false;
        try
        {
            await using (var holder = new NpgsqlConnection(holderString))
            {
                await holder.OpenAsync(ct);

                /* Closed the way the process template is after its build: new sessions are refused, the held one stays in. */
                await SetAllowConnectionsAsync(baseConnectionString!, source.DatabaseName, false, ct);

                var reported = new List<string>();
                await using var clone = await ScratchPostgres.MintAsync(
                    baseConnectionString!, source.DatabaseName, "55006 closed source test", ct, holderReport: reported.Add);

                await using (var exists = new NpgsqlConnection(baseConnectionString))
                {
                    await exists.OpenAsync(ct);
                    await using var probe = new NpgsqlCommand("SELECT count(*) FROM pg_database WHERE datname = $1", exists);
                    probe.Parameters.AddWithValue(clone.DatabaseName);
                    Assert.Equal(1L, await probe.ExecuteScalarAsync(ct));
                }

                Assert.Contains(HolderApplicationName, Assert.Single(reported));

                /* The holder was ended: its next command fails as a terminated or broken connection. */
                await using var next = new NpgsqlCommand("SELECT 1", holder);
                var ended = await Record.ExceptionAsync(() => next.ExecuteScalarAsync(ct));
                Assert.NotNull(ended);
                Assert.IsAssignableFrom<NpgsqlException>(ended);
                if (ended is PostgresException postgres)
                {
                    Assert.Equal(PostgresErrorCodes.AdminShutdown, postgres.SqlState);
                }
            }

            bodySucceeded = true;
        }
        finally
        {
            /* Open again so the cleanup connection, and the factory's drop, meet an ordinary database. */
            await SetAllowConnectionsAsync(baseConnectionString!, source.DatabaseName, true, CancellationToken.None);
            await LiveStoreCleanup.RunAsync(source.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static string HolderConnectionString(ScratchPostgres source) =>
        new NpgsqlConnectionStringBuilder(source.ConnectionString)
        {
            ApplicationName = HolderApplicationName,
            Pooling = false,
        }.ConnectionString;

    private static async Task SetAllowConnectionsAsync(string baseConnectionString, string database, bool allow, CancellationToken ct)
    {
        var builder = new NpgsqlConnectionStringBuilder(baseConnectionString) { Pooling = false };
        await using var admin = new NpgsqlConnection(builder.ConnectionString);
        await admin.OpenAsync(ct);
        await using var alter = new NpgsqlCommand($"ALTER DATABASE \"{database}\" WITH ALLOW_CONNECTIONS {(allow ? "true" : "false")}", admin);
        await alter.ExecuteNonQueryAsync(ct);
    }
}
