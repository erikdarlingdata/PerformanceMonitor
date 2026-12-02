/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the test mints its own source database through ScratchPostgres and never touches the process's store template. */

/// <summary>
/// #10274: a clone that PostgreSQL refuses with 55006 (a session is connected to the source) must say which sessions those
/// were. The source here is a database the test creates and holds a connection to, so the refusal is on purpose and the
/// process's real template is never involved. PostgreSQL waits about 5 seconds for the holder to leave before it refuses.
/// </summary>
[Collection("timing")]
public sealed class ScratchPostgresTemplateHolderTests
{
    private const string HolderApplicationName = "darling-test-template-holder-10274";

    [Fact]
    public async Task CloneRefusedWith55006_NamesTheSessionHoldingTheSource()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live scratch database tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var source = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        var holderString = new NpgsqlConnectionStringBuilder(source.ConnectionString)
        {
            ApplicationName = HolderApplicationName,
            Pooling = false,
        }.ConnectionString;

        var bodySucceeded = false;
        try
        {
            await using (var holder = new NpgsqlConnection(holderString))
            {
                await holder.OpenAsync(ct);

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => ScratchPostgres.MintAsync(baseConnectionString!, source.DatabaseName, "55006 diagnostic test", ct));

                Assert.Contains("55006", ex.Message);
                Assert.Contains(HolderApplicationName, ex.Message);
                var inner = Assert.IsType<PostgresException>(ex.InnerException);
                Assert.Equal(PostgresErrorCodes.ObjectInUse, inner.SqlState);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(source.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
