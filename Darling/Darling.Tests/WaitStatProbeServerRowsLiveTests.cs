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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>A server's wait types count as collected from its own rows, never from another server's.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class WaitStatProbeServerRowsLiveTests
{
    [Fact]
    public async Task AServerWithNoWaitRows_IsNotCollected_WhenAnotherServerIs()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live wait-stat probe test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await StoreRowSeed.InsertAsync(connection, "wait_stats", 1, "server-1", LiveClock.Now().AddHours(-1), ct, ("wait_type", "CXPACKET"));

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        Assert.True(await DarlingDataReader.HasAnyWaitStatAsync(postgres, 1, ct));
        Assert.False(await DarlingDataReader.HasAnyWaitStatAsync(postgres, 2, ct));
    }
}
