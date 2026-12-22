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
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#12707: the Viewer's long-idle flag reads the idle-in-transaction duration, as the MCP band does.</summary>
/* #1776 own-store: this test mints its own scratch store database through ScratchPostgres. */
[Collection("live-postgres")]
public sealed class ViewerPostgresSessionStates12707LiveTests
{
    private const int ServerId = -1270701;
    private const string ServerName = "pg-viewer-session-12707";

    [Fact]
    public async Task ALongActiveQuery_IsNotFlaggedLongIdle()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #12707 viewer test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            var at = DateTime.UtcNow.AddMinutes(-20);
            await PgReads12707LiveTests.SeedSessionAsync(connection, ct, at, 1L, 101, "active", 2_400_000L, idle: false, ServerId, ServerName);
            await PgReads12707LiveTests.SeedSessionAsync(connection, ct, at.AddMinutes(1), 1L, 101, "idle in transaction", 1_000L, idle: true, ServerId, ServerName);

            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            var rows = await DarlingPgSessionStatesReader.GetPgSessionStatesAsync(postgres, ServerId, DateTime.UtcNow.AddHours(-1), DateTime.UtcNow, 25, ct);

            Assert.False(ViewerPostgresDisplay.SessionState(Assert.Single(rows)).IsLongIdleTransaction);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
