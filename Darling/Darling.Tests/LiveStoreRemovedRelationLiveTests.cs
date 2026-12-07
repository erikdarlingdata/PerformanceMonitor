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
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10593: the shared-store residue check reports a relation a run REMOVED, not only one it added. A class that dropped a relation it
/// found and did not put it back left the next class on that store without it, and the check, which listed only additions, never named
/// the class that did it. These tests run the fixture's own establish and end-of-run check against a scratch database, so the removal
/// never touches the shared store.
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/>.</para>
/// </summary>
public sealed class LiveStoreRemovedRelationLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live #10593 residue-check tests.";

    [Fact]
    public async Task ARunThatRemovesARelationItFound_FailsTheEndOfRunCheck_AndNamesIt()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var bodySucceeded = false;
        try
        {
            var fixture = new LivePostgresStoreFixture();
            await fixture.EstablishAsync(scratch.ConnectionString);
            await ExecuteAsync(scratch.ConnectionString, "SELECT _timescaledb_functions.stop_background_workers()", tolerateFailure: true, ct);

            await ExecuteAsync(scratch.ConnectionString, "DROP TABLE collect.overview_baseline_entries", tolerateFailure: false, ct);

            var thrown = await Assert.ThrowsAsync<LiveStoreResidueException>(async () => await fixture.DisposeAsync());
            Assert.Contains("collect.overview_baseline_entries", thrown.Message, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    [Fact]
    public async Task ARunThatRemovesNothing_PassesTheEndOfRunCheck()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        var bodySucceeded = false;
        try
        {
            var fixture = new LivePostgresStoreFixture();
            await fixture.EstablishAsync(scratch.ConnectionString);
            await ExecuteAsync(scratch.ConnectionString, "SELECT _timescaledb_functions.stop_background_workers()", tolerateFailure: true, ct);

            await fixture.DisposeAsync();

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task ExecuteAsync(string connectionString, string sql, bool tolerateFailure, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        try
        {
            await command.ExecuteNonQueryAsync(ct);
        }
        catch (PostgresException) when (tolerateFailure)
        {
            /* No TimescaleDB on a plain rig: there is no scheduler to stop. */
        }
    }
}
