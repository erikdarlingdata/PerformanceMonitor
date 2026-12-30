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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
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
            await StopSchedulerAsync(scratch.ConnectionString, ct);

            await ExecuteAsync(scratch.ConnectionString, "DROP TABLE collect.overview_baseline_entries", ct);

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
    public async Task ARunThatCrossesUtcMidnight_KeepsTheNextDaysPlanPartition_AndPassesTheEndOfRunCheck()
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
            await StopSchedulerAsync(scratch.ConnectionString, ct);

            var tomorrow = DateTime.UtcNow.AddDays(1);
            await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
            {
                await connection.OpenAsync(ct);
                var walk = await PlanContentPartitions.RunCreateAheadAsync(connection, tomorrow, NullLogger.Instance, ct);
                Assert.Null(walk.Failure);
            }

            await fixture.CheckResidueAsync(tomorrow);

            /* The same partition on a run that crossed no midnight is still residue. */
            await Assert.ThrowsAsync<LiveStoreResidueException>(async () => await fixture.CheckResidueAsync(tomorrow.AddDays(-1)));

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
            await StopSchedulerAsync(scratch.ConnectionString, ct);

            await fixture.DisposeAsync();

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>
    /// #10728: a store migrated before TimescaleDB holds <c>wait_stats_hourly</c> and <c>wait_stats_daily</c> as plain views. A test that
    /// converts <c>wait_stats</c> and runs the ensure sweep gets aggregates under those names, and dropping them through
    /// <see cref="LiveCleanupBatch.DropContinuousAggregatesAsync"/> has to leave the store as it began, with the plain views back.
    /// </summary>
    [Fact]
    public async Task DroppingTheAggregatesThatTookAPlainViewsName_PutsThePlainViewBack()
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
            Assert.SkipWhen(!fixture.TimescaleAvailable, "The live #10728 restore test needs TimescaleDB.");

            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await StopSchedulerAsync(scratch.ConnectionString, ct);
            Assert.False(await IsAggregateAsync(connection, "wait_stats_hourly", ct), "wait_stats is a plain table here, so the hourly rollup starts as a plain view");

            await PerformanceMonitor.Darling.Storage.TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await PerformanceMonitor.Darling.Storage.TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            Assert.True(await IsAggregateAsync(connection, "wait_stats_hourly", ct), "the sweep replaced the plain view with an aggregate");

            var batch = new LiveCleanupBatch(connection, publishResidue: false);
            await batch.DropContinuousAggregatesAsync(["wait_stats_daily", "wait_stats_hourly"], ct);

            Assert.Empty(batch.Residue);
            foreach (var view in new[] { "wait_stats_hourly", "wait_stats_daily" })
            {
                await using var kind = new NpgsqlCommand(
                    $"SELECT relkind::text FROM pg_class WHERE oid = to_regclass('collect.{view}')", connection);
                Assert.Equal("v", (string?)await kind.ExecuteScalarAsync(ct));
                Assert.False(await IsAggregateAsync(connection, view, ct), $"collect.{view} is the plain view again, not an aggregate");
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    private static async Task<bool> IsAggregateAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates "
            + $"WHERE view_schema = 'collect' AND view_name = '{view}')", connection);
        return (bool)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Stops the clone's TimescaleDB scheduler. A server without TimescaleDB has none, so it answers with an unknown schema.</summary>
    private static async Task StopSchedulerAsync(string connectionString, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        try
        {
            await ScratchPostgres.StopSchedulerAsync(connection, ct);
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.InvalidSchemaName)
        {
        }
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
