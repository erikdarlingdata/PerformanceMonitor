/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12859: the start pass builds the wait index on its hypertable, and the background step rebuilds the plain tables' indexes
/// that a stop left invalid. #1776 own-store: the test mints its own scratch database.
/// </summary>
public sealed class WindowReadIndexesLiveTests
{
    private static string? BaseConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task TheWindowReadIndexes_AreBuilt_AndACancelledConcurrentBuildIsRebuilt()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await TuningStartPasses.ConvergeAsync(connection, ct);
            Assert.True(await ValidAsync(connection, "collect.idx_wait_stats_qds", ct), "the start pass builds the wait index");

            foreach (var name in new[] { "collect.idx_query_store_hints_identity", "collect.idx_query_tag_sightings_key_seen", "collect.ix_query_store_hash_hourly_hour_hash", "collect.ix_query_store_hash_daily_day_hash" })
            {
                var spec = QueryStoreBackgroundIndexes.All.Single(s => s.IndexName == name);

                /* An older snapshot parks the concurrent build, with its invalid index already in the catalog. */
                await using var holder = new NpgsqlConnection(scratch.ConnectionString);
                await holder.OpenAsync(ct);
                await ExecAsync(holder, "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT txid_current()", ct);

                await using (var building = new NpgsqlConnection(scratch.ConnectionString))
                {
                    await building.OpenAsync(ct);
                    using var stopping = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    var build = QueryStoreBackgroundIndexes.EnsureAsync(building, spec, NullLogger.Instance, stopping.Token);
                    await TestWait.UntilAsync(
                        async () => await ValidAsync(connection, name, ct) == false,
                        "the parked build's invalid index", TimeSpan.FromSeconds(30), ct);
                    await stopping.CancelAsync();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => build);
                }

                await ExecAsync(holder, "ROLLBACK", ct);
                Assert.False(await ValidAsync(connection, name, ct), name + " is left invalid by the stop");

                await using var source = NpgsqlDataSource.Create(scratch.ConnectionString);
                await QueryStoreBackgroundIndexes.RunDelayedAsync(source, NullLogger.Instance, TimeSpan.Zero, [spec], ct);
                Assert.True(await ValidAsync(connection, name, ct), name + " is rebuilt by the background step");
            }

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

    /* Null when there is no index of that name. */
    private static async Task<bool?> ValidAsync(NpgsqlConnection connection, string name, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("SELECT i.indisvalid FROM pg_index AS i WHERE i.indexrelid = to_regclass($1)", connection);
        command.Parameters.AddWithValue(name);
        return await command.ExecuteScalarAsync(ct) as bool?;
    }
}
