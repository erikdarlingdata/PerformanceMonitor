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
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12534: <c>TimescaleSupport.WarmCollectionHealthHourlyAsync</c> has two filtered catches. A <c>55P03</c> (the policy's own first refresh holds the
/// aggregate's lock, and TimescaleDB raises rather than waits) logs at Information and returns false. Any other failure is a Warning. Both catches
/// carry a <c>when</c> filter, so the compiler does not hold their order: with the general catch first a busy lock would log a Warning on every start.
///
/// <para>The 55P03 is staged for real: another connection holds ACCESS EXCLUSIVE on the raw collection log, which the refresh reads, and the
/// warmup's connection gives up a lock wait after half a second. With the lock gone the same call refreshes, so the false came from the lock and not
/// from the warmup's state gates.</para>
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): the test mints its own scratch database through <see cref="ScratchPostgres"/> and drops it whole.</para>
/// </summary>
public sealed class WarmCollectionHealthBusyLockLiveTests
{
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #12534 test.";

    private const int ServerId = 12534;

    [Fact]
    public async Task ABusyRefreshLock_IsLoggedAtInformation_ReturnsFalse_AndLogsNoWarning()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = await BuildStoreAsync(scratch, ct);

        var bodySucceeded = false;
        NpgsqlConnection? holder = null;
        NpgsqlConnection? product = null;
        try
        {
            var now = LiveClock.Now();
            await SeedCollectionLogAsync(connection, now, ct);

            holder = new NpgsqlConnection(scratch.ConnectionString);
            await holder.OpenAsync(ct);
            await holder.BeginTransactionAsync(ct);
            await ExecuteAsync(holder, "LOCK TABLE collect.collection_log IN ACCESS EXCLUSIVE MODE", ct);

            product = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { Options = "-c lock_timeout=500" }.ConnectionString);
            await product.OpenAsync(ct);

            var log = new CapturingTestLogger();
            var ran = await TimescaleSupport.WarmCollectionHealthHourlyAsync(product, log, now, ct);

            Assert.False(ran, $"a refresh that meets a busy lock steps aside. {log.Joined}");
            Assert.Equal(0, log.CountAtLevel(LogLevel.Warning));
            Assert.True(
                log.Lines.Count(line => line.StartsWith("Information:", StringComparison.Ordinal)
                    && line.Contains("#4812", StringComparison.Ordinal)
                    && line.Contains(TimescaleSupport.CollectionHealthHourlyView, StringComparison.Ordinal)
                    && line.Contains("being refreshed by its own policy", StringComparison.Ordinal)) == 1,
                $"a busy lock logs one Information line naming the view and #4812. {log.Joined}");

            /* The lock is the only thing that stopped it: once released, the same call refreshes. */
            await holder.DisposeAsync();
            holder = null;
            Assert.True(await TimescaleSupport.WarmCollectionHealthHourlyAsync(product, log, now, ct), $"with the lock gone the warmup refreshes. {log.Joined}");

            bodySucceeded = true;
        }
        finally
        {
            if (holder is not null)
            {
                await holder.DisposeAsync();
            }

            if (product is not null)
            {
                await product.DisposeAsync();
            }

            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>A store as the service leaves it after its sweeps: hypertables, the collection-log hypertable and every aggregate, with the
    /// background workers stopped so the policy cannot refresh the aggregate first. A skip or a throw closes the connection here.</summary>
    private static async Task<NpgsqlConnection> BuildStoreAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        try
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
            Assert.SkipWhen(!timescaleEnabled, "The live #12534 test needs TimescaleDB.");
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
            await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    /// <summary>One run an hour for five days, ending three hours before now, inside the warmup's eight day window.</summary>
    private static async Task SeedCollectionLogAsync(NpgsqlConnection connection, DateTime now, CancellationToken ct)
    {
        await using var seed = new NpgsqlCommand(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected, error_message)
SELECT 1253400000 + row_number() OVER (), $2, 'busy-lock-server', 'wait_stats', t, 1, 'SUCCESS', 5, NULL
FROM generate_series($1::timestamp - interval '5 days', $1::timestamp - interval '3 hours', interval '1 hour') AS t",
            connection) { CommandTimeout = 300 };
        seed.Parameters.AddWithValue(NpgsqlDbType.Timestamp, now);
        seed.Parameters.AddWithValue(ServerId);
        await seed.ExecuteNonQueryAsync(ct);
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
