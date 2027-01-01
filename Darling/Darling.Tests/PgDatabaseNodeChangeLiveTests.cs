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
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #14506: a PostgreSQL node whose statistics were never reset reports <c>stats_reset</c> NULL, so only its start time shows that a
/// cluster endpoint failed over. Its lifetime counters are not new activity. A restart of one server keeps its answer.
/// </summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
[Collection("live-postgres")]
public sealed class PgDatabaseNodeChangeLiveTests
{
    private const int ServerId = -1_450_601;

    /// <summary>The counters of <c>app</c> read 0, 12 and 13. <c>steady</c> spills 2 bytes a step, so it leads only when the step to 12 counts nothing.</summary>
    [Theory]
    [InlineData(true, 1, "steady")]
    [InlineData(false, 13, "app")]
    public async Task AStepToAnotherNodeCountsNothing_AndARestartStillCounts(bool otherNode, long counted, string topDatabase)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the PostgreSQL node change tests.");

        var ct = TestContext.Current.CancellationToken;
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);

            var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            var start = end.AddHours(-1);
            var first = end.AddMinutes(-30);
            var firstNode = end.AddDays(-10);
            var nextStart = otherNode ? end.AddDays(-20) : first.AddMinutes(5);
            await SeedAsync(connection, first, firstNode, app: 0, steady: 0, ct);
            await SeedAsync(connection, first.AddMinutes(10), nextStart, app: 12, steady: 2, ct);
            await SeedAsync(connection, first.AddMinutes(20), nextStart, app: 13, steady: 4, ct);

            await using var store = NpgsqlDataSource.Create(new NpgsqlConnectionStringBuilder(scratch.ConnectionString)
            {
                SearchPath = "collect,config,public",
            }.ConnectionString);

            var rises = await DarlingPgDeadlockReader.GetCounterRisesAsync(store, ServerId, start, end, ct);
            var page = await DarlingPgDatabaseReader.GetPgDatabaseStatsPageAsync(store, ServerId, start, end, 10, ct);
            var counters = await DarlingPgDatabaseReader.GetPgDatabaseCountersAsync(store, ServerId, start, end, ct);
            var databaseTrend = await DarlingPgTrendReader.GetDatabaseTrendAsync(store, ServerId, "app", start, end, 1, ct);
            var serverTrend = await DarlingPgTrendReader.GetServerTrendAsync(store, ServerId, start, end, 1, ct);

            var read = new (string Read, long? Counted)[]
            {
                ("deadlock alert", rises.Single(r => r.Database == "app").Deadlocks),
                ("database page, deadlocks", page.Rows.Single(r => r.DatabaseName == "app").Deadlocks),
                ("database page, commits", page.Rows.Single(r => r.DatabaseName == "app").XactCommit),
                ("database counters", counters.Single(r => r.DatabaseName == "app").TupReturned),
                ("database trend, deadlocks", databaseTrend.Sum(p => p.Deadlocks)),
                ("database trend, commits", databaseTrend.Sum(p => p.XactCommit)),
                ("server trend", serverTrend.Sum(p => p.XactCommit)),
                ("fleet deadlocks", await FleetDeadlocksAsync(store, start, end, ct)),
            };

            Assert.Equal(read.Select(r => (r.Read, (long?)counted)), read);
            Assert.Equal(topDatabase, await DarlingPgTrendReader.GetTopDatabaseAsync(store, ServerId, start, end, ct));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (_, _) => await Task.CompletedTask);
            await scratch.DisposeAsync();
        }
    }

    private static async Task SeedAsync(NpgsqlConnection connection, DateTime at, DateTime serverStart, long app, long steady, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand("""
            INSERT INTO collect.pg_database_stats
                (collection_id, collection_time, server_id, server_name, database_name, xact_commit, xact_rollback, blks_read, blks_hit,
                 temp_files, temp_bytes, deadlocks, tup_returned, postmaster_start_time)
            VALUES
                (1, $1, $2, 'node-change', 'app', 100 + $4, 0, 0, 0, 0, $4, $4, $4, $3),
                (1, $1, $2, 'node-change', 'steady', 0, 0, 0, 0, 0, $5, 0, 0, $3)
            """, connection);
        command.Parameters.AddWithValue(at);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(serverStart);
        command.Parameters.AddWithValue(app);
        command.Parameters.AddWithValue(steady);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long?> FleetDeadlocksAsync(NpgsqlDataSource store, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = store.CreateCommand(DarlingFleetReader.FleetPgDeadlockSql);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            if (reader.GetInt32(0) == ServerId)
            {
                return reader.GetInt64(1);
            }
        }

        return null;
    }
}
