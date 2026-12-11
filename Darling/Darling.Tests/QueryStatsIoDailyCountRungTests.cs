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
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the fact mints a scratch database and drops the table in it. */

/// <summary>
/// #11247, rung V358: the table of stored per-day unique-query counts. Asserts what is true of this rung alone: the ladder holds it at its version under its
/// name, its SQL creates the table and changes nothing on a second run, and the table keeps one row for each server and day. The probe's ordinal for it is
/// checked with the viewer's schema gate tests.
/// </summary>
public sealed class QueryStatsIoDailyCountRungTests
{
    [Fact]
    public async Task TheRung_IsRegisteredAtItsVersion_CreatesTheTable_AndARerunKeepsTheRows()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live #11247 rung test.");
        var ct = TestContext.Current.CancellationToken;

        var rung = Assert.Single(PgMigrations.Scripts, m => m.Version == QueryStatsIoDailyCount.Version);
        Assert.Equal("query-stats-io-daily-count", rung.Name);

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var bodySucceeded = false;
        try
        {
            await Execute(connection, "DROP TABLE IF EXISTS collect.query_stats_io_daily_cnt", ct);
            await Execute(connection, rung.Sql, ct);
            await Execute(connection, "INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes) VALUES (1, TIMESTAMP '2026-01-05', 7)", ct);

            await Execute(connection, rung.Sql, ct);
            await using (var read = new NpgsqlCommand("SELECT unique_hashes, counted_at IS NOT NULL FROM collect.query_stats_io_daily_cnt WHERE server_id = 1", connection))
            await using (var reader = await read.ExecuteReaderAsync(ct))
            {
                Assert.True(await reader.ReadAsync(ct));
                Assert.Equal(7, reader.GetInt32(0));
                Assert.True(reader.GetBoolean(1));
                Assert.False(await reader.ReadAsync(ct));
            }

            var duplicate = await Assert.ThrowsAsync<PostgresException>(() => Execute(
                connection, "INSERT INTO collect.query_stats_io_daily_cnt (server_id, bucket, unique_hashes) VALUES (1, TIMESTAMP '2026-01-05', 8)", ct));
            Assert.Equal(PostgresErrorCodes.UniqueViolation, duplicate.SqlState);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static async Task Execute(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
