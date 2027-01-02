/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The fan-out rung (V80, #2472) on a store that already holds collection log rows.</summary>
/* #1776 own-store: the database is this class's own, made through ScratchPostgres. */
public sealed class CollectionLogFanoutRungLiveTests
{
    [Fact]
    public async Task ARowLoggedBeforeTheRung_HasNoFanOut_AndTheRungCanRunTwice()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live fan-out rung test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct, emptyStore: true);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        await PgMigrations.ApplyLadderForTestsAsync(connection, null, [.. PgMigrations.Scripts.Where(s => s.Version < 80)], 60, ct);
        await ExecAsync("INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES (1, 1, 'fanout', 'wait_stats', TIMESTAMP '2026-01-01 00:00:00', 12, 'SUCCESS', 0)");

        Assert.Equal(1, await PgMigrations.ApplyLadderForTestsAsync(connection, null, [.. PgMigrations.Scripts.Where(s => s.Version <= 80)], 60, ct));
        await ExecAsync(PgMigrations.Scripts.Single(s => s.Version == 80).Sql);

        await using var read = new NpgsqlCommand("SELECT fanout_item_count, slowest_item, slowest_item_ms FROM collect.v_collection_log WHERE log_id = 1", connection);
        await using var reader = await read.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.True(reader.IsDBNull(0), "the row reports a fan-out nobody measured");
        Assert.True(reader.IsDBNull(1), "the row names a slowest item nobody measured");
        Assert.True(reader.IsDBNull(2), "the row times a slowest item nobody measured");

        async Task ExecAsync(string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await command.ExecuteNonQueryAsync(ct);
        }
    }
}
