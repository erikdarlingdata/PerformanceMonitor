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

/* #1776 own-store: the test mints its store through ScratchPostgres. */
public sealed class DarlingMcpTestDataLiveTests
{
    /// <summary>#14201: a row stored a minute after a chunk starts moves two minutes back, into the chunk before.</summary>
    [Fact]
    public async Task ARowMovedBackAcrossAChunkBoundary_IsStoredAtItsNewTime()
    {
        var baseCs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseCs), "Set DARLING_TEST_PG to run the row move test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseCs!, ct);
        Assert.SkipUnless(scratch.TimescaleEnabled, "The row move test needs TimescaleDB.");
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* A far future day: no retention or compression job touches its chunk. */
        var midnight = new DateTime(2100, 1, 10, 0, 0, 0, DateTimeKind.Unspecified);
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status) VALUES (1, 1, 'moved', 'wait_stats', $1, 'SUCCESS')",
            midnight.AddMinutes(1));
        var before = await ReadAsync();

        await DarlingMcpTestData.AgeRowsAsync(connection, ct, "collect.collection_log", minutes: 2, "log_id = 1");

        var after = await ReadAsync();
        Assert.Equal(midnight.AddMinutes(1), before.Time);
        Assert.Equal(midnight.AddMinutes(-1), after.Time);
        Assert.Equal("moved", after.Name);
        Assert.NotEqual(before.Chunk, after.Chunk);

        async Task<(DateTime Time, string Name, string Chunk)> ReadAsync()
        {
            await using var command = new NpgsqlCommand("SELECT collection_time, server_name, tableoid::regclass::text FROM collect.collection_log WHERE log_id = 1", connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            var row = (reader.GetDateTime(0), reader.GetString(1), reader.GetString(2));
            Assert.False(await reader.ReadAsync(ct));
            return row;
        }
    }
}
