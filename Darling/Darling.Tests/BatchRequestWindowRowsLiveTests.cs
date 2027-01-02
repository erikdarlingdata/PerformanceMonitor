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
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: every fact mints its own scratch database through ScratchPostgres and never touches another test's rows,
   so the class is deliberately NOT [Collection("live-postgres")]. */
/// <summary>The batch request window is a rate per second over the rows with a known interval (#14673).</summary>
public sealed class BatchRequestWindowRowsLiveTests
{
    private const int ServerId = 888001;

    [Fact]
    public Task TheWindow_DividesEachDeltaByItsInterval_AndLeavesOutRowsWithoutOne() => RunAsync(async (scratch, connection, ct) =>
    {
        var start = new DateTime(2026, 7, 1, 10, 0, 0, DateTimeKind.Unspecified);
        foreach (var (server, second, delta, interval, counter) in new (int, int, long, int?, string)[]
        {
            (ServerId, 0, 6_000, 60, "Batch Requests/sec"),
            (ServerId, 60, 300, 10, "Batch Requests/sec"),
            (ServerId, 120, 999_999, 0, "Batch Requests/sec"),
            (ServerId, 180, 999_999, null, "Batch Requests/sec"),
            (ServerId, 240, -900, 10, "Batch Requests/sec"),
            (ServerId, 300, 999_999, 1, "Other"),
            (ServerId, -1, 999_999, 1, "Batch Requests/sec"),
            (ServerId, 1_800, 999_999, 1, "Batch Requests/sec"),
            (ServerId + 1, 0, 999_999, 1, "Batch Requests/sec"),
        })
        {
            await StoreRowSeed.InsertAsync(connection, "perfmon_stats", server, "HOST", start.AddSeconds(second), ct,
                ("counter_name", counter), ("delta_cntr_value", delta), ("sample_interval_seconds", interval));
        }

        await using var command = new NpgsqlCommand(PgAnomalyDetector.BatchRequestTileWindowSql, connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(start.AddMinutes(30));
        command.Parameters.AddWithValue(start.AddYears(-1));
        command.Parameters.AddWithValue(0);
        command.Parameters.AddWithValue(0);
        await using var reader = await command.ExecuteReaderAsync(ct);
        Assert.True(await reader.ReadAsync(ct));
        Assert.Equal(
            (start, 100m, 65m, 2L, start),
            (reader.GetDateTime(0), Math.Round(reader.GetDecimal(1), 6), Math.Round(reader.GetDecimal(2), 6), reader.GetInt64(3), reader.GetDateTime(4)));
        Assert.False(await reader.ReadAsync(ct));
    });

    private static async Task RunAsync(Func<ScratchPostgres, NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await body(scratch, connection, ct);
    }
}
