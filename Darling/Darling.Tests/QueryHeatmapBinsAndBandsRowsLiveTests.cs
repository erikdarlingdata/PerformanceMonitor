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
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which cell of the query heatmap a row lands in: its bin, its magnitude band, the cells a cap keeps, and the query that names it.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class QueryHeatmapBinsAndBandsRowsLiveTests
{
    private const int ServerId = 1;
    private const string Database = "HeatmapDb";

    /* Seven does not divide the distance between the Unix epoch and the other common bin origins, so a wrong origin moves every bin. */
    private const int BinMinutes = 7;

    [Fact]
    public async Task ARow_LandsInItsEpochBinAndItsBand_AndACapKeepsTheNewestBins()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap bin and band test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var binTicks = TimeSpan.FromMinutes(BinMinutes).Ticks;
        var sinceEpoch = LiveClock.Now().AddHours(-2).Ticks - DateTime.UnixEpoch.Ticks;
        var bin = new DateTime(DateTime.UnixEpoch.Ticks + sinceEpoch / binTicks * binTicks, DateTimeKind.Unspecified);
        var previousBin = bin.AddMinutes(-BinMinutes);
        var start = bin.AddMinutes(-3 * BinMinutes);
        var end = bin.AddMinutes(2 * BinMinutes);

        /* Microseconds of one execution: the last value of each band and the first of the next. */
        long[] elapsed = [999, 1_000, 9_999, 10_000, 99_999, 100_000, 999_999, 1_000_000, 9_999_999, 10_000_000, 99_999_999, 100_000_000];
        foreach (var value in elapsed)
        {
            await SeedAsync(connection, bin, 1, value, ct);
        }

        await SeedAsync(connection, bin.AddMilliseconds(-1), 1, 10, ct);
        await SeedAsync(connection, bin.AddMinutes(BinMinutes), 0, 10, ct);
        await SeedAsync(connection, start, 1, 10, ct);
        await SeedAsync(connection, end, 1, 10, ct);
        await SeedAsync(connection, end.AddSeconds(1), 1, 100_000_000, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<(DateTime Bin, int Band, long Queries)[]> CellsAsync(HeatmapMetric metric, int limit) =>
            (await DarlingQueryHeatmapReader.GetQueryHeatmapAsync(
                postgres, ServerId, metric, start, end, DatabaseFilter.All, BinMinutes, limit, 120, ct))
            .OrderByDescending(c => c.TimeBucket).ThenBy(c => c.BucketIndex)
            .Select(c => (c.TimeBucket, c.BucketIndex, c.QueryCount)).ToArray();

        (DateTime, int, long)[] duration =
        [
            (end, 0, 1), (bin, 0, 1), (bin, 1, 2), (bin, 2, 2), (bin, 3, 2), (bin, 4, 2), (bin, 5, 2), (bin, 6, 1), (previousBin, 0, 1),
        ];
        Assert.Equal(duration, await CellsAsync(HeatmapMetric.Duration, 100));
        Assert.Equal(duration[..3], await CellsAsync(HeatmapMetric.Duration, 3));

        /* The row with no execution is in no cell, also for the metric that is the execution count itself. */
        Assert.Equal([(end, 1, 1L), (bin, 1, 12L), (previousBin, 1, 1L)], await CellsAsync(HeatmapMetric.ExecutionCount, 100));
    }

    [Fact]
    public async Task ACell_IsNamedByTheMostExecutedRowOfItsQueries_WithTheTextOfThatRow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live heatmap cell name test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var bin = DateTime.SpecifyKind(LiveClock.Now().Date.AddDays(-1).AddHours(12), DateTimeKind.Unspecified);
        var inline = "SELECT inline /* " + new string('x', 80) + " */";
        byte[] digest = [1, 2, 3];
        await DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO query_text_dim (digest, query_text, last_seen) VALUES ($1, 'SELECT stored', $2)", digest, bin);

        /* The newer cell's top row has its text in the dimension, the older cell's has it inline. */
        await PlantAsync(bin.AddMinutes(10), "0xA", 3, "SELECT less", null);
        await PlantAsync(bin.AddMinutes(10), "0xA", 5, null, digest);
        await PlantAsync(bin.AddMinutes(10), "0xB", 4, "SELECT other", null);
        await PlantAsync(bin, "0xA", 2, "SELECT less", null);
        await PlantAsync(bin, "0xB", 9, inline, null);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var cells = await DarlingQueryHeatmapReader.GetQueryHeatmapAsync(
            postgres, ServerId, HeatmapMetric.ExecutionCount, bin.AddHours(-1), bin.AddHours(1), DatabaseFilter.All, 5, 100, 120, ct);
        Assert.Equal([(2L, "0xA", "SELECT stored"), (2L, "0xB", inline)],
            cells.OrderByDescending(c => c.TimeBucket).Select(c => (c.QueryCount, c.TopQueryHash, c.TopQueryText)));

        Task PlantAsync(DateTime at, string hash, long executions, string? text, byte[]? textDigest) =>
            StoreRowSeed.InsertAsync(connection, "query_stats", ServerId, "heatmap-bins", at, ct,
                ("database_name", Database), ("query_hash", hash), ("query_text", text), ("query_text_digest", textDigest),
                ("delta_execution_count", executions));
    }

    private static Task SeedAsync(NpgsqlConnection connection, DateTime at, long executions, long elapsedUs, CancellationToken ct) =>
        StoreRowSeed.InsertAsync(connection, "query_stats", ServerId, "heatmap-bins", at, ct,
            ("database_name", Database), ("query_hash", FormattableString.Invariant($"0x{at.Ticks % 1_000_000_000:X8}{elapsedUs:X8}")),
            ("query_text", "SELECT 1"), ("delta_execution_count", executions), ("delta_elapsed_time", elapsedUs));
}
