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

/// <summary>Which stored samples the table bloat read takes for each table, and which tables the row limit keeps.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgTableBloatReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_ReturnsOneServersTables_WithTheirSamplesBetweenTheWindowsEnds()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live table bloat read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string table, long heap, long bloat, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_table_bloat_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("database_name", "appdb"), ("schema_name", "public"), ("table_name", table), ("heap_bytes", heap), ("bloat_bytes_estimate", bloat),
                ("live_tuples", 1_000L), ("mods_since_analyze", 0L), ("estimate_unavailable", false));

        await Add(-1, "orders", 1, 1);
        await Add(0, "orders", 1_000, 100);
        await Add(30, "orders", 2_000, 200);
        await Add(60, "orders", 3_000, 300);
        await Add(61, "orders", 9_000, 900);

        await Add(10, "items", 5_000, 500);
        await Add(50, "items", 6_000, 600);
        await Add(5, "items", 7, 7, OtherServerId);
        await Add(55, "items", 8, 8, OtherServerId);

        await Add(0, "dropped_at_the_start", 4_000, 400);

        async Task<string[]> Read(int limit) =>
            (await DarlingPgTableBloatReader.GetPgTableBloatAsync(postgres, ServerId, Start, End, limit, ct))
            .Select(r => $"{r.TableName}: heap {r.FirstHeapBytes} to {r.HeapBytes}, bloat {r.FirstBloatBytesEstimate} to {r.BloatBytesEstimate}, {r.FirstSeenAt:HH:mm} to {r.MeasuredAt:HH:mm}, {r.SampleCount} samples")
            .ToArray();

        /* The sample at the window's start is the first size but is not counted as a sample of the window. */
        string[] expected =
        [
            "items: heap 5000 to 6000, bloat 500 to 600, 12:10 to 12:50, 2 samples",
            "orders: heap 1000 to 3000, bloat 100 to 300, 12:00 to 13:00, 2 samples",
        ];
        Assert.Equal(expected, await Read(50));
        Assert.Equal(expected.Take(1), await Read(1));
    }
}
