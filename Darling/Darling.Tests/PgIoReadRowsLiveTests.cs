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

/// <summary>Which stored samples the I/O read counts, and which combinations the row limit keeps.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgIoReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_CountsOneServersSamples_BetweenTheWindowsEnds()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live I/O read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string backend, long reads, double readMs, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_io_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("backend_type", backend), ("object_type", "relation"), ("context", "normal"),
                ("reads", reads), ("read_time_ms", readMs), ("stats_reset", null));

        await Add(-1, "client backend", 10, 1);
        await Add(0, "client backend", 100, 10);
        await Add(30, "client backend", 150, 15);
        await Add(60, "client backend", 170, 17);
        await Add(61, "client backend", 900, 90);
        await Add(15, "client backend", 5_000, 500, OtherServerId);
        await Add(45, "client backend", 9_000, 900, OtherServerId);

        await Add(0, "autovacuum worker", 1, 1);
        await Add(60, "autovacuum worker", 4, 3);
        await Add(0, "checkpointer", 50, 50);
        await Add(60, "checkpointer", 50, 50);

        async Task<string[]> Read(int limit) =>
            (await DarlingPgIoReader.GetPgIoAsync(postgres, ServerId, Start, End, limit, ct))
            .Select(r => $"{r.BackendType}: {r.Reads} reads, {r.ReadTimeMs} ms")
            .ToArray();

        string[] expected = ["client backend: 70 reads, 7 ms", "autovacuum worker: 3 reads, 2 ms"];
        Assert.Equal(expected, await Read(50));
        Assert.Equal(expected.Take(1), await Read(1));
    }
}
