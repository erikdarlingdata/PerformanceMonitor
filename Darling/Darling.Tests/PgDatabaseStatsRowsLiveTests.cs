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

/// <summary>Which stored samples the database activity read counts, and which databases the row limit keeps.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgDatabaseStatsRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;

    [Fact]
    public async Task TheRead_CountsOneServersSamples_FromTheWindowsStartToItsEnd()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live database activity read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
        var end = start.AddHours(1);

        Task Add(int minute, long commits, string database = "appdb", int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_database_stats", server, "pm14673-" + server, start.AddMinutes(minute), ct,
                ("database_name", database), ("xact_commit", commits), ("blks_read", commits), ("stats_reset", null));

        await Add(-1, 10);
        await Add(0, 100);
        await Add(30, 150);
        await Add(60, 170);
        await Add(61, 900);
        await Add(0, 1, "quietdb");
        await Add(60, 3, "quietdb");
        await Add(20, 5_000, server: OtherServerId);
        await Add(40, 9_000, server: OtherServerId);
        await Add(20, 1, "otherdb", OtherServerId);
        await Add(40, 2, "otherdb", OtherServerId);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        async Task<string[]> Read(int limit) =>
            (await DarlingPgDatabaseReader.GetPgDatabaseStatsAsync(postgres, ServerId, start, end, limit, ct))
            .Select(r => $"{r.DatabaseName} {r.XactCommit} commits, {r.SampleCount} samples")
            .ToArray();

        string[] expected = ["appdb 70 commits, 3 samples", "quietdb 2 commits, 2 samples"];
        Assert.Equal(expected, await Read(50));
        Assert.Equal(expected.Take(1), await Read(1));
    }
}
