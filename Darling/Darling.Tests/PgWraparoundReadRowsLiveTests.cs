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

/// <summary>Which stored samples the wraparound read takes as the latest age and the peak age of each database.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgWraparoundReadRowsLiveTests
{
    private const int ServerId = 14673;
    private const int OtherServerId = 14674;
    private static readonly DateTime Start = new(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task TheRead_ReturnsEachDatabaseOfOneServerOnce_WithItsLatestAndItsPeakAgeInTheWindow()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live wraparound read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        Task Add(int minute, string database, long age, int server = ServerId) =>
            StoreRowSeed.InsertAsync(connection, "pg_wraparound_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("database_name", database), ("frozen_xid_age", age), ("min_multixid_age", age * 2));

        await Add(-1, "appdb", 6_000);
        await Add(0, "appdb", 5_000);
        await Add(30, "appdb", 900);
        await Add(60, "appdb", 500);
        await Add(61, "appdb", 7_000);

        await Add(20, "salesdb", 300);
        await Add(50, "salesdb", 200);
        await Add(55, "salesdb", 8_000, OtherServerId);
        await Add(30, "otherdb", 1, OtherServerId);

        var rows = await DarlingPgWraparoundReader.GetPgWraparoundAsync(postgres, ServerId, Start, End, cancellationToken: ct);

        Assert.Equal(
            ["appdb: 500 and 1000 at 13:00, peak 900 and 1800", "salesdb: 200 and 400 at 12:50, peak 300 and 600"],
            rows.Select(r => $"{r.DatabaseName}: {r.FrozenXidAge} and {r.MinMultiXidAge} at {r.MeasuredAt:HH:mm}, peak {r.WindowPeakFrozenXidAge} and {r.WindowPeakMinMultiXidAge}"));
    }
}
