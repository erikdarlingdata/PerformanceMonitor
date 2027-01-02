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
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>A file I/O row with no size is no reading of the database size: the total comes from the snapshots that hold sizes.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class DatabaseSizeMissingSizeRowsLiveTests
{
    private const int ServerId = 1;

    [Fact]
    public async Task ASnapshotWithNoSize_IsNeverTheNewestThePreviousOrTheOldestOne()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live database-size test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var end = DarlingMcpTestData.TruncateToSeconds(DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Utc));

        /* Every other snapshot holds no size. "logs" left after the previous sized snapshot and "old" after the oldest. */
        await SeedAsync(connection, end.AddMinutes(-60), "data", null, ct);
        await SeedAsync(connection, end.AddMinutes(-50), "logs", 50m, ct);
        await SeedAsync(connection, end.AddMinutes(-50), "old", 7m, ct);
        await SeedAsync(connection, end.AddMinutes(-40), "data", 100m, ct);
        await SeedAsync(connection, end.AddMinutes(-40), "logs", 60m, ct);
        await SeedAsync(connection, end.AddMinutes(-40), "zero", 30m, ct);
        await SeedAsync(connection, end.AddMinutes(-30), "data", null, ct);
        await SeedAsync(connection, end.AddMinutes(-20), "data", 200m, ct);
        await SeedAsync(connection, end.AddMinutes(-20), "logs", null, ct);
        await SeedAsync(connection, end.AddMinutes(-20), "zero", 0m, ct);
        await SeedAsync(connection, end.AddMinutes(-10), "data", null, ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var facts = await new PgFactCollector(postgres).CollectFactsAsync(new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = "no-size-rows",
            TimeRangeStart = end.AddHours(-4),
            TimeRangeEnd = end,
            ServerUtcOffset = TimeSpan.Zero,
        });

        Assert.Equal(297.0, Assert.Single(facts, f => f.Key == "DATABASE_TOTAL_SIZE_MB").Value, precision: 6);
    }

    private static Task SeedAsync(NpgsqlConnection connection, DateTime at, string file, decimal? sizeMb, CancellationToken ct) =>
        StoreRowSeed.InsertAsync(connection, "file_io_stats", ServerId, "no-size-rows", at, ct,
            ("database_name", "SizeDb"), ("file_name", file), ("size_mb", sizeMb));
}
