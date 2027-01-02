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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>A file's growth is measured against a size the read still reaches, never against one from weeks ago.</summary>
/* #1776 own-store: every test reaches DARLING_TEST_PG only to CREATE and DROP its own database through ScratchPostgres. */
public sealed class DatabaseFileGrowthOldSizeRowsLiveTests
{
    [Fact]
    public async Task AFileWhoseOnlyOtherSizeIsAMonthOld_HasNoGrowth()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live file-growth old-size test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        foreach (var (at, size) in new[] { (DateTime.UtcNow.AddDays(-30), 100m), (DateTime.UtcNow.AddMinutes(-1), 5_000m) })
        {
            await StoreRowSeed.InsertAsync(connection, "database_size_stats", 1, "server-1", at, ct,
                ("database_name", "GrowthDb"), ("file_name", "data"), ("total_size_mb", size));
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var file = Assert.Single(await new DarlingAlertReadAdapter(postgres).GetDatabaseFileGrowthAsync("1", 60, ct));
        Assert.Equal((5_000d, 0d, 0d), (file.TotalSizeMb, file.GrowthMb, file.GrowthWindowMinutes));
    }
}
