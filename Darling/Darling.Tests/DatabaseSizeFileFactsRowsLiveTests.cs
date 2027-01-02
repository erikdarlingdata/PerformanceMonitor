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
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>Each file of the newest size snapshot keeps its own file id and growth step.</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so the class is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class DatabaseSizeFileFactsRowsLiveTests
{
    [Fact]
    public async Task TheLatestSizes_CarryEachFilesIdAndGrowthStep()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* Every number differs, so a column read from another place shows. The last row has no file id, as a sibling Azure database has none. */
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, database_id, file_id, file_type_desc,
                                 file_name, physical_name, total_size_mb, auto_growth_mb, is_percent_growth, growth_pct)
VALUES (1, $1, 1, 's', 'db', 5, 11, 'ROWS', 'a', 'a', 100, 64, false, NULL),
       (2, $1, 1, 's', 'db', 5, 12, 'ROWS', 'b', 'b', 200, 20, true, 10),
       (3, $1, 1, 's', 'db', 5, NULL, 'ROWS', 'c', 'c', 300, NULL, NULL, NULL)", LiveClock.NowNotAfterReal());

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingObjectStatsReader.GetLatestDatabaseSizesAsync(postgres, 1, ct);

        Assert.Equal(
            new (string?, int?, double?, bool?, double?)[] { ("a", 11, 64, false, null), ("b", 12, 20, true, 10), ("c", null, null, null, null) },
            rows.ConvertAll(r => (r.FileName, r.FileId, r.AutoGrowthMb, r.IsPercentGrowth, r.GrowthPct)));
    }
}
