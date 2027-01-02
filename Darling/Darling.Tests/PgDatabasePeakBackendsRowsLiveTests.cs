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
using static Darling.Tests.PgCollectorRows;

namespace Darling.Tests;

/// <summary>The backend figure of the database activity read: a level, so its peak and never a difference or a sum (#3791).</summary>
/* #1776 own-store: each test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgDatabasePeakBackendsRowsLiveTests
{
    [Fact]
    public async Task ThePeak_IsTheLargestSampleOfEachDatabase_AndIsUnknownWhereNoneWasTaken()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(RequireLivePostgres(), ct);
        await using var connection = await OpenAsync(scratch, ct);
        var start = new DateTime(2026, 7, 18, 12, 0, 0, DateTimeKind.Utc);

        async Task Add(string database, params int?[] backends)
        {
            for (var i = 0; i < backends.Length; i++)
            {
                await StoreRowSeed.InsertAsync(connection, "pg_database_stats", 14673, "pm14673", start.AddMinutes(i * 10), ct,
                    ("database_name", database), ("xact_commit", 100L * (i + 1)), ("numbackends", backends[i]), ("stats_reset", null));
            }
        }

        /* The peak is neither the first sample nor the last one. */
        await Add("appdb", 5, 9, 7);
        await Add("idle", 0, 0, 0);
        await Add("partly", null, 4, null);
        await Add("unsampled", null, null, null);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var rows = await DarlingPgDatabaseReader.GetPgDatabaseStatsAsync(postgres, 14673, start, start.AddHours(1), 10, ct);

        Assert.Equal(
            ["appdb 9", "idle 0", "partly 4", "unsampled none"],
            rows.OrderBy(r => r.DatabaseName, StringComparer.Ordinal).Select(r => $"{r.DatabaseName} {r.PeakNumbackends?.ToString() ?? "none"}"));
    }
}
