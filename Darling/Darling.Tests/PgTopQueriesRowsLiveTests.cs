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

/// <summary>The figures of the top PostgreSQL statements cover one server and one window, on every counter.</summary>
/* #1776 own-store: the test boots its own database through ScratchPostgres and works entirely inside it, so it is left out of
   [Collection("live-postgres")] deliberately. */
public sealed class PgTopQueriesRowsLiveTests
{
    private const int ServerId = 14676;
    private const int OtherServerId = 14677;
    private static readonly DateTime Start = new(2026, 7, 18, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime End = Start.AddHours(1);

    [Fact]
    public async Task EveryCounter_CoversTheWindowOfOneServer()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a PostgreSQL connection string to run the live top queries read.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);

        /* A sample holds "scale" times each cumulative counter, and the deltas of the interval that ended at it. */
        Task Add(int server, long queryId, int minute, long scale, long calls, long timeMs, double maxMs, long peakMemory, long database = 5) =>
            StoreRowSeed.InsertAsync(connection, "pg_statement_stats", server, "pm14673-" + server, Start.AddMinutes(minute), ct,
                ("queryid", queryId), ("database_id", database), ("user_id", 10L), ("toplevel", true), ("calls", 1_000 * scale),
                ("delta_calls", calls), ("delta_total_exec_time_ms", timeMs), ("delta_rows", calls * 3),
                ("max_exec_time_ms", maxMs), ("max_exec_peakmem_bytes", peakMemory),
                ("shared_blks_hit", 10 * scale), ("shared_blks_read", 20 * scale), ("storage_blks_read", 30 * scale), ("orcache_blks_hit", 40 * scale),
                ("temp_blks_read", 50 * scale), ("temp_blks_written", 60 * scale), ("wal_bytes", 70 * scale));

        await Add(ServerId, 1, -10, 1, 900, 9_000, 999, 9_999);  /* the baseline, before the window */
        await Add(ServerId, 1, 10, 2, 4, 400, 90, 800);
        await Add(ServerId, 1, 60, 4, 6, 600, 40, 500);          /* the window includes its end */
        await Add(ServerId, 1, 61, 9, 900, 9_000, 999, 9_999);   /* after the window */
        await Add(ServerId, 2, 30, 7, 5, 2_000, 50, 100);        /* one sample and no baseline */
        await Add(ServerId, 2, 30, 7, 1, 500, 50, 100, database: 6); /* the same query in another database is its own row */
        await Add(ServerId, 3, 30, 7, 0, 0, 999, 9_999);         /* stored, and did not run */
        await Add(OtherServerId, 1, -5, 2, 900, 9_000, 999, 9_999);
        await Add(OtherServerId, 1, 15, 3, 900, 9_000, 999, 9_999);
        await Add(OtherServerId, 4, 15, 3, 900, 9_000, 999, 9_999);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, Start, End, 50, ct);
        Assert.Equal(3_500L, page.WindowTotalExecTimeMs);
        var rows = page.Rows;

        Assert.Equal(new[] { (2L, 2_000L), (1L, 1_000L), (2L, 500L) }, rows.Select(r => (r.QueryId, r.TotalExecTimeMs)));
        var top = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, Start, End, 1, ct);
        Assert.Equal(new[] { (2L, 2_000L) }, top.Rows.Select(r => (r.QueryId, r.TotalExecTimeMs)));
        var measured = rows[1];
        Assert.Equal((10L, 1_000L, 30L), (measured.Calls, measured.TotalExecTimeMs, measured.RowsReturned));
        Assert.Equal(90.0, Convert.ToDouble(measured.MaxExecTimeMs));
        Assert.Equal(800L, measured.MaxPeakMemBytes);
        Assert.Equal((30L, 60L, 90L, 120L), (measured.SharedBlocksHit, measured.SharedBlocksRead, measured.StorageBlocksRead!.Value, measured.OrcacheBlocksHit!.Value));
        Assert.Equal((150L, 180L, 210L), (measured.TempBlocksRead, measured.TempBlocksWritten, measured.WalBytes!.Value));

        var single = rows[0];
        Assert.Equal((5L, 0L, 0L, 0L), (single.Calls, single.SharedBlocksRead, single.TempBlocksWritten, single.WalBytes!.Value));
    }
}
