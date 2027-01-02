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
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>The drain forensics columns (#2864) as the MCP collection log reads return them.</summary>
/* #1776 own-store: the database is this class's own, made through ScratchPostgres. */
public sealed class CollectionLogForensicsRowsLiveTests
{
    [Fact]
    public async Task EachForensicsColumn_ReachesItsOwnField_AndARunWithoutThemReadsNull()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run this live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var searchPath = new NpgsqlConnectionStringBuilder(scratch.ConnectionString) { SearchPath = PgSchemaGenerator.SearchPath };
        await using var store = NpgsqlDataSource.Create(searchPath.ConnectionString);
        var now = LiveClock.NowNotAfterReal();
        await using (var seed = store.CreateCommand("""
            INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected,
                drain_rows_read, drain_bytes_read, drain_last_read_ms, target_session_id, sweep_peer_max_ms)
            VALUES (1, 7, 'forensics', 'query_stats', $1, 5, 'ABANDONED', 0, 149, 20480, 0, 77, 812),
                   (2, 7, 'forensics', 'wait_stats', $1, 4, 'SUCCESS', 3, NULL, NULL, NULL, NULL, NULL)
            """))
        {
            seed.Parameters.AddWithValue(now.AddMinutes(-5));
            await seed.ExecuteNonQueryAsync(ct);
        }

        foreach (var floor in new double?[] { null, 1 })
        {
            var rows = await DarlingDataReader.GetCollectionLogAsync(store, 7, now.AddHours(-1), now, 10, minDurationMs: floor, cancellationToken: ct);
            Assert.Equal(new[] { "query_stats", "wait_stats" }, rows.Select(r => r.CollectorName));
            Assert.Equal(new[] { "149/20480/0/77/812", "null/null/null/null/null" }, rows.Select(Forensics));
        }
    }

    private static string Forensics(DarlingDataReader.CollectionLogEntry r) => string.Join("/",
        new object?[] { r.DrainRowsRead, r.DrainBytesRead, r.DrainLastReadMs, r.TargetSessionId, r.SweepPeerMaxMs }.Select(v => v ?? "null"));
}
