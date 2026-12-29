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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each fact seeds its own scratch database. */
/// <summary>#14004: a lookup at a known snapshot time reads that snapshot's chunk, not the kept history of the server.</summary>
public sealed class SnapshotLookupChunksLiveTests
{
    /// <summary>The readable secondary lookup reads no row of the group history that is older than the snapshots it needs.</summary>
    [Fact]
    public async Task TheRoleLookup_ReadsNoOlderGroupRows()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live role lookup test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        var days = Enumerable.Range(0, 12).Select(day => (now.AddDays(-2 * day).AddMinutes(-2), "ag1", "PRIMARY", "InGroup")).ToArray();
        await ReadableSecondaryIndexUsageLiveTests.SeedAsync(connection, 1400401, "ix-long-history", now, days, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.ag_replica_states, collect.ag_database_replica_states");

        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var lookup = new NpgsqlCommand(DarlingReadableSecondaryDatabases.FactsSql, connection, transaction))
        {
            lookup.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1400401 });
            lookup.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = [now.AddHours(-1)] });
            lookup.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = now });
            await using var reader = await lookup.ExecuteReaderAsync(ct);
            var members = 0;
            while (await reader.ReadAsync(ct))
            {
                members += reader.GetString(7) == "member" ? 1 : 0;
            }

            Assert.Equal(1, members);
        }

        Assert.Equal(0, await OlderRowsReadAsync(connection, transaction, "ag_database_replica_states", now.AddDays(-1), ct));
    }

    /// <summary>The stored plans of a few snapshot rows come from the chunks of those rows.</summary>
    [Fact]
    public async Task TheStoredPlanBatch_ReadsNoOlderSnapshotRows()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live stored plan batch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);

        var now = LiveClock.AnchoredEnd();
        await DarlingMcpTestData.RegisterServerAsync(connection, 1400402, "plan-history", ct);
        foreach (var day in Enumerable.Range(0, 12))
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO query_snapshots (collection_id, collection_time, server_id, server_name, session_id, request_id, query_plan) VALUES ($1,$2,1400402,'plan-history',51,0,'<plan/>')",
                CollectionIdGenerator.Next(), now.AddDays(-day));
        }

        await DarlingMcpTestData.ExecAsync(connection, ct, "ANALYZE collect.query_snapshots");

        await using var transaction = await connection.BeginTransactionAsync(ct);
        await using (var batch = new NpgsqlCommand(DarlingStoredPlanReader.QuerySnapshotPlansBatchSql, connection, transaction))
        {
            batch.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1400402 });
            batch.Parameters.Add(new NpgsqlParameter<DateTime[]> { TypedValue = [now] });
            batch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = [51] });
            batch.Parameters.Add(new NpgsqlParameter<int[]> { TypedValue = [0] });
            await using var reader = await batch.ExecuteReaderAsync(ct);
            Assert.True(await reader.ReadAsync(ct));
            Assert.Equal((now, "<plan/>"), (reader.GetDateTime(0), reader.GetString(3)));
            Assert.False(await reader.ReadAsync(ct));
        }

        Assert.Equal(0, await OlderRowsReadAsync(connection, transaction, "query_snapshots", now.AddDays(-1), ct));
    }

    /// <summary>The rows this transaction read from the table's chunks that end before <paramref name="olderThan"/>.</summary>
    private static async Task<long> OlderRowsReadAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string table, DateTime olderThan, CancellationToken ct)
    {
        await using var counts = new NpgsqlCommand($@"
SELECT count(*), COALESCE(sum(COALESCE(s.seq_tup_read, 0) + COALESCE(s.idx_tup_fetch, 0)), 0)::bigint
FROM show_chunks('collect.{table}', older_than => $1::timestamp) AS c
LEFT JOIN pg_stat_xact_all_tables AS s ON s.relid = c", connection, transaction);
        counts.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = olderThan });
        await using var older = await counts.ExecuteReaderAsync(ct);
        Assert.True(await older.ReadAsync(ct));
        Assert.True(older.GetInt64(0) >= 5, "the history must lie in several chunks");
        return older.GetInt64(1);
    }
}
