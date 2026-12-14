/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the Top Queries hourly grid returns the top 50 of a plain GROUP BY over the same rollup rows, row for row, when the 50th
/// place is a tie. Fifty-three (database, query hash) groups: 49 with their own elapsed totals (one of them a NULL query hash) and four
/// that tie at 100 microseconds, so only one of the four fits. The grid ranks by elapsed total, then database name, then query hash, so the
/// one that fits is the first of the four in that order, whatever plan the statement runs under.
///
/// <para>The oracle is the statement with numeric sums, no work-memory scope and the same three-part order. The grid itself runs in its
/// own transaction with a larger <c>work_mem</c>, so a second answer from the same rows is what shows that setting changed nothing.</para>
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database (it materializes continuous aggregates the shared fixture must
/// never inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class TopQueriesGridTieOrderLiveTests
{
    private const int ServerId = -1011104;
    private const string ServerName = "viewer-grid-ties";
    private const string TiedWinnerDatabase = "TieDbA";
    private const string TiedWinnerHash = "0xTIEA";

    /// <summary>A fixed anchor, never wall-clock relative.</summary>
    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    private const string OracleSql = """
        SELECT
            database_name,
            query_hash,
            CAST(SUM(execution_count_sum) AS bigint),
            CAST(SUM(worker_time_sum) AS bigint),
            CAST(SUM(elapsed_time_sum) AS bigint),
            CAST(SUM(logical_reads_sum) AS bigint),
            CAST(SUM(physical_reads_sum) AS bigint),
            CAST(SUM(logical_writes_sum) AS bigint)
        FROM collect.query_stats_io_hourly
        WHERE server_id = $1
        AND   bucket >= $2
        AND   bucket < $3
        GROUP BY database_name, query_hash
        HAVING (SUM(execution_count_sum) > 0 OR SUM(elapsed_time_sum) > 0)
        ORDER BY SUM(elapsed_time_sum) DESC, database_name, query_hash
        LIMIT $4
        """;

    private sealed record OracleRow(string Database, string QueryHash, long Executions, long CpuUs, long ElapsedUs, long Reads, long PhysicalReads, long Writes);

    [Fact]
    public async Task HourlyGrid_PicksTheSameFiftyAsAPlainGroupBy_WithATieAtThe50thPlaceAndANullHash_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Queries tie-order test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Queries tie-order test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var windowEnd = WindowStart.AddDays(1);
        var end = WindowStart.AddHours(5);
        var firstBucket = WindowStart.AddHours(1);
        var bodySucceeded = false;
        try
        {
            /* 49 groups with their own elapsed totals over two databases, one of them a NULL query hash. */
            for (var i = 0; i < 49; i++)
            {
                var nullHash = i == 20;
                await PlantAsync(
                    connection, firstBucket.AddMinutes(10 + (i % 40)), i % 2 == 0 ? "TieDbA" : "TieDbB", nullHash ? null : "0xTOP" + i,
                    executions: i + 1, cpuUs: 5_000 + i, elapsedUs: 10_000 + (i * 10), reads: 100 + i, writes: 10 + i, physicalReads: 1 + i, ct);
            }

            /* Four groups tied at 100 microseconds: the 50th place has room for one. Planted in the order that is NOT the winning order. */
            foreach (var (database, hash) in new[] { ("TieDbB", "0xTIEZ"), ("TieDbA", "0xTIEB"), ("TieDbB", TiedWinnerHash), (TiedWinnerDatabase, TiedWinnerHash) })
            {
                await PlantAsync(connection, firstBucket.AddMinutes(55), database, hash, executions: 1, cpuUs: 50, elapsedUs: 100, reads: 7, writes: 3, physicalReads: 1, ct);
            }

            await using (var refresh = new NpgsqlCommand(
                $"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection))
            {
                refresh.Parameters.AddWithValue(WindowStart);
                refresh.Parameters.AddWithValue(windowEnd.AddHours(1));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            await using (var purge = new NpgsqlCommand(
                "DELETE FROM collect.query_stats WHERE server_id = $1 AND collection_time >= $2 AND collection_time < $3", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                purge.Parameters.AddWithValue(WindowStart);
                purge.Parameters.AddWithValue(windowEnd);
                await purge.ExecuteNonQueryAsync(ct);
            }

            /* Every group, to prove the seed: 53 of them, and the tie is real. */
            var everything = await ReadOracleAsync(connection, firstBucket, end, 100, ct);
            Assert.Equal(53, everything.Count);
            Assert.Equal(4, everything.Count(r => r.ElapsedUs == 100));

            var oracle = await ReadOracleAsync(connection, firstBucket, end, 50, ct);
            Assert.Equal(50, oracle.Count);

            await using var viewer = new ViewerDataService(scratch.ConnectionString);
            var (rows, tier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, firstBucket, end, 50, cancellationToken: ct);
            Assert.Equal("hourly", tier);
            Assert.Equal(oracle.Count, rows.Count);
            for (var i = 0; i < oracle.Count; i++)
            {
                Assert.Equal(oracle[i].Database, rows[i].DatabaseName);
                Assert.Equal(oracle[i].QueryHash, rows[i].QueryHash);
                Assert.Equal(oracle[i].Executions, rows[i].TotalExecutions);
                Assert.Equal(oracle[i].CpuUs, rows[i].TotalCpuUs);
                Assert.Equal(oracle[i].ElapsedUs, rows[i].TotalElapsedUs);
                Assert.Equal(oracle[i].Reads, rows[i].TotalLogicalReads);
                Assert.Equal(oracle[i].PhysicalReads, rows[i].TotalPhysicalReads);
                Assert.Equal(oracle[i].Writes, rows[i].TotalLogicalWrites);
            }

            /* The NULL hash is in the page (the grid shows it as ""), and the 50th place is the first of the four tied groups in
               (database, query hash) order: the other three are out. */
            Assert.Contains(rows, r => r.QueryHash == "");
            Assert.Equal((TiedWinnerDatabase, TiedWinnerHash), (rows[^1].DatabaseName, rows[^1].QueryHash));
            Assert.Single(rows, r => r.TotalElapsedUs == 100);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                var schedulers = Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt));
                Assert.Equal(0L, schedulers);
            });
        }
    }

    private static async Task<List<OracleRow>> ReadOracleAsync(NpgsqlConnection connection, DateTime start, DateTime end, int top, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(OracleSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = start });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        var rows = new List<OracleRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            /* The grid shows a NULL hash as "", so the oracle does too. */
            rows.Add(new OracleRow(
                reader.GetString(0), reader.IsDBNull(1) ? "" : reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4),
                reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7)));
        }

        return rows;
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string database, string? queryHash, long executions, long cpuUs, long elapsedUs,
        long reads, long writes, long physicalReads, CancellationToken ct)
    {
        await using var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds,
     delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 3600, $11, $12, $13, 0, 0, 800, 1200, 850, 950)", connection);
        insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
        insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(at));
        insert.Parameters.AddWithValue(ServerId);
        insert.Parameters.AddWithValue(ServerName);
        insert.Parameters.AddWithValue(database);
        insert.Parameters.Add(new NpgsqlParameter { Value = (object?)queryHash ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text });
        insert.Parameters.AddWithValue((queryHash ?? "0xNULLHASH") + "H" + elapsedUs + database);
        insert.Parameters.AddWithValue(cpuUs);
        insert.Parameters.AddWithValue(elapsedUs);
        insert.Parameters.AddWithValue(executions);
        insert.Parameters.AddWithValue(reads);
        insert.Parameters.AddWithValue(writes);
        insert.Parameters.AddWithValue(physicalReads);
        await insert.ExecuteNonQueryAsync(ct);
    }
}
