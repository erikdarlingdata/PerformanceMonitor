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
/// #10111: the viewer's Top Queries hourly grid adds the rollup's numeric sum columns as double precision. Against real rollups, the
/// grid returns the rows, the order and the totals of the same statement with numeric sums (the oracle below), on both relations the
/// grid reads: the io hourly rollup (reads, physical reads and writes filled) and the interval hourly rollup (those three blank).
///
/// <para>The seed is seven queries over two databases and three hours, each with its own elapsed total so the order is one order.
/// One of them totals 2^53 - 2 microseconds of elapsed time from two addends above 2^52, the top of the range a double holds
/// exactly. One more has work but no executions and no elapsed time, which the HAVING leaves out of both statements.</para>
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database (it materializes continuous aggregates the shared fixture must
/// never inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class TopQueriesGridFloatSumsLiveTests
{
    private const int ServerId = -1011103;
    private const string ServerName = "viewer-float-sums";
    private const string LargeHash = "0xFLOATBIG";
    private const string IdleHash = "0xFLOATIDLE";

    /// <summary>2^53 - 2, as 2^52 + 1 and 2^52 - 3.</summary>
    private const long LargeElapsedFirst = 4_503_599_627_370_497L;
    private const long LargeElapsedSecond = 4_503_599_627_370_493L;
    private const long LargeElapsedTotal = 9_007_199_254_740_990L;

    /// <summary>A fixed anchor, never wall-clock relative.</summary>
    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    /// <summary>The grid's statement with numeric sums: the same grouping, HAVING, order and limit over the io hourly rollup.</summary>
    private const string NumericOracleSql = """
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
        ORDER BY SUM(elapsed_time_sum) DESC
        LIMIT $4
        """;

    private sealed record OracleRow(string Database, string QueryHash, long Executions, long CpuUs, long ElapsedUs, long Reads, long PhysicalReads, long Writes);

    [Fact]
    public async Task HourlyGrid_ReturnsTheNumericStatementsRowsOrderAndTotals()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live Top Queries float-sum test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live Top Queries float-sum test needs TimescaleDB.");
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
            /* Six ordinary queries, three hours each from 01:00, alternating between two databases. */
            for (var i = 0; i < 6; i++)
            {
                for (var hour = 0; hour < 3; hour++)
                {
                    long executions = (i + 1) * (hour + 2);
                    await PlantAsync(
                        connection, firstBucket.AddHours(hour).AddMinutes(10), i % 2 == 0 ? "FloatDbA" : "FloatDbB", "0xFLOAT" + i,
                        executions, cpuUs: executions * (1_000L + (11 * i)), elapsedUs: executions * (900L + (37 * i)),
                        reads: executions * (100L + i), writes: executions * (10L + i), physicalReads: executions * (1L + i), ct);
                }
            }

            /* The large one: two hours whose elapsed times add up to 2^53 - 2. */
            await PlantAsync(connection, firstBucket.AddMinutes(20), "FloatDbA", LargeHash, 7, 70_000, LargeElapsedFirst, 700, 70, 7, ct);
            await PlantAsync(connection, firstBucket.AddHours(2).AddMinutes(20), "FloatDbA", LargeHash, 5, 50_000, LargeElapsedSecond, 500, 50, 5, ct);

            /* Work with no executions and no elapsed time: neither statement returns it. */
            await PlantAsync(connection, firstBucket.AddMinutes(30), "FloatDbB", IdleHash, 0, 5_000, 0, 50, 5, 1, ct);

            foreach (var view in new[] { TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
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

            /* The io relation (the window starts at the io view's first bucket): every row, then a limit that cuts the order. */
            foreach (var top in new[] { 50, 3 })
            {
                var oracle = await ReadOracleAsync(connection, firstBucket, end, top, ct);
                Assert.Equal(top == 50 ? 7 : 3, oracle.Count);

                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var (rows, tier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, firstBucket, end, top, cancellationToken: ct);
                Assert.Equal("hourly", tier);
                Assert.Equal(oracle.Count, rows.Count);
                for (var i = 0; i < oracle.Count; i++)
                {
                    AssertSameKeyAndTimes(oracle[i], rows[i]);
                    Assert.Equal(oracle[i].Reads, rows[i].TotalLogicalReads);
                    Assert.Equal(oracle[i].PhysicalReads, rows[i].TotalPhysicalReads);
                    Assert.Equal(oracle[i].Writes, rows[i].TotalLogicalWrites);
                }

                /* #13956: the CPU by database adds up every row of the whole order, whatever the limit, and no idle one. */
                var everyRow = await ReadOracleAsync(connection, firstBucket, end, 50, ct);
                Assert.Equal(
                    everyRow.GroupBy(r => r.Database).ToDictionary(g => g.Key, g => g.Sum(r => r.CpuUs)),
                    (await viewer.GetCpuByDatabaseAsync(ServerId, firstBucket, end, cancellationToken: ct)).ToDictionary(d => d.DatabaseName, d => (long)Math.Round(d.CpuMs * 1000)));

                /* The large total leads the order, to the microsecond. */
                Assert.Equal(LargeHash, rows[0].QueryHash);
                Assert.Equal(LargeElapsedTotal, rows[0].TotalElapsedUs);
                Assert.DoesNotContain(rows, r => r.QueryHash == IdleHash);
            }

            /* The interval relation (the window starts an hour before the io view's first bucket): the same keys, order and times,
               with reads, physical reads and writes blank. */
            {
                var oracle = await ReadOracleAsync(connection, WindowStart, end, 50, ct);
                Assert.Equal(7, oracle.Count);

                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var (rows, tier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, WindowStart, end, 50, cancellationToken: ct);
                Assert.Equal("hourly", tier);
                Assert.Equal(oracle.Count, rows.Count);
                for (var i = 0; i < oracle.Count; i++)
                {
                    AssertSameKeyAndTimes(oracle[i], rows[i]);
                    Assert.Null(rows[i].TotalLogicalReads);
                    Assert.Null(rows[i].TotalPhysicalReads);
                    Assert.Null(rows[i].TotalLogicalWrites);
                }

                Assert.Equal(LargeElapsedTotal, rows[0].TotalElapsedUs);
                Assert.DoesNotContain(rows, r => r.QueryHash == IdleHash);
            }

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

    private static void AssertSameKeyAndTimes(OracleRow expected, ViewerQueryStatsRow actual)
    {
        Assert.Equal(expected.Database, actual.DatabaseName);
        Assert.Equal(expected.QueryHash, actual.QueryHash);
        Assert.Equal(expected.Executions, actual.TotalExecutions);
        Assert.Equal(expected.CpuUs, actual.TotalCpuUs);
        Assert.Equal(expected.ElapsedUs, actual.TotalElapsedUs);
    }

    private static async Task<List<OracleRow>> ReadOracleAsync(NpgsqlConnection connection, DateTime start, DateTime end, int top, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(NumericOracleSql, connection);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = start });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = end });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = top });
        var rows = new List<OracleRow>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new OracleRow(
                reader.GetString(0), reader.GetString(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4),
                reader.GetInt64(5), reader.GetInt64(6), reader.GetInt64(7)));
        }

        /* The order is one order only when no two elapsed totals tie. */
        Assert.Equal(rows.Count, rows.Select(r => r.ElapsedUs).Distinct().Count());
        return rows;
    }

    private static async Task PlantAsync(
        NpgsqlConnection connection, DateTime at, string database, string queryHash, long executions, long cpuUs, long elapsedUs,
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
        insert.Parameters.AddWithValue(queryHash);
        insert.Parameters.AddWithValue(queryHash + "H");
        insert.Parameters.AddWithValue(cpuUs);
        insert.Parameters.AddWithValue(elapsedUs);
        insert.Parameters.AddWithValue(executions);
        insert.Parameters.AddWithValue(reads);
        insert.Parameters.AddWithValue(writes);
        insert.Parameters.AddWithValue(physicalReads);
        await insert.ExecuteNonQueryAsync(ct);
    }
}
