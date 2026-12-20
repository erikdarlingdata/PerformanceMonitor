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
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12273: the storage reads the single-query page calls take an optional queryid pin. A pinned read returns that id even when
/// it ranks below the page's LIMIT, returns only that id, and leaves the page total at the whole window's. An unpinned call
/// returns what it always did. The plan read carries a first-seen time, and the resource series differences its cumulative
/// counters per series and counts a reset instead of reporting it.
/// </summary>
[Collection("live-postgres")]
public sealed class PgQueryPinnedReadsLiveTests
{
    private const int ServerId = -1227301;
    private const string ServerName = "pg-query-pinned";
    private const long Heavy = 1001;
    private const long Middle = 1002;
    private const long Light = 1003;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task RunAsync(Func<NpgsqlConnection, NpgsqlDataSource, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live pinned read tests.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(connection, postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static Task InsertStatementAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime at, long queryId, long userId, long calls, double deltaMs,
        long tempRead, long tempWritten, long? walBytes, long deltaRows = 5) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
            + "VALUES ($1, $2, $3, $4, $5, 1, $6, TRUE, $7, $8, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, $9, $10, 1.0, 0.0, 0, 0, $11, $12, $13, $14, 60)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, userId, calls, deltaMs,
            tempRead, tempWritten, walBytes, calls, deltaMs, deltaRows);

    [Fact]
    public async Task TopQueries_PinnedId_IsReturnedBelowTheLimit_AndTheTotalStaysTheWindows()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-20);
            foreach (var (id, ms) in new[] { (Heavy, 9000.0), (Middle, 500.0), (Light, 10.0) })
            {
                await InsertStatementAsync(connection, ct, at, id, 10, 100, ms, 0, 0, 0);
            }

            var start = at.AddMinutes(-5);
            var end = DateTime.UtcNow;

            var unpinned = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, start, end, 2, ct);
            Assert.Equal([Heavy, Middle], unpinned.Rows.Select(r => r.QueryId).ToArray());

            var viaNull = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, start, end, 2, true, null, ct);
            Assert.Equal(unpinned.Rows.Select(r => (r.QueryId, r.TotalExecTimeMs)).ToArray(), viaNull.Rows.Select(r => (r.QueryId, r.TotalExecTimeMs)).ToArray());
            Assert.Equal(unpinned.WindowTotalExecTimeMs, viaNull.WindowTotalExecTimeMs);

            var pinned = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, start, end, 2, true, Light, ct);
            Assert.Equal(Light, Assert.Single(pinned.Rows).QueryId);
            Assert.Equal(unpinned.WindowTotalExecTimeMs, pinned.WindowTotalExecTimeMs);
            Assert.Equal(9510, pinned.WindowTotalExecTimeMs);

            var absent = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, start, end, 2, true, 424242L, ct);
            Assert.Empty(absent.Rows);
        });
    }

    [Fact]
    public async Task KernelStats_PinnedId_IsReturnedBelowTheLimit_AndTheTotalStaysTheWindows()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var t0 = DateTime.UtcNow.AddMinutes(-30);
            var t1 = DateTime.UtcNow.AddMinutes(-10);
            foreach (var (at, scale) in new[] { (t0, 0.0), (t1, 1.0) })
            {
                foreach (var (id, cpu) in new[] { (Heavy, 900.0), (Middle, 50.0), (Light, 5.0) })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                        + "VALUES ($1, $2, $3, $4, 'app', $5, $6, 0, 0, 8192, 0, 0, 0, $7)",
                        CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, id, cpu * scale, DarlingMcpTestData.Naive(t0.AddDays(-1)));
                }
            }

            var start = t0.AddMinutes(-5);
            var end = DateTime.UtcNow;

            var unpinned = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, end, 2, ct);
            Assert.Equal([Heavy, Middle], unpinned.Rows.Select(r => r.QueryId).ToArray());

            var viaNull = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, end, 2, null, ct);
            Assert.Equal(unpinned.Rows.Select(r => (r.QueryId, r.TotalCpuMs)).ToArray(), viaNull.Rows.Select(r => (r.QueryId, r.TotalCpuMs)).ToArray());

            var pinned = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, end, 2, Light, ct);
            var row = Assert.Single(pinned.Rows);
            Assert.Equal(Light, row.QueryId);
            Assert.Equal(5.0, row.TotalCpuMs);
            Assert.Equal(955.0, pinned.WindowTotalCpuMs);
            Assert.Equal(unpinned.WindowTotalCpuMs, pinned.WindowTotalCpuMs);
        });
    }

    [Fact]
    public async Task PredicateStats_PinnedId_IsReturnedBelowTheLimit()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = DateTime.UtcNow.AddMinutes(-20);
            foreach (var (id, filtered) in new[] { (Heavy, 900L), (Middle, 500L), (Light, 10L) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_predicate_stats
    (collection_id, collection_time, server_id, server_name, database_name, schema_name, table_name, column_name,
     operator, query_id, sample_count, rows_evaluated, rows_filtered, worst_estimate_error_ratio, sample_rate)
VALUES ($1, $2, $3, $4, 'app', 'public', 't', 'c', '=', $5, 120, 1000, $6, 1.5, 0.01)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, id, filtered);
            }

            var start = at.AddMinutes(-5);
            var end = DateTime.UtcNow;

            var unpinned = await DarlingPgPredicateStatsReader.GetPgPredicateStatsAsync(postgres, ServerId, start, end, 2, ct);
            Assert.Equal([Heavy, Middle], unpinned.Select(r => r.QueryId).ToArray());

            var viaNull = await DarlingPgPredicateStatsReader.GetPgPredicateStatsAsync(postgres, ServerId, start, end, 2, null, ct);
            Assert.Equal(unpinned.Select(r => (r.QueryId, r.RowsFiltered)).ToArray(), viaNull.Select(r => (r.QueryId, r.RowsFiltered)).ToArray());

            var pinned = await DarlingPgPredicateStatsReader.GetPgPredicateStatsAsync(postgres, ServerId, start, end, 2, Light, ct);
            var row = Assert.Single(pinned);
            Assert.Equal(Light, row.QueryId);
            Assert.Equal(10, row.RowsFiltered);
        });
    }

    [Fact]
    public async Task PlanCapture_CarriesTheFirstSeenTime_BesideTheLast()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            /* Microseconds on purpose: both times come back whole, not rounded to the second or the millisecond. */
            var first = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc).AddTicks(1234560);
            var last = first.AddMinutes(10).AddTicks(70);
            foreach (var at in new[] { first, last })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
                    + "VALUES ($1, $2, $3, $4, $5, 'h1', 1200.0, 3, 'Seq Scan', '{\"Plan\":{\"Node Type\":\"Seq Scan\"}}')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Heavy);
            }

            var rows = await DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(
                postgres, ServerId, first.AddHours(-1), last.AddHours(1), 10, Heavy, ct);
            var row = Assert.Single(rows);
            Assert.Equal(2, row.Captures);
            Assert.Equal(first, row.FirstSeen);
            Assert.Equal(last, row.LastSeen);
            Assert.True(row.FirstSeen < row.LastSeen);
        });
    }

    [Fact]
    public async Task ResourceBuckets_DifferenceTempAndWalPerSeries_AndCountAReset()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var baseTime = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);

            /* Series one (user 10): cumulative counters that go backwards between the third and fourth snapshot, a reset. */
            long[] tempRead = [100, 300, 600, 50, 150, 250];
            long[] tempWritten = [10, 20, 30, 5, 15, 25];
            long[] wal = [1000, 3000, 6000, 500, 1500, 2500];
            for (var i = 0; i < 6; i++)
            {
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Heavy, 10, 10 * (i + 1), 10.0, tempRead[i], tempWritten[i], wal[i]);
            }

            /* Series two (user 11), same snapshots, no WAL counter and a steady 10 temp blocks read a minute, so the interval is the
               snapshot's and not doubled, and a NULL WAL is not read as a reset or as zero. */
            for (var i = 0; i < 6; i++)
            {
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Heavy, 11, 10 * (i + 1), 10.0, 1000 + (10 * i), 0, null);
            }

            /* A second query with no WAL counter on any row. */
            for (var i = 0; i < 3; i++)
            {
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Middle, 10, 10 * (i + 1), 10.0, 100 * i, 0, null);
            }

            var start = baseTime.AddMinutes(-30);
            var end = baseTime.AddMinutes(30);

            var buckets = await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct);
            var bucket = Assert.Single(buckets);
            Assert.Equal(baseTime, bucket.BucketStartUtc);
            /* Five steps in the window per series. Series one: (200 + 300 + 0 + 100 + 100) read, 40 written, 7000 WAL, one reset. Series two: 50 read. */
            Assert.Equal(750, bucket.TempBlksRead);
            Assert.Equal(40, bucket.TempBlksWritten);
            Assert.Equal(7000L, bucket.WalBytes);
            Assert.Equal(1, bucket.CounterResets);
            Assert.Equal(300.0, bucket.IntervalSeconds);
            Assert.Equal(50, bucket.Rows);

            var noWal = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Middle, start, end, 60, ct));
            Assert.Null(noWal.WalBytes);
            Assert.Equal(200, noWal.TempBlksRead);
            Assert.Equal(0, noWal.CounterResets);
        });
    }
}
