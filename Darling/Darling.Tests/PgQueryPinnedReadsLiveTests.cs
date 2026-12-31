/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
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
        long tempRead, long tempWritten, long? walBytes, long deltaRows = 5, long? deltaCalls = null, long databaseId = 1) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
            + "VALUES ($1, $2, $3, $4, $5, $15, $6, TRUE, $7, $8, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, $9, $10, 1.0, 0.0, 0, 0, $11, $12, $13, $14, 60)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, queryId, userId, calls, deltaMs,
            tempRead, tempWritten, walBytes, deltaCalls ?? calls, deltaMs, deltaRows, databaseId);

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

    /// <summary>#14334: a statement summed over two logins loses one login's entry, so its counters go backwards. What is left counts from the other
    /// login's own start, and it is the range's CPU only when that start is inside the range, or when the extension gives none.</summary>
    [Fact]
    public async Task KernelStats_CountersThatStartBeforeTheRange_HaveNoFigure_AndAreNotInTheTotal()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            const long lifetime = 2001, inside = 2002, noStart = 2003;
            var t0 = DateTime.UtcNow.AddMinutes(-30);
            var t1 = DateTime.UtcNow.AddMinutes(-10);
            foreach (var (at, id, cpu, since) in new (DateTime, long, double, DateTime)[]
            {
                (t0, Middle, 1000, t0.AddDays(-9)), (t1, Middle, 1100, t0.AddDays(-9)),
                (t0, lifetime, 90_000, t0.AddDays(-9)), (t1, lifetime, 80_000, t0.AddDays(-5)),
                (t0, inside, 500, t0.AddDays(-9)), (t1, inside, 40, t0.AddMinutes(5)),
                (t0, noStart, 500, t0), (t1, noStart, 30, t0),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                    + "VALUES ($1, $2, $3, $4, 'app', $5, $6, 0, 0, 8192, 8192, 0, 3, $7)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, id, cpu, DarlingMcpTestData.Naive(since));
            }
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE pg_kernel_stats SET stats_since = NULL WHERE server_id = $1 AND query_id = $2", ServerId, noStart);

            var start = DateTime.UtcNow.AddHours(-1);
            var page = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, DateTime.UtcNow, 10, ct);
            Assert.Equal([Middle, inside, noStart, lifetime], page.Rows.Select(r => r.QueryId).ToArray());
            Assert.Equal(new double?[] { 100, 40, 30, null }, page.Rows.Select(r => (double?)r.TotalCpuMs).ToArray());
            Assert.Equal(170.0, page.WindowTotalCpuMs);

            var pinned = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, DateTime.UtcNow, 10, lifetime, ct);
            double? pinnedCpu = Assert.Single(pinned.Rows).TotalCpuMs;
            Assert.Null(pinnedCpu);
            Assert.Equal(170.0, pinned.WindowTotalCpuMs);

            /* The range's CPU is known, the returned statement's is not: null, not 0. */
            using var pinnedJson = JsonDocument.Parse(DarlingMcpPgKernelStatsTools.BuildKernelStatsJson(ServerName, 1, pinned, limit: 10));
            Assert.Equal(170.0, pinnedJson.RootElement.GetProperty("total_cpu_ms").GetDouble());
            Assert.Equal(JsonValueKind.Null, pinnedJson.RootElement.GetProperty("returned_cpu_ms").ValueKind);
            Assert.Equal(JsonValueKind.Null, pinnedJson.RootElement.GetProperty("returned_pct_of_total").ValueKind);

            /* One row fits, so the series without a figure is below the cap and the answer still says the total leaves it out. */
            using var cut = JsonDocument.Parse(await DarlingMcpPgKernelStatsTools.GetPgKernelStats(postgres, ServerName, hours_back: 1, limit: 1, cancellationToken: ct));
            Assert.Equal(1, cut.RootElement.GetProperty("series_without_figures").GetInt64());
            Assert.False(string.IsNullOrEmpty(cut.RootElement.GetProperty("series_without_figures_note").GetString()));

            using var full = JsonDocument.Parse(await DarlingMcpPgKernelStatsTools.GetPgKernelStats(postgres, ServerName, hours_back: 1, limit: 10, cancellationToken: ct));
            var last = full.RootElement.GetProperty("queries")[3];
            Assert.True(last.GetProperty("counters_older_than_window").GetBoolean());
            foreach (var name in new[] { "cpu_ms", "user_cpu_ms", "system_cpu_ms", "pct_of_total_cpu", "device_read_bytes", "device_write_bytes", "device_read_mb", "device_write_mb", "major_faults" })
                Assert.Equal(JsonValueKind.Null, last.GetProperty(name).ValueKind);
        });
    }

    /// <summary>#14334: the stored start is the oldest login's, so it stays when a newer login's entry goes. Any counter that fell is then the only sign
    /// of the reset. With no other statement in the range, the totals are unknown and not 0.</summary>
    [Theory]
    [InlineData("exec_user_time_ms")]
    [InlineData("exec_system_time_ms")]
    [InlineData("exec_read_bytes")]
    [InlineData("exec_write_bytes")]
    [InlineData("major_faults")]
    public async Task KernelStats_AnyCounterThatFell_IsAReset_AndTotalsWithoutAFigureAreNull(string fell)
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var t0 = DateTime.UtcNow.AddMinutes(-30);
            foreach (var (at, value) in new[] { (t0, 100), (t0.AddMinutes(20), 110) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                    + "VALUES ($1, $2, $3, $4, 'app', $5, $6, $6, 0, $6, $6, 0, $6, $7)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Middle, value, DarlingMcpTestData.Naive(t0.AddDays(-9)));
            }
            await DarlingMcpTestData.ExecAsync(connection, ct, $"UPDATE pg_kernel_stats SET {fell} = 10 WHERE server_id = $1 AND exec_user_time_ms = 110", ServerId);

            var page = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, t0.AddMinutes(-5), DateTime.UtcNow, 10, ct);
            var row = Assert.Single(page.Rows);
            Assert.True(row.CounterReset);
            Assert.Equal(((double?)null, (double?)null, (long?)null, (long?)null, (long?)null),
                (row.ExecUserTimeMs, row.ExecSystemTimeMs, row.ExecReadBytes, row.ExecWriteBytes, row.MajorFaults));

            using var json = JsonDocument.Parse(await DarlingMcpPgKernelStatsTools.GetPgKernelStats(postgres, ServerName, hours_back: 1, limit: 10, cancellationToken: ct));
            foreach (var name in new[] { "total_cpu_ms", "returned_cpu_ms", "returned_pct_of_total" })
                Assert.Equal(JsonValueKind.Null, json.RootElement.GetProperty(name).ValueKind);
        });
    }

    /// <summary>#14350: a sample exactly at the range's start is only a baseline, one exactly at its end counts, and one id in several databases, a NULL and an empty name among them, is a series in each.</summary>
    [Fact]
    public async Task KernelStats_SamplesOnTheRangesEdges_AndOneIdInManyDatabases_KeepTheirOwnSeries()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var start = new DateTime(2026, 6, 20, 10, 0, 0, DateTimeKind.Utc);
            var end = start.AddHours(1);
            foreach (var (at, database, id, cpu) in new (DateTime, string?, long, int)[]
            {
                (start.AddMinutes(-5), "app", Heavy, 1), (start, "app", Heavy, 100), (start.AddMinutes(30), "app", Heavy, 400), (end, "app", Heavy, 1000), (end.AddMinutes(5), "app", Heavy, 5000),
                (start.AddMinutes(10), null, Heavy, 50), (end.AddMinutes(-5), null, Heavy, 90),
                (start, "other", Heavy, 10), (end, "other", Heavy, 30), (start, "", Heavy, 5), (end, "", Heavy, 12),
                (start.AddMinutes(20), "app", Middle, 77),
                (start, "app", Light, 500),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                    + "VALUES ($1, $2, $3, $4, $5::text, $6, $7, 0, 0, $7, 0, 0, 0, $8)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, (object?)database ?? DBNull.Value, id, cpu, DarlingMcpTestData.Naive(start.AddDays(-9)));
            }

            var page = await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, end, 10, ct);
            Assert.Equal(new (string?, long, double?, long?)[] { ("app", Heavy, 900, 900), (null, Heavy, 40, 40), ("other", Heavy, 20, 20), ("", Heavy, 7, 7), ("app", Middle, 0, 0) },
                page.Rows.Select(r => (r.DatabaseName, r.QueryId, (double?)r.TotalCpuMs, (long?)r.ExecReadBytes)).ToArray());
            Assert.Equal(967.0, page.WindowTotalCpuMs);
        });
    }

    /// <summary>Each counter rises by its own amount, so a figure read from another counter's place is wrong.</summary>
    [Fact]
    public async Task KernelStats_EachFigureIsTheRiseOfItsOwnCounter()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var start = new DateTime(2026, 6, 20, 10, 0, 0, DateTimeKind.Utc);
            var end = start.AddHours(1);
            foreach (var (at, user, system, plan, read, write, minor, major) in new (DateTime, int, int, int, long, long, long, long)[]
            {
                (start.AddMinutes(10), 100, 20, 5, 1000, 2000, 40, 3),
                (start.AddMinutes(40), 400, 90, 18, 9192, 6096, 640, 14),
            })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_kernel_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, exec_user_time_ms, exec_system_time_ms, plan_cpu_time_ms, exec_read_bytes, exec_write_bytes, minor_faults, major_faults, stats_since) "
                    + "VALUES ($1, $2, $3, $4, 'app', $5, $6, $7, $8, $9, $10, $11, $12, $13)",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Heavy, user, system, plan, read, write, minor, major, DarlingMcpTestData.Naive(start.AddDays(-9)));
            }

            var row = Assert.Single((await DarlingPgKernelStatsReader.GetPgKernelStatsPageAsync(postgres, ServerId, start, end, 10, ct)).Rows);
            Assert.False(row.CounterReset);
            Assert.Equal(300.0, row.ExecUserTimeMs);
            Assert.Equal(70.0, row.ExecSystemTimeMs);
            Assert.Equal(370.0, row.TotalCpuMs);
            Assert.Equal(8192L, row.ExecReadBytes);
            Assert.Equal(4096L, row.ExecWriteBytes);
            Assert.Equal(11L, row.MajorFaults);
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
VALUES ($1, $2, $3, $4, 'app', 'public', 't', 'c', '=', $5, 120, 1000, $6, CASE WHEN $6::bigint = 10 THEN NULL ELSE 1.5 END, 0.01)",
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
            Assert.Null(row.WorstEstimateErrorRatio);
            Assert.Equal(1.5, unpinned[0].WorstEstimateErrorRatio);
        });
    }

    [Fact]
    public async Task PlanCapture_CarriesTheDurationOfTheLatestCapture_AndNullWhenThatCaptureStoredNone()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var first = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            var last = first.AddMinutes(10);
            foreach (var (at, duration) in new (DateTime, string)[] { (first, "1000.0"), (last, "3000.0") })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
                    + "VALUES ($1, $2, $3, $4, $5, 'h1', " + duration + ", 3, 'Seq Scan', '{\"Plan\":{\"Node Type\":\"Seq Scan\"}}')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Heavy);
            }

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
                + "VALUES ($1, $2, $3, $4, $5, 'h2', NULL, 3, 'Seq Scan', '{\"Plan\":{\"Node Type\":\"Index Scan\"}}')",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(last), ServerId, ServerName, Heavy);

            var rows = await DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(
                postgres, ServerId, first.AddHours(-1), last.AddHours(1), 10, Heavy, ct);
            Assert.Equal(3000.0, Assert.Single(rows, r => r.PlanHash == "h1").LatestDurationMs);
            Assert.Null(Assert.Single(rows, r => r.PlanHash == "h2").LatestDurationMs);
        });
    }

    [Fact]
    public async Task PlanCapture_TwoCapturesInOnePass_PairTheDurationWithThePlanShown()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            // The greater plan_json text is the one max() shows; it has the SMALLER duration.
            foreach (var (duration, planJson) in new (string, string)[] { ("9000.0", "{\"Plan\":{\"Node Type\":\"Seq Scan\",\"A\":1}}"), ("1500.0", "{\"Plan\":{\"Node Type\":\"Seq Scan\",\"B\":2}}") })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO pg_plan_capture (collection_id, collection_time, server_id, server_name, query_id, plan_hash, duration_ms, node_count, top_node_type, plan_json) "
                    + "VALUES ($1, $2, $3, $4, $5, 'h1', " + duration + ", 3, 'Seq Scan', '" + planJson + "')",
                    CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(at), ServerId, ServerName, Heavy);
            }

            var rows = await DarlingPgPlanCaptureReader.GetPgPlanCaptureAsync(
                postgres, ServerId, at.AddHours(-1), at.AddHours(1), 10, Heavy, ct);
            var row = Assert.Single(rows);
            Assert.Contains("\"B\":2", row.PlanJson);
            Assert.Equal(1500.0, row.LatestDurationMs);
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
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Heavy, 10, 10 * (i + 1), 10.0, tempRead[i], tempWritten[i], wal[i], deltaCalls: 10);
            }

            /* Series two (user 11), same snapshots, no WAL counter and a steady 10 temp blocks read a minute, so the interval is the
               snapshot's and not doubled, and a NULL WAL is not read as a reset or as zero. */
            for (var i = 0; i < 6; i++)
            {
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Heavy, 11, 10 * (i + 1), 10.0, 1000 + (10 * i), 0, null, deltaCalls: 10);
            }

            /* A second query with no WAL counter on any row. */
            for (var i = 0; i < 3; i++)
            {
                await InsertStatementAsync(connection, ct, baseTime.AddMinutes(i), Middle, 10, 10 * (i + 1), 10.0, 100 * i, 0, null, deltaCalls: 10);
            }

            var start = baseTime.AddMinutes(-30);
            var end = baseTime.AddMinutes(30);

            var buckets = await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct);
            var bucket = Assert.Single(buckets);
            Assert.Equal(baseTime, bucket.BucketStartUtc);
            /* The store's own rule (#7909): the first row of each series is a first sighting (delta_calls = calls), credited its cumulative figure.
               Series one: 100 + 200 + 300 + 0 (the clamped step) + 100 + 100 read, 10 + 10 + 10 + 0 + 10 + 10 written, 1000 + 2000 + 3000 + 0 + 1000 + 1000 WAL,
               one reset. Series two: 1000 + five steps of 10 read. The first sighting has no earlier row, so the five steps are the interval. */
            Assert.Equal(1850, bucket.TempBlksRead);
            Assert.Equal(50, bucket.TempBlksWritten);
            Assert.Equal(8000L, bucket.WalBytes);
            Assert.Equal(1, bucket.CounterResets);
            Assert.Equal(300.0, bucket.IntervalSeconds);
            Assert.Equal(60, bucket.Rows);

            var noWal = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Middle, start, end, 60, ct));
            Assert.Null(noWal.WalBytes);
            Assert.Equal(200, noWal.TempBlksRead);
            Assert.Equal(15, noWal.Rows);
            Assert.Equal(0, noWal.CounterResets);
        });
    }

    /// <summary>The window's top queries figure for one id, the number the resource series has to equal (#7909, #12273).</summary>
    private static async Task<DarlingPgStatementReader.PgStatementRow> TopRowAsync(NpgsqlDataSource postgres, long queryId, DateTime start, DateTime end, CancellationToken ct)
    {
        var page = await DarlingPgStatementReader.GetPgTopQueriesPageAsync(postgres, ServerId, start, end, 5, true, queryId, ct);
        return Assert.Single(page.Rows);
    }

    [Fact]
    public async Task ResourceBuckets_ADatedResetThatComesBackAboveTheOldValue_IsCreditedAndCountedLikeTopQueries()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var baseTime = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            await InsertStatementAsync(connection, ct, baseTime, Heavy, 10, 100, 10.0, 100, 10, 1000);
            /* A reset the collector dated: calls and delta_calls are both 50, and the counters come back ABOVE the old values. */
            await InsertStatementAsync(connection, ct, baseTime.AddMinutes(1), Heavy, 10, 50, 10.0, 500, 70, 9000);

            var start = baseTime.AddMinutes(-30);
            var end = baseTime.AddMinutes(30);
            var top = await TopRowAsync(postgres, Heavy, start, end, ct);
            var bucket = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct));

            Assert.Equal(600, top.TempBlocksRead);
            Assert.Equal(top.TempBlocksRead, bucket.TempBlksRead);
            Assert.Equal(top.TempBlocksWritten, bucket.TempBlksWritten);
            Assert.Equal(80, bucket.TempBlksWritten);
            Assert.Equal(1, bucket.CounterResets);
        });
    }

    [Fact]
    public async Task ResourceBuckets_AnUnmeasuredInterval_ContributesNothing_AndItsTimeIsNotInTheInterval()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var baseTime = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            await InsertStatementAsync(connection, ct, baseTime, Heavy, 10, 10, 10.0, 100, 0, 1000, deltaCalls: 10);
            /* delta_calls = 0: the collector could not measure this interval, so its 300 temp blocks are not credited. */
            await InsertStatementAsync(connection, ct, baseTime.AddMinutes(1), Heavy, 10, 20, 10.0, 400, 0, 4000, deltaCalls: 0);
            await InsertStatementAsync(connection, ct, baseTime.AddMinutes(2), Heavy, 10, 30, 10.0, 450, 0, 4500, deltaCalls: 10);

            var start = baseTime.AddMinutes(-30);
            var end = baseTime.AddMinutes(30);
            var top = await TopRowAsync(postgres, Heavy, start, end, ct);
            var bucket = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct));

            Assert.Equal(150, top.TempBlocksRead);
            Assert.Equal(top.TempBlocksRead, bucket.TempBlksRead);
            Assert.Equal(1500L, bucket.WalBytes);
            Assert.Equal(0, bucket.CounterResets);
            Assert.Equal(60.0, bucket.IntervalSeconds);
        });
    }

    [Fact]
    public async Task ResourceBuckets_AStatementWhoseOnlyInWindowRowIsItsFirstSighting_ReturnsItsRowsAndFigures()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            var at = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            await InsertStatementAsync(connection, ct, at, Heavy, 10, 25, 10.0, 70, 8, 900, deltaRows: 7);

            var start = at.AddMinutes(-30);
            var end = at.AddMinutes(30);
            var top = await TopRowAsync(postgres, Heavy, start, end, ct);
            var bucket = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct));

            Assert.Equal(7, bucket.Rows);
            Assert.Equal(70, top.TempBlocksRead);
            Assert.Equal(top.TempBlocksRead, bucket.TempBlksRead);
            Assert.Equal(900L, bucket.WalBytes);
            Assert.Equal(0, bucket.CounterResets);
        });
    }

    [Fact]
    public async Task ResourceBuckets_LeaveTheSamplersOwnSleepOut_AsTopQueriesDoes()
    {
        await RunAsync(async (connection, postgres, ct) =>
        {
            const long ServiceUserId = 10;
            const long AppUserId = 11;
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var at = new DateTime(2026, 3, 10, 12, 0, 0, DateTimeKind.Utc);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_statement_text (server_id, queryid, query_text, first_seen, last_seen, own_entries) VALUES ($1, $2, $3, $4, $4, $5::jsonb)",
                ServerId, Heavy, PgOwnStatement.Mark("SELECT pg_sleep($1)"), DarlingMcpTestData.Naive(at),
                string.Create(System.Globalization.CultureInfo.InvariantCulture, $"[{{\"u\":{ServiceUserId},\"d\":1}}]"));
            /* The service's own entry of the sleep, and an application's own pg_sleep under the same queryid (not an own entry, so it stays). */
            await InsertStatementAsync(connection, ct, at, Heavy, ServiceUserId, 30, 30000.0, 1000, 0, 0);
            await InsertStatementAsync(connection, ct, at, Heavy, AppUserId, 3, 30.0, 5, 0, 0);

            var start = at.AddMinutes(-30);
            var end = at.AddMinutes(30);
            var top = await TopRowAsync(postgres, Heavy, start, end, ct);
            var bucket = Assert.Single(await DarlingPgTrendReader.GetQueryResourceBucketsAsync(postgres, ServerId, Heavy, start, end, 60, ct));

            Assert.Equal(5, top.TempBlocksRead);
            Assert.Equal(top.TempBlocksRead, bucket.TempBlksRead);
            Assert.Equal(5, bucket.Rows);
        });
    }
}
