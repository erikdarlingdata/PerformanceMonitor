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
/// #12054: <c>get_pg_top_queries</c> serves the JIT time and the spread of execution time that <c>pg_statement_stats</c> now stores (V367).
/// The JIT counters are cumulative, so the window's figure is the difference between samples, like <c>wal_bytes</c>, and the share is taken over
/// execution plus JIT time so it never passes 100. A standard deviation does not difference, so the window's spread is rebuilt from the
/// differenced sum of squares (calls x (stddev^2 + mean^2)), pooled over the statement's entries, with the same reset rule as the other
/// counters. A row from a target whose extension has no JIT columns (before 1.10) reads null, never zero: zero would say the statement never compiled.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTopQueriesJitLiveTests
{
    private const int ServerId = -853978;
    private const string ServerName = "pg-top-queries-jit";
    private const long JitQueryId = 1201;
    private const long NoJitQueryId = 1202;
    private const long OverQueryId = 1203;
    private const long PooledQueryId = 1204;
    private const long ResetQueryId = 1205;
    private const long StraddleQueryId = 1206;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task JitIsDifferencedOverTheWindow_ItsShareNeverPasses100_TheSpreadIsPooledOverTheWindow_AndAnOldExtensionReadsNullNotZero()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pg_top_queries JIT test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);
            var t1 = t0.AddSeconds(60);

            /* The JIT statement: JIT time goes from 500 to 1,500 ms and functions from 10 to 30, so the window's JIT time is 1,000 ms beside 4,000 ms of
               execution, a 20% share (1,000 of 5,000). */
            await SeedAsync(connection, ct, t0, JitQueryId, 10, calls: 100, totalMs: 1_000, mean: 10, stddev: 0, deltaCalls: 0, deltaMs: 0, jitFunctions: 10, jitMs: 500);
            await SeedAsync(connection, ct, t1, JitQueryId, 10, calls: 140, totalMs: 5_000, mean: 35.714, stddev: 10, deltaCalls: 40, deltaMs: 4_000, jitFunctions: 30, jitMs: 1_500);

            /* JIT time over execution time: 10 s of JIT beside 2 s of execution. Generation is outside total_exec_time and the plain ratio would read 500%;
               the share is over execution plus JIT time, 83.3%, and under 100. */
            await SeedAsync(connection, ct, t0, OverQueryId, 10, calls: 100, totalMs: 1_000, mean: 10, stddev: 0, deltaCalls: 0, deltaMs: 0, jitFunctions: 1, jitMs: 0);
            await SeedAsync(connection, ct, t1, OverQueryId, 10, calls: 110, totalMs: 3_000, mean: 27.27, stddev: 5, deltaCalls: 10, deltaMs: 2_000, jitFunctions: 11, jitMs: 10_000);

            /* One statement, two entries (two users) in the same snapshots. The window's executions are 50 at 20 ms and 50 at 40 ms (entry 10) and 50 at
               10 ms (entry 11): 150 calls, mean 23.33 ms and a population variance of 155.56, a spread of 12.47 ms. Each entry's own deviation at the newest
               sample (12.25 and 20) would be the wrong answer: the pooled figure comes from the summed squares. */
            await SeedAsync(connection, ct, t0, PooledQueryId, 10, calls: 100, totalMs: 1_000, mean: 10, stddev: 0, deltaCalls: 0, deltaMs: 0);
            await SeedAsync(connection, ct, t1, PooledQueryId, 10, calls: 200, totalMs: 4_000, mean: 20, stddev: Math.Sqrt(150), deltaCalls: 100, deltaMs: 3_000);
            await SeedAsync(connection, ct, t0, PooledQueryId, 11, calls: 50, totalMs: 2_500, mean: 50, stddev: 0, deltaCalls: 0, deltaMs: 0);
            await SeedAsync(connection, ct, t1, PooledQueryId, 11, calls: 100, totalMs: 3_000, mean: 30, stddev: 20, deltaCalls: 50, deltaMs: 500);

            /* A reset inside the window: the counters restart, the collector dates it (delta_calls equals calls) and credits the entry's whole accrual: 10
               calls at 10 ms and 10 at 30 ms, mean 20 ms, spread 10 ms. A difference against the pre-reset figures would clamp to nothing and read 0. */
            await SeedAsync(connection, ct, t0, ResetQueryId, 10, calls: 1_000, totalMs: 10_000, mean: 10, stddev: 0, deltaCalls: 0, deltaMs: 0);
            await SeedAsync(connection, ct, t1, ResetQueryId, 10, calls: 20, totalMs: 400, mean: 20, stddev: 10, deltaCalls: 20, deltaMs: 400);

            /* The statement from a target on pg_stat_statements before 1.10: the JIT columns were never reported. */
            await SeedNoJitAsync(connection, ct, t0, NoJitQueryId, deltaCalls: 0, deltaTimeMs: 0);
            await SeedNoJitAsync(connection, ct, t1, NoJitQueryId, deltaCalls: 10, deltaTimeMs: 500);

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var rows = root.GetProperty("queries").EnumerateArray().ToArray();
            JsonElement Row(long id) => rows.Single(r => r.GetProperty("queryid").GetString() == id.ToString());

            var jit = Row(JitQueryId);
            Assert.Equal(1_000d, jit.GetProperty("jit_time_ms").GetDouble());
            Assert.Equal(20, jit.GetProperty("jit_functions").GetInt64());
            Assert.Equal(20.0, jit.GetProperty("jit_pct_of_exec_time").GetDouble());

            var over = Row(OverQueryId);
            Assert.Equal(10_000d, over.GetProperty("jit_time_ms").GetDouble());
            Assert.Equal(83.3, over.GetProperty("jit_pct_of_exec_time").GetDouble());

            var pooled = Row(PooledQueryId);
            Assert.Equal(12.472, pooled.GetProperty("stddev_exec_time_ms").GetDouble(), 2);
            Assert.Equal(23.333, pooled.GetProperty("mean_exec_time_ms").GetDouble(), 2);
            Assert.Equal(0.53, pooled.GetProperty("exec_time_spread").GetDouble(), 2);

            var reset = Row(ResetQueryId);
            Assert.Equal(10d, reset.GetProperty("stddev_exec_time_ms").GetDouble(), 2);
            Assert.Equal(20d, reset.GetProperty("mean_exec_time_ms").GetDouble(), 2);

            var noJit = Row(NoJitQueryId);
            Assert.Equal(JsonValueKind.Null, noJit.GetProperty("jit_time_ms").ValueKind);
            Assert.Equal(JsonValueKind.Null, noJit.GetProperty("jit_functions").ValueKind);
            Assert.Equal(JsonValueKind.Null, noJit.GetProperty("jit_pct_of_exec_time").ValueKind);
            Assert.Equal(JsonValueKind.Null, noJit.GetProperty("stddev_exec_time_ms").ValueKind);
            Assert.Equal(JsonValueKind.Null, noJit.GetProperty("exec_time_spread").ValueKind);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// PostgreSQL's GREATEST skips NULLs, so GREATEST(x - LAG(x), 0) is 0, not NULL, when the row or the one before it carries no figure (rows stored
    /// before V367, the first row after them, rows an older build writes). Those rows' calls and time were then counted against a sum of squares
    /// that gained nothing, and a window across the upgrade read a steady statement as perfectly consistent (spread 0). The window here holds an
    /// interval from before the rung, one whose previous row is such a row, and one fully measured: the spread, the JIT time and the JIT share
    /// are read over the measured interval only.
    /// </summary>
    [Fact]
    public async Task AWindowAcrossTheUpgrade_ReadsTheSpreadAndTheJitShareOverTheMeasuredIntervalsOnly_NotZero()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live get_pg_top_queries JIT test.");

        var ct = TestContext.Current.CancellationToken;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);

        await using var dataSource = NpgsqlDataSource.Create(cs!);
        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var t0 = LiveClock.NowNotAfterReal().AddMinutes(-30);

            /* A steady statement at 10 ms, 100 calls per interval. The first two rows are from before the rung (no deviation, no JIT columns), the
               third is the first row after it (its previous row has none), the fourth is the only interval both of whose rows carry them: the
               entry's sum of squares goes from 300 x (4 + 100) to 400 x (4 + 100), 100 calls at a spread of 2 ms, with 200 ms and 4 functions of JIT. */
            await SeedAsync(connection, ct, t0, StraddleQueryId, 10, calls: 100, totalMs: 1_000, mean: 10, stddev: null, deltaCalls: 0, deltaMs: 0);
            await SeedAsync(connection, ct, t0.AddSeconds(60), StraddleQueryId, 10, calls: 200, totalMs: 2_000, mean: 10, stddev: null, deltaCalls: 100, deltaMs: 1_000);
            await SeedAsync(connection, ct, t0.AddSeconds(120), StraddleQueryId, 10, calls: 300, totalMs: 3_000, mean: 10, stddev: 2, deltaCalls: 100, deltaMs: 1_000, jitFunctions: 5, jitMs: 100);
            await SeedAsync(connection, ct, t0.AddSeconds(180), StraddleQueryId, 10, calls: 400, totalMs: 4_000, mean: 10, stddev: 2, deltaCalls: 100, deltaMs: 1_000, jitFunctions: 9, jitMs: 300);

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var row = root.GetProperty("queries").EnumerateArray().Single(r => r.GetProperty("queryid").GetString() == StraddleQueryId.ToString());

            Assert.Equal(2d, row.GetProperty("stddev_exec_time_ms").GetDouble(), 2);
            Assert.Equal(10d, row.GetProperty("mean_exec_time_ms").GetDouble(), 2);
            Assert.Equal(0.2, row.GetProperty("exec_time_spread").GetDouble(), 2);
            Assert.Equal(200d, row.GetProperty("jit_time_ms").GetDouble());
            Assert.Equal(4, row.GetProperty("jit_functions").GetInt64());
            /* 200 ms of JIT beside the 1,000 ms of the one measured interval: 16.7%. Against the window's 3,000 ms it would read 6.3%. */
            Assert.Equal(16.7, row.GetProperty("jit_pct_of_exec_time").GetDouble());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task SeedAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, long queryId, int userId,
        long calls, long totalMs, double mean, double? stddev, long deltaCalls, long deltaMs, long? jitFunctions = null, double? jitMs = null) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows,
     jit_functions, jit_time_ms, stddev_exec_time_ms)
VALUES ($1, $2, $3, $4, $5, 16384, $6, TRUE,
        $7, $8, 91.5, $9, 250,
        $10, $11, 0,
        $12, $13, $14)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName, queryId, userId,
            calls, totalMs, mean, deltaCalls, deltaMs, (object?)jitFunctions ?? DBNull.Value, (object?)jitMs ?? DBNull.Value, (object?)stddev ?? DBNull.Value);

    private static async Task SeedNoJitAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, long queryId, long deltaCalls, long deltaTimeMs) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, rows_returned, delta_calls, delta_total_exec_time_ms, delta_rows)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE, 100, 5000, 91.5, 250, $6, $7, 0)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName, queryId, deltaCalls, deltaTimeMs);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_stats WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM pg_statement_text WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM servers WHERE server_id = $1", ServerId);
        await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM config_monitored_servers WHERE server_id = $1", ServerId);
    }
}
