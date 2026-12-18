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
/// The JIT counters are cumulative, so the window's figure is the difference between samples, like <c>wal_bytes</c>. The deviation
/// is a lifetime figure that cannot be differenced, so the newest sample's value is served beside the mean it was read with. A row
/// from a target whose extension has no JIT columns (before 1.10) reads null, never zero: zero would say the statement never compiled.
/// </summary>
[Collection("live-postgres")]
public sealed class PgTopQueriesJitLiveTests
{
    private const int ServerId = -853978;
    private const string ServerName = "pg-top-queries-jit";
    private const long JitQueryId = 1201;
    private const long NoJitQueryId = 1202;
    private const long DeformQueryId = 1203;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    [Fact]
    public async Task JitIsDifferencedOverTheWindow_TheSpreadIsTheNewestSample_AndAnOldExtensionReadsNullNotZero()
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

            var t0 = LiveClock.Now().AddMinutes(-30);
            var t1 = t0.AddSeconds(60);

            /* The JIT statement: generation, inlining, optimization and emission sum to 500 ms at the first sample and 1,500 ms at the second, so
               the window's JIT time is 1,000 ms over 4,000 ms of execution, a 25% share. Functions go from 10 to 30. The first sample's deviation is
               10 and the second's 80 against a mean of 20: the newest pair is served, a spread of 4. */
            await SeedJitAsync(connection, ct, t0, JitQueryId, deltaCalls: 0, deltaTimeMs: 0,
                functions: 10, generation: 100, inlining: 50, optimization: 200, emission: 150, stddev: 10, mean: 25);
            await SeedJitAsync(connection, ct, t1, JitQueryId, deltaCalls: 40, deltaTimeMs: 4_000,
                functions: 30, generation: 300, inlining: 150, optimization: 600, emission: 450, stddev: 80, mean: 20);

            /* The same JIT figures on a PostgreSQL 17 target, which also reports deform time (pg_stat_statements 1.11): 100 ms at the first sample and
               300 ms at the second add 200 ms to the window's JIT time, 1,200 ms over 4,000 ms, a 30% share. */
            await SeedJitAsync(connection, ct, t0, DeformQueryId, deltaCalls: 0, deltaTimeMs: 0,
                functions: 10, generation: 100, inlining: 50, optimization: 200, emission: 150, stddev: 10, mean: 25, deform: 100);
            await SeedJitAsync(connection, ct, t1, DeformQueryId, deltaCalls: 40, deltaTimeMs: 4_000,
                functions: 30, generation: 300, inlining: 150, optimization: 600, emission: 450, stddev: 80, mean: 20, deform: 300);

            /* The statement from a target on pg_stat_statements before 1.10: the JIT columns were never reported, and the spread is the extension's own. */
            await SeedNoJitAsync(connection, ct, t0, NoJitQueryId, deltaCalls: 0, deltaTimeMs: 0);
            await SeedNoJitAsync(connection, ct, t1, NoJitQueryId, deltaCalls: 10, deltaTimeMs: 500);

            var root = JsonDocument.Parse(await DarlingMcpPgStatementTools.GetPgTopQueries(dataSource, ServerName, 4)).RootElement;
            Assert.False(root.TryGetProperty("status", out var status) && status.GetString() == "error", $"the read threw instead of executing: {root}");
            var rows = root.GetProperty("queries").EnumerateArray().ToArray();
            var jit = rows.Single(r => r.GetProperty("queryid").GetString() == JitQueryId.ToString());
            var deform = rows.Single(r => r.GetProperty("queryid").GetString() == DeformQueryId.ToString());
            var noJit = rows.Single(r => r.GetProperty("queryid").GetString() == NoJitQueryId.ToString());

            Assert.Equal(1_000d, jit.GetProperty("jit_time_ms").GetDouble());
            Assert.Equal(20, jit.GetProperty("jit_functions").GetInt64());
            Assert.Equal(25.0, jit.GetProperty("jit_pct_of_exec_time").GetDouble());
            Assert.Equal(80d, jit.GetProperty("stddev_exec_time_ms").GetDouble());
            Assert.Equal(20d, jit.GetProperty("mean_exec_time_ms").GetDouble());
            Assert.Equal(4.0, jit.GetProperty("exec_time_spread").GetDouble());

            Assert.Equal(1_200d, deform.GetProperty("jit_time_ms").GetDouble());
            Assert.Equal(30.0, deform.GetProperty("jit_pct_of_exec_time").GetDouble());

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

    private static async Task SeedJitAsync(
        NpgsqlConnection connection, CancellationToken ct, DateTime collectionTimeUtc, long queryId, long deltaCalls, long deltaTimeMs,
        long functions, double generation, double inlining, double optimization, double emission, double stddev, double mean, double? deform = null) =>
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_statement_stats
    (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel,
     calls, total_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned,
     delta_calls, delta_total_exec_time_ms, delta_rows,
     jit_functions, jit_generation_time_ms, jit_inlining_time_ms, jit_optimization_time_ms, jit_emission_time_ms, stddev_exec_time_ms, jit_deform_time_ms)
VALUES ($1, $2, $3, $4, $5, 16384, 10, TRUE,
        100, 5000, 91.5, $14, 250,
        $6, $7, 0,
        $8, $9, $10, $11, $12, $13, $15)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(collectionTimeUtc), ServerId, ServerName, queryId,
            deltaCalls, deltaTimeMs, functions, generation, inlining, optimization, emission, stddev, mean, (object?)deform ?? DBNull.Value);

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
