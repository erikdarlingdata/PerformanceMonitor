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
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10111: the Top Queries grid's hourly read lowers <c>parallel_tuple_cost</c> in its own transaction. The rows come out the same at either
/// setting, so no row check can tell whether the grid method makes the call. This runs the hourly read through
/// <see cref="ViewerDataService.GetTopQueriesByCpuTierAsync"/> on a store with one rolled-up row and counts, in <c>pg_stat_statements</c>, the
/// <c>set_config</c> statement the lowering sends (the module stores its constants as parameters, so the count matches on the statement's
/// shape). A grid that no longer makes the call sends none. The MCP reader's twin is <see cref="McpTopQueriesParallelReaderLiveTests"/>.
///
/// <para><b>#1776 own-store</b>: the test mints a scratch database (it materializes continuous aggregates the shared fixture must never
/// inherit), so the class is deliberately NOT in the <c>live-postgres</c> collection.</para>
/// </summary>
public sealed class TopQueriesGridParallelLiveTests
{
    private const int ServerId = -1011105;
    private const string ServerName = "viewer-grid-parallel";
    private static readonly DateTime WindowStart = new(2026, 1, 5, 0, 0, 0, DateTimeKind.Unspecified);

    [Fact]
    public async Task TheHourlyGrid_LowersParallelTupleCost_ThroughTheGridMethod()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live grid test.");

        var ct = TestContext.Current.CancellationToken;

        await using (var probe = new NpgsqlConnection(baseConnectionString))
        {
            await probe.OpenAsync(ct);
            await using var preloadCmd = new NpgsqlCommand("SELECT current_setting('shared_preload_libraries')", probe);
            var preload = (string)(await preloadCmd.ExecuteScalarAsync(ct))!;
            Assert.SkipWhen(!preload.Split(',').Select(s => s.Trim()).Contains("pg_stat_statements"),
                $"pg_stat_statements is not in shared_preload_libraries ('{preload}') - this rig's postgresql.conf must carry it to run this test.");
        }

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live grid test needs TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Exec(connection, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements", ct);
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var dbId = Convert.ToInt64(await Scalar(connection, "SELECT oid FROM pg_database WHERE datname = current_database()", ct), System.Globalization.CultureInfo.InvariantCulture);
        var windowEnd = WindowStart.AddDays(1);
        var firstBucket = WindowStart.AddHours(1);
        var end = WindowStart.AddHours(5);
        var bodySucceeded = false;
        try
        {
            await using (var insert = new NpgsqlCommand(@"
INSERT INTO collect.query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
     delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds,
     delta_logical_reads, delta_logical_writes, delta_physical_reads, delta_rows, delta_spills,
     min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time)
VALUES ($1, $2, $3, $4, 'GridParallelDb', '0xGPAR1', '0xGPAR1H', 5000, 4500, 5, 3600, 100, 10, 1, 0, 0, 800, 1200, 850, 950)", connection))
            {
                insert.Parameters.AddWithValue(CollectionIdGenerator.Next());
                insert.Parameters.AddWithValue(DarlingMcpTestData.TruncateToSeconds(firstBucket.AddMinutes(10)));
                insert.Parameters.AddWithValue(ServerId);
                insert.Parameters.AddWithValue(ServerName);
                await insert.ExecuteNonQueryAsync(ct);
            }

            /* Refresh the rollup over the window, then purge raw so the grid has only the hourly tier to answer from. */
            await using (var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{TimescaleSupport.QueryStatsIoHourlyView}'::regclass, $1::timestamp, $2::timestamp)", connection))
            {
                refresh.Parameters.AddWithValue(WindowStart);
                refresh.Parameters.AddWithValue(windowEnd.AddHours(1));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            await using (var purge = new NpgsqlCommand("DELETE FROM collect.query_stats WHERE server_id = $1", connection))
            {
                purge.Parameters.AddWithValue(ServerId);
                await purge.ExecuteNonQueryAsync(ct);
            }

            await using var table = new NpgsqlConnection(scratch.ConnectionString);
            await table.OpenAsync(ct);

            var run = await PgStatementTable.RunAsync(table, ct, async pass =>
            {
                await using (var reset = new NpgsqlCommand("SELECT pg_stat_statements_reset(0, $1, 0)", table))
                {
                    reset.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = (uint)dbId });
                    await reset.ExecuteNonQueryAsync(ct);
                }

                await using var viewer = new ViewerDataService(scratch.ConnectionString);
                var (rows, tier) = await viewer.GetTopQueriesByCpuTierAsync(ServerId, firstBucket, end, 50, cancellationToken: ct);
                Assert.Equal("hourly", tier);
                Assert.Equal(5L, rows.Sum(r => r.TotalExecutions));

                await pass.BeforeReadAsync(ct);

                await using var count = new NpgsqlCommand(
                    "SELECT COALESCE(SUM(calls), 0)::bigint FROM pg_stat_statements WHERE dbid = $1 AND query LIKE '%set_config%current_setting%float8%'", table);
                count.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Oid, Value = (uint)dbId });
                var calls = (long)(await count.ExecuteScalarAsync(ct))!;
                Assert.True(calls >= 1, "the hourly grid never sent the parallel_tuple_cost lowering");
            }, forcePass: false);
            PgStatementTable.AssertNoPassInside(run);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                await using var probe = new NpgsqlCommand(
                    "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = pg_catalog.current_database() " +
                    "AND backend_type LIKE 'TimescaleDB Background Worker Scheduler%'", cleanup);
                Assert.Equal(0L, Convert.ToInt64(await probe.ExecuteScalarAsync(cleanupCt), System.Globalization.CultureInfo.InvariantCulture));
            });
        }
    }

    private static async Task Exec(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<object?> Scalar(NpgsqlConnection connection, string sql, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return await command.ExecuteScalarAsync(ct);
    }
}
