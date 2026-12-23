/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12320: the viewer's query detail window reads a part with no row through the gate, over a seeded collection_log. The kernel stats part of a statement
/// that has no kernel row reads <c>unavailable</c> until that collector logs a successful run in the window, then <c>empty</c>. Before the gate it read
/// <c>empty</c> both times.
/// </summary>
[Collection("live-postgres")]
public sealed class ViewerPgQueryDetailGateLiveTests
{
    private const int ServerId = -1232001;
    private const string ServerName = "pg-viewer-detail-gate";
    private const long QueryId = 3001;

    [Fact]
    public async Task PartWithNoRow_IsUnavailableUntilTheCollectorRanInTheWindow_ThenEmpty()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer query detail gate test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var now = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET created_date = $2 WHERE server_id = $1", ServerId, DarlingMcpTestData.Naive(now.AddDays(-60)));
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
                + "VALUES ($1, $2, $3, $4, $5, 1, 10, TRUE, 100, 1000, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, 0, 0, 1.0, 0.0, 0, 0, 0, 100, 1000, 5, 60)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-15)), ServerId, ServerName, QueryId);

            var server = new DarlingServer(ServerId, ServerName, ServerName, true, null, engineKind: MonitoredEngineKind.Postgres);
            var start = now.AddHours(-2);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            var neverRan = await viewer.GetPgQueryDetailAsync(server, "3001", start, now, ct);
            Assert.Equal(PgQueryDetailStatus.Unavailable, neverRan.Kcache.Status);
            Assert.Contains("pg_kernel_stats", neverRan.Kcache.Message);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms) "
                + "VALUES ($1, $2, $3, 'pg_kernel_stats', $4, 100, 'SUCCESS', NULL, 0, 80, 20)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-10)));

            var ran = await viewer.GetPgQueryDetailAsync(server, "3001", start, now, ct);
            Assert.Equal(PgQueryDetailStatus.Empty, ran.Kcache.Status);
            Assert.Contains("pg_kernel_stats ran 1 time", ran.Kcache.Message);

            /* #12948: one run of an hourly collector covers 2 hours, not 12. Runs across all 12 bring back the all-clear words. */
            Assert.Contains("This is not a collection gap", ran.Kcache.Message);
            var wideStart = now.AddHours(-12);
            var partly = await viewer.GetPgQueryDetailAsync(server, "3001", wideStart, now, ct);
            Assert.Equal(PgQueryDetailStatus.Empty, partly.Kcache.Status);
            Assert.Contains(" was watched, and nothing was found in it.", partly.Kcache.Message);
            Assert.DoesNotContain("This is not a collection gap", partly.Kcache.Message);
            for (var hours = 11; hours >= 0; hours--)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms) "
                    + "VALUES ($1, $2, $3, 'pg_kernel_stats', $4, 100, 'SUCCESS', NULL, 0, 80, 20)",
                    CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddHours(-hours)));
            }

            var watched = await viewer.GetPgQueryDetailAsync(server, "3001", wideStart, now, ct);
            Assert.Equal(PgQueryDetailStatus.Empty, watched.Kcache.Status);
            Assert.Contains("This is not a collection gap", watched.Kcache.Message);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>#12055 review: a self-hosted target's Performance Insights part reads not_collected through the viewer's real gate, and one whose collector ran reads empty.</summary>
    [Fact]
    public async Task SelfHostedTarget_InsightsPartIsNotCollected_UntilTheCollectorRan()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live viewer query detail gate test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var bodySucceeded = false;
        try
        {
            await using var connection = new NpgsqlConnection(scratch.ConnectionString);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = $2 WHERE server_id = $1", ServerId, MonitoredEngineKind.Postgres);

            var now = DateTime.UtcNow;
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO pg_statement_stats (collection_id, collection_time, server_id, server_name, queryid, database_id, user_id, toplevel, calls, total_exec_time_ms, min_exec_time_ms, max_exec_time_ms, mean_exec_time_ms, rows_returned, shared_blks_hit, shared_blks_read, shared_blks_dirtied, shared_blks_written, temp_blks_read, temp_blks_written, blk_read_time_ms, blk_write_time_ms, wal_records, wal_fpi, wal_bytes, delta_calls, delta_total_exec_time_ms, delta_rows, sample_interval_seconds) "
                + "VALUES ($1, $2, $3, $4, $5, 1, 10, TRUE, 100, 1000, 1.0, 20.0, 10.0, 100, 100, 10, 0, 0, 0, 0, 1.0, 0.0, 0, 0, 0, 100, 1000, 5, 60)",
                CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-15)), ServerId, ServerName, QueryId);

            var server = new DarlingServer(ServerId, ServerName, ServerName, true, null, engineKind: MonitoredEngineKind.Postgres);
            var start = now.AddHours(-2);
            await using var viewer = new ViewerDataService(scratch.ConnectionString);

            var selfHosted = await viewer.GetPgQueryDetailAsync(server, "3001", start, now, ct);
            Assert.Equal(PgQueryDetailStatus.NotCollected, selfHosted.InsightsWaits!.Status);
            Assert.Contains("Aurora or RDS endpoint", selfHosted.InsightsWaits.Message);

            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms) "
                + "VALUES ($1, $2, $3, 'pg_wait_insights', $4, 100, 'SUCCESS', NULL, 0, 80, 20)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(now.AddMinutes(-10)));

            var ran = await viewer.GetPgQueryDetailAsync(server, "3001", start, now, ct);
            Assert.Equal(PgQueryDetailStatus.Empty, ran.InsightsWaits!.Status);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }
}
