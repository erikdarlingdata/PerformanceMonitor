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
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/* #1776 own-store: each test mints a scratch database, because it materializes continuous aggregates, which no other class sharing the store may see. */
/// <summary>
/// #10226, live: the io hourly (<c>query_stats_io_hourly</c>, <c>procedure_stats_io_hourly</c>) holds, for every column and every row of its
/// interval-honest sibling, the same values. A reader that selects interval columns therefore returns the same rows from either relation, which is what
/// lets a reader name the io relation by changing the name alone. The seed has rows the view leaves out (a restart row with interval 0), a row with a
/// NULL interval (written before the column existed), several statements and objects per hour, and loads that differ so min, max and sums differ.
/// </summary>
public sealed class IoHourlyRowEqualityLiveTests
{
    private const int ServerId = -1022601;
    private const string ServerName = "a10226-io-hourly";

    [Fact]
    public Task QueryStats_IoHourlyHoldsEveryRowAndColumnOfTheIntervalHourly() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await AssertSameRowsAsync(connection, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView, ct);
        });

    [Fact]
    public Task ProcedureStats_IoHourlyHoldsEveryRowAndColumnOfTheIntervalHourly() =>
        WithStoreAsync(async (connection, ct) =>
        {
            await AssertSameRowsAsync(connection, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView, ct);
        });

    /// <summary>The rows of <paramref name="interval"/> and <paramref name="io"/> over the interval view's own columns (read from the catalog), compared in both directions.</summary>
    private static async Task AssertSameRowsAsync(NpgsqlConnection connection, string interval, string io, CancellationToken ct)
    {
        string columns;
        await using (var read = new NpgsqlCommand(
            "SELECT string_agg(quote_ident(column_name), ', ' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'collect' AND table_name = $1", connection))
        {
            read.Parameters.AddWithValue(interval);
            columns = (string)(await read.ExecuteScalarAsync(ct))!;
        }

        Assert.Contains("sample_interval_seconds_sum", columns, StringComparison.Ordinal);
        var intervalRows = await ScalarAsync(connection, $"SELECT count(*) FROM collect.{interval}", ct);
        Assert.True(intervalRows > 20, $"{interval} holds {intervalRows} rows: the seed did not materialize");
        Assert.Equal(intervalRows, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{io}", ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT {columns} FROM collect.{interval} EXCEPT SELECT {columns} FROM collect.{io}) d", ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM (SELECT {columns} FROM collect.{io} EXCEPT SELECT {columns} FROM collect.{interval}) d", ct));

        /* The restart row (interval 0, 999999 worker time) is in neither view, so no bucket carries its maximum. */
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{io} WHERE worker_time_max = 999999", ct));
        Assert.Equal(0L, await ScalarAsync(connection, $"SELECT count(*) FROM collect.{interval} WHERE worker_time_max = 999999", ct));
    }

    private static async Task<long> ScalarAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct));
    }

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #10226 io hourly tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await TimescaleSupport.TryEnableAsync(connection, null, ct);
        Assert.SkipWhen(!timescaleEnabled, "The live #10226 io hourly tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));

        await using (var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection))
        {
            await stop.ExecuteNonQueryAsync(ct);
        }

        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var end = LiveClock.AnchoredEndNotAfterNow().AddMinutes(20);
        var start = end.AddHours(-6);
        var hour = new DateTime(end.Year, end.Month, end.Day, end.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(2);

        /* Statement n: its own load per row, so min, max and sum differ between statements and between hours. Every statement has a row each ten minutes. */
        await DarlingMcpTestData.ExecAsync(connection, ct, $"""
            INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                     delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_physical_reads,
                                     delta_logical_writes, sample_interval_seconds)
            SELECT 1022600000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'db' || (n % 2), '0xH' || n, '0xS' || n,
                   1000 * n + (extract(minute FROM t))::int, 2000 * n, 1 + n % 5, 10 * n, n % 3, 3 * n,
                   CASE WHEN n = 3 AND extract(minute FROM t) = 0 THEN NULL ELSE 600 END
            FROM generate_series(1, 6) AS n
            CROSS JOIN generate_series($1::timestamp, $2::timestamp, interval '10 minutes') AS t
            """, start, end);
        await DarlingMcpTestData.ExecAsync(connection, ct, $"""
            INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
                                         object_type, sql_handle, plan_handle, delta_execution_count, delta_worker_time, delta_elapsed_time,
                                         delta_logical_reads, delta_spills, min_worker_time, max_worker_time, sample_interval_seconds)
            SELECT 1022610000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'db' || (n % 2), CASE WHEN n = 2 THEN NULL ELSE 'dbo' END,
                   'P' || n, 'P', 'sh' || n, 'ph' || n, 1 + n % 5, 1000 * n + (extract(minute FROM t))::int, 2000 * n, 10 * n, n % 2, n, 2 * n,
                   CASE WHEN n = 3 AND extract(minute FROM t) = 0 THEN NULL ELSE 600 END
            FROM generate_series(1, 6) AS n
            CROSS JOIN generate_series($1::timestamp, $2::timestamp, interval '10 minutes') AS t
            """, start, end);

        /* The restart rows: interval 0, stamped on a statement and an object that also have rows in the same hour. */
        await DarlingMcpTestData.ExecAsync(connection, ct, $"""
            INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                     delta_worker_time, delta_elapsed_time, delta_execution_count, delta_logical_reads, delta_physical_reads,
                                     delta_logical_writes, sample_interval_seconds)
            VALUES (1022609000001, $1, {ServerId}, '{ServerName}', 'db1', '0xH1', '0xS1', 999999, 999999, 9, 99, 9, 9, 0)
            """, start.AddMinutes(5));
        await DarlingMcpTestData.ExecAsync(connection, ct, $"""
            INSERT INTO procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name,
                                         object_type, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
            VALUES (1022609000002, $1, {ServerId}, '{ServerName}', 'db1', 'dbo', 'P1', 'P', 9, 999999, 999999, 0)
            """, start.AddMinutes(5));

        foreach (var view in new[]
        {
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView,
            TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView,
        })
        {
            await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
            refresh.Parameters.AddWithValue(start.AddHours(-3));
            refresh.Parameters.AddWithValue(hour);
            await refresh.ExecuteNonQueryAsync(ct);
        }

        var bodySucceeded = false;
        try
        {
            await body(connection, ct);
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
}
