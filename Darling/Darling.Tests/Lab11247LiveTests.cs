/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Temporary lab for #11247 (removed before the PR). Gated on DARLING_LAB_11247.</summary>
public sealed class Lab11247LiveTests
{
    private const int ServerId = 11247;
    private const string ServerName = "lab-11247";
    private const int WaitTypes = 300;

    [Fact]
    public async Task Lab()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs) || Environment.GetEnvironmentVariable("DARLING_LAB_11247") is null, "lab only");
        var ct = TestContext.Current.CancellationToken;
        var outFile = "C:/runner/tmp/lab11247.txt";
        Directory.CreateDirectory("C:/runner/tmp");
        var sb = new StringBuilder();

        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
        await Exec(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);

        var now = LiveClock.Now();
        var today = now.Date;

        /* raw waits: the last 3 days, every 5 minutes */
        await Exec(connection, $@"
INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms, sample_interval_seconds)
SELECT 1124700000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, 5,
       ((extract(epoch FROM t)::bigint / 60 * w * 37 + w * 101) % 997) + 1, 300
FROM generate_series('{Ts(today.AddDays(-2))}'::timestamp, '{Ts(now)}'::timestamp, interval '5 minutes') AS t
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);

        /* daily rollup: a year, minus the last two days and two holes; hourly rollup: the last 5 days minus the newest hours */
        var daily = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        var hourly = await TimescaleSupport.ResolveMaterializationAsync(connection, TimescaleSupport.WaitStatsHourlyView, ct);
        Assert.NotNull(daily);
        Assert.NotNull(hourly);
        await Exec(connection, $@"
INSERT INTO ""{daily!.Value.Schema}"".""{daily.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, d, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (d::date - date '2000-01-01') * w % 90000 + w
FROM generate_series('{Ts(today.AddDays(-365))}'::timestamp, '{Ts(today.AddDays(-3))}'::timestamp, interval '1 day') AS d
CROSS JOIN generate_series(1, {WaitTypes}) AS w
WHERE d NOT IN ('{Ts(today.AddDays(-20))}'::timestamp, '{Ts(today.AddDays(-200))}'::timestamp)", ct);
        await Exec(connection, $@"
INSERT INTO ""{hourly!.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, h, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (extract(epoch FROM h)::bigint / 3600 * w) % 9000 + w
FROM generate_series('{Ts(today.AddDays(-20))}'::timestamp, '{Ts(today.AddDays(-20).AddHours(23))}'::timestamp, interval '1 hour') AS h
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);
        await Exec(connection, $@"
INSERT INTO ""{hourly.Value.Schema}"".""{hourly.Value.Name}"" (server_id, bucket, wait_type, delta_wait_time_ms)
SELECT {ServerId}, h, 'WT_' || lpad(w::text, 3, '0') || CASE WHEN w % 25 = 0 THEN ' ' ELSE '' END, (extract(epoch FROM h)::bigint / 3600 * w) % 9000 + w
FROM generate_series('{Ts(today.AddDays(-4))}'::timestamp, '{Ts(new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0).AddHours(-2))}'::timestamp, interval '1 hour') AS h
CROSS JOIN generate_series(1, {WaitTypes}) AS w", ct);

        /* query stats: 60 hashes, a row per hour for 5 days, a row per day before; collection_log: 10 collectors */
        await Exec(connection, $@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 1124710000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'db1', 'Q' || q, '0xQ' || q, 1000 + q, 1000 + q, 10, 3600
FROM generate_series('{Ts(today.AddDays(-365))}'::timestamp, '{Ts(today.AddDays(-5))}'::timestamp, interval '1 day') AS t
CROSS JOIN generate_series(1, 60) AS q", ct);
        await Exec(connection, $@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
SELECT 1124720000000 + row_number() OVER (), t, {ServerId}, '{ServerName}', 'db1', 'Q' || q, '0xQ' || q, 1000 + q, 1000 + q, 10, 3600
FROM generate_series('{Ts(today.AddDays(-5))}'::timestamp, '{Ts(now)}'::timestamp, interval '1 hour') AS t
CROSS JOIN generate_series(1, 60) AS q", ct);
        await Exec(connection, $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
SELECT 1124730000000 + row_number() OVER (), {ServerId}, '{ServerName}', 'c' || c, t, 100, 'SUCCESS', NULL, 10, 80, 20
FROM generate_series('{Ts(today.AddDays(-365))}'::timestamp, '{Ts(now)}'::timestamp, interval '1 hour') AS t
CROSS JOIN generate_series(1, 10) AS c", ct);

        foreach (var view in new[]
        {
            TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView,
            TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIntervalDailyView,
            TimescaleSupport.QueryStatsDbHourlyView, TimescaleSupport.QueryStatsDbDailyView,
        })
        {
            try
            {
                await Exec(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{Ts(today.AddDays(-366))}'::timestamp, '{Ts(today)}'::timestamp)", ct);
            }
            catch (Exception ex)
            {
                sb.AppendLine("refresh " + view + " failed: " + ex.Message);
            }
        }

        try
        {
            await Exec(connection, "SELECT compress_chunk(c, true) FROM show_chunks('collect.wait_stats', older_than => interval '1 day') c", ct);
            await Exec(connection, "SELECT compress_chunk(c, true) FROM show_chunks('collect.query_stats', older_than => interval '1 day') c", ct);
        }
        catch (Exception ex)
        {
            sb.AppendLine("compress failed: " + ex.Message);
        }

        await Exec(connection, "ANALYZE", ct);
        await Exec(connection, "SET work_mem = '64MB'", ct);

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        ComposeStoreAvailability.ResetStoreGatesForTests();
        var storeKey = DailySummaryRangeCache.StoreKeyFor(dataSource);
        var (rollups, coverage) = await ComposeStoreAvailability.GetMeasuredRollupsForStoreAsync(storeKey, dataSource, ct);
        sb.AppendLine($"rollups: waitDaily={rollups.WaitStatsDaily} waitHourly={rollups.WaitStatsHourly} qh={rollups.QueryGrainHourly} qd={rollups.QueryGrainDaily}");

        foreach (var days in new[] { 366, 90, 30 })
        {
            var from = today.AddDays(1 - days);
            var tier = RetentionTierRouter.Resolve(DateTime.UtcNow, from, rollups.QueryGrainHourly, rollups.QueryGrainDaily,
                coverage.For(TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsDailyView));
            var sql = DailySummarySql.RangeSqlFor(tier, coverage, from);
            sb.AppendLine($"=== {days} days tier={tier}");
            await using var cmd = new NpgsqlCommand("DEALLOCATE ALL", connection);
            await cmd.ExecuteNonQueryAsync(ct);
            await Exec(connection, $"PREPARE lab_q(int, timestamp, timestamp, timestamp) AS {sql}", ct);
            for (var run = 0; run < 3; run++)
            {
                sb.AppendLine($"--- {days} days run {run}");
                await using var explain = new NpgsqlCommand($"EXPLAIN (ANALYZE, BUFFERS) EXECUTE lab_q({ServerId}, '{Ts(from)}', '{Ts(today.AddDays(1))}', '{Ts(EventWindowFloor.For(from))}')", connection) { CommandTimeout = 600 };
                await using var reader = await explain.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                {
                    sb.AppendLine(reader.GetString(0));
                }
            }
        }

        File.WriteAllText(outFile, sb.ToString());
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task Exec(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 900 };
        await command.ExecuteNonQueryAsync(ct);
    }
}
