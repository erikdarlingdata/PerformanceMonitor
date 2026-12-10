/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11044: the plan of <see cref="DarlingDataReader.CollectorEverSucceededSql"/> on a TimescaleDB store built the way the service builds
/// <c>collection_log</c> (hypertable, compression settings, older chunks compressed). One server's server_config runs all failed beside
/// many SUCCESS rows of its other collectors, and a second server's server_config runs all succeeded. The all-failed probe walks
/// <c>idx_collection_log_watermark</c> over server_config's rows only (it rejects none of the other collectors' rows), and the healthy
/// probe stops in the newest chunk without decompressing any compressed chunk.
/// </summary>
[Collection("live-postgres")]
public sealed class CollectorEverSucceededPlanLiveTests
{
    private const int AllFailedServerId = -1_104_401;
    private const int HealthyServerId = -1_104_402;
    private const int Days = 8;
    private static readonly string[] s_otherCollectors =
        ["wait_stats", "cpu_utilization", "memory_stats", "file_io_stats", "perfmon_stats", "query_stats", "procedure_stats", "blocking", "deadlocks", "tempdb_stats"];

    /// <summary>The other collectors write every minute, as the per-minute collectors of a store do, so one day holds this many of their
    /// SUCCESS rows for the all-failed server, beside server_config's 24.</summary>
    private static readonly int s_otherRowsPerDay = s_otherCollectors.Length * 1440;

    [Fact]
    public async Task TheProbe_SeeksTheWatermarkIndex_ForOneCollector_AndStopsBeforeACompressedChunk_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the #11044 plan test.");

        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        var timescaleEnabled = await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        Assert.SkipUnless(timescaleEnabled, "The #11044 plan test needs TimescaleDB: the probe's plan is about compressed chunks.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct);
        /* No background policy job reshapes the chunks under the plan assertion. */
        await ExecAsync(connection, ct, "SELECT _timescaledb_functions.stop_background_workers()");

        /* No assertion depends on where a chunk boundary falls: 8 days of 1-day chunks leave at least 4 older than 3 days in any layout. */
        var now = DateTime.SpecifyKind(LiveClock.Now(), DateTimeKind.Unspecified);
        var nextId = 9_110_440_000_000L;
        nextId = await InsertRunsAsync(connection, ct, AllFailedServerId, s_otherCollectors, now, TimeSpan.FromMinutes(1), "SUCCESS", nextId);
        nextId = await InsertRunsAsync(connection, ct, AllFailedServerId, ["server_config"], now, TimeSpan.FromHours(1), "TIMEOUT", nextId);
        await InsertRunsAsync(connection, ct, HealthyServerId, ["server_config"], now, TimeSpan.FromHours(1), "SUCCESS", nextId);

        /* The older chunks are compressed, as the compression policy leaves a store's past days. */
        var compressed = await ScalarLongAsync(connection, ct,
            "SELECT count(compress_chunk(c, if_not_compressed => true)) FROM show_chunks('collect.collection_log', older_than => $1::timestamp) AS c",
            now.AddDays(-3));
        Assert.True(compressed >= 4, $"expected the older chunks compressed, got {compressed}");
        await ExecAsync(connection, ct, "ANALYZE collect.collection_log");

        await using (var source = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            Assert.False(await DarlingDataReader.CollectorEverSucceededAsync(source, AllFailedServerId, "server_config", ct));
            Assert.True(await DarlingDataReader.CollectorEverSucceededAsync(source, HealthyServerId, "server_config", ct));
        }

        const string Explain = "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) ";
        var allFailed = await ExplainAsync(connection, ct, Explain + DarlingDataReader.CollectorEverSucceededSql, AllFailedServerId, "server_config");
        var healthy = await ExplainAsync(connection, ct, Explain + DarlingDataReader.CollectorEverSucceededSql, HealthyServerId, "server_config");
        Dump("all-failed server", allFailed);
        Dump("healthy server", healthy);

        /* All failed: the uncompressed chunks are read through the watermark index on (server_id, collector_name), and no other collector's
           row is fetched and rejected. The status-keyed index walks the server's SUCCESS rows and rejects every other collector's. */
        Assert.Contains("idx_collection_log_watermark", allFailed, StringComparison.Ordinal);
        Assert.DoesNotContain("idx_collection_log_status_time", allFailed, StringComparison.Ordinal);
        /* Nor (server_id, collection_time), which holds no collector and walks every row the server logged in the chunk. */
        Assert.DoesNotContain("idx_collection_log_time ", allFailed, StringComparison.Ordinal);
        var removed = Regex.Matches(allFailed, @"Rows Removed by Filter: (\d+)").Sum(m => long.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(removed < s_otherRowsPerDay, $"the all-failed probe rejected {removed} rows, so it read other collectors' rows:\n{allFailed}");
        /* A compressed chunk gives up only server_config's segment: at most its hourly rows, never the other collectors' 15-minute rows. */
        var decompressed = Regex.Matches(allFailed, @"(?:DecompressChunk|ColumnarScan)[^\n]*\(actual rows=(\d+)")
            .Sum(m => long.Parse(m.Groups[1].Value, System.Globalization.CultureInfo.InvariantCulture));
        Assert.True(decompressed <= (Days + 1) * 24, $"the all-failed probe decompressed {decompressed} rows, more than server_config's own:\n{allFailed}");

        /* Healthy: the newest chunk holds a success, so the descent stops there and no compressed chunk is decompressed. */
        Assert.DoesNotMatch(@"(?:DecompressChunk|ColumnarScan)[^\n]*\(actual rows=", healthy);
        Assert.Contains("idx_collection_log_watermark", healthy, StringComparison.Ordinal);
    }

    /// <summary>The plans go to the file DARLING_TEST_PLAN_DUMP names, when it is set, for the PR's plan evidence.</summary>
    private static void Dump(string label, string plan)
    {
        var path = Environment.GetEnvironmentVariable("DARLING_TEST_PLAN_DUMP");
        if (!string.IsNullOrEmpty(path))
        {
            File.AppendAllText(path, $"== {label}\n{plan}\n");
        }
    }

    private static async Task<long> InsertRunsAsync(
        NpgsqlConnection connection, CancellationToken ct, int serverId, string[] collectors, DateTime now, TimeSpan step, string status, long firstId)
    {
        using var command = new NpgsqlCommand("""
            INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT $1 + row_number() OVER (), $2, 'Sales', c, t, 10, $3, 0
            FROM unnest($4::text[]) AS c
            CROSS JOIN generate_series($5::timestamp - make_interval(days => $7), $5::timestamp - interval '1 minute', $6::interval) AS t
            """, connection);
        command.Parameters.AddWithValue(firstId);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(status);
        command.Parameters.AddWithValue(collectors);
        command.Parameters.AddWithValue(now);
        command.Parameters.AddWithValue(step);
        command.Parameters.AddWithValue(Days);
        var inserted = await command.ExecuteNonQueryAsync(ct);
        return firstId + inserted + 1;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> ScalarLongAsync(NpgsqlConnection connection, CancellationToken ct, string sql, DateTime at)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(at);
        return Convert.ToInt64(await command.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static async Task<string> ExplainAsync(NpgsqlConnection connection, CancellationToken ct, string sql, int serverId, string collector)
    {
        using var command = new NpgsqlCommand(sql, connection);
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(collector);
        var plan = new StringBuilder();
        using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            plan.AppendLine(reader.GetString(0));
        }

        return plan.ToString();
    }
}
