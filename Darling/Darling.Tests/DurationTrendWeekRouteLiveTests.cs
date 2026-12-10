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
using System.Text;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #11226 diagnosis: the plan-cache duration trend's Past week form on a store shaped like a busy server.
/// </summary>
public sealed class DurationTrendWeekRouteLiveTests
{
    private const int ServerId = -112261;
    private const string ServerName = "week-route-11226";
    private const int Identities = 400;

    private static async Task<long> ScalarAsync(NpgsqlConnection c, CancellationToken ct, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecAsync(NpgsqlConnection c, CancellationToken ct, string sql)
    {
        await using var cmd = new NpgsqlCommand(sql, c) { CommandTimeout = 900 };
        await cmd.ExecuteNonQueryAsync(ct);
    }

    [Fact]
    public async Task Diagnose()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct));
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        var now = DarlingMcpTestData.Naive(DateTime.UtcNow);
        var end = new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerMinute * 0 - now.Ticks % (5 * TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);
        var start = end.AddDays(-8);
        var s = start.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        var e = end.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

        await ExecAsync(connection, ct, $@"
INSERT INTO query_stats
  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
   min_dop, max_dop, sample_interval_seconds)
SELECT 7000000000 + t.i, t.ts, {ServerId}, '{ServerName}', 'db' || (q % 4), '0xH' || q, '0xP', '0xS' || q, '0xL', 'SELECT 1', decode('00', 'hex'),
       5 + (q % 7), 1000 + q * 3, 2000 + ((q * 37 + t.i) % 5000), 100, 0, 0, 1, 1000, 1, 2000, 1, 1, 300
FROM (SELECT g AS i, TIMESTAMP '{s}' + g * INTERVAL '5 minutes' AS ts FROM generate_series(0, 8 * 288) AS g) AS t
CROSS JOIN generate_series(1, {Identities}) AS q
WHERE t.ts <= TIMESTAMP '{e}'");
        await ExecAsync(connection, ct, $@"
INSERT INTO collect.query_stats_collection (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
SELECT server_id, collection_time, database_name, count(*), sum(delta_elapsed_time), sum(delta_execution_count), max(sample_interval_seconds)
FROM query_stats WHERE server_id = {ServerId} GROUP BY server_id, collection_time, database_name");
        await ExecAsync(connection, ct, $"INSERT INTO collect.query_stats_collection_floor (server_id, valid_from) SELECT {ServerId}, min(collection_time) FROM query_stats WHERE server_id = {ServerId}");

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await ExecAsync(connection, ct, $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)");
        }

        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (!view.StartsWith("query_stats", StringComparison.Ordinal)) continue;
            for (var attempt = 0; attempt < 12; attempt++)
            {
                try
                {
                    await using var r = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}', $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 900 };
                    r.Parameters.AddWithValue(start.AddHours(-1));
                    r.Parameters.AddWithValue(end.AddHours(-1));
                    await r.ExecuteNonQueryAsync(ct);
                    break;
                }
                catch (PostgresException ex) when (ex.SqlState == "55P03") { await Task.Delay(1000, ct); }
            }
        }

        await ExecAsync(connection, ct, "ANALYZE");
        var sb = new StringBuilder();
        sb.AppendLine($"DIAG rows raw={await ScalarAsync(connection, ct, $"SELECT count(*) FROM query_stats WHERE server_id={ServerId}")} summary={await ScalarAsync(connection, ct, "SELECT count(*) FROM collect.query_stats_collection")}");
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (!view.StartsWith("query_stats", StringComparison.Ordinal)) continue;
            sb.AppendLine($"DIAG view {view} rows={await ScalarAsync(connection, ct, $"SELECT count(*) FROM collect.{view} WHERE server_id={ServerId}")}");
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var (rollups, coverage) = await ComposeStoreAvailability.GetRollupsAsync(postgres, ct);

        foreach (var hours in new[] { 24, 168 })
        {
            var winEnd = end;
            var winStart = winEnd.AddHours(-hours);
            var route = DarlingTrendReader.ResolveQueryDurationTrendRoute(winStart, rollups, coverage, nowUtc: DateTime.UtcNow, windowEndUtc: winEnd);
            var bucket = hours == 168 ? 60 : 3;
            var sql = route.Tier == RetentionTier.Raw
                ? DarlingTrendReader.QueryDurationTrendFilteredSql
                : DurationTrendRouting.BuildBucketedHourlyTrendSql(route.HourlyFromClauseOrDefault, withDatabaseFilter: true);
            sb.AppendLine($"DIAG hours={hours} tier={route.Tier} from={route.HourlyFromClauseOrDefault.Replace('\n', ' ')[..Math.Min(200, route.HourlyFromClauseOrDefault.Length)]}");
            await using var cmd = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS) " + sql, connection) { CommandTimeout = 900 };
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, ServerId);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, winStart);
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Timestamp, winEnd);
            cmd.Parameters.Add(DatabaseFilter.All.Parameter());
            cmd.Parameters.AddWithValue(NpgsqlTypes.NpgsqlDbType.Integer, bucket);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            long hit = 0, read = 0;
            var mt = new Regex(@"shared hit=(\d+)");
            var mr = new Regex(@"read=(\d+)");
            string? exec = null;
            var first = true;
            while (await reader.ReadAsync(ct))
            {
                var line = reader.GetString(0);
                if (line.Contains("Buffers:", StringComparison.Ordinal) && first)
                {
                    first = false;
                    var h = mt.Match(line); if (h.Success) hit = long.Parse(h.Groups[1].Value, CultureInfo.InvariantCulture);
                    var r = line.Contains("shared hit", StringComparison.Ordinal) ? mr.Match(line) : null; if (r is { Success: true }) read = long.Parse(r.Groups[1].Value, CultureInfo.InvariantCulture);
                }
                if (line.Contains("Execution Time", StringComparison.Ordinal)) exec = line.Trim();
                if (line.Contains("Seq Scan on", StringComparison.Ordinal) || line.Contains("Index") || line.Contains("Custom Scan") || line.Contains("Scan on"))
                {
                    sb.AppendLine("DIAG   plan: " + line.Trim()[..Math.Min(150, line.Trim().Length)]);
                }
            }
            sb.AppendLine($"DIAG hours={hours} buffers hit={hit} read={read} {exec}");
        }

        Console.WriteLine(sb.ToString());
        Assert.Fail(sb.ToString());
    }
}
