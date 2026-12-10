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
using System.Text.Json;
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

    /// <summary>
    /// The Past week form (168 hours) is past the raw horizon, so it reads the hourly rollup. #11226: it sums its whole hours from the
    /// per-collection summary instead where that covers them, and answers exactly what the rollup answers: the same buckets and the same
    /// values for a window that ends on the hour, just after it and mid-hour (the start lands mid-hour with it), for one database or all,
    /// with a NULL database and a restart collection in the data. The rollup is refreshed through the last whole hour only, as it is in the field.
    /// </summary>
    [Fact]
    public async Task TheWeekForm_SumsItsWholeHoursFromTheSummary_AndAnswersWhatTheRollupAnswers()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11226 week route test (it mints its own scratch database).");
        var ct = TestContext.Current.CancellationToken;

        /* #1776 own-store: a scratch database, because the test creates continuous aggregates the shared fixture must never inherit. */
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await TimescaleSupport.TryEnableAsync(connection, null, ct), "the dev fixture is expected to have TimescaleDB installed");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

        /* The newest whole hour the rollup holds is lastHour. The data runs 25 minutes past it, a partial hour the rollup does not hold. */
        var realNow = LiveClock.NowNotAfterReal();
        var lastHour = new DateTime(realNow.Year, realNow.Month, realNow.Day, realNow.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-2);
        var start = lastHour.AddDays(-8);
        var dataEnd = lastHour.AddMinutes(25);
        await SeedRawAsync(connection, ct, start, dataEnd, identities: 12);

        /* One restart collection (every row interval 0, deltas 0) three days in. */
        var restartAt = start.AddDays(3).AddMinutes(35);
        await ExecAsync(connection, ct,
            $"UPDATE query_stats SET sample_interval_seconds = 0, delta_elapsed_time = 0, delta_execution_count = 0 WHERE server_id = {ServerId} AND collection_time = TIMESTAMP '{Stamp(restartAt)}'");

        await using (var transaction = await connection.BeginTransactionAsync(ct))
        {
            for (var at = start; at <= dataEnd; at = at.AddMinutes(5))
            {
                await QueryStatsCollectionSummary.UpsertBatchAsync(connection, transaction, ServerId, at, 1, 60, null, ct);
            }

            await transaction.CommitAsync(ct);
        }

        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            await ExecAsync(connection, ct, $"SELECT remove_continuous_aggregate_policy('collect.{view}', if_exists => true)");
        }

        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (view.StartsWith("query_stats", StringComparison.Ordinal) && view.Contains("hourly", StringComparison.Ordinal))
            {
                await RefreshAsync(connection, ct, view, start, lastHour);
            }
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);

        foreach (var end in new[] { lastHour, lastHour.AddMinutes(5), lastHour.AddMinutes(20) })
        {
            foreach (var database in new string?[] { null, "db1" })
            {
                var fromSummary = await ReadTrendAsync(postgres, end, database, ct);
                Assert.Equal("hourly", fromSummary.Source);

                /* Tamper proof: the answer is the summary's, because a changed summary row changes it. */
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed * 100 WHERE server_id = {ServerId}");
                var tampered = await ReadTrendAsync(postgres, end, database, ct);
                Assert.NotEqual(fromSummary.Trend, tampered.Trend);

                /* A server floor inside the window: the summary does not cover it, so the rollup answers and the tampered summary is not read. */
                await SetFloorAsync(connection, ct, lastHour.AddDays(-1));
                var fromRollup = await ReadTrendAsync(postgres, end, database, ct);
                await SetFloorAsync(connection, ct, start);
                await ExecAsync(connection, ct, $"UPDATE collect.query_stats_collection SET sum_elapsed = sum_elapsed / 100 WHERE server_id = {ServerId}");

                Assert.NotEqual("[]", fromRollup.Trend);
                Assert.Equal(fromRollup.Trend, fromSummary.Trend);
            }
        }
    }

    private static Task SetFloorAsync(NpgsqlConnection connection, CancellationToken ct, DateTime validFrom) =>
        ExecAsync(connection, ct,
            $"INSERT INTO collect.query_stats_collection_floor (server_id, valid_from) VALUES ({ServerId}, TIMESTAMP '{Stamp(validFrom)}') ON CONFLICT (server_id) DO UPDATE SET valid_from = EXCLUDED.valid_from");

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    private static async Task RefreshAsync(NpgsqlConnection connection, CancellationToken ct, string view, DateTime from, DateTime to)
    {
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}', $1::timestamp, $2::timestamp)", connection) { CommandTimeout = 900 };
                refresh.Parameters.AddWithValue(from);
                refresh.Parameters.AddWithValue(to);
                await refresh.ExecuteNonQueryAsync(ct);
                return;
            }
            catch (PostgresException ex) when (ex.SqlState == "55P03" && attempt < 12)
            {
                await Task.Delay(1000, ct);
            }
        }
    }

    private static async Task<(string Source, string Trend)> ReadTrendAsync(NpgsqlDataSource postgres, DateTime end, string? database, CancellationToken ct)
    {
        var json = await DarlingMcpTrendTools.GetQueryDurationTrend(
            postgres, ServerName, hours_back: 168, as_of: end.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture), database_name: database, cancellationToken: ct);
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        return (root.GetProperty("source").GetString()!, root.GetProperty("trend").GetRawText());
    }

    /// <summary>Raw rows at the collector's five minute cadence over [start, end], the identities spread across four databases and a NULL one.</summary>
    private static Task SeedRawAsync(NpgsqlConnection connection, CancellationToken ct, DateTime start, DateTime end, int identities) =>
        ExecAsync(connection, ct, $@"
INSERT INTO query_stats
  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
   min_dop, max_dop, sample_interval_seconds)
SELECT 7000000000 + t.i * 1000 + q, t.ts, {ServerId}, '{ServerName}', CASE WHEN q % 5 = 0 THEN NULL ELSE 'db' || (q % 4) END, '0xH' || q, '0xP', '0xS' || q, '0xL', 'SELECT 1', decode('00', 'hex'),
       5 + (q % 7), 1000 + q * 3, 2000 + ((q * 37 + t.i) % 5000), 100, 0, 0, 1, 1000, 1, 2000, 1, 1, 300
FROM (SELECT g AS i, TIMESTAMP '{Stamp(start)}' + g * INTERVAL '5 minutes' AS ts FROM generate_series(0, 9 * 24 * 12) AS g) AS t
CROSS JOIN generate_series(1, {identities}) AS q
WHERE t.ts <= TIMESTAMP '{Stamp(end)}'");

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
                : DurationTrendRouting.BuildBucketedHourlyTrendSql(route.HourlyFromClauseOrDefault, withDatabaseFilter: true, fromSummary: Environment.GetEnvironmentVariable("DIAG_OLD") is null);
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
