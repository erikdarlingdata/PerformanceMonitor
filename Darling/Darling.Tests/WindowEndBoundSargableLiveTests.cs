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
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11682: a rollup read that bounds its window end only as <c>bucket + interval &lt;= $3</c> cannot use that as an index or chunk bound, so an
/// <c>as_of</c> in the past reads every row from the window start to the newest row and filters them out. Each read also carries the implied
/// <c>bucket &lt; $3</c>. For each read the tests store rows inside the window and rows past <c>$3</c> (fixed timestamps), run the product's own
/// statement with <c>$3</c> in the past, and check two things: the rows are the rows the same statement returns once the past-<c>$3</c> rows are
/// deleted, and the plan's <c>Index Cond</c> of the scan of that relation holds the end bound beside the start bound.
///
/// <para><b>Own store</b> (<c>#1776 own-store</c>): each test mints its own scratch database through <see cref="ScratchPostgres"/>.</para>
/// </summary>
public sealed class WindowEndBoundSargableLiveTests
{
    private const int ServerId = 11682;
    private const int OtherServerId = 11683;
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live #11682 tests.";

    private static readonly DateTime SeedStart = new(2026, 3, 1, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime SeedEnd = new(2026, 3, 11, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowStart = new(2026, 3, 2, 0, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime WindowEnd = new(2026, 3, 9, 6, 0, 0, DateTimeKind.Unspecified);

    private static readonly RollupCoverage NoCoverage = new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal), RollupAvailability.None);

    private static readonly RollupCoverage WaitCoverage = new(
        new Dictionary<string, DateTime>(StringComparer.Ordinal), new Dictionary<string, DateTime>(StringComparer.Ordinal),
        new RollupAvailability(false, false, false, false, false, false, false, false, WaitStatsDaily: true, WaitStatsHourly: true));

    [Fact]
    public async Task TheClosedHoursHourlyRead_BoundsTheWindowEndInTheIndexCondition_AndReturnsTheSameRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await PrepareTimescaleAsync(scratch, connection, ct);

        await ExecuteAsync(connection, $"""
            INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
                                             delta_worker_time, delta_elapsed_time, delta_execution_count, sample_interval_seconds)
            SELECT 1168200000 + row_number() OVER (ORDER BY g.t, s.sid), g.t, s.sid, 'window-end-server', 'db',
                   'Q' || ((extract(epoch FROM g.t)::bigint / 3600) % 17) || '_' || ((extract(epoch FROM g.t)::bigint / 1800) % 2),
                   '0x01', 10, 10, 1, 120
            FROM generate_series('{Ts(SeedStart)}'::timestamp, '{Ts(SeedEnd.AddMinutes(-30))}'::timestamp, interval '30 minutes') AS g(t)
            CROSS JOIN (VALUES ({ServerId}), ({OtherServerId})) AS s(sid)
            """, ct);
        await ExecuteAsync(connection, "ANALYZE collect.query_stats", ct);

        /* The hourly rollup holds every hour of the seed, the daily only the days before March 7, so the hours from there are read from the hourly. */
        await RefreshAsync(connection, TimescaleSupport.QueryStatsHourlyView, SeedStart, SeedEnd, ct);
        await RefreshAsync(connection, TimescaleSupport.QueryStatsDailyView, SeedStart, new DateTime(2026, 3, 7, 0, 0, 0, DateTimeKind.Unspecified), ct);
        var hourly = await ResolveAsync(connection, TimescaleSupport.QueryStatsHourlyView, ct);
        Assert.True(await ScalarAsync<long>(connection, $"SELECT count(*) FROM {hourly} WHERE server_id = {ServerId} AND bucket >= '{Ts(WindowEnd)}'", ct) > 0,
            "the hourly rollup holds hours past the window end");
        await ExecuteAsync(connection, $"ANALYZE {hourly}", ct);

        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Daily, NoCoverage, WindowStart);
        Assert.Contains("AS held", sql, StringComparison.Ordinal);
        var args = await DailySummaryRunBinder.ExecuteArgsAsync(connection, ServerId, WindowStart, WindowEnd, ct);

        var plan = await PlanAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct);
        var rows = await RowsAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct);
        Assert.NotEmpty(rows);

        await ExecuteAsync(connection, $"DELETE FROM {hourly} WHERE bucket >= '{Ts(WindowEnd)}'", ct);
        await ExecuteAsync(connection, $"DELETE FROM collect.query_stats WHERE collection_time >= '{Ts(WindowEnd)}'", ct);
        Assert.Equal(rows, await RowsAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct));

        await AssertRelationEndBoundAsync(connection, plan, TimescaleSupport.QueryStatsHourlyView, "the closed-hours member's hourly read", ct);
    }

    [Fact]
    public async Task TheWaitDailyAndHourlyReads_BoundTheWindowEndInTheIndexCondition_AndReturnTheSameRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await PrepareTimescaleAsync(scratch, connection, ct);

        var daily = await ResolveAsync(connection, TimescaleSupport.WaitStatsDailyView, ct);
        var hourly = await ResolveAsync(connection, TimescaleSupport.WaitStatsHourlyView, ct);
        const string types = "(VALUES ('SOS_SCHEDULER_YIELD', 1), ('WRITELOG', 2), ('LCK_M_X', 3)) AS w(wait_type, k)";
        var servers = $"(VALUES ({ServerId}), ({OtherServerId})) AS s(server_id)";

        /* Daily rows for March 1 to 6 and again from March 10 (past the window end), hourly rows for March 7 to the end of the seed. */
        await ExecuteAsync(connection, $"""
            INSERT INTO {daily} (server_id, bucket, wait_type, delta_wait_time_ms)
            SELECT s.server_id, d, w.wait_type, (d::date - date '2000-01-01') * w.k % 90000 + w.k
            FROM generate_series('{Ts(SeedStart)}'::timestamp, '{Ts(new DateTime(2026, 3, 6, 0, 0, 0))}'::timestamp, interval '1 day') AS d
            CROSS JOIN {servers}
            CROSS JOIN {types}
            UNION ALL
            SELECT s.server_id, d, w.wait_type, (d::date - date '2000-01-01') * w.k % 90000 + w.k
            FROM generate_series('{Ts(SeedEnd.AddDays(-1))}'::timestamp, '{Ts(SeedEnd.AddDays(2))}'::timestamp, interval '1 day') AS d
            CROSS JOIN {servers}
            CROSS JOIN {types}
            """, ct);
        await ExecuteAsync(connection, $"""
            INSERT INTO {hourly} (server_id, bucket, wait_type, delta_wait_time_ms)
            SELECT s.server_id, h, w.wait_type, (extract(epoch FROM h)::bigint / 3600 * w.k) % 9000 + w.k
            FROM generate_series('{Ts(new DateTime(2026, 3, 7, 0, 0, 0))}'::timestamp, '{Ts(SeedEnd.AddHours(-1))}'::timestamp, interval '1 hour') AS h
            CROSS JOIN {servers}
            CROSS JOIN {types}
            """, ct);
        await ExecuteAsync(connection, $"ANALYZE {daily}", ct);
        await ExecuteAsync(connection, $"ANALYZE {hourly}", ct);

        var sql = DailySummarySql.RangeSqlFor(RetentionTier.Daily, WaitCoverage, WindowStart);
        Assert.Contains(DailySummarySql.WaitPerSpellingFromRollupWithHourly, sql, StringComparison.Ordinal);
        var args = await DailySummaryRunBinder.ExecuteArgsAsync(connection, ServerId, WindowStart, WindowEnd, ct);

        var plan = await PlanAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct);
        var rows = await RowsAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct);
        Assert.NotEmpty(rows);

        await ExecuteAsync(connection, $"DELETE FROM {daily} WHERE bucket >= '{Ts(WindowEnd)}'", ct);
        await ExecuteAsync(connection, $"DELETE FROM {hourly} WHERE bucket >= '{Ts(WindowEnd)}'", ct);
        Assert.Equal(rows, await RowsAsync(connection, sql, DailySummaryRunBinder.PrepareTypes, args, ct));

        await AssertRelationEndBoundAsync(connection, plan, TimescaleSupport.WaitStatsHourlyView, "the wait hourly read", ct);
        await AssertRelationEndBoundAsync(connection, plan, TimescaleSupport.WaitStatsDailyView, "the wait daily read", ct);
    }

    [Fact]
    public async Task TheDurationTrendSummaryRead_BoundsTheWindowEndInTheIndexCondition_AndReturnsTheSameRows()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await PrepareTimescaleAsync(scratch, connection, ct);

        /* A summary row per database every 15 minutes from March 1 to the end of the seed: the summary covers the window, which has no raw query_stats row. */
        await ExecuteAsync(connection, $"""
            INSERT INTO {QueryStatsCollectionSummary.Table} (server_id, collection_time, database_name, n, sum_elapsed, sum_exec, max_interval)
            SELECT s.sid, g.t, d.name, 3, (extract(epoch FROM g.t)::bigint / 900 % 97 + 1) * 1000, (extract(epoch FROM g.t)::bigint / 900 % 13) + 1, 120
            FROM generate_series('{Ts(SeedStart)}'::timestamp, '{Ts(SeedEnd.AddMinutes(-15))}'::timestamp, interval '15 minutes') AS g(t)
            CROSS JOIN (VALUES ({ServerId}), ({OtherServerId})) AS s(sid)
            CROSS JOIN (VALUES ('Sales'), ('app')) AS d(name)
            """, ct);
        await ExecuteAsync(connection, $"ANALYZE {QueryStatsCollectionSummary.Table}", ct);

        var sql = DurationTrendRouting.BuildHourlyTrendSql(TimescaleSupport.QueryStatsHourlyView, withDatabaseFilter: true, fromSummary: true);
        const string types = "int, timestamp, timestamp, text[]";
        var args = $"{ServerId}, '{Ts(WindowStart)}', '{Ts(WindowEnd)}', NULL";

        var plan = await PlanAsync(connection, sql, types, args, ct);
        var rows = await RowsAsync(connection, sql, types, args, ct);
        Assert.NotEmpty(rows);

        await ExecuteAsync(connection, $"DELETE FROM {QueryStatsCollectionSummary.Table} WHERE collection_time >= '{Ts(WindowEnd)}'", ct);
        Assert.Equal(rows, await RowsAsync(connection, sql, types, args, ct));

        AssertEndBound(plan, null, $"collection_time >= '{Ts(WindowStart)}'", $"collection_time < '{Ts(WindowEnd)}'", "the duration trend's summary read");
    }

    [Fact]
    public async Task TheStoredDayRunRead_BoundsTheWindowEndInTheIndexCondition_AndReturnsTheSameRow()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), Skip);
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);

        await ExecuteAsync(connection, $"""
            INSERT INTO collect.collection_log_daily (server_id, day, runs, errs)
            SELECT s.sid, d, 5, 0
            FROM generate_series('{Ts(SeedStart)}'::timestamp, '{Ts(SeedEnd)}'::timestamp, interval '1 day') AS d
            CROSS JOIN (VALUES ({ServerId}), ({OtherServerId})) AS s(sid)
            """, ct);
        await ExecuteAsync(connection, "ANALYZE collect.collection_log_daily", ct);

        const string types = "int, timestamp, timestamp";
        var args = $"{ServerId}, '{Ts(WindowStart)}', '{Ts(WindowEnd)}'";

        var plan = await PlanAsync(connection, CollectionLogDaily.ReadRunSql, types, args, ct);
        var rows = await RowsAsync(connection, CollectionLogDaily.ReadRunSql, types, args, ct);
        Assert.Single(rows);

        await ExecuteAsync(connection, $"DELETE FROM collect.collection_log_daily WHERE day >= '{Ts(WindowEnd)}'", ct);
        Assert.Equal(rows, await RowsAsync(connection, CollectionLogDaily.ReadRunSql, types, args, ct));

        AssertEndBound(plan, @" on collection_log_daily s$", $"day >= '{Ts(WindowStart)}'", $"day < '{Ts(WindowEnd)}'", "the stored-day run read (alias s)");
    }

    /// <summary>
    /// The plan reads the materialization of <paramref name="view"/> within the window end: the chunks that start at or after the window end (the
    /// rows the test stored there) are not scanned, and the scan of a chunk that holds the window end carries <c>bucket &lt; end</c> in its
    /// <c>Index Cond</c>. Either shows the end bound reached the scan, where the interval form alone leaves every chunk scanned and a <c>Filter</c>.
    /// </summary>
    private static async Task AssertRelationEndBoundAsync(NpgsqlConnection connection, string plan, string view, string what, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        const string prefix = "_materialized_hypertable_";
        Assert.StartsWith(prefix, materialization!.Value.Name, StringComparison.Ordinal);
        var chunkPrefix = $"_hyper_{materialization.Value.Name[prefix.Length..]}_";

        var past = new List<string>();
        await using (var command = new NpgsqlCommand(
            $"SELECT c::text FROM show_chunks('\"{materialization.Value.Schema}\".\"{materialization.Value.Name}\"'::regclass, newer_than => '{Ts(WindowEnd)}'::timestamp) AS c", connection))
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                var name = reader.GetString(0);
                past.Add(name[(name.LastIndexOf('.') + 1)..]);
            }
        }

        var scanned = plan.Split('\n').Where(line => line.Contains(chunkPrefix, StringComparison.Ordinal) && line.Contains(" Scan ", StringComparison.Ordinal)).ToList();
        Assert.True(scanned.Count > 0, $"{what}: the plan scans no chunk of {materialization.Value.Name}\n{plan}");
        var pastScanned = past.Where(name => plan.Contains(name, StringComparison.Ordinal)).ToList();
        if (past.Count > 0)
        {
            Assert.True(pastScanned.Count == 0, $"{what}: the plan scans chunks that start at or after the window end: {string.Join(", ", pastScanned)}\n{plan}");
            return;
        }

        AssertEndBound(plan, @"Scan (using|on) .*" + System.Text.RegularExpressions.Regex.Escape(chunkPrefix) + @"\d+_chunk",$"bucket >= '{Ts(WindowStart)}'", $"bucket < '{Ts(WindowEnd)}'", what);
    }

    /// <summary>Asserts that some <c>Index Cond</c> under the plan node whose line matches <paramref name="nodePattern"/> (the whole plan when null)
    /// holds both the window start bound and the window end bound.</summary>
    private static void AssertEndBound(string plan, string? nodePattern, string lower, string upper, string what)
    {
        /* The plan prints a literal without its zero fraction. */
        lower = lower.Replace(".000000'", "'", StringComparison.Ordinal);
        upper = upper.Replace(".000000'", "'", StringComparison.Ordinal);
        var lines = plan.Split('\n');
        var conds = new List<string>();
        for (var i = 0; i < lines.Length; i++)
        {
            if (nodePattern is not null && !System.Text.RegularExpressions.Regex.IsMatch(lines[i].TrimEnd(), nodePattern))
            {
                continue;
            }

            var indent = lines[i].Length - lines[i].TrimStart().Length;
            for (var j = nodePattern is null ? 0 : i + 1; j < lines.Length; j++)
            {
                var inner = lines[j].Length - lines[j].TrimStart().Length;
                if (nodePattern is not null && inner <= indent)
                {
                    break;
                }

                if (lines[j].TrimStart().StartsWith("Index Cond:", StringComparison.Ordinal))
                {
                    conds.Add(lines[j].Trim());
                }
            }

            if (nodePattern is null)
            {
                break;
            }
        }

        Assert.True(conds.Any(c => c.Contains(lower, StringComparison.Ordinal) && c.Contains(upper, StringComparison.Ordinal)),
            $"{what}: no Index Cond holds both '{lower}' and '{upper}'. Index Cond lines: [{string.Join(" | ", conds)}]\n{plan}");
    }

    /// <summary>The plan of <paramref name="sql"/> prepared with <paramref name="types"/> and executed with <paramref name="args"/> (literals, so the
    /// plan is the custom one the product's reads get), with sequential scans off so a small test table shows the index condition its predicates reach.</summary>
    private static async Task<string> PlanAsync(NpgsqlConnection connection, string sql, string types, string args, CancellationToken ct)
    {
        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, "SET plan_cache_mode = force_custom_plan", ct);
        await ExecuteAsync(connection, "SET enable_seqscan = off", ct);
        await ExecuteAsync(connection, $"PREPARE win_plan_q({types}) AS {sql}", ct);
        var lines = new List<string>();
        await using (var command = new NpgsqlCommand($"EXPLAIN (COSTS OFF) EXECUTE win_plan_q({args})", connection) { CommandTimeout = 300 })
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                lines.Add(reader.GetString(0));
            }
        }

        await ExecuteAsync(connection, "RESET enable_seqscan", ct);
        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        return string.Join("\n", lines);
    }

    /// <summary>The rows of <paramref name="sql"/> as sorted text, one string per row.</summary>
    private static async Task<List<string>> RowsAsync(NpgsqlConnection connection, string sql, string types, string args, CancellationToken ct)
    {
        await ExecuteAsync(connection, "DROP TABLE IF EXISTS pg_temp.win_rows", ct);
        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        await ExecuteAsync(connection, $"PREPARE win_rows_q({types}) AS {sql}", ct);
        await ExecuteAsync(connection, $"CREATE TEMP TABLE win_rows AS EXECUTE win_rows_q({args})", ct);
        var rows = new List<string>();
        await using (var command = new NpgsqlCommand("SELECT w::text FROM win_rows AS w ORDER BY 1", connection) { CommandTimeout = 300 })
        await using (var reader = await command.ExecuteReaderAsync(ct))
        {
            while (await reader.ReadAsync(ct))
            {
                rows.Add(reader.GetString(0));
            }
        }

        await ExecuteAsync(connection, "DEALLOCATE ALL", ct);
        return rows;
    }

    private static async Task PrepareTimescaleAsync(ScratchPostgres scratch, NpgsqlConnection connection, CancellationToken ct)
    {
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live #11682 tests need TimescaleDB.");
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await ExecuteAsync(connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
    }

    private static Task RefreshAsync(NpgsqlConnection connection, string view, DateTime from, DateTime to, CancellationToken ct)
        => ExecuteAsync(connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{Ts(from)}'::timestamp, '{Ts(to)}'::timestamp)", ct);

    private static async Task<string> ResolveAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        var materialization = await TimescaleSupport.ResolveMaterializationAsync(connection, view, ct);
        Assert.NotNull(materialization);
        return $"\"{materialization!.Value.Schema}\".\"{materialization.Value.Name}\"";
    }

    private static string Ts(DateTime value) => value.ToString("yyyy-MM-dd HH:mm:ss.ffffff", CultureInfo.InvariantCulture);

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 300 };
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }
}
