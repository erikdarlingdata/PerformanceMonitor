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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Darling.Tests;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

/// <summary>
/// #13401: a duration trend on the hourly tier draws the hours the rollup has not built from the raw rows. The seed holds five days of
/// five-minute collections, a rollup that ends two and a half hours before the window does, and work that differs in every collection.
/// </summary>
/* #1776 own-store: every test here mints a scratch database, never the shared one. */
public sealed class DurationTrendNewestHoursLiveTests
{
    private const int BusyServer = -1340101;
    private const int QuietServer = -1340102;
    private const string BusyName = "newest-hours-busy";
    private const string QuietName = "newest-hours-quiet";

    private static async Task ExecAsync(NpgsqlConnection connection, CancellationToken ct, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection) { CommandTimeout = 900 };
        await command.ExecuteNonQueryAsync(ct);
    }

    private static string Stamp(DateTime at) => at.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);

    [Fact]
    public async Task ViewerTrends_ReachTheCurrentHour_AtTheRawRowsRates()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(ct);
        await using var viewer = new ViewerDataService(store.ConnectionString);
        var (start, end, rollupEnd) = (store.Start, store.End, store.RollupEnd);
        var currentHour = rollupEnd.AddHours(2);

        var procedures = await viewer.GetProcedureDurationTrendAsync(BusyServer, start, end, null, end, ct);
        var (queries, executions) = await viewer.GetQueryDurationAndExecutionCountTrendsAsync(BusyServer, start, end, null, end, ct);
        var executionsAlone = await viewer.GetExecutionCountTrendAsync(BusyServer, start, end, null, end, ct);

        foreach (var (series, table, column, divisor) in new[]
        {
            (procedures, "procedure_stats", "delta_elapsed_time", 1000.0), (queries, "query_stats", "delta_elapsed_time", 1000.0),
            (executions, "query_stats", "delta_execution_count", 1.0), (executionsAlone, "query_stats", "delta_execution_count", 1.0),
        })
        {
            Assert.Equal(RetentionTier.Hourly, series.Tier);
            var times = series.Points.Select(p => p.CollectionTime).ToList();
            Assert.Equal(times.Distinct().OrderBy(t => t), times);
            Assert.Equal(currentHour, times[^1]);
            Assert.False(series.Truncated);
            /* The last hour of the rollup, the two whole hours after it, and the half-covered current one: all at the raw rows' own rate. */
            for (var hour = rollupEnd.AddHours(-1); hour <= currentHour; hour = hour.AddHours(1))
            {
                var expected = await RawRateAsync(store, table, column, hour, hour.AddHours(1), ct) / divisor;
                Assert.Equal(expected, series.Points.Single(p => p.CollectionTime == hour).Value, 6);
            }
        }
    }

    [Fact]
    public async Task Mcp_TheBucketTheRollupEndsIn_EqualsTheRawRows()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(ct);
        await using var data = NpgsqlDataSource.Create(store.ConnectionString);

        const int width = 240;
        var bucket = store.RollupEnd.Date.AddHours(store.RollupEnd.Hour / 4 * 4);
        Assert.NotEqual(store.RollupEnd, bucket);

        var asOf = DateTime.SpecifyKind(store.End, DateTimeKind.Utc).ToString("o");
        var budget = TrendBudget.Mcp(TrendBuckets.DurationMaxPoints);
        foreach (var (table, json) in new[]
        {
            ("procedure_stats", await DarlingMcpTrendTools.GetProcedureDurationTrend(data, BusyName, 120, asOf, width, DatabaseFilter.All, budget, ct)),
            ("query_stats", await DarlingMcpTrendTools.GetQueryDurationTrend(data, BusyName, 120, asOf, width, DatabaseFilter.All, budget, ct)),
        })
        {
            using var reply = JsonDocument.Parse(json);
            Assert.Equal("hourly", reply.RootElement.GetProperty("source").GetString());
            var rates = reply.RootElement.GetProperty("trend").EnumerateArray().ToDictionary(
                p => DateTime.Parse(p.GetProperty("time").GetString()!, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                p => p.GetProperty("elapsed_ms_per_second").GetDouble());
            var expected = await RawRateAsync(store, table, "delta_elapsed_time", bucket, bucket.AddMinutes(width), ct) / 1000.0;
            Assert.Equal(expected, rates[bucket], 1e-5);
            Assert.True(reply.RootElement.GetProperty("newest_hours_read").GetBoolean());
        }

        /* One procedure: its average CPU in the same bucket is over the raw rows too. */
        var one = JsonDocument.Parse(await DarlingMcpTrendTools.GetProcedureDurationTrend(
            data, BusyName, 120, asOf, width, DatabaseFilter.One("always"), budget, "dbo.usp_Always", ct)).RootElement;
        var last = one.GetProperty("trend").EnumerateArray().Last();
        var from = bucket.AddMinutes(width) < store.End ? bucket.AddMinutes(width) : bucket;
        var cpu = await ScalarAsync(store, $@"SELECT SUM(delta_worker_time) / 1000.0 / SUM(delta_execution_count) FROM collect.procedure_stats
            WHERE server_id = {BusyServer} AND object_name = 'usp_Always' AND collection_time >= '{Stamp(from)}' AND collection_time < '{Stamp(store.End)}'", ct);
        Assert.Equal(cpu, last.GetProperty("avg_cpu_ms").GetDouble(), 0.006);
    }

    /// <summary>Only one of the two reads has a matching row: the other's hours were measured and are zero, not missing.</summary>
    [Fact]
    public async Task ViewerTrends_HoursWithNoMatchingWork_AreZeroOnBothSidesOfTheSplit()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(ct);
        await using var viewer = new ViewerDataService(store.ConnectionString);
        var (start, end, rollupEnd) = (store.Start, store.End, store.RollupEnd);
        var currentHour = rollupEnd.AddHours(2);

        /* The quiet server's procedures stop where the rollup does, and its collector goes on running. */
        var idle = await viewer.GetProcedureDurationTrendAsync(QuietServer, start, end, null, end, ct);
        Assert.Equal(currentHour, idle.Points[^1].CollectionTime);
        Assert.Equal(0, idle.Points[^1].Value);
        Assert.True(idle.Points.Single(p => p.CollectionTime == rollupEnd.AddHours(-1)).Value > 0);

        foreach (var (database, busyHour, zeroHour) in new[] { ("early", rollupEnd.AddHours(-1), currentHour), ("late", currentHour, rollupEnd.AddHours(-1)) })
        {
            var procedures = await viewer.GetProcedureDurationTrendAsync(BusyServer, start, end, new[] { database }, end, ct);
            var (queries, executions) = await viewer.GetQueryDurationAndExecutionCountTrendsAsync(BusyServer, start, end, new[] { database }, end, ct);
            foreach (var series in new[] { procedures, queries, executions })
            {
                Assert.True(series.Points.Single(p => p.CollectionTime == busyHour).Value > 0);
                Assert.Equal(0, series.Points.Single(p => p.CollectionTime == zeroHour).Value);
                Assert.False(series.Truncated);
            }
        }
    }

    [Fact]
    public async Task AWindowThatEndsBeforeTheRollupDoes_ReadsNoRawRow()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var store = await SeedAsync(ct);
        await using var viewer = new ViewerDataService(store.ConnectionString);
        var end = store.RollupEnd.AddMinutes(-30);

        var before = await viewer.GetProcedureDurationTrendAsync(BusyServer, store.Start, end, null, store.End, ct);
        Assert.Equal(store.RollupEnd.AddHours(-1), before.Points[^1].CollectionTime);
        await ExecAsync(store.Connection, ct, $"UPDATE collect.procedure_stats SET delta_elapsed_time = delta_elapsed_time * 100 WHERE server_id = {BusyServer}");
        var after = await viewer.GetProcedureDurationTrendAsync(BusyServer, store.Start, end, null, store.End, ct);
        Assert.Equal(before.Points.Select(p => (p.CollectionTime, p.Value)), after.Points.Select(p => (p.CollectionTime, p.Value)));
    }

    /// <summary>The work of the rows in [from, to) and before the window's end, per second its five-minute collections cover.</summary>
    private static Task<double> RawRateAsync(Store store, string table, string column, DateTime from, DateTime to, CancellationToken ct) =>
        ScalarAsync(store, $@"SELECT SUM({column})::double precision / (COUNT(DISTINCT collection_time) * 300) FROM collect.{table}
            WHERE server_id = {BusyServer} AND collection_time >= '{Stamp(from)}' AND collection_time < '{Stamp(to < store.End ? to : store.End)}'", ct);

    private static async Task<double> ScalarAsync(Store store, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, store.Connection);
        return Convert.ToDouble(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private sealed record Store(ScratchPostgres Scratch, NpgsqlConnection Connection, DateTime Start, DateTime End, DateTime RollupEnd) : IAsyncDisposable
    {
        public string ConnectionString => Scratch.ConnectionString;

        public async ValueTask DisposeAsync()
        {
            await Connection.DisposeAsync();
            await Scratch.DisposeAsync();
        }
    }

    private static async Task<Store> SeedAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live newest-hours trend tests.");
        var scratch = await PreparedStore.AggregatesWithoutRefreshPolicies.CloneAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, BusyServer, BusyName, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, QuietServer, QuietName, ct);

        /* The window ends half past an hour, whatever the real minute is, and the rollup never ends on a four-hour edge. */
        var now = LiveClock.NowNotAfterReal();
        var rollupEnd = new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Unspecified).AddHours(-3);
        if (rollupEnd.Hour % 4 == 0)
        {
            rollupEnd = rollupEnd.AddHours(-1);
        }

        var end = rollupEnd.AddHours(2).AddMinutes(30);
        var start = end.AddHours(-120);
        var seedFrom = start.AddHours(-12);
        var times = $"(SELECT g AS i, TIMESTAMP '{Stamp(seedFrom)}' + g * INTERVAL '5 minutes' AS ts FROM generate_series(0, {(int)(end - seedFrom).TotalMinutes / 5 - 1}) AS g) AS t";
        var split = $"TIMESTAMP '{Stamp(rollupEnd)}'";
        var databases = $"(VALUES (1, 'always'), (2, 'early'), (3, 'late')) AS d (n, name) WHERE (d.n = 1 OR (d.n = 2 AND t.ts < {split}) OR (d.n = 3 AND t.ts >= {split}))";

        await ExecAsync(connection, ct, $@"
INSERT INTO collect.query_stats
  (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, sql_handle, plan_handle,
   query_text, query_text_digest, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads,
   delta_logical_writes, delta_physical_reads, min_worker_time, max_worker_time, min_elapsed_time, max_elapsed_time,
   min_dop, max_dop, sample_interval_seconds)
SELECT 7100000000 + t.i * 10 + d.n, t.ts, {BusyServer}, '{BusyName}', d.name, '0xH' || d.n, '0xP', '0xS' || d.n, '0xL', 'SELECT 1', decode('00', 'hex'),
       5 + (t.i % 7), 1000, 200000 + ((d.n * 37 + t.i * 911) % 500000), 100, 0, 0, 1, 1000, 1, 2000, 1, 1, 300
FROM {times} CROSS JOIN {databases}");

        foreach (var (server, name, filter, offset) in new[] { (BusyServer, BusyName, "", 0L), (QuietServer, QuietName, " AND d.n = 2", 5L) })
        {
            await ExecAsync(connection, ct, $@"
INSERT INTO collect.procedure_stats (collection_id, collection_time, server_id, server_name, database_name, schema_name, object_name, sql_handle,
   delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, total_logical_reads, sample_interval_seconds)
SELECT 7200000000 + t.i * 10 + d.n + {offset}, t.ts, {server}, '{name}', d.name, 'dbo', 'usp_' || initcap(d.name), '0x0' || d.n,
       5 + (t.i % 7), 1000 + (t.i * 13 % 700), 200000 + ((d.n * 37 + t.i * 911) % 500000), 0, 0, 300
FROM {times} CROSS JOIN {databases}{filter}");
            /* Each run is logged just after it stores its rows, and an idle one stores none. */
            var idleFrom = server == QuietServer ? split : "TIMESTAMP 'infinity'";
            await ExecAsync(connection, ct, $@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 7300000000 + t.i * 10 + {offset}, {server}, '{name}', 'procedure_stats', t.ts + INTERVAL '3 seconds', 3000, 'SUCCESS', CASE WHEN t.ts >= {idleFrom} THEN 0 ELSE 2 END
FROM {times}");
        }

        foreach (var (view, _, _, _, _) in TimescaleSupport.RollupViews)
        {
            if (view.Contains("hourly", StringComparison.Ordinal)
                && (view.StartsWith("query_stats", StringComparison.Ordinal) || view.StartsWith("procedure_stats", StringComparison.Ordinal)))
            {
                await ExecAsync(connection, ct, $"CALL refresh_continuous_aggregate('collect.{view}', TIMESTAMP '{Stamp(seedFrom.Date)}', TIMESTAMP '{Stamp(rollupEnd)}')");
            }
        }

        return new Store(scratch, connection, start, end, rollupEnd);
    }
}
