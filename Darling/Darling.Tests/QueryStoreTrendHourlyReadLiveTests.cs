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
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using static Darling.Tests.ComposeStampLiveSupport;

namespace Darling.Tests;

/// <summary>#13117: the Query Store duration trend from the hourly interval totals, against the interval table's own totals.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Every test works entirely inside its own ScratchPostgres database. */
public sealed class QueryStoreTrendHourlyReadLiveTests
{
    private const int ServerId = 1;

    internal static async Task<JsonElement> ToolAsync(NpgsqlDataSource source, string server, int hours, DateTime end, string? database, CancellationToken ct) =>
        JsonDocument.Parse(await DarlingMcpTrendTools.GetQueryStoreDurationTrend(
            source, server, hours, DateTime.SpecifyKind(end, DateTimeKind.Utc).ToString("o", CultureInfo.InvariantCulture), database, ct)).RootElement;

    /// <summary>#13062's store: query 6's interval is collected in two hours, at 10 executions and then at 25, the hourly rollup holds both, and the interval totals are built.</summary>
    internal static async Task<QueryStoreShortOldWindowLiveTests.Rig> ArrangeRollupAndTotalsAsync(CancellationToken ct)
    {
        var s = QueryStoreShortOldWindowLiveTests.S;
        var rig = await QueryStoreShortOldWindowLiveTests.StartAsync(ct);
        await QueryStoreShortOldWindowLiveTests.WriteAsync(rig, 6, s.AddHours(3), ct, collectedAfterMinutes: 30, executions: 10);
        await QueryStoreShortOldWindowLiveTests.WriteAsync(rig, 6, s.AddHours(3), ct, collectedAfterMinutes: 70, executions: 25);
        await ExecAsync(rig.Connection, "SELECT _timescaledb_functions.stop_background_workers()", ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(rig.Connection, null, ct);
        foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
        {
            await ExecAsync(rig.Connection, $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, '{s.AddDays(-1):s}'::timestamp, '{s.AddDays(2):s}'::timestamp)", ct);
        }

        /* The hours are recorded, as after a first build, so only the few with rows are built here. */
        await ExecAsync(rig.Connection, $@"
INSERT INTO collect.query_store_compose_stamp_hours (hour, built_at)
SELECT g, g FROM generate_series(TIMESTAMP '{At(s.AddDays(-2))}', date_trunc('hour', now() AT TIME ZONE 'UTC') - interval '2 hours', interval '1 hour') AS g", ct);
        await BuildAllAsync(rig.Postgres, ct);
        await BuildIndexAsync(rig.Connection, ct);
        return rig;
    }

    /// <summary>The index the service builds in the background, which the read needs for the hours not built.</summary>
    private static Task BuildIndexAsync(NpgsqlConnection connection, CancellationToken ct) =>
        QueryStoreBackgroundIndexes.EnsureAsync(connection, QueryStoreBackgroundIndexes.WideServerFirstExec, NullLogger.Instance, ct);

    /// <summary>One row of one query's interval, collected at <paramref name="collected"/>.</summary>
    private static Task InsertAsync(
        NpgsqlConnection connection, DateTime collected, string database, long queryId, DateTime? start, int executions, int averageUs, CancellationToken ct, int hours = 1) =>
        ExecAsync(connection, $@"
INSERT INTO collect.query_store_interval_wide
(collection_time, server_id, database_name, query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
 query_hash, execution_count, avg_duration_us, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
VALUES (TIMESTAMP '{At(collected)}', {ServerId}, '{database}', {queryId}, {queryId}, 'Regular', TIMESTAMP '{At(start ?? collected.AddMinutes(-5))}', TIMESTAMP '{At(collected)}',
        'hT{queryId}', {executions}, {averageUs}, {9_600_000 + queryId},
        {(start is { } s ? $"TIMESTAMP '{At(s)}'" : "NULL")}, {(start is { } e ? $"TIMESTAMP '{At(e.AddHours(hours))}'" : "NULL")})", ct);

    private static Task<IReadOnlyList<QueryStoreTrendHourlyRead.Point>?> ReadAsync(
        NpgsqlDataSource source, DateTime start, DateTime end, CancellationToken ct, params string[] databases) =>
        QueryStoreTrendHourlyRead.TryReadAsync(source, ServerId, start, end, DatabaseFilter.Of(databases), 60, onFailed: null, ct);

    /// <summary>The interval table's totals per interval start: the executions and the duration in ms.</summary>
    private static async Task<List<(DateTime Start, long? Executions, double DurationMs)>> ExpectedAsync(
        NpgsqlConnection connection, DateTime start, DateTime end, CancellationToken ct, params string[] databases)
    {
        await using var command = new NpgsqlCommand(@"
SELECT interval_start_time_utc, SUM(execution_count)::bigint, coalesce(SUM(execution_count * avg_duration_us), 0)::double precision / 1000
FROM collect.query_store_interval_wide
WHERE server_id = $1 AND interval_start_time_utc < $3 AND (interval_start_time_utc >= $2 OR interval_end_time_utc > $2) AND ($4::text[] IS NULL OR database_name = ANY($4))
GROUP BY 1 ORDER BY 1", connection);
        command.Parameters.AddWithValue(ServerId);
        command.Parameters.AddWithValue(start);
        command.Parameters.AddWithValue(end);
        command.Parameters.Add(DatabaseFilter.Of(databases).Parameter());
        var rows = new List<(DateTime, long?, double)>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            rows.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetInt64(1), reader.GetDouble(2)));
        }

        return rows;
    }

    private static async Task WithStoreAsync(bool build, Func<NpgsqlConnection, NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(BaseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ArrangeAsync(ct, build: build);
        var bodySucceeded = false;
        try
        {
            await BuildIndexAsync(connection, ct);
            await body(connection, source, hourNow, ct);
            bodySucceeded = true;
        }
        finally
        {
            await CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    [Fact]
    public Task ThePointsEqualTheIntervalTables_WithAndWithoutAFilter_AndForAPastRange() => WithStoreAsync(build: false, async (connection, source, hourNow, ct) =>
    {
        var start = hourNow.AddHours(-10).AddMinutes(30);
        var straddling = hourNow.AddHours(-10);
        var twice = hourNow.AddHours(-6);
        await InsertAsync(connection, straddling.AddMinutes(20), "dbA", 1, straddling, 9, 4000, ct);
        await InsertAsync(connection, twice.AddMinutes(51), "dbA", 2, twice, 2, 100, ct);
        await InsertAsync(connection, twice.AddMinutes(66), "dbA", 3, twice, 7, 2000, ct);
        await InsertAsync(connection, twice.AddMinutes(71), "dbB", 1, twice, 3, 500, ct);
        /* A built hour between the two that are not, so their reads must leave it out. */
        await InsertAsync(connection, hourNow.AddHours(-2).AddMinutes(15), "dbA", 4, hourNow.AddHours(-2), 5, 700, ct);
        await BuildAllAsync(source, ct, ClockWithin(hourNow));
        /* A late row makes its built hour the interval table's, and the newest interval is still open. */
        await InsertAsync(connection, hourNow.AddHours(-3).AddMinutes(41), "dbA", 5, hourNow.AddHours(-3), 4, 900, ct);
        await InsertAsync(connection, hourNow.AddMinutes(10), "dbA", 6, hourNow, 6, 1000, ct, hours: 3);

        foreach (var (end, databases) in new (DateTime, string[])[]
        {
            (hourNow.AddHours(1), []), (hourNow.AddHours(1), ["dbA"]), (hourNow.AddHours(1), ["dbA", "db1"]), (twice.AddMinutes(1), ["dbA", "dbB"]), (twice, []),
        })
        {
            var points = await ReadAsync(source, start, end, ct, databases);
            var expected = await ExpectedAsync(connection, start, end, ct, databases);
            Assert.NotNull(points);
            Assert.NotEmpty(expected);
            Assert.Equal(expected.Select(e => (e.Start, e.Executions)), points.Select(p => (p.IntervalStartUtc, p.Executions)));
            DateTime? previous = null;
            foreach (var (point, total) in points.Zip(expected))
            {
                var seconds = point.CoveredSeconds ?? ((point.IntervalEndUtc ?? point.IntervalStartUtc) - (point.IntervalEndUtc is null ? previous : point.IntervalStartUtc))?.TotalSeconds;
                previous = point.IntervalStartUtc;
                Assert.Equal(seconds is null, point.DurationMsPerSecond is null && total.DurationMs > 0);
                if (point.DurationMsPerSecond is { } rate)
                {
                    Assert.Equal(1.0, total.DurationMs == 0 ? 1.0 + rate : rate * seconds!.Value / total.DurationMs, 9);
                }
            }

            Assert.Equal(end > hourNow ? 600.0 : null, points[^1].CoveredSeconds);
        }

        var first = (await ReadAsync(source, start, twice.AddMinutes(1), ct, "dbA", "dbB"))!;
        Assert.Equal([(straddling, (long?)9), (twice, 12L)], first.Select(p => (p.IntervalStartUtc, p.Executions)));
    });

    /// <summary>#13895: the interval that ended last is open until a good run began after its end, whether its hour is built or not.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public Task AnEndedInterval_IsPartialUntilALaterRun(bool built) => WithStoreAsync(build: false, async (connection, source, hourNow, ct) =>
    {
        var interval = hourNow.AddHours(-2);
        if (!built)
        {
            /* Rows that come after the build make their hour the interval table's. */
            await BuildAllAsync(source, ct, ClockWithin(hourNow));
        }

        await InsertAsync(connection, interval.AddMinutes(51), "dbA", 1, interval, 10, 1000, ct);
        await InsertAsync(connection, interval.AddMinutes(50), "dbB", 1, interval, 5, 1000, ct);
        if (built)
        {
            await BuildAllAsync(source, ct, ClockWithin(hourNow));
        }

        async Task<QueryStoreTrendHourlyRead.Point> NewestAfterRunAsync(DateTime endedAt)
        {
            await ExecAsync(connection, $@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
SELECT COALESCE(max(log_id), 0) + 1, {ServerId}, 's', 'query_store', TIMESTAMP '{At(endedAt)}', 1000, 'SUCCESS' FROM collect.collection_log", ct);
            return (await ReadAsync(source, interval, interval.AddHours(1), ct, "dbA", "dbB"))![^1];
        }

        var open = await NewestAfterRunAsync(interval.AddMinutes(52));
        Assert.Equal(15, open.Executions);
        Assert.Equal(3000, open.CoveredSeconds);
        Assert.Equal(10 / 3060d + 5 / 3000d, open.ExecutionsPerSecond!.Value, 9);

        var closed = await NewestAfterRunAsync(interval.AddMinutes(65));
        Assert.Null(closed.CoveredSeconds);
        Assert.Equal(15 / 3600d, closed.ExecutionsPerSecond!.Value, 9);
    });

    [Fact]
    public Task AnIntervalCollectedAgainAfterItsHourWasBuilt_CountsOnceBeforeAnyRebuild() => WithStoreAsync(build: false, async (connection, source, hourNow, ct) =>
    {
        var interval = hourNow.AddHours(-2);
        await InsertAsync(connection, interval.AddMinutes(50), "dbA", 1, interval, 10, 1000, ct);
        await BuildAllAsync(source, ct, ClockWithin(hourNow));
        Assert.Equal(10, Assert.Single((await ReadAsync(source, interval, hourNow, ct, "dbA"))!).Executions);

        foreach (var (collected, executions) in new[] { (interval.AddMinutes(65), 25), (hourNow.AddMinutes(1), 40) })
        {
            await ExecAsync(connection, $@"
UPDATE collect.query_store_interval_wide SET collection_time = TIMESTAMP '{At(collected)}', execution_count = {executions}
WHERE server_id = {ServerId} AND database_name = 'dbA'", ct);
            Assert.Equal(1, await CountAsync(connection, $"SELECT count(*) FROM collect.query_store_trend_hourly WHERE server_id = {ServerId} AND database_name = 'dbA' AND ec_sum = 10", ct));
            Assert.Equal(executions, Assert.Single((await ReadAsync(source, interval, hourNow, ct, "dbA"))!).Executions);
        }
    });

    [Fact]
    public Task TooManyHoursNotBuilt_ATableThatIsMissingOrFails_AndAStartBeforeTheHistory_AreLeftToTheOlderRoute() => WithStoreAsync(build: true, async (connection, source, hourNow, ct) =>
    {
        var start = hourNow.AddHours(-6);
        Task UnbuildAsync(int hours) => ExecAsync(connection, $@"
UPDATE collect.query_store_compose_stamp_built SET trend_built_seq = NULL WHERE server_id = {ServerId} AND hour >= TIMESTAMP '{At(hourNow.AddHours(-hours))}'", ct);

        Assert.Null(await ReadAsync(source, hourNow.AddHours(-31), hourNow, ct));
        await UnbuildAsync(QueryStoreTrendHourlyRead.MaxClosedHoursFromIntervalTable - 1);
        Assert.Equal("interval totals", (await ToolAsync(source, "srv1", 6, hourNow, null, ct)).GetProperty("source").GetString());
        await UnbuildAsync(QueryStoreTrendHourlyRead.MaxClosedHoursFromIntervalTable + 1);
        Assert.Null(await ReadAsync(source, start, hourNow, ct));
        Assert.Equal("raw", (await ToolAsync(source, "srv1", 6, hourNow, null, ct)).GetProperty("source").GetString());

        await ExecAsync(connection, "UPDATE collect.query_store_compose_stamp_built SET trend_built_seq = late_seq", ct);
        Assert.NotNull(await ReadAsync(source, start, hourNow, ct));
        await ExecAsync(connection, "ALTER INDEX collect.ix_query_store_interval_wide_server_first_exec RENAME TO ix_gone", ct);
        Assert.Null(await ReadAsync(source, start, hourNow, ct));
        await ExecAsync(connection, "ALTER INDEX collect.ix_gone RENAME TO ix_query_store_interval_wide_server_first_exec", ct);

        await ExecAsync(connection, "ALTER TABLE collect.query_store_trend_hourly RENAME COLUMN dur_wsum TO dur_gone", ct);
        Exception? failure = null;
        Assert.Null(await QueryStoreTrendHourlyRead.TryReadAsync(source, ServerId, start, hourNow, DatabaseFilter.Of([]), 60, ex => failure = ex, ct));
        Assert.Equal(PostgresErrorCodes.UndefinedColumn, Assert.IsType<PostgresException>(failure).SqlState);
        await ExecAsync(connection, "DROP TABLE collect.query_store_trend_hourly", ct);
        Assert.Null(await ReadAsync(source, start, hourNow, ct));
    });

    [Fact]
    public Task ARowWithNoIntervalStartInTheRange_IsLeftToTheOlderRoute_BuiltOrNot() => WithStoreAsync(build: true, async (connection, source, hourNow, ct) =>
    {
        var legacy = hourNow.AddHours(-5).AddMinutes(30);
        await InsertAsync(connection, legacy, "dbL", 1, null, 11, 10, ct);
        for (var built = 0; built < 2; built++)
        {
            Assert.Null(await ReadAsync(source, legacy, hourNow, ct));
            Assert.NotNull(await ReadAsync(source, legacy.AddMinutes(1), hourNow, ct));
            Assert.NotNull(await ReadAsync(source, legacy, hourNow, ct, "db1"));
            await BuildAllAsync(source, ct, ClockWithin(hourNow));
        }

        Assert.Equal("raw", (await ToolAsync(source, "srv1", 6, hourNow, null, ct)).GetProperty("source").GetString());
    });

    [Fact]
    [Trait("Cost", "Slow")]
    public async Task TheTool_NamesTheIntervalTotals_AndCountsAnIntervalCollectedInTwoHoursOnce()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ArrangeRollupAndTotalsAsync(ct);
        var s = QueryStoreShortOldWindowLiveTests.S;

        var answer = await ToolAsync(rig.Postgres, "qs-short-old-window", 6, s.AddHours(6), null, ct);

        Assert.Equal("interval totals", answer.GetProperty("source").GetString());
        Assert.False(answer.GetProperty("window_truncated").GetBoolean());
        Assert.False(answer.TryGetProperty("routing", out var routing) && routing.ValueKind != JsonValueKind.Null);
        Assert.Equal([3L, 3L, 25L], answer.GetProperty("trend").EnumerateArray().Select(p => p.GetProperty("execution_count").GetInt64()));

        /* A quiet range is an answer too: the rollup's floor has no part in it. */
        var quiet = await ToolAsync(rig.Postgres, "qs-short-old-window", 4, s.AddHours(12), null, ct);
        Assert.Equal("empty", quiet.GetProperty("status").GetString());
        Assert.Equal("interval totals", quiet.GetProperty("source").GetString());

        /* Once only the rollup still holds the server's rows, the quiet range gets the same answer, never that nothing was ever sampled. */
        foreach (var table in new[] { "query_store_stats", "query_store_interval_wide", "query_store_trend_hourly" })
        {
            await ExecAsync(rig.Connection, $"DELETE FROM collect.{table}", ct);
        }

        var rollupOnly = await ToolAsync(rig.Postgres, "qs-short-old-window", 4, s.AddHours(12), null, ct);
        Assert.Equal("interval totals", rollupOnly.GetProperty("source").GetString());
        Assert.Equal(quiet.GetProperty("message").GetString(), rollupOnly.GetProperty("message").GetString());
    }
}
