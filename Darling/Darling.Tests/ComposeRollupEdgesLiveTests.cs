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
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>#13400: a panel on the hourly or daily rollup counts the hours the rollup does not hold yet, and says what it leaves out. The rollups end
/// hours before the anchor, which is the runner's clock.</summary>
[Trait("Cost", "Slow")]
public sealed class ComposeRollupEdgesLiveTests
{
    private static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);
    private static readonly DateTime HourlyEnd = new(2026, 1, 5, 8, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime DailyEnd = new(2026, 1, 4, 0, 0, 0, DateTimeKind.Utc);

    private static readonly string[] Hourlies = [TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView];
    private static readonly string[] Dailies = [TimescaleSupport.QueryStatsDailyView, TimescaleSupport.QueryStatsIntervalDailyView, TimescaleSupport.QueryStatsIoDailyView];

    /// <summary>The window starts 40 minutes into an hour raw still holds. The second window ended a day before the anchor, inside a summarized hour.</summary>
    [Theory]
    [InlineData("sum", 0)]
    [InlineData("avg", 0)]
    [InlineData("max", 0)]
    [InlineData("sum", 26)]
    public async Task AnHourlyPanel_EqualsTheRawRowsOfItsWindow(string aggregate, int endHoursAgo) =>
        await RunAsync(async (source, ct) =>
        {
            var start = new DateTime(2026, 1, 1, 20, 40, 0, DateTimeKind.Utc);
            var end = Anchor.AddHours(-endHoursAgo);
            var answer = await PanelAsync(source, aggregate, start, end, ct);

            Assert.Contains("_hourly", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.Equal(await RawAsync(source, aggregate, start, end, ct), Value(answer)!.Value, 6);
        });

    /// <summary>#13613: a ranked fleet panel gives each group the sum of its raw rows, over every server.</summary>
    [Theory]
    [InlineData("query_hash")]
    [InlineData("database_name,query_hash")]
    public async Task ARankedFleetPanel_EqualsTheRawRowsOfEachGroup(string groupBy) =>
        await RunAsync(async (source, ct) =>
        {
            var start = new DateTime(2026, 1, 1, 20, 40, 0, DateTimeKind.Utc);
            var columns = groupBy.Split(',');
            var panel = "\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[" + string.Join(",", columns.Select(c => "\"" + c + "\"")) + "],\"viz\":\"table\"";
            var answer = await PanelJsonAsync(source, panel, start, Anchor, ct);

            var expected = new List<(string Group, double Value)>();
            await using var command = source.CreateCommand(
                $"SELECT concat_ws('|', {groupBy}), CAST(sum(delta_execution_count) AS double precision) FROM collect.query_stats "
                + $"WHERE collection_time >= $1 AND collection_time <= $2 GROUP BY {groupBy}");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
            command.Parameters.AddWithValue(DateTime.SpecifyKind(Anchor, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                expected.Add((reader.GetString(0), reader.GetDouble(1)));
            }

            var actual = answer["rows"]!.AsArray()
                .Select(r => (Group: string.Join("|", columns.Select(c => (string)r![c]!)), Value: r!["value"]!.GetValue<double>()));
            Assert.Contains("_hourly", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.True(expected.Count > 3, "the seed holds several groups");
            Assert.Equal(expected.OrderBy(g => g.Group, StringComparer.Ordinal), actual.OrderBy(g => g.Group, StringComparer.Ordinal));
        });

    [Fact]
    public async Task ADailyPanel_CountsTheDaysTheDailyDoesNotHold() =>
        await RunAsync(async (source, ct) =>
        {
            var start = new DateTime(2025, 10, 8, 0, 0, 0, DateTimeKind.Utc);
            var answer = await PanelAsync(source, "sum", start, Anchor, ct);

            Assert.Contains("_daily", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.Equal(await RawAsync(source, "sum", start, Anchor, ct), Value(answer)!.Value, 6);
        });

    /// <summary>#13617: the hourly summary is read from 12:37 of the window's first day, so its first whole hour is 13:00.</summary>
    [Fact]
    public async Task ADailyPanelThatStartsBeforeTheOldestHour_CountsThatDayFromItsFirstWholeHour() =>
        await RunAsync(async (source, ct) =>
        {
            var start = new DateTime(2025, 10, 8, 10, 0, 0, DateTimeKind.Utc);
            var firstHour = new DateTime(2025, 10, 8, 13, 0, 0, DateTimeKind.Utc);
            var answer = await PanelAsync(source, "sum", start, Anchor, ct);

            Assert.Contains("_daily", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.Equal(await RawAsync(source, "sum", firstHour, Anchor, ct), Value(answer)!.Value, 6);
            var notice = (string?)answer["notice"] ?? string.Empty;
            Assert.Contains("2025-10-08 10:00", notice, StringComparison.Ordinal);
            Assert.Contains("2025-10-08 13:00", notice, StringComparison.Ordinal);
        });

    /// <summary>Raw no longer reaches this hour by its age, and the hour is not whole, so nothing answers.</summary>
    [Fact]
    public async Task AWindowInsideOneOldHour_SaysTheSummaryHasNoWholeHourThere() =>
        await RunAsync(async (source, ct) =>
        {
            var hour = new DateTime(2025, 12, 31, 9, 0, 0, DateTimeKind.Utc);
            var answer = await PanelAsync(source, "sum", hour.AddMinutes(10), hour.AddMinutes(50), ct);

            Assert.Null(Value(answer));
            Assert.Contains("hourly", (string?)answer["notice"] ?? string.Empty, StringComparison.Ordinal);
        });

    /// <summary>#13901: a series of sums says when its window starts or ends inside a bucket. An average is not lower for a shorter bucket.</summary>
    [Theory]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "2026-01-03T20:40:00Z", "2026-01-05T12:37:21Z", "The first and last points count only part of an hour.")]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "2026-01-03T20:40:00Z", "2026-01-04T06:00:00Z", "The first point counts only part of an hour.")]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "2026-01-03T20:00:00Z", "2026-01-05T12:37:21Z", "The last point counts only part of an hour.")]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "2026-01-03T20:00:00Z", "2026-01-04T06:00:00Z", null)]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "2025-12-30T14:00:00Z", "2025-12-31T09:30:00Z", null)]
    [InlineData("\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"avg\"", "2026-01-03T20:40:00Z", "2026-01-05T12:37:21Z", null)]
    [InlineData("\"source\":\"query_store_stats\",\"ratio\":\"qs_total_cpu_us\"", "2026-01-03T20:40:00Z", "2026-01-05T12:37:21Z", "The first and last points count only part of an hour.")]
    [InlineData("\"source\":\"query_store_stats\",\"ratio\":\"qs_avg_cpu_us\"", "2026-01-03T20:40:00Z", "2026-01-05T12:37:21Z", null)]
    public async Task AnHourlySeries_SaysWhichPointsAreNotWhole(string measure, string start, string end, string? note) =>
        await RunAsync(async (source, ct) =>
        {
            var answer = await SpecAsync(source, measure + ",\"timeBucket\":\"hour\",\"viz\":\"line\"",
                DateTime.Parse(start, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal),
                DateTime.Parse(end, CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal), ct);

            Assert.True(answer["rows"]!.AsArray().Count > 2);
            Assert.Equal(note, (string?)answer["partial_bucket_note"]);
        });

    private static double? Value(JsonObject answer) => answer["rows"]!.AsArray().SingleOrDefault()?["value"]?.GetValue<double>();

    private static Task<JsonObject> PanelAsync(NpgsqlDataSource source, string aggregate, DateTime start, DateTime end, CancellationToken ct) =>
        PanelJsonAsync(source, "\"aggregate\":\"" + aggregate + "\",\"viz\":\"stat\"", start, end, ct);

    private static Task<JsonObject> PanelJsonAsync(NpgsqlDataSource source, string panel, DateTime start, DateTime end, CancellationToken ct) =>
        SpecAsync(source, "\"source\":\"query_stats\",\"measure\":\"query_executions\"," + panel, start, end, ct);

    private static async Task<JsonObject> SpecAsync(NpgsqlDataSource source, string panel, DateTime start, DateTime end, CancellationToken ct)
    {
        var body = JsonNode.Parse(
            "{\"windowStart\":\"" + start.ToString("s") + "Z\",\"windowEnd\":\"" + end.ToString("s") + "Z\",\"panel\":{"
            + panel + "}}")!.AsObject();
        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(source, body, ct, nowUtc: Anchor);
        Assert.True(outcome.Payload is not null, outcome.Error);
        return outcome.Payload!;
    }

    private static async Task<double> RawAsync(NpgsqlDataSource source, string aggregate, DateTime start, DateTime end, CancellationToken ct)
    {
        await using var command = source.CreateCommand(
            $"SELECT CAST({aggregate}(delta_execution_count) AS double precision) FROM collect.query_stats WHERE collection_time >= $1 AND collection_time <= $2");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        return Convert.ToDouble(await command.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    /// <summary>Three rows an hour for six days, three on an old day, and the largest value in an hour no rollup holds. Two more servers add a row
    /// every 20 minutes for each of two databases and three hashes.</summary>
    private static async Task RunAsync(Func<NpgsqlDataSource, CancellationToken, Task> check)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")), "Set DARLING_TEST_PG to run the #13400 live tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var rig = await ProcedureStatsHourLedgerLiveTests.Rig.OpenAsync(ct, timescale: true);
        var bodySucceeded = false;
        try
        {
            await using (var seed = new NpgsqlCommand(@"
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    execution_count, total_worker_time, total_elapsed_time, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT 1, t, 1, 'EdgeServer', 'AppDb', '0xHASH', '0xHANDLE', 1, 1, 1,
    CASE WHEN t = TIMESTAMP '2026-01-05 11:05:00' THEN 5000 ELSE 10 + EXTRACT(hour FROM t)::integer + EXTRACT(minute FROM t)::integer END, 7, 9, 1200
FROM (
    SELECT generate_series(TIMESTAMP '2025-12-30 12:05:00', TIMESTAMP '2026-01-05 12:25:00', interval '20 minutes') AS t
    UNION ALL SELECT TIMESTAMP '2025-10-08 06:05:00'
    UNION ALL SELECT TIMESTAMP '2025-10-08 11:05:00'
    UNION ALL SELECT TIMESTAMP '2025-10-08 14:05:00'
) AS s;
INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    execution_count, total_worker_time, total_elapsed_time, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
SELECT 10 * s + 3 * d + h, t, s, 'EdgeServer' || s, 'AppDb' || d, '0xHASH' || h, '0xHANDLE' || h, 1, 1, 1,
    100 * s + 10 * d + h + EXTRACT(hour FROM t)::integer, 7, 9, 1200
FROM generate_series(TIMESTAMP '2025-12-30 12:05:00', TIMESTAMP '2026-01-05 12:25:00', interval '20 minutes') AS t,
    generate_series(2, 3) AS s, generate_series(1, 2) AS d, generate_series(1, 3) AS h;
INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
    runtime_stats_interval_id, interval_start_time_utc, first_execution_time, last_execution_time, execution_count, avg_duration_us, avg_cpu_time_us)
SELECT 1, t, 1, 'EdgeServer', 'AppDb', 1, 1, 'Regular', EXTRACT(epoch FROM date_trunc('hour', t))::bigint / 3600, date_trunc('hour', t), date_trunc('hour', t), t, 5, 100, 50
FROM generate_series(TIMESTAMP '2026-01-03 12:05:00', TIMESTAMP '2026-01-05 12:25:00', interval '20 minutes') AS t", rig.Connection))
            {
                await seed.ExecuteNonQueryAsync(ct);
            }

            foreach (var (view, end) in Hourlies.Select(v => (v, HourlyEnd)).Concat(Dailies.Select(v => (v, DailyEnd))))
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", rig.Connection);
                refresh.Parameters.AddWithValue(new DateTime(2025, 9, 1));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            await check(rig.DataSource, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(bodySucceeded, () => Task.CompletedTask);
        }
    }
}
