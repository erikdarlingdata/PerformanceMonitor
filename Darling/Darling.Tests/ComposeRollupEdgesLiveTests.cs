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
    internal static readonly DateTime Anchor = new(2026, 1, 5, 12, 37, 21, DateTimeKind.Utc);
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

            var expected = await RawGroupsAsync(source, $"concat_ws('|', {groupBy})", "sum(delta_execution_count)", start, Anchor, ct);
            var actual = answer["rows"]!.AsArray()
                .Select(r => (Group: string.Join("|", columns.Select(c => (string)r![c]!)), Value: r!["value"]!.GetValue<double>()));
            Assert.Contains("_hourly", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.True(expected.Count > 3, "the seed holds several groups");
            Assert.Equal(expected.OrderBy(g => g.Group, StringComparer.Ordinal), actual.OrderBy(g => g.Group, StringComparer.Ordinal));
        });

    /// <summary>#13613: also when the newest day the daily holds got its last hour after the daily was built.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADailyPanel_CountsTheDaysTheDailyDoesNotHold(bool lateHour) =>
        await RunAsync(async (source, ct) =>
        {
            if (lateHour)
            {
                await ExecAsync(source, InsertHourSql("2026-01-03 23:05:00"), ct);
                await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoHourlyView, "2026-01-03", "2026-01-04"), ct);
            }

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

    /// <summary>#13613: a table over a range with two whole days in the io daily reads them from it, and its numbers stay those of the raw rows. The second
    /// range ends now, after a day the daily does not hold yet.</summary>
    [Theory]
    [InlineData("\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "sum(delta_execution_count)", "2026-01-04T10:30:00")]
    [InlineData("\"measure\":\"query_executions\",\"aggregate\":\"sum\"", "sum(delta_execution_count)", "2026-01-05T12:37:21")]
    [InlineData("\"measure\":\"query_executions\",\"aggregate\":\"min\"", "min(delta_execution_count)", "2026-01-04T10:30:00")]
    [InlineData("\"measure\":\"query_executions\",\"aggregate\":\"max\"", "max(delta_execution_count)", "2026-01-04T10:30:00")]
    [InlineData("\"measure\":\"query_executions\",\"aggregate\":\"avg\"", "avg(delta_execution_count)", "2026-01-05T12:37:21")]
    [InlineData("\"ratio\":\"query_avg_cpu_us\",\"unit\":\"us\"", "sum(delta_worker_time) / sum(delta_execution_count)", "2026-01-05T12:37:21")]
    public async Task ATableWithTwoWholeDays_ReadsThemFromTheDaily_AndEqualsTheRawRows(string measure, string expected, string endText) =>
        await RunAsync(async (source, ct) =>
        {
            var end = DateTime.SpecifyKind(DateTime.Parse(endText, CultureInfo.InvariantCulture), DateTimeKind.Utc);
            var answer = await SpecAsync(source, "\"source\":\"query_stats\"," + measure + ",\"topN\":50,\"groupBy\":[\"query_hash\"],\"viz\":\"table\"", FirstEvening, end, ct);

            Assert.True(ReadsTheIoDaily(answer), (string)answer["sql"]!);
            Assert.Null((string?)answer["notice"]);
            AssertClose(
                await RawGroupsAsync(source, "query_hash", expected, FirstEvening, end, ct),
                answer["rows"]!.AsArray().Select(r => ((string)r!["query_hash"]!, r["value"]!.GetValue<double>())));
        });

    /// <summary>#13613: a day the daily's refresh skipped, and a day whose hours changed after it, come from the hours. The other days still come from the
    /// daily, and once it is refreshed so does that day.</summary>
    [Theory]
    [InlineData("skipped")]
    [InlineData("changed")]
    public async Task ADayTheDailyDoesNotHoldAsTheHoursDo_IsReadFromTheHours(string state) =>
        await RunAsync(async (source, ct) =>
        {
            await ExecAsync(source, InsertHourSql("2026-01-01 10:05:00"), ct);
            if (state == "changed")
            {
                await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoHourlyView, "2026-01-01", "2026-01-02"), ct);
            }

            await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoDailyView, "2025-12-29", state == "changed" ? "2026-01-02" : "2025-12-31"), ct);
            await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoDailyView, "2026-01-02", "2026-01-04"), ct);
            if (state == "changed")
            {
                await ExecAsync(source, InsertHourSql("2026-01-01 11:05:00"), ct);
            }

            await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoHourlyView, "2026-01-01", "2026-01-02"), ct);
            var start = new DateTime(2025, 12, 31, 12, 0, 0, DateTimeKind.Utc);
            const string Panel = "\"measure\":\"query_executions\",\"aggregate\":\"sum\",\"topN\":50,\"groupBy\":[\"query_hash\"],\"viz\":\"table\"";

            for (var refreshed = false; ; refreshed = true)
            {
                var answer = await SpecAsync(source, "\"source\":\"query_stats\"," + Panel, start, Anchor, ct);
                AssertClose(
                    await RawGroupsAsync(source, "query_hash", "sum(delta_execution_count)", start, Anchor, ct),
                    answer["rows"]!.AsArray().Select(r => ((string)r!["query_hash"]!, r["value"]!.GetValue<double>())));
                Assert.True(ReadsTheIoDaily(answer), (string)answer["sql"]!);
                var coverage = await TimescaleSupport.DetectRollupCoverageAsync(source, await TimescaleSupport.DetectRollupsAsync(source, ct), ct);
                Assert.Equal(
                    (new DateTime(2026, 1, refreshed ? 1 : 2), new DateTime(2026, 1, 4)),
                    coverage.IoWholeDays(TimescaleSupport.QueryStatsIntervalDailyView, start, HourlyEnd));
                if (refreshed)
                {
                    return;
                }

                await ExecAsync(source, RefreshSql(TimescaleSupport.QueryStatsIoDailyView, "2026-01-01", "2026-01-02"), ct);
            }
        }, refreshIoDaily: false);

    private static string InsertHourSql(string at) => $@"INSERT INTO collect.query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, sql_handle,
    execution_count, total_worker_time, total_elapsed_time, delta_execution_count, delta_worker_time, delta_elapsed_time, sample_interval_seconds)
VALUES (1, TIMESTAMP '{at}', 2, 'EdgeServer2', 'AppDb1', '0xHASH1', '0xHANDLE1', 1, 1, 1, 100000, 7, 9, 1200)";

    internal static string RefreshSql(string view, string from, string to) =>
        $"CALL refresh_continuous_aggregate('collect.{view}'::regclass, TIMESTAMP '{from}', TIMESTAMP '{to}')";

    internal static async Task ExecAsync(NpgsqlDataSource source, string sql, CancellationToken ct)
    {
        await using var command = source.CreateCommand(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>#13613: a series by day has one row per day either way. A series by hour needs the hours.</summary>
    [Theory]
    [InlineData("day", true)]
    [InlineData("hour", false)]
    public async Task ASeries_ReadsTheDailyOnlyWhenItsBucketIsADay(string bucket, bool daily) =>
        await RunAsync(async (source, ct) =>
        {
            var answer = await PanelJsonAsync(source, "\"aggregate\":\"sum\",\"timeBucket\":\"" + bucket + "\",\"viz\":\"line\"", FirstEvening, Anchor, ct);

            Assert.Equal(daily, ReadsTheIoDaily(answer));
            var raw = await RawGroupsAsync(source, $"date_trunc('{bucket}', collection_time)", "sum(delta_execution_count)", FirstEvening, Anchor, ct);
            Assert.Equal(raw.Select(r => r.Value).Order(), answer["rows"]!.AsArray().Select(r => r!["value"]!.GetValue<double>()).Order());
        });

    /// <summary>#13613: one whole day, or none, stays on the hours.</summary>
    [Theory]
    [InlineData(24)]
    [InlineData(48)]
    public async Task APanelWithFewerThanTwoWholeDays_DoesNotReadTheDaily(int hours) =>
        await RunAsync(async (source, ct) =>
        {
            var end = FirstEvening.AddHours(hours);
            var answer = await PanelAsync(source, "sum", FirstEvening, end, ct);

            Assert.Contains("_hourly", (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.False(ReadsTheIoDaily(answer), (string)answer["sql"]!);
            Assert.Equal(await RawAsync(source, "sum", FirstEvening, end, ct), Value(answer)!.Value, 6);
        });

    /// <summary>#13613: where the hours come from the frozen interval hourly below the io hourly's first hour, the daily answers from the first day the
    /// io hourly holds whole.</summary>
    [Theory]
    [InlineData("query_stats", "query_executions")]
    [InlineData("procedure_stats", "proc_executions")]
    public void AStitchedHourlyRoute_TakesDaysOnlyAboveTheFirstWholeDayOfTheIoHourly(string source, string measure)
    {
        var now = new DateTime(2026, 1, 20, 12, 0, 0, DateTimeKind.Utc);
        var coverage = StitchedCoverage(source, now);
        var (plan, error) = ComposeSpec.TryParsePanel(JsonNode.Parse(
            "{\"source\":\"" + source + "\",\"measure\":\"" + measure + "\",\"aggregate\":\"sum\",\"topN\":10,\"groupBy\":[\"database_name\"],\"viz\":\"table\"}")!.AsObject(), []);
        Assert.True(plan is not null, error);
        var start = now.AddDays(-7);
        var route = ComposeSourceRouter.Resolve(plan!, now, start, RollupAvailability.All, coverage);

        var legs = ComposeRollupEdges.For(source, route, start, now, now, RollupAvailability.All, coverage, dayGrain: true)!.Legs!;

        Assert.Equal(
            [(start, new DateTime(2026, 1, 16)), (new DateTime(2026, 1, 16), new DateTime(2026, 1, 19)), (new DateTime(2026, 1, 19), now.AddHours(-4)), (now.AddHours(-4), now)],
            legs.Select(l => (l.FromUtc, l.ToUtc)));
        Assert.Equal(TimeSpan.FromDays(1), Assert.Single(legs, l => l.FromClause?.Contains(source + "_io_daily", StringComparison.Ordinal) == true).Grain);
    }

    /// <summary>A store whose io hourly starts on 15 January at 06:00, with the frozen interval hourly below it.</summary>
    internal static RollupCoverage StitchedCoverage(string source, DateTime now, IReadOnlyList<(DateTime From, DateTime To)>? unsettled = null)
    {
        var old = now.AddDays(-30).Date;
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [source + "_hourly"] = old,
            [source + "_interval_hourly"] = old,
            [source + "_interval_daily"] = old,
            [source + "_io_hourly"] = new DateTime(2026, 1, 15, 6, 0, 0, DateTimeKind.Utc),
            [source + "_io_daily"] = new DateTime(2026, 1, 15, 0, 0, 0, DateTimeKind.Utc),
        };
        var ceilings = new Dictionary<string, DateTime>(StringComparer.Ordinal)
        {
            [source + "_hourly"] = now.AddHours(-4),
            [source + "_interval_hourly"] = now.AddDays(-2),
            [source + "_interval_daily"] = now.AddDays(-2).Date,
            [source + "_io_hourly"] = now.AddHours(-4),
            [source + "_io_daily"] = now.AddDays(-1).Date,
        };
        return new RollupCoverage(
            floors, new Dictionary<string, DateTime>(StringComparer.Ordinal) { [source] = now.AddDays(-4) }, RollupAvailability.All, ceilings)
        {
            IoDailyUnsettled = new Dictionary<string, IReadOnlyList<(DateTime From, DateTime To)>>(StringComparer.Ordinal) { [source + "_io_daily"] = unsettled ?? [] },
        };
    }

    /// <summary>Forty minutes into an hour raw still holds, and before the first whole day of the daily.</summary>
    internal static readonly DateTime FirstEvening = new(2026, 1, 1, 20, 40, 0, DateTimeKind.Utc);

    private static bool ReadsTheIoDaily(JsonObject answer) => ((string)answer["sql"]!).Contains(TimescaleSupport.QueryStatsIoDailyView, StringComparison.Ordinal);

    private static void AssertClose(IEnumerable<(string Group, double Value)> expected, IEnumerable<(string Group, double Value)> actual)
    {
        var left = expected.OrderBy(g => g.Group, StringComparer.Ordinal).ToList();
        var right = actual.OrderBy(g => g.Group, StringComparer.Ordinal).ToList();
        Assert.True(left.Count > 3, "the seed holds several groups");
        Assert.Equal(left.Select(g => g.Group), right.Select(g => g.Group));
        Assert.All(left.Zip(right), pair => Assert.Equal(pair.First.Value, pair.Second.Value, 9));
    }

    private static async Task<List<(string Group, double Value)>> RawGroupsAsync(
        NpgsqlDataSource source, string group, string value, DateTime start, DateTime end, CancellationToken ct)
    {
        var groups = new List<(string Group, double Value)>();
        await using var command = source.CreateCommand(
            $"SELECT CAST({group} AS text), CAST({value} AS double precision) FROM collect.query_stats WHERE collection_time >= $1 AND collection_time <= $2 GROUP BY 1");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            groups.Add((reader.GetString(0), reader.GetDouble(1)));
        }

        return groups;
    }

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

    internal static async Task<JsonObject> SpecAsync(NpgsqlDataSource source, string panel, DateTime start, DateTime end, CancellationToken ct)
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
    internal static async Task RunAsync(Func<NpgsqlDataSource, CancellationToken, Task> check, bool refreshIoDaily = true)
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

            foreach (var (view, end) in Hourlies.Select(v => (v, HourlyEnd)).Concat(Dailies.Where(v => refreshIoDaily || v != TimescaleSupport.QueryStatsIoDailyView).Select(v => (v, DailyEnd))))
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
