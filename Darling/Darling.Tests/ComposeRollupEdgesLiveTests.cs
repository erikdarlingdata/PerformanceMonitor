/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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

    private static double? Value(JsonObject answer) => answer["rows"]!.AsArray().SingleOrDefault()?["value"]?.GetValue<double>();

    private static async Task<JsonObject> PanelAsync(NpgsqlDataSource source, string aggregate, DateTime start, DateTime end, CancellationToken ct)
    {
        var body = JsonNode.Parse(
            "{\"windowStart\":\"" + start.ToString("s") + "Z\",\"windowEnd\":\"" + end.ToString("s") + "Z\",\"panel\":{"
            + "\"source\":\"query_stats\",\"measure\":\"query_executions\",\"aggregate\":\"" + aggregate + "\",\"viz\":\"stat\"}}")!.AsObject();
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

    /// <summary>Three rows an hour for six days, three on an old day, and the largest value in an hour no rollup holds.</summary>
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
) AS s", rig.Connection))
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
