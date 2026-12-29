/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13096: a Query Store panel over a range older than raw. Server 1 holds one interval collected in two hours (10 executions, then 25 in
/// all) and server 2 the same, so the hourly rollup counts 35 for each and the interval table 25.</summary>
/* #1776 own-store: deliberately NOT [Collection("live-postgres")]. Each test works in its own ScratchPostgres database. */
public sealed class ComposeQueryStoreOldRangeLiveTests
{
    private const int Once = 25;
    private const int InBothHours = 35;

    /* 84 hours is past the raw route and still inside raw's retention. 120 hours is past both. */
    [Theory]
    [InlineData(84, "", "", 2 * Once)]
    [InlineData(120, "", "", 2 * Once)]
    [InlineData(120, "\"groupBy\":[\"module_name\"],\"topN\":10,", "", 2 * Once)]
    [InlineData(120, "\"groupBy\":[\"server\"],\"topN\":10,", "", 2 * Once)]
    [InlineData(120, "\"timeBucket\":\"day\",", "", 2 * Once)]
    [InlineData(120, "\"timeBucket\":\"minute\",", "\"server\":\"srv1\",", Once)]
    public async Task AnOldRange_CountsAnIntervalCollectedInTwoHoursOnce(int hoursAgo, string shape, string scope, int expected)
    {
        await RunAsync(hoursAgo, static (_, _) => Task.CompletedTask, async (source, collected, ct) =>
        {
            var answer = await PanelAsync(source, shape, scope, collected, collected.AddHours(6), ct);
            Assert.Equal(expected, Total(answer));
            Assert.DoesNotContain(ComposePanelRunner.QueryStoreHourStraddleText, Notice(answer), StringComparison.Ordinal);
        });
    }

    /// <summary>#14008: the rollup is the fallback of a short range that starts over three days back, so the size limit still sends it there.</summary>
    [Fact]
    public async Task AShortOldRangeOverTheSizeLimit_ReadsTheRollup()
    {
        await RunAsync(84, static (_, _) => Task.CompletedTask, async (source, collected, ct) =>
        {
            Assert.Equal(2 * Once, Total(await PanelAsync(source, "", "", collected, collected.AddHours(4), ct)));

            await using (var connection = await source.OpenConnectionAsync(ct))
            {
                await ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.query_store_top_daily_built (server_id, day, pass, built_at, source_rows)
SELECT s, DATE '{collected:yyyy-MM-dd}' + d, 2, now() AT TIME ZONE 'UTC', 60000000
FROM generate_series(1, 3) AS s CROSS JOIN generate_series(0, 1) AS d;
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status, rows_collected)
SELECT 14008000 + s, s, 'srv' || s, 'query_store', TIMESTAMP '{ComposeStampLiveSupport.At(collected.AddMinutes(50))}', 'SUCCESS', 60000000
FROM generate_series(1, 3) AS s", ct);
            }

            var answer = await PanelAsync(source, "", "", collected, collected.AddHours(4), ct);
            Assert.Equal(2 * InBothHours, Total(answer));
            Assert.Contains(ComposePanelRunner.QueryStoreHourStraddleText, Notice(answer), StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task ARangeThatStartsBeforeTheIntervalTable_ReadsTheRollup_AndSaysHowItCounts()
    {
        await RunAsync(120, static (_, _) => Task.CompletedTask, async (source, collected, ct) =>
        {
            var answer = await PanelAsync(source, "", "", collected.AddDays(-6), collected.AddHours(6), ct);
            Assert.Equal(2 * InBothHours, Total(answer));
            Assert.Contains(ComposePanelRunner.QueryStoreHourStraddleText, Notice(answer), StringComparison.Ordinal);
        });
    }

    [Theory]
    [InlineData("DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id = 2")]
    [InlineData("DELETE FROM collect.query_store_interval_wide_coverage WHERE server_id = 2; UPDATE collect.servers SET is_enabled = FALSE WHERE server_id = 2")]
    public async Task AServerTheIntervalTableCannotServe_KeepsItsRows(string breakServerTwo)
    {
        await RunAsync(120, (connection, ct) => ComposeStampLiveSupport.ExecAsync(connection,
            breakServerTwo + "; DELETE FROM collect.query_store_interval_wide WHERE server_id = 2", ct), async (source, collected, ct) =>
        {
            var answer = await PanelAsync(source, "\"groupBy\":[\"server\"],\"topN\":10,", "", collected, collected.AddHours(6), ct);
            var row = Assert.Single(answer["rows"]!.AsArray(), r => r!.AsObject().Any(p => p.Value?.ToString() == "srv2"));
            Assert.Equal(InBothHours, row!["value"]!.GetValue<double>());
            Assert.Contains(ComposePanelRunner.QueryStoreHourStraddleText, Notice(answer), StringComparison.Ordinal);
        });
    }

    /* #13114: 144 hours ago raw has no chunk at any hour of the day, so the claim alone sets where server 2's proven rows start. */
    [Fact]
    public async Task AServerWhoseProvenRowsStartInsideTheRange_KeepsItsOlderRows()
    {
        await RunAsync(144, static (_, _) => Task.CompletedTask, async (source, collected, ct) =>
        {
            var end = collected.AddHours(6);
            var provenFrom = collected.AddHours(3);
            await using (var connection = await source.OpenConnectionAsync(ct))
            {
                await ComposeStampLiveSupport.ExecAsync(connection, $@"
UPDATE collect.query_store_interval_wide_coverage SET filled_since = TIMESTAMP '{ComposeStampLiveSupport.At(provenFrom)}' WHERE server_id = 2;
DELETE FROM collect.query_store_interval_wide WHERE server_id = 2 AND query_id = 7", ct);

                /* The table can serve server 2, but only from inside the range. */
                var read = await QueryStoreIntervalWide.ResolveReadAsync(
                    connection, 2, collected, end, literalWindowEnd: null, TimeSpan.Zero, 30, logger: null, QueryStoreIntervalWide.LegacyRows.Allow, ct);
                Assert.True(read.UseTable);
                Assert.Equal(provenFrom, read.ReadStart);
            }

            var answer = await PanelAsync(source, "", "", collected, end, ct);
            Assert.Equal(2 * InBothHours, Total(answer));
            Assert.Contains(ComposePanelRunner.QueryStoreHourStraddleText, Notice(answer), StringComparison.Ordinal);
        });
    }

    /// <summary>#13438: raw still holds this range, and the interval was collected again after its end, so only raw has what it was at the end.</summary>
    [Fact]
    public async Task AFixedRangeRawStillHolds_CountsAnIntervalCollectedAgainAfterItsEnd() =>
        await RunAsync(76, (_, _) => Task.CompletedTask, async (source, collected, ct) =>
        {
            var answer = await PanelAsync(source, string.Empty, string.Empty, collected, collected.AddMinutes(60), ct);

            Assert.Equal(20, Total(answer));
        });

    /// <summary>#13438: the day-grain daily counts an interval collected on both sides of midnight on both days, and the panel says so.</summary>
    [Fact]
    public async Task ARangeTheDayGrainDailyAnswers_SaysHowItCountsAnIntervalOverMidnight() =>
        await RunAsync(150, async (connection, ct) =>
        {
            var midnight = DateTime.UtcNow.Date.AddDays(-95);
            await InsertAsync(connection, "query_store_stats", 1, midnight.AddMinutes(-10), midnight.AddMinutes(-20), 9, 10, ct);
            await InsertAsync(connection, "query_store_stats", 1, midnight.AddMinutes(5), midnight.AddMinutes(-20), 9, Once, ct);
            foreach (var view in new[]
            {
                TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView, TimescaleSupport.QueryStoreStatsCorrectedDailyView,
                TimescaleSupport.QueryStoreStatsIntervalDailyView, TimescaleSupport.QueryStoreStatsDayGrainDailyView,
            })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(midnight.AddDays(-3), DateTimeKind.Unspecified));
                refresh.Parameters.AddWithValue(DateTime.SpecifyKind(midnight.AddDays(3), DateTimeKind.Unspecified));
                await refresh.ExecuteNonQueryAsync(ct);
            }
        }, async (source, _, ct) =>
        {
            var midnight = DateTime.UtcNow.Date.AddDays(-95);
            var answer = await PanelAsync(source, string.Empty, string.Empty, midnight.AddDays(-1), midnight.AddDays(1), ct);

            Assert.Contains(TimescaleSupport.QueryStoreStatsDayGrainDailyView, (string)answer["sql"]!, StringComparison.Ordinal);
            Assert.Equal(InBothHours, Total(answer));
            Assert.Contains("midnight", Notice(answer), StringComparison.Ordinal);
        });

    private static double Total(JsonObject answer) => answer["rows"]!.AsArray().Sum(r => r!["value"]?.GetValue<double>() ?? 0);

    private static string Notice(JsonObject answer) => answer["notice"]?.GetValue<string>() ?? string.Empty;

    private static async Task<JsonObject> PanelAsync(NpgsqlDataSource source, string shape, string scope, DateTime start, DateTime end, CancellationToken ct)
    {
        var viz = shape.Contains("timeBucket", StringComparison.Ordinal) ? "line" : shape.Length == 0 ? "stat" : "table";
        var body = JsonNode.Parse(
            "{" + scope + "\"windowStart\":\"" + start.ToString("s") + "Z\",\"windowEnd\":\"" + end.ToString("s") + "Z\",\"panel\":{" + shape
            + "\"source\":\"query_store_stats\",\"measure\":\"qs_executions\",\"aggregate\":\"sum\",\"viz\":\"" + viz + "\"}}")!.AsObject();
        var outcome = await DarlingWebEndpoints.RunComposedPanelAsync(source, body, ct);
        Assert.True(outcome.Payload is not null, outcome.Error);
        return outcome.Payload!;
    }

    private static async Task RunAsync(int hoursAgo, Func<NpgsqlConnection, CancellationToken, Task> change, Func<NpgsqlDataSource, DateTime, CancellationToken, Task> check)
    {
        Assert.SkipWhen(string.IsNullOrEmpty(ComposeStampLiveSupport.BaseConnectionString), ComposeStampLiveSupport.SkipReason);
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, source, hourNow) = await ComposeStampLiveSupport.ArrangeAsync(ct, build: false, store: PreparedStore.Aggregates);
        var bodySucceeded = false;
        try
        {
            var collected = hourNow.AddHours(-hoursAgo);
            await ComposeStampLiveSupport.ExecAsync(connection,
                $"UPDATE collect.query_store_interval_wide_coverage SET filled_since = TIMESTAMP '{ComposeStampLiveSupport.At(hourNow.AddDays(-20))}'", ct);
            foreach (var server in new[] { 1, 2, 3 })
            {
                /* The table's floor, below every range here. */
                await ComposeStampLiveSupport.InsertRowAsync(connection, server, hourNow.AddDays(-20), 8_000_000 + server, ct);
            }

            foreach (var server in new[] { 1, 2 })
            {
                await InsertAsync(connection, "query_store_stats", server, hourNow.AddDays(-13), hourNow.AddDays(-13), 1, 1, ct);
                await InsertAsync(connection, "query_store_stats", server, collected.AddMinutes(50), collected.AddMinutes(40), 2, 10, ct);
                await InsertAsync(connection, "query_store_stats", server, collected.AddMinutes(65), collected.AddMinutes(40), 2, Once, ct);
                await InsertAsync(connection, "query_store_interval_wide", server, collected.AddMinutes(65), collected.AddMinutes(40), 2, Once, ct);
            }

            /* A recent row keeps one raw chunk, so raw has a floor and a range older than it takes the check for ranges below that floor. */
            await InsertAsync(connection, "query_store_stats", 3, hourNow.AddHours(-1), hourNow.AddHours(-1), 3, 1, ct);

            foreach (var view in new[] { TimescaleSupport.QueryStoreStatsIntervalHourlyView, TimescaleSupport.QueryStoreStatsCorrectedHourlyView })
            {
                await using var refresh = new NpgsqlCommand($"CALL refresh_continuous_aggregate('collect.{view}'::regclass, $1::timestamp, $2::timestamp)", connection);
                refresh.Parameters.AddWithValue(hourNow.AddDays(-14));
                refresh.Parameters.AddWithValue(hourNow.AddDays(1));
                await refresh.ExecuteNonQueryAsync(ct);
            }

            /* The purge raw has had by then. Below raw's floor the table answers only where the log shows regular collection around its oldest rows. */
            await ComposeStampLiveSupport.ExecAsync(connection, $@"
SELECT drop_chunks('collect.query_store_stats', older_than => TIMESTAMP '{ComposeStampLiveSupport.At(hourNow.AddDays(-4))}');
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, status)
SELECT row_number() OVER (), s, 'srv' || s, 'query_store', t, 'SUCCESS'
FROM generate_series(1, 3) AS s
CROSS JOIN generate_series(TIMESTAMP '{ComposeStampLiveSupport.At(hourNow.AddDays(-22))}', TIMESTAMP '{ComposeStampLiveSupport.At(hourNow.AddDays(-16))}', interval '5 minutes') AS t", ct);

            await change(connection, ct);
            await check(source, collected, ct);
            bodySucceeded = true;
        }
        finally
        {
            await ComposeStampLiveSupport.CleanupAsync(scratch, connection, source, bodySucceeded);
        }
    }

    private static Task InsertAsync(NpgsqlConnection connection, string table, int server, DateTime collectedAt, DateTime firstExecution, int interval, int executions, CancellationToken ct)
    {
        var raw = table == "query_store_stats";
        return ComposeStampLiveSupport.ExecAsync(connection, $@"
INSERT INTO collect.{table} ({(raw ? "collection_id, server_name, " : "")}collection_time, server_id, database_name, query_id, plan_id, execution_type_desc,
    first_execution_time, last_execution_time, module_name, query_hash, execution_count, avg_duration_us, avg_cpu_time_us, max_duration_us, max_cpu_time_us,
    replica_role, runtime_stats_interval_id, interval_start_time_utc)
VALUES ({(raw ? $"1, 'srv{server}', " : "")}TIMESTAMP '{ComposeStampLiveSupport.At(collectedAt)}', {server}, 'db1', 7, 70, 'Regular',
    TIMESTAMP '{ComposeStampLiveSupport.At(firstExecution)}', TIMESTAMP '{ComposeStampLiveSupport.At(collectedAt)}', 'mod1', 'hash1', {executions}, 500, 300, 900, 700,
    'PRIMARY', {interval}, date_trunc('hour', TIMESTAMP '{ComposeStampLiveSupport.At(firstExecution)}'))", ct);
    }
}
