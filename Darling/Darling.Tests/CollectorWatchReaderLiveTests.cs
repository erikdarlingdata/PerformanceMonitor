/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.WatchedRangeTests;
using Xunit;

namespace Darling.Tests;

/// <summary>#12948: the PostgreSQL read of the shared planted log, and the issue's three examples through the tools. #1776 own-store.</summary>
public sealed class CollectorWatchReaderLiveTests
{
    private const int ServerId = 129482;
    private const string ServerName = "WatchedSrv";

    /// <summary>#14611: an Azure SQL Database holds about an hour of CPU samples, so a two hour gap there lost some.</summary>
    [Fact]
    public async Task ACpuGapOfTwoHours_IsCaughtUp_ExceptOnAnAzureSqlDatabase()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the watched-range live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string cpu = "cpu_utilization";
        const int azure = ServerId + 1;
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEndNotAfterNow(), DateTimeKind.Utc);
        foreach (var (server, edition) in new[] { (ServerId, 3), (azure, 5) })
        {
            await using var seed = store.CreateCommand($"""
                INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date, sql_engine_edition)
                VALUES ({server}, 'Cpu{server}', 'Cpu{server}', TRUE, $1 - interval '10 days', $1 - interval '10 days', {edition});
                """);
            seed.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await seed.ExecuteNonQueryAsync(ct);

            await using var runs = store.CreateCommand($"""
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT {server} * 1000::bigint + m, {server}, 'Cpu{server}', '{cpu}', $1 - make_interval(mins => m), 10, 'SUCCESS', 0
                FROM generate_series(0, 360) AS m
                WHERE m <= 120 OR m >= 240
                """);
            runs.Parameters.AddWithValue(DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await runs.ExecuteNonQueryAsync(ct);
        }

        async Task<WatchKind> KindAsync(int server) =>
            (await CollectorWatchReader.ReadAsync(store, server, null, cpu, end.AddHours(-6), end, ct))!.Judge().Kind;

        Assert.Equal((WatchKind.AllClear, WatchKind.PartlyWatched), (await KindAsync(ServerId), await KindAsync(azure)));
    }

    [Fact]
    public async Task ThePlantedLog_IsJudged_AndTheTrendsClaimOnlyWhatWasWatched()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the watched-range live test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        var now = DateTime.UtcNow;
        var end = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        async Task ExecAsync(string sql, params object[] values)
        {
            await using var command = store.CreateCommand(sql);
            foreach (var value in values) command.Parameters.AddWithValue(value);
            await command.ExecuteNonQueryAsync(ct);
        }

        static DateTime Naive(DateTime t) => DateTime.SpecifyKind(t, DateTimeKind.Unspecified);
        var id = 0L;
        Task RunAsync(string collector, double hoursBefore, string status = "SUCCESS", string? note = null) => ExecAsync(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
VALUES ($1, $2, $3, $4, $5, 10, $6, NULLIF($7, ''), 0)", ++id, ServerId, ServerName, collector, Naive(end.AddHours(-hoursBefore)), status, note ?? "");

        await ExecAsync(@"
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, $3, $3)", ServerId, ServerName, Naive(end.AddDays(-10)));
        foreach (var run in WatchedRangePlantedLog.Runs)
        {
            await RunAsync(run.Collector, run.HoursBefore, run.Status, run.Note);
        }

        var read = new Dictionary<(string, int), WatchedRange?>();
        foreach (var hours in new[] { 4, 24 })
        {
            foreach (var collector in WatchedRangePlantedLog.Runs.Select(r => r.Collector).Append("memory_grant_stats").Distinct())
            {
                read[(collector, hours)] = await CollectorWatchReader.ReadAsync(store, ServerId, null, collector, end.AddHours(-hours), end, ct);
            }
        }

        WatchedRangePlantedLog.Check((collector, hours) => read[(collector, hours)], end);
        foreach (var (collector, from, to, kind) in WatchedRangePlantedLog.InsideAPause)
        {
            var (first, last) = (end.AddHours(-from), end.AddHours(-to));
            WatchedRangePlantedLog.CheckInsideAPause(collector, kind, await CollectorWatchReader.ReadAsync(store, ServerId, null, collector, first, last, ct));
            var batched = await CardWatchReader.JudgePairsAsync(store, [(ServerId, collector)], (_, _) => false, first, last, 30, cancellationToken: ct);
            Assert.Equal((collector, kind), (collector, batched[(ServerId, collector)].Kind));
        }

        /* One read for many pairs gives each pair the single judge's verdict, also for a server added inside the range, for runs that stored rows
           the table does not hold, and for a server nobody knows. */
        const int addedLate = ServerId + 1, unknown = ServerId + 2;
        await ExecAsync(@"
INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date)
VALUES ($1, 'AddedLate', 'AddedLate', TRUE, $2, $2)", addedLate, Naive(end.AddHours(-3)));
        await ExecAsync(@"
INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
SELECT 900000 + row_number() OVER (), $1, 'AddedLate', r.collector, $2 - make_interval(mins => m), 10, 'SUCCESS', r.stored
FROM (VALUES ('deadlocks', 0), ('query_stats', 5)) AS r (collector, stored), generate_series(0, 180, 5) AS m", addedLate, Naive(end));
        var pairs = read.Keys.Select(k => (ServerId, k.Item1)).Distinct()
            .Concat([(addedLate, "deadlocks"), (addedLate, "query_stats"), (addedLate, "procedure_stats"), (unknown, "deadlocks")]).ToList();
        var states = new HashSet<string>();
        foreach (var hours in new[] { 1, 4, 24 })
        {
            var many = await CardWatchReader.JudgePairsAsync(store, pairs, (_, _) => false, end.AddHours(-hours), end, 30, cancellationToken: ct);
            foreach (var (server, collector) in pairs)
            {
                var single = await CollectorWatchReader.JudgeAsync(store, server, null, collector, end.AddHours(-hours), end, cancellationToken: ct);
                var batched = many.GetValueOrDefault((server, collector)) ?? WatchVerdict.Unknown;
                Assert.Equal((server, collector, hours, single.State, single.Sentence, single.UnwatchedGaps), (server, collector, hours, batched.State, batched.Sentence, batched.UnwatchedGaps));
                states.Add(batched.State);
            }
        }

        Assert.Superset(new HashSet<string> { "all_clear", "partly_watched", "not_watched", "every_run_failed", "not_held", "unknown" }, states);

        async Task<string> AnswerAsync(Task<string> call, string state)
        {
            var reply = await call;
            var root = JsonDocument.Parse(reply).RootElement;
            Assert.Equal(state, root.GetProperty("hints").GetProperty("window_state").GetString());
            return root.GetProperty("message").GetString()!;
        }

        /* Watched to the end: the all-clear stays. */
        Assert.Contains("true negative", await AnswerAsync(DarlingMcpDataTools.GetCurrentWaitsTrend(store, ServerName, 20), "all_clear"), StringComparison.Ordinal);

        /* The deadlock runs stop two hours in. */
        await ExecAsync("DELETE FROM collect.collection_log WHERE collector_name = 'deadlocks'");
        foreach (var hour in new[] { 24, 23, 22 }) await RunAsync("deadlocks", hour);
        var stopped = await AnswerAsync(DarlingMcpBlockingTools.GetDeadlockTrend(store, ServerName, 24), "partly_watched");
        Assert.Contains(" was watched, and nothing was found in it.", stopped, StringComparison.Ordinal);
        Assert.DoesNotContain("genuine all-clear", stopped, StringComparison.Ordinal);

        /* The server was added three hours ago. */
        await ExecAsync("DELETE FROM collect.collection_log WHERE collector_name = 'waiting_tasks'");
        foreach (var hour in new[] { 3, 2, 1, 0 }) await RunAsync("waiting_tasks", hour);
        var added = await AnswerAsync(DarlingMcpDataTools.GetCurrentWaitsTrend(store, ServerName, 24), "partly_watched");
        Assert.DoesNotContain("true negative", added, StringComparison.Ordinal);
        Assert.Contains("Only ", added, StringComparison.Ordinal);

        /* Every run failed. */
        await ExecAsync("UPDATE collect.collection_log SET status = 'ERROR' WHERE collector_name = 'waiting_tasks'");
        Assert.DoesNotContain("genuine all-clear", await AnswerAsync(DarlingMcpDataTools.GetCurrentWaitsTrend(store, ServerName, 24), "every_run_failed"), StringComparison.Ordinal);

        /* #14517: the two blocking collectors are one feed, as new as the newer of them, beside the deadlocks. */
        await ExecAsync("DELETE FROM collect.collection_log");
        foreach (var (collector, hour) in new[] { ("dmv_blocking_snapshot", 0.75), ("blocked_process_report", 0.25), ("deadlocks", 0.5), ("wait_stats", 3) }) await RunAsync(collector, hour);
        Task<DateTime?> CompleteAsync(double? startHours, params string[] collectors) =>
            CollectorWatchReader.CompleteToAsync(store, ServerId, collectors, startHours is { } hours ? end.AddHours(-hours) : null, ct);
        Assert.Equal(end.AddHours(-0.25), await CompleteAsync(1, "dmv_blocking_snapshot", "blocked_process_report"));
        Assert.Equal(end.AddHours(-0.5), await CompleteAsync(1, "dmv_blocking_snapshot", "blocked_process_report", "deadlocks", "wait_stats", "never_ran"));
        Assert.Equal(end.AddHours(-3), await CompleteAsync(4, "blocked_process_report", "wait_stats"));
        Assert.Equal(end.AddHours(-0.25), await CompleteAsync(null, "blocked_process_report", "deadlocks"));
        Assert.Null(await CompleteAsync(1, "never_ran"));
    }
}
