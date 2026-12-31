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
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13018: a day of the daily summary says which part of it the blocking and deadlock collectors watched, in the tools and in the Viewer. #1776 own-store.</summary>
public sealed class DailySummaryWatchedLiveTests
{
    private const string Server = "DaysWatchedSrv";

    [Fact]
    public async Task ADayNobodyWatched_SaysSo_AndAWholeDayKeepsItsAnswer()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live daily summary watch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* The days are more than a day apart, so no run of one can catch up on another. */
        var today = DateTime.UtcNow.Date;
        var (whole, eightHours, minutes, nobody) = (today.AddDays(-15), today.AddDays(-12), today.AddDays(-9), today.AddDays(-6));
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedServerAsync(connection, Server, today.AddDays(-40), "wait_stats", null, 1, today, ["collection_log"], ct);
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, whole, whole.AddDays(1).AddMinutes(-1), ct);
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, eightHours.AddHours(8), eightHours.AddHours(16), ct);
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, minutes.AddHours(10), minutes.AddHours(10).AddMinutes(15), ct);
            await WindowFloorLiveHarness.SeedRunAsync(connection, Server, "wait_stats", "SUCCESS", nobody.AddHours(12), ct);
        }

        static string Iso(DateTime day) => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var range = WindowFloorLiveHarness.Parse(await DarlingMcpHealthTools.GetDailySummaryRange(store, Server, 30, cancellationToken: ct));
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var screen = await viewer.GetDailySummaryRangeAsync(ServerIdHelper.GetDeterministicHashCode(Server), today.AddDays(-29), today.AddDays(1), ct);

        foreach (var (day, state, band, part) in new[]
        {
            (whole, "collected", "Healthy", null),
            (eightHours, "partly_watched", "Healthy", "Blocking and deadlocks: Only "),
            (minutes, "partly_watched", "NoData", "Blocking and deadlocks: Only "),
            (nobody, "partly_watched", "NoData", "collector did not run in this range"),
        })
        {
            var one = WindowFloorLiveHarness.Parse(await DarlingMcpHealthTools.GetDailySummary(store, Server, Iso(day), cancellationToken: ct));
            var listed = range.GetProperty("days").EnumerateArray().Single(d => d.GetProperty("summary_date").GetString() == Iso(day));
            foreach (var answer in new[] { one, listed })
            {
                Assert.Equal(state, answer.GetProperty("data_state").GetString());
                Assert.Equal(band, answer.GetProperty("health_band").GetString());
                if (part is null)
                {
                    Assert.Equal(JsonValueKind.Null, answer.GetProperty("data_note").ValueKind);
                }
                else
                {
                    Assert.Contains(part, answer.GetProperty("data_note").GetString(), StringComparison.Ordinal);
                }
            }

            Assert.Equal(band == "Healthy" ? "No issues detected." : "Too little of this day was watched to call it healthy.",
                one.GetProperty("reasons").EnumerateArray().Single().GetString());

            var row = screen.Single(r => r.SummaryDate.Date == day);
            Assert.Equal(band, row.HealthBand.ToString());
            Assert.Equal(state, DailySummaryRetention.Label(row.DataState));
            if (part is null)
            {
                Assert.Null(row.Watch!.Sentence);
            }
            else
            {
                Assert.Contains(part, row.Watch!.Sentence, StringComparison.Ordinal);
                Assert.EndsWith(row.Watch.Sentence!, row.SignalsTooltip, StringComparison.Ordinal);
            }
        }

        Assert.Equal(4, range.GetProperty("collected_day_count").GetInt32());
        Assert.Equal(3, range.GetProperty("partly_watched_day_count").GetInt32());

        /* The day is still being watched, so its end is the reference and not midnight. A day after it is not asked. */
        var noon = eightHours.AddHours(12);
        var open = await CardWatchReader.JudgeDaysAsync(
            store, ServerIdHelper.GetDeterministicHashCode(Server), [whole, eightHours, minutes], noon, 30, cancellationToken: ct);
        Assert.Equal([whole, eightHours], open.Keys.Order());
        Assert.Equal(noon, open[eightHours].Deadlocks!.ToUtc);
        Assert.True(open[whole].IsWhole);

        /* Amazon RDS Web and Express run neither the deadlocks nor the blocked process report collector, which nobody can fix. */
        const string Rds = "DaysWatchedRdsSrv";
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedServerAsync(connection, Rds, today.AddDays(-40), "wait_stats", null, 1, today, [], ct);
            await WindowFloorLiveHarness.SeedWatchedAsync(connection, Rds, "dmv_blocking_snapshot", whole, whole.AddDays(1).AddMinutes(-1), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE servers SET sql_engine_edition = 2, is_aws_rds = true, is_aws_rds_web_or_express = true WHERE server_name = $1", Rds);
        }

        var gated = WindowFloorLiveHarness.Parse(await DarlingMcpHealthTools.GetDailySummary(store, Rds, Iso(whole), cancellationToken: ct));
        Assert.Equal("partly_watched", gated.GetProperty("data_state").GetString());
        Assert.Equal("Healthy", gated.GetProperty("health_band").GetString());
        Assert.EndsWith("Deadlocks: This server's engine does not run the deadlocks collector, so nothing was watched.",
            gated.GetProperty("data_note").GetString(), StringComparison.Ordinal);
        Assert.DoesNotContain("Blocking: ", gated.GetProperty("data_note").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#13486: 60 blocking events in the two hours that their own collector watched are 30 an hour, also when the other collector
    /// watched the whole day and saw nothing.</summary>
    [Fact]
    public async Task TheBlockingRate_DividesByTheHoursOfTheCollectorThatGaveTheCount()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live daily summary watch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        var today = DateTime.UtcNow.Date;
        var (byReports, bySnapshots) = (today.AddDays(-12), today.AddDays(-6));
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedServerAsync(connection, Server, today.AddDays(-40), "wait_stats", null, 1, today, [], ct);
            foreach (var (day, counted, quiet, table, idColumn) in new[]
            {
                (byReports, "blocked_process_report", "dmv_blocking_snapshot", "blocked_process_reports", "blocked_report_id"),
                (bySnapshots, "dmv_blocking_snapshot", "blocked_process_report", "dmv_blocking_snapshots", "collection_id"),
            })
            {
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, Server, counted, day.AddHours(9), day.AddHours(11), ct);
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, Server, quiet, day, day.AddDays(1).AddMinutes(-1), ct);
                await WindowFloorLiveHarness.SeedWatchedAsync(connection, Server, "deadlocks", day, day.AddDays(1).AddMinutes(-1), ct);
                await DarlingMcpTestData.ExecAsync(connection, ct, $@"
INSERT INTO {table} ({idColumn}, collection_time, event_time, server_id, server_name, database_name, wait_time_ms, blocked_spid, blocking_spid, blocking_status)
SELECT n, $1::timestamp + n * interval '1 minute', $1::timestamp + n * interval '1 minute', $2, $3, 'db', 1000, 100 + n, 51, 'suspended'
FROM generate_series(1, 60) AS n",
                    DarlingMcpTestData.Naive(day.AddHours(9).AddMinutes(10)), ServerIdHelper.GetDeterministicHashCode(Server), Server);
            }

            /* The session restarted in the pause, so the later run read none of it back. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "UPDATE collection_log SET error_message = 'xe_session_restarted=1' WHERE collector_name = 'blocked_process_report' AND collection_time = $1",
                DarlingMcpTestData.Naive(bySnapshots));
        }

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        foreach (var day in new[] { byReports, bySnapshots })
        {
            var tool = WindowFloorLiveHarness.Parse(await DarlingMcpHealthTools.GetDailySummary(
                store, Server, day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture), cancellationToken: ct));
            Assert.Equal("Critical", tool.GetProperty("health_band").GetString());

            var row = (await viewer.GetDailySummaryAsync(ServerIdHelper.GetDeterministicHashCode(Server), day, ct))!;
            Assert.Equal(60, row.BlockingEvents);
            Assert.Equal(DailyHealthBand.Critical, row.HealthBand);
            Assert.Equal(TimeSpan.FromHours(2), row.ToSignals().BlockingWatched);
            Assert.Null(row.Watch!.Sentence);
        }
    }
}
