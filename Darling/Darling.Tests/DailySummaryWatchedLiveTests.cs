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
using System.Threading;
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

    /// <summary>#14294: the read of the watched ranges is waiting for the store while the read of the days is, in the Viewer and in the tools.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TheWatchedRanges_AreReadBesideTheDays(bool inViewer)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live daily summary watch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var id = ServerIdHelper.GetDeterministicHashCode(Server);
        var today = DateTime.UtcNow.Date;

        await using var holder = await store.OpenConnectionAsync(ct);
        await using var locks = await holder.BeginTransactionAsync(ct);
        await DarlingMcpTestData.ExecAsync(holder, ct, $"LOCK TABLE {DaysTable}, {WatchTable} IN ACCESS EXCLUSIVE MODE");
        Task read = inViewer
            ? viewer.GetDailySummaryRangeAsync(id, today.AddDays(-3), today.AddDays(1), ct)
            : DarlingHealthReader.GetDailySummaryRangeAsync(store, id, today.AddDays(-3), today.AddDays(1), cancellationToken: ct);
        var both = await WaitsForAsync(store, [DaysTable, WatchTable], ct);
        await locks.RollbackAsync(ct);
        await read;

        Assert.True(both, "The watched ranges were not asked for while the days were being read.");
    }

    /// <summary>#14294: the error of the days' read comes out, and the read of the watched ranges has ended by then.</summary>
    [Fact]
    public async Task AFailedReadOfTheDays_EndsTheReadOfTheWatchedRanges()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live daily summary watch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var id = ServerIdHelper.GetDeterministicHashCode(Server);
        var today = DateTime.UtcNow.Date;

        await using var holder = await store.OpenConnectionAsync(ct);
        await using var locks = await holder.BeginTransactionAsync(ct);
        await DarlingMcpTestData.ExecAsync(holder, ct, $"LOCK TABLE {DaysTable}, {WatchTable} IN ACCESS EXCLUSIVE MODE");
        var read = viewer.GetDailySummaryRangeAsync(id, today, today.AddDays(1), ct);
        Assert.True(await WaitsForAsync(store, [DaysTable, WatchTable], ct), "The two reads were not waiting for the store together.");
        await using (var end = store.CreateCommand($"SELECT pg_terminate_backend(l.pid) FROM pg_locks AS l WHERE {Waiting}"))
        {
            end.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [DaysTable] });
            await end.ExecuteNonQueryAsync(ct);
        }

        var error = await Assert.ThrowsAsync<PostgresException>(() => read);
        Assert.Equal(PostgresErrorCodes.AdminShutdown, error.SqlState);
        Assert.Equal(0, await WaitingAsync(store, [WatchTable], ct));
    }

    /// <summary>#14294: the days are asked about before their rows are known, so a purged day and a day without a row stay without an answer, and
    /// a day's answer is the one it gets when it is asked alone.</summary>
    [Fact]
    public async Task OnlyAReturnedDayInsideTheRetention_HasAWatch_AndItIsItsOwn()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live daily summary watch test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        var id = ServerIdHelper.GetDeterministicHashCode(Server);
        var today = DateTime.UtcNow.Date;
        var horizon = await viewer.ReadRetentionHorizonAsync(ct);
        var (purged, half) = (horizon.AddDays(-3), today.AddDays(-5));
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await WindowFloorLiveHarness.SeedServerAsync(connection, Server, purged.AddDays(-10), "wait_stats", null, 1, today, ["collection_log"], ct);
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, purged, purged.AddDays(1).AddMinutes(-1), ct);
            /* The hours before the first run stay unwatched: a later run catches up only on the ones after the last. */
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, half.AddHours(8), half.AddHours(16), ct);
            await WindowFloorLiveHarness.SeedDaysWatchedAsync(connection, Server, today, DateTime.UtcNow, ct);
        }

        var alone = (await CardWatchReader.JudgeDaysAsync(store, id, [half], DateTime.UtcNow, 30, cancellationToken: ct))[half];
        var tools = (await DarlingHealthReader.GetDailySummaryRangeAsync(store, id, purged.AddDays(-1), today.AddDays(1), cancellationToken: ct)).Rows
            .Select(r => (Day: r.SummaryDate.Date, r.DataState, r.Watch)).ToList();
        var screen = (await viewer.GetDailySummaryRangeAsync(id, purged.AddDays(-1), today.AddDays(1), ct))
            .Select(r => (Day: r.SummaryDate.Date, r.DataState, r.Watch)).ToList();
        foreach (var rows in new[] { tools, screen })
        {
            Assert.Equal([purged, half, today], rows.Select(r => r.Day).Order());
            Assert.All(rows, r => Assert.Equal(r.Day != purged, r.Watch is not null));
            Assert.Equal(DailySummaryDataState.Purged, rows.Single(r => r.Day == purged).DataState);
            var row = rows.Single(r => r.Day == half);
            Assert.Equal(DailySummaryDataState.PartlyWatched, row.DataState);
            Assert.Equal((alone.Deadlocks!.FromUtc, alone.Deadlocks.ToUtc), (row.Watch!.Deadlocks!.FromUtc, row.Watch.Deadlocks.ToUtc));
        }

        Assert.Equal(alone.Sentence, tools.Single(r => r.Day == half).Watch!.Sentence);
    }

    /// <summary>A table that only the read of the days opens, and one that only the read of the watched ranges opens.</summary>
    private const string DaysTable = "collect.blocked_process_reports", WatchTable = "config.config_collector_run_times";

    /// <summary>The statements that wait to open one of the tables in $1. A database cloned from the same template has the same table numbers.</summary>
    private const string Waiting =
        "NOT l.granted AND l.database = (SELECT d.oid FROM pg_database AS d WHERE d.datname = current_database()) "
        + "AND l.relation IN (SELECT to_regclass(t)::oid FROM unnest($1::text[]) AS t)";

    private static async Task<bool> WaitsForAsync(NpgsqlDataSource store, string[] tables, CancellationToken ct)
    {
        for (var tries = 0; tries < 200; tries++, await Task.Delay(50, ct))
        {
            if (await WaitingAsync(store, tables, ct) == tables.Length)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>How many of the tables a statement is waiting to open.</summary>
    private static async Task<long> WaitingAsync(NpgsqlDataSource store, string[] tables, CancellationToken ct)
    {
        await using var command = store.CreateCommand($"SELECT count(DISTINCT l.relation) FROM pg_locks AS l WHERE {Waiting}");
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = tables });
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }
}
