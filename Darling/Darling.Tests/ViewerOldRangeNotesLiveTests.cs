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
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13313: what the Viewer says about a range older than part of the history.</summary>
/* #1776 own-store: each test mints its own scratch database through ScratchPostgres. */
[Collection("application-theme")]
public sealed class ViewerOldRangeNotesLiveTests
{
    private const int Server = 9401;
    private const int Other = 9402;

    /* The hourly rollups are continuous aggregates. A plain table of the same name is enough for a read of the oldest bucket. */
    private const string HourlyTables = """
        CREATE TABLE collect.query_stats_hourly (server_id int NOT NULL, bucket timestamp NOT NULL);
        CREATE TABLE collect.procedure_stats_io_hourly (server_id int NOT NULL, bucket timestamp NOT NULL);
        """;

    private static async Task<(ScratchPostgres Scratch, NpgsqlConnection Connection, DateTime Now)> OpenAsync(CancellationToken ct)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to run the live old-range notes.");
        var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        var now = LiveClock.NowNotAfterReal();
        return (scratch, connection, new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc));
    }

    private static async Task RunAsync(NpgsqlConnection connection, string sql, CancellationToken ct, params DateTime[] times)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        foreach (var time in times)
        {
            command.Parameters.AddWithValue(DateTime.SpecifyKind(time, DateTimeKind.Unspecified));
        }

        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>A baseline whose rows are gone gets the time of the first row stored after it, raw or hourly, and never another server's.</summary>
    [Theory]
    [InlineData("query_stats", "query_stats", "query stats", "query_stats_hourly")]
    [InlineData("procedure_stats", "procedure_stats", "procedure stats", "procedure_stats_io_hourly")]
    [InlineData("query_store", "query_store_stats", "Query Store", null)]
    public async Task ABaselineThatIsGone_IsJudgedWithTheFirstStoredRow(string collector, string table, string spoken, string? hourly)
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, now) = await OpenAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        var baseline = (From: now.AddDays(-10), To: now.AddDays(-9));
        await RunAsync(connection, $"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            SELECT id, 's' || id, 's' || id, TRUE, 16, $1, $1 FROM unnest(ARRAY[{Server}, {Other}]) AS id
            """, ct, now.AddYears(-3));
        await RunAsync(connection, $"""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT row_number() OVER (), {Server}, 's{Server}', '{collector}', t, 10, 'SUCCESS', 5 FROM generate_series($1, $2, INTERVAL '15 minutes') AS t
            """, ct, baseline.From, baseline.To);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        Task<(WatchVerdict Verdict, DateTime? DataStart)> JudgeAsync((DateTime From, DateTime To) range) =>
            viewer.JudgeEmptyBaselineAsync(Server, collector, range.From, range.To, collector switch
            {
                "query_stats" => viewer.GetQueryStatsWindowFloorAsync(Server, range.From, range.To, ct),
                "procedure_stats" => viewer.GetProcedureStatsWindowFloorAsync(Server, range.From, range.To, ct),
                _ => viewer.GetQueryStoreWindowFloorAsync(Server, range.From, range.To, ct),
            }, ct);
        Task RowAsync(int server, DateTime at) => RunAsync(connection,
            $"INSERT INTO collect.{table} (collection_id, collection_time, server_id, server_name, database_name) VALUES (1, $1, {server}, 's', 'db')", ct, at);

        await RowAsync(Other, now.AddDays(-7));
        var (verdict, start) = await JudgeAsync(baseline);
        Assert.Equal((WatchKind.NotHeld, null), (verdict.Kind, start));
        var sentence = verdict.Sentence;

        /* Runs that stored nothing at the end of the baseline do not make its lost rows stored ones, with no row stored and with a newer one. */
        Task LastRunsStoredAsync(int rows) => RunAsync(connection,
            $"UPDATE collect.collection_log SET rows_collected = {rows} WHERE collection_time > $1", ct, baseline.To.AddHours(-1));
        await LastRunsStoredAsync(0);
        (verdict, start) = await JudgeAsync(baseline);
        Assert.Equal((WatchKind.NotHeld, null), (verdict.Kind, start));

        await RowAsync(Server, now.AddDays(-2));
        (verdict, start) = await JudgeAsync(baseline);
        Assert.Equal((WatchKind.NotHeld, now.AddDays(-2)), (verdict.Kind, start));

        await LastRunsStoredAsync(5);
        Assert.Equal(now.AddDays(-2), (await JudgeAsync(baseline)).DataStart);

        /* The run log is kept for a shorter time than this. */
        var ancient = (From: now.AddDays(-800), To: now.AddDays(-799));
        (verdict, start) = await JudgeAsync(ancient);
        Assert.Equal((WatchKind.NotHeld, now.AddDays(-2)), (verdict.Kind, start));

        if (hourly is not null)
        {
            await RunAsync(connection, HourlyTables, ct);
            await RunAsync(connection, $"INSERT INTO collect.{hourly} (server_id, bucket) VALUES ({Other}, $1), ({Server}, $2)", ct, now.AddDays(-7), now.AddDays(-5));
            Assert.Equal(now.AddDays(-5), (await JudgeAsync(baseline)).DataStart);
        }
        else
        {
            /* The interval table serves this range. Without a row of this server in it, the raw row stays the first one. */
            var recent = (From: now.AddDays(-6), To: now.AddDays(-5));
            await RunAsync(connection, $"""
                INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                SELECT 100000 + row_number() OVER (), {Server}, 's{Server}', '{collector}', t, 10, 'SUCCESS', 5 FROM generate_series($1, $2, INTERVAL '15 minutes') AS t
                """, ct, recent.From, recent.To);
            await RunAsync(connection, $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({Server}, $1, $2)",
                ct, now.AddDays(-20), now);
            Task IntervalAsync(int server, DateTime at, DateTime firstExecution) => RunAsync(connection, $"""
                INSERT INTO collect.query_store_interval_wide (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc,
                    first_execution_time, last_execution_time, query_hash, execution_count, runtime_stats_interval_id)
                VALUES ($1, {server}, 'db', 1, 1, 'Regular', $2, $1, 'h', 1, 1)
                """, ct, at, firstExecution);
            await IntervalAsync(Other, now.AddDays(-4.5), now.AddDays(-4.5).AddMinutes(-10));
            Assert.Equal(now.AddDays(-2), (await JudgeAsync(recent)).DataStart);

            /* The first row after the range is the one collected first, not the one of the query that ran first. */
            await IntervalAsync(Server, now.AddDays(-9), now.AddDays(-9).AddMinutes(-10));
            await IntervalAsync(Server, now.AddDays(-4).AddMinutes(30), now.AddDays(-4).AddMinutes(-10));
            await IntervalAsync(Server, now.AddDays(-4), now.AddDays(-4).AddMinutes(-5));
            Assert.Equal(now.AddDays(-4), (await JudgeAsync(recent)).DataStart);
        }

        await RunAsync(connection, "UPDATE collect.servers SET created_date = $1", ct, now.AddDays(-20));
        (verdict, start) = await JudgeAsync(ancient);
        Assert.Equal((WatchKind.NotWatched, null), (verdict.Kind, start));

        /* Without the read of the oldest row nothing is claimed about a start inside the baseline. */
        await RunAsync(connection, $"ALTER TABLE collect.{table} RENAME TO unreadable_rows", ct);
        (verdict, start) = await viewer.JudgeEmptyBaselineAsync(
            Server, collector, baseline.From, baseline.To, Task.FromResult<DateTime?>(baseline.To.AddHours(-1)), ct);
        Assert.Equal((WatchVerdict.Unknown.Kind, null), (verdict.Kind, start));

        Assert.Contains($"The {spoken} collector", sentence, StringComparison.Ordinal);
    }

    /// <summary>
    /// #13344: the oldest day holds many rows collected before the first readable one. The start is right and few rows are read for it. A
    /// baseline with a readable row that the short lookups miss is not called gone.
    /// </summary>
    [Fact]
    public async Task TheStartOfTheIntervalTable_IsRight_AndReadsFewRowsOfAFullDay()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, now) = await OpenAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        var readStart = now.AddDays(-7).AddMinutes(10);
        var floor = readStart - QueryStoreIntervalWide.PurgeEdgeMargin;
        await RunAsync(connection, $"""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
            VALUES ({Server}, 's', 's', TRUE, 16, $1, $1)
            """, ct, now.AddYears(-3));
        await RunAsync(connection, $"""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT row_number() OVER (), {Server}, 's', 'query_store', t, 10, 'SUCCESS', 5 FROM generate_series($1, $2, INTERVAL '15 minutes') AS t
            """, ct, now.AddDays(-11), now);
        await RunAsync(connection, $"INSERT INTO collect.query_store_interval_wide_coverage (server_id, filled_since, applied_through) VALUES ({Server}, $1, $2)",
            ct, now.AddDays(-20), now);
        /* The table answers a range older than its own rows only where raw is a hypertable whose oldest chunk is newer than them. */
        Assert.SkipWhen(!scratch.TimescaleEnabled, "The store has no TimescaleDB, so raw has no oldest chunk to compare with.");
        await RunAsync(connection, "SELECT create_hypertable('collect.query_store_stats', by_range('collection_time', INTERVAL '1 day'), if_not_exists => TRUE)", ct);
        await RunAsync(connection, $"INSERT INTO collect.query_store_stats (collection_id, collection_time, server_id, server_name, database_name) VALUES (1, $1, {Other}, 's', 'db')",
            ct, now.AddDays(-2));
        await RunAsync(connection, "CREATE INDEX IF NOT EXISTS wide_server_first_exec_test ON collect.query_store_interval_wide (server_id, first_execution_time)", ct);
        /* Hourly intervals with a row every five seconds, each collected for the last time twelve minutes after its interval ended. The first
           readable ones are of the interval that ended ten minutes before the start of the read. */
        Task RowsAsync(DateTime from, DateTime to) => RunAsync(connection, $"""
            INSERT INTO collect.query_store_interval_wide (collection_time, server_id, database_name, query_id, plan_id, execution_type_desc,
                first_execution_time, last_execution_time, query_hash, execution_count, runtime_stats_interval_id, interval_start_time_utc, interval_end_time_utc)
            SELECT date_trunc('hour', t) + INTERVAL '72 minutes', {Server}, 'db', 1, 1, 'Regular', t, t, 'h', 1, 1,
                date_trunc('hour', t), date_trunc('hour', t) + INTERVAL '1 hour'
            FROM generate_series($1, $2 - INTERVAL '5 seconds', INTERVAL '5 seconds') AS t
            """, ct, from, to);
        await RowsAsync(floor, readStart.AddHours(4));
        await RunAsync(connection, "ANALYZE collect.query_store_interval_wide", ct);

        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        async Task<(WatchKind Kind, DateTime? Start)> JudgeAsync(DateTime from, DateTime to, DateTime? dataStart = null)
        {
            var (verdict, start) = await viewer.JudgeEmptyBaselineAsync(Server, "query_store", from, to, Task.FromResult(dataStart), ct);
            return (verdict.Kind, start);
        }

        Assert.Equal((WatchKind.NotHeld, readStart.AddMinutes(2)), await JudgeAsync(now.AddDays(-10), now.AddDays(-9)));

        var plan = new List<string>();
        await using (var explain = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) " + QueryStoreIntervalWide.OldestRowFromSql, connection))
        {
            explain.Parameters.AddWithValue(Server);
            explain.Parameters.AddWithValue(DateTime.SpecifyKind(readStart, DateTimeKind.Unspecified));
            await using var reader = await explain.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                plan.Add(reader.GetString(0));
            }
        }

        var text = string.Join('\n', plan);
        var removed = Regex.Matches(text, @"Rows Removed by Filter: (\d+)").Sum(m => int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture));
        var blocks = Regex.Matches(plan.First(line => line.Contains("Buffers:", StringComparison.Ordinal)), @"(?:hit|read)=(\d+)")
            .Sum(m => int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture));
        Assert.True(removed < 200 && blocks < 400, $"{removed} rows removed, {blocks} blocks\n{text}");

        /* Collection stopped before the start of the read, but for one older query that was collected in the baseline. */
        await RunAsync(connection, $"DELETE FROM collect.query_store_interval_wide WHERE server_id = {Server} AND first_execution_time > $1", ct, readStart.AddHours(-2));
        await RunAsync(connection, $"""
            UPDATE collect.query_store_interval_wide SET collection_time = $1
            WHERE server_id = {Server} AND first_execution_time =
                (SELECT MAX(w.first_execution_time) FROM collect.query_store_interval_wide AS w WHERE w.server_id = {Server} AND w.first_execution_time < $2)
            """, ct, readStart.AddMinutes(20), readStart.AddHours(-3));
        var (kind, _) = await JudgeAsync(readStart.AddHours(-12), readStart.AddHours(12), readStart);
        Assert.NotEqual(WatchKind.NotHeld, kind);
    }

    /// <summary>The picker names the hourly history where it starts before raw wait_stats. The charts' own start stays with raw.</summary>
    [Fact]
    public async Task ThePickersStart_IsTheOlderOfRawAndHourly()
    {
        var ct = TestContext.Current.CancellationToken;
        var (scratch, connection, now) = await OpenAsync(ct);
        await using var ownedScratch = scratch;
        await using var ownedConnection = connection;
        await using var viewer = new ViewerDataService(scratch.ConnectionString);
        async Task<(DateTime? Charts, DateTime? Picker)> StartsAsync()
        {
            var charts = await viewer.GetServerDataStartAsync(Server, isPostgres: false, ct);
            return (charts, await viewer.GetPickerDataStartAsync(Server, isPostgres: false, charts, ct));
        }

        Assert.Equal((null, null), await StartsAsync());
        var raw = now.AddDays(-30).AddMinutes(41);
        await RunAsync(connection,
            $"INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms) VALUES (1, $1, {Server}, 's', 'W', 1)", ct, raw);
        Assert.Equal((raw, raw), await StartsAsync());

        await RunAsync(connection, HourlyTables, ct);
        await RunAsync(connection, $"INSERT INTO collect.query_stats_hourly (server_id, bucket) VALUES ({Other}, $1), ({Server}, $2)", ct, now.AddDays(-80), now.AddDays(-5));
        Assert.Equal((raw, raw), await StartsAsync());

        /* The bucket of the hour the server was added in starts before its first row, and is no older history. The hour before is. */
        var bucket = $"INSERT INTO collect.procedure_stats_io_hourly (server_id, bucket) VALUES ({Server}, $1)";
        await RunAsync(connection, bucket, ct, raw.AddMinutes(-41));
        Assert.Equal((raw, raw), await StartsAsync());
        await RunAsync(connection, bucket, ct, raw.AddMinutes(-101));
        Assert.Equal((raw, raw.AddMinutes(-101)), await StartsAsync());

        await RunAsync(connection, bucket, ct, now.AddDays(-60));
        Assert.Equal((raw, now.AddDays(-60)), await StartsAsync());

        await RunAsync(connection, "DELETE FROM collect.wait_stats", ct);
        Assert.Equal((null, now.AddDays(-60)), await StartsAsync());
    }

    /// <summary>#14292: the charts have their start while the picker's read still waits. The picker then names the older hourly row. A read
    /// that is out when the tab closes ends with it.</summary>
    [Fact]
    public Task TheChartsStart_DoesNotWaitForThePickersStart()
    {
        NpgsqlConnection? store = null;
        return ViewerWatchedRangeEmptyLiveTests.RunTabAsync(24, async (connection, start, end) =>
        {
            store = connection;
            await RunAsync(connection, HourlyTables, TestContext.Current.CancellationToken);
            await SeedStartsAsync(connection, end);
        }, 0, async (tab, start, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var picker = (TimeRangePicker)tab.FindName("RangePicker");
            var lanes = (CorrelatedTimelineLanesControl)tab.FindName("OverviewLanes");
            const string lockHourly = "LOCK TABLE collect.query_stats_hourly IN ACCESS EXCLUSIVE MODE";
            await using (var hold = await store!.BeginTransactionAsync(ct))
            {
                await RunAsync(store, lockHourly, ct);
                await tab.RefreshServerDataStartAsync().WaitAsync(TimeSpan.FromSeconds(8), ct);
                Assert.Equal(end.AddDays(-30), tab.ServerDataStartUtc);
                Assert.Equal(end.AddDays(-30), lanes.ServerDataStartUtc);
                Assert.False(tab.PickerDataStartRead.IsCompleted);
                Assert.Null(picker.DataStartUtc);
                await hold.RollbackAsync(ct);
            }

            await tab.PickerDataStartRead;
            Assert.Equal(end.AddDays(-60), picker.DataStartUtc);
            Assert.Equal(end.AddDays(-30), tab.ServerDataStartUtc);

            ExpireDataStart(tab);
            await using var closing = await store!.BeginTransactionAsync(ct);
            await RunAsync(store, lockHourly, ct);
            await tab.RefreshServerDataStartAsync().WaitAsync(TimeSpan.FromSeconds(8), ct);
            Assert.False(tab.PickerDataStartRead.IsCompleted);
            tab.Dispose();
            await tab.PickerDataStartRead.WaitAsync(TimeSpan.FromSeconds(8), ct);
        });
    }

    /// <summary>#14292: a picker read that ends after a newer refresh, or after the tab closed, writes nothing.</summary>
    [Fact]
    public Task ALatePickerStart_DoesNotReplaceANewerOne() =>
        ViewerWatchedRangeEmptyLiveTests.RunTabAsync(24, (connection, _, end) => SeedStartsAsync(connection, end, hourly: false), 0, async (tab, _, end) =>
        {
            var ct = TestContext.Current.CancellationToken;
            var picker = (TimeRangePicker)tab.FindName("RangePicker");
            var late = new TaskCompletionSource<DateTime?>();
            tab.PickerDataStartReadOverride = _ => late.Task;
            await tab.RefreshServerDataStartAsync().WaitAsync(TimeSpan.FromSeconds(8), ct);
            var lateRead = tab.PickerDataStartRead;

            tab.PickerDataStartReadOverride = _ => Task.FromResult<DateTime?>(end.AddDays(-50));
            ExpireDataStart(tab);
            await tab.RefreshServerDataStartAsync();
            await tab.PickerDataStartRead;
            Assert.Equal(end.AddDays(-50), picker.DataStartUtc);

            late.SetResult(end.AddDays(-70));
            await lateRead;
            Assert.Equal(end.AddDays(-50), picker.DataStartUtc);

            var closing = new TaskCompletionSource<DateTime?>();
            tab.PickerDataStartReadOverride = _ => closing.Task;
            ExpireDataStart(tab);
            await tab.RefreshServerDataStartAsync();
            tab.Dispose();
            closing.SetResult(end.AddDays(-80));
            await tab.PickerDataStartRead;
            Assert.Equal(end.AddDays(-50), picker.DataStartUtc);
        });

    /// <summary>#14292: a failed picker read leaves the note out and the charts' start alone, and is not read again before its turn.</summary>
    [Fact]
    public Task AFailedPickerRead_LeavesTheChartsStart_AndWaitsItsTurn() =>
        ViewerWatchedRangeEmptyLiveTests.RunTabAsync(24, (connection, _, end) => SeedStartsAsync(connection, end, hourly: false), 0, async (tab, _, end) =>
        {
            var picker = (TimeRangePicker)tab.FindName("RangePicker");
            var reads = 0;
            tab.PickerDataStartReadOverride = _ => { reads++; return Task.FromResult<DateTime?>(end.AddDays(-50)); };
            await tab.RefreshServerDataStartAsync();
            await tab.PickerDataStartRead;
            Assert.Equal((1, end.AddDays(-50)), (reads, picker.DataStartUtc));

            tab.PickerDataStartReadOverride = _ => { reads++; return Task.FromException<DateTime?>(new TimeoutException()); };
            ExpireDataStart(tab);
            await tab.RefreshServerDataStartAsync();
            await tab.PickerDataStartRead;
            await tab.RefreshServerDataStartAsync();
            Assert.Equal((2, (DateTime?)null), (reads, picker.DataStartUtc));
            Assert.Equal(end.AddDays(-30), tab.ServerDataStartUtc);
        });

    /// <summary>Raw waits from 30 days before <paramref name="end"/>, and an hourly row 60 days before it.</summary>
    private static async Task SeedStartsAsync(NpgsqlConnection connection, DateTime end, bool hourly = true)
    {
        var ct = TestContext.Current.CancellationToken;
        await RunAsync(connection, """
            INSERT INTO collect.wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_wait_time_ms)
            SELECT 1, $1, server_id, 's', 'W', 1 FROM collect.servers
            """, ct, end.AddDays(-30));
        if (hourly)
        {
            await RunAsync(connection, "INSERT INTO collect.query_stats_hourly (server_id, bucket) SELECT server_id, $1 FROM collect.servers", ct, end.AddDays(-60));
        }
    }

    private static void ExpireDataStart(ViewerServerTab tab) =>
        typeof(ViewerServerTab).GetField("_serverDataStartReadUtc", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(tab, DateTime.MinValue);
}
