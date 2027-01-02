/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13080: the read for many spans opens only the chunks its spans can need, and answers as the read for one does. #1776 own-store.</summary>
[Collection("live-postgres")]
public sealed class CardWatchChunksLiveTests
{
    private const int Server = 130801;

    [Fact]
    public async Task SpansWithTheirOwnStartEndAndGap_AreAnsweredAsOneByOne()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live watch bounds tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        /* Four days back, so a run three days after the range is still in the past. */
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEndNotAfterNow(), DateTimeKind.Utc).AddDays(-4);
        var start = end.AddHours(-6);
        const int addedLate = Server + 1, lost = Server + 2, nextOnly = Server + 3;
        var added = end.AddMinutes(-130);
        foreach (var (id, created) in new[] { (Server, end.AddDays(-20)), (addedLate, added), (lost, end.AddDays(-20)), (nextOnly, end.AddDays(-20)) })
        {
            await AddServerAsync(store, id, created, ct);
        }

        /* The daily collector's gap is three days, the widest, and its runs lie at both edges of it. */
        await RunsAsync(store, Server, "index_object_stats", start.AddHours(-71), start.AddHours(-71), 1, "SUCCESS", ct);
        await RunsAsync(store, Server, "index_object_stats", end.AddHours(71), end.AddHours(71), 1, "SUCCESS", ct);
        await RunsAsync(store, Server, "dmv_blocking_snapshot", start.AddMinutes(-30), end.AddMinutes(30), 1, "SUCCESS", ct);
        /* Late first runs, so the run before each start is asked for: nearly a day back, before a later start, before a lost run, and with no run in the range. */
        await RunsAsync(store, Server, "deadlocks", start.AddHours(-23), start.AddHours(-23), 1, "SUCCESS", ct);
        await RunsAsync(store, Server, "deadlocks", start.AddHours(3), end, 5, "SUCCESS", ct);
        await RunsAsync(store, addedLate, "deadlocks", added.AddHours(-22), added.AddHours(-22), 1, "SUCCESS", ct);
        await RunsAsync(store, addedLate, "deadlocks", end.AddHours(-1), end, 5, "SUCCESS", ct);
        await RunsAsync(store, lost, "deadlocks", start.AddHours(-20), start.AddHours(-20), 1, "SUCCESS", ct);
        await RunsAsync(store, lost, "deadlocks", start.AddHours(-3), start.AddHours(-3), 1, "SESSION_MISSING", ct);
        await RunsAsync(store, lost, "deadlocks", start.AddHours(2), end, 5, "SUCCESS", ct);
        await RunsAsync(store, nextOnly, "deadlocks", start.AddHours(-2), start.AddHours(-2), 1, "SUCCESS", ct);
        await RunsAsync(store, nextOnly, "deadlocks", end.AddMinutes(30), end.AddMinutes(30), 1, "SUCCESS", ct);

        (int, string)[] pairs =
        [
            (Server, "index_object_stats"), (Server, "dmv_blocking_snapshot"), (Server, "deadlocks"),
            (addedLate, "deadlocks"), (lost, "deadlocks"), (nextOnly, "deadlocks"),
        ];
        var many = await CardWatchReader.ReadRangesAsync(store, pairs, start, end, startWhenAdded: true, 30, ct);
        static WatchedRange Runs(WatchedRange r) =>
            r with { LogFromUtc = null, ServerAddedUtc = null, HeldFromUtc = null, RowsStored = null, LastOtherStatus = null, LastOtherUtc = null };
        foreach (var (id, collector) in pairs)
        {
            var one = await CollectorWatchReader.ReadAsync(store, id, null, collector, id == addedLate ? added : start, end, ct);
            Assert.Equal((id, Runs(one!)), (id, Runs(many[(id, collector)])));
        }

        Assert.Equal((start.AddHours(-71), end.AddHours(71)),
            (many[(Server, "index_object_stats")].FirstOkUtc, many[(Server, "index_object_stats")].NextOkUtc));
        Assert.Equal(
            [start.AddHours(-23), added.AddHours(-22), null, start.AddHours(-2)],
            new[] { Server, addedLate, lost, nextOnly }.Select(id => many[(id, "deadlocks")].PriorOkUtc));

        /* Days have ends of their own too. */
        DateTime[] days = [.. Enumerable.Range(-2, 4).Select(d => end.Date.AddDays(d))];
        var watched = await CardWatchReader.JudgeDaysAsync(store, Server, days, end.AddDays(3), 30, cancellationToken: ct);
        foreach (var day in days)
        {
            var one = await CollectorWatchReader.JudgeAsync(
                store, Server, null, "deadlocks", day, day.AddDays(1), overRows: true, heldElsewhere: true, cancellationToken: ct);
            Assert.Equal((day, one), (day, watched[day].Deadlocks));
        }
    }

    [Theory]
    [InlineData("force_custom_plan")]
    [InlineData("force_generic_plan")]
    public async Task AShortRange_OpensOnlyItsOwnChunks(string planCacheMode)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live watch bounds tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        Assert.SkipUnless(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "TimescaleDB is not available.");

        /* auto_explain sends each plan back as a notice, which Npgsql logs, so the plans are those of the reader's own statements and values. */
        var notices = new NoticeLog();
        var builder = new NpgsqlDataSourceBuilder(scratch.ConnectionString).UseLoggerFactory(notices);
        builder.ConnectionStringBuilder.Options =
            "-c session_preload_libraries=auto_explain -c auto_explain.log_min_duration=0 -c auto_explain.log_analyze=on"
            + $" -c auto_explain.log_level=notice -c plan_cache_mode={planCacheMode}";

        var end = DateTime.SpecifyKind(LiveClock.AnchoredEndNotAfterNow(), DateTimeKind.Utc).AddDays(-10);
        var start = end.AddMinutes(-210);
        await using (var seed = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            await using (var connection = await seed.OpenConnectionAsync(ct))
            {
                Assert.True(await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct));
            }

            await AddServerAsync(seed, Server, end.AddDays(-40), ct);
            /* Hourly runs for 40 days. The first run in the range is half an hour late, so the run before the range is asked for too. */
            await RunsAsync(seed, Server, "deadlocks", end.AddDays(-30), end.AddDays(10), 60, "SUCCESS", ct);
            await using var analyze = seed.CreateCommand("ANALYZE collect.collection_log");
            await analyze.ExecuteNonQueryAsync(ct);
        }

        await using var store = builder.Build();
        var ranges = await CardWatchReader.ReadRangesAsync(store, [(Server, "deadlocks")], start, end, startWhenAdded: true, 30, ct);
        Assert.Equal(start.AddMinutes(-30), ranges[(Server, "deadlocks")].PriorOkUtc);

        var reads = notices.Messages
            .Where(m => m.Contains("Query Text:", StringComparison.Ordinal) && m.Contains("FROM collect.collection_log", StringComparison.Ordinal)).ToList();
        Assert.Equal(2, reads.Count);
        /* The range and its gap, then the day before the range too. */
        string[] expected = [await ChunksAsync(store, start.AddMinutes(-21), end.AddMinutes(21), ct), await ChunksAsync(store, start.AddDays(-1), start.AddMinutes(30), ct)];
        Assert.Equal(expected, reads.Select(ChunksIn));
    }

    private static string ChunksIn(string plan) =>
        string.Join(", ", Regex.Matches(plan, @"_hyper_\d+_\d+_chunk\b").Select(m => m.Value).Distinct().Order(StringComparer.Ordinal));

    private static async Task<string> ChunksAsync(NpgsqlDataSource store, DateTime from, DateTime to, CancellationToken ct)
    {
        await using var command = store.CreateCommand("""
            SELECT chunk_name::text
            FROM timescaledb_information.chunks
            WHERE hypertable_name = 'collection_log'
            AND   range_end > $1
            AND   range_start <= $2
            """);
        command.Parameters.AddWithValue(from);
        command.Parameters.AddWithValue(to);
        var names = new List<string>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return string.Join(", ", names.Order(StringComparer.Ordinal));
    }

    /// <summary>#14243: the cards' read takes the runs of every server and collector in one scan, not in one per pair.</summary>
    [Fact]
    public async Task ManyPairs_ReadTheRunsOnce()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live watch bounds tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var notices = new NoticeLog();
        var builder = new NpgsqlDataSourceBuilder(scratch.ConnectionString).UseLoggerFactory(notices);
        builder.ConnectionStringBuilder.Options =
            "-c session_preload_libraries=auto_explain -c auto_explain.log_min_duration=0 -c auto_explain.log_analyze=on -c auto_explain.log_level=notice";
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEndNotAfterNow(), DateTimeKind.Utc).AddDays(-2);
        var start = end.AddHours(-6);
        int[] ids = [.. Enumerable.Range(Server, 8)];
        await using (var seed = NpgsqlDataSource.Create(scratch.ConnectionString))
        {
            foreach (var id in ids)
            {
                await AddServerAsync(seed, id, end.AddDays(-20), ct);
                foreach (var collector in new[] { "dmv_blocking_snapshot", "blocked_process_report", "deadlocks" })
                {
                    await RunsAsync(seed, id, collector, start.AddMinutes(-30), end.AddMinutes(30), 5, "SUCCESS", ct);
                }
            }

            await using var analyze = seed.CreateCommand("ANALYZE collect.collection_log");
            await analyze.ExecuteNonQueryAsync(ct);
        }

        await using var store = builder.Build();
        var watched = await CardWatchReader.ReadAsync(store, ids, new HashSet<int>(), start, end, 30, ct);
        Assert.Equal(ids.Length * 3, watched.Count);

        var read = Assert.Single(notices.Messages,
            m => m.Contains("Query Text:", StringComparison.Ordinal) && m.Contains("FROM collect.collection_log", StringComparison.Ordinal));
        var loops = Regex.Matches(read, @"Scan[^\n]* on (?:collection_log|_hyper_\w+)[^\n]*loops=(\d+)").Select(m => m.Groups[1].Value).ToList();
        Assert.Equal(["1"], loops);
    }

    /// <summary>#14611: an Azure SQL Database holds about an hour of CPU samples, so a two hour gap there lost some.</summary>
    [Fact]
    public async Task ACpuGapOfTwoHours_IsCaughtUp_ExceptOnAnAzureSqlDatabase()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live watch bounds tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);

        const string cpu = "cpu_utilization";
        const int azure = Server + 1, unknown = Server + 2;
        var end = DateTime.SpecifyKind(LiveClock.AnchoredEndNotAfterNow(), DateTimeKind.Utc);
        var start = end.AddHours(-6);
        foreach (var (id, edition) in new (int, int?)[] { (Server, 3), (azure, 5), (unknown, null) })
        {
            await AddServerAsync(store, id, end.AddDays(-20), ct, edition);
            await RunsAsync(store, id, cpu, start, start.AddHours(2), 1, "SUCCESS", ct);
            await RunsAsync(store, id, cpu, start.AddHours(4), end, 1, "SUCCESS", ct);
        }

        var ranges = await CardWatchReader.ReadRangesAsync(store, [(Server, cpu), (azure, cpu), (unknown, cpu)], start, end, startWhenAdded: true, 30, ct);

        Assert.Equal(
            [WatchKind.AllClear, WatchKind.PartlyWatched, WatchKind.AllClear],
            new[] { Server, azure, unknown }.Select(id => ranges[(id, cpu)].Judge().Kind));
    }

    private static async Task AddServerAsync(NpgsqlDataSource store, int id, DateTime created, CancellationToken ct, int? engineEdition = null)
    {
        await using var command = store.CreateCommand("""
            INSERT INTO collect.servers (server_id, server_name, display_name, is_enabled, created_date, modified_date, sql_engine_edition)
            VALUES ($1, $2, $2, TRUE, $3, $3, $4)
            """);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue($"WatchChunks{id}");
        command.Parameters.AddWithValue(DateTime.SpecifyKind(created, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer, Value = (object?)engineEdition ?? DBNull.Value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task RunsAsync(
        NpgsqlDataSource store, int id, string collector, DateTime from, DateTime to, int stepMinutes, string status, CancellationToken ct)
    {
        await using var command = store.CreateCommand("""
            INSERT INTO collect.collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
            SELECT (SELECT COALESCE(MAX(log_id), 0) FROM collect.collection_log) + row_number() OVER (), $1, 'WatchChunks', $2, t, 10, $3, 0
            FROM generate_series($4::timestamp, $5::timestamp, make_interval(mins => $6)) AS t
            """);
        command.Parameters.AddWithValue(id);
        command.Parameters.AddWithValue(collector);
        command.Parameters.AddWithValue(status);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(to, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(stepMinutes);
        await command.ExecuteNonQueryAsync(ct);
    }

    private sealed class NoticeLog : ILoggerFactory, ILogger
    {
        public ConcurrentQueue<string> Messages { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Messages.Enqueue(formatter(state, exception));

        public void Dispose()
        {
        }
    }
}
