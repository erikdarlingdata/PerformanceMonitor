/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13820: the blocking and deadlock trends name the stretches of their window that a collector watched (<c>watched_ranges</c>), by the rule of
/// get_blocking_stats, so the web page draws a 0 only inside them. <c>covered</c> repeats the list for a page of an older version.
/// </summary>
[Collection("live-postgres")]
public sealed class TrendCoveredRangesLiveTests
{
    private const string ServerName = "darling-trend-covered-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    private const string SkipReason =
        "Set DARLING_TEST_PG to a Postgres connection string to run the live trend coverage test (it mints its own scratch database).";

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>Runs one minute apart with a stop of 40 minutes: the stop is not watched, and neither a failed run in it nor the snapshots, which did not
    /// answer, change that. The deadlock collector runs every two hours, which no ring buffer is trusted for, so none of its time is watched.</summary>
    [Fact]
    public async Task AStopShorterThanAnHour_AndASlowSchedule_AreNotWatched()
    {
        await RunAsync(async (postgres, now, ct) =>
        {
            await LogRunsAsync(postgres, "blocked_process_report", now, 170, 100, 1, ct);
            await LogRunsAsync(postgres, "blocked_process_report", now, 60, 0, 1, ct);
            await LogRunAsync(postgres, "blocked_process_report", "ERROR", now.AddMinutes(-80), ct);
            await LogRunsAsync(postgres, "dmv_blocking_snapshot", now, 170, 0, 1, ct);
            await LogRunsAsync(postgres, "deadlocks", now, 610, 10, 120, ct);
            await SeedEventsAsync(postgres, now, ct);

            Assert.Equal("170-100 60-0", Watched(await DarlingMcpBlockingTools.GetBlockingTrend(postgres, ServerName, 12, cancellationToken: ct), now));
            Assert.Equal("", Watched(await DarlingMcpBlockingTools.GetDeadlockTrend(postgres, ServerName, 12, cancellationToken: ct), now));
        });
    }

    /// <summary>A trend the snapshots answered was watched while either blocking collector ran, as in get_blocking_stats. An hourly deadlock schedule whose
    /// runs come a minute late is watched up to both ends of the window.</summary>
    [Fact]
    public async Task ASnapshotTrend_WasWatchedByEitherCollector_AndALateHourlyRunIsNoGap()
    {
        await RunAsync(async (postgres, now, ct) =>
        {
            await LogRunsAsync(postgres, "blocked_process_report", now, 300, 200, 5, ct);
            await LogRunsAsync(postgres, "dmv_blocking_snapshot", now, 220, 60, 1, ct);
            await LogRunsAsync(postgres, "deadlocks", now, 315, 10, 61, ct);
            await SeedEventsAsync(postgres, now, ct, snapshot: true);

            Assert.Equal("300-60", Watched(await DarlingMcpBlockingTools.GetBlockingTrend(postgres, ServerName, 6, cancellationToken: ct), now));
            Assert.Equal("360-0", Watched(await DarlingMcpBlockingTools.GetDeadlockTrend(postgres, ServerName, 6, cancellationToken: ct), now));
        });
    }

    /// <summary>Two runs tell nothing: <c>watched_ranges</c> is null, and <c>covered</c> is an empty list, because an older page fills the whole window with
    /// 0 without it. Every other field stays.</summary>
    [Fact]
    public async Task TooFewRuns_AnswerNull_AndAnEmptyCoveredListForAnOlderPage()
    {
        await RunAsync(async (postgres, now, ct) =>
        {
            foreach (var collector in new[] { "blocked_process_report", "deadlocks" })
            {
                await LogRunsAsync(postgres, collector, now, 20, 10, 10, ct);
            }

            await SeedEventsAsync(postgres, now, ct);

            foreach (var reply in new[]
            {
                await DarlingMcpBlockingTools.GetBlockingTrend(postgres, ServerName, 1, cancellationToken: ct),
                await DarlingMcpBlockingTools.GetDeadlockTrend(postgres, ServerName, 1, cancellationToken: ct),
            })
            {
                using var doc = JsonDocument.Parse(reply);
                var root = doc.RootElement;
                Assert.Equal(JsonValueKind.Null, root.GetProperty("watched_ranges").ValueKind);
                Assert.Equal(0, root.GetProperty("covered").GetArrayLength());
                Assert.Equal(1, root.GetProperty("trend").GetArrayLength());
                Assert.Equal(1, root.GetProperty("bucket_minutes").GetInt32());
                /* #11922: the trend's points are UTC instants, so each ends in Z. */
                Assert.All(root.GetProperty("trend").EnumerateArray(), p => Assert.EndsWith("Z", p.GetProperty("time").GetString(), StringComparison.Ordinal));
            }
        });
    }

    /// <summary>The reply's watched stretches as minutes before <paramref name="now"/>. <c>covered</c> has to be the same list.</summary>
    private static string Watched(string reply, DateTime now)
    {
        using var doc = JsonDocument.Parse(reply);
        var ranges = doc.RootElement.GetProperty("watched_ranges");
        Assert.Equal(ranges.GetRawText(), doc.RootElement.GetProperty("covered").GetRawText());
        double Back(JsonElement range, string name)
        {
            Assert.EndsWith("Z", range.GetProperty(name).GetString(), StringComparison.Ordinal);
            return (now - TimeOf(range, name)).TotalMinutes;
        }

        return string.Join(' ', ranges.EnumerateArray().Select(r => FormattableString.Invariant($"{Math.Abs(Back(r, "start")):0}-{Math.Abs(Back(r, "end")):0}")));
    }

    /// <summary>A good run of the collector every <paramref name="step"/> minutes, from and to in minutes before <paramref name="now"/>.</summary>
    private static async Task LogRunsAsync(NpgsqlDataSource postgres, string collector, DateTime now, int from, int to, int step, CancellationToken ct)
    {
        for (var m = from; m >= to; m -= step)
        {
            await LogRunAsync(postgres, collector, "SUCCESS", now.AddMinutes(-m), ct);
        }
    }

    /// <summary>One blocked-process report, or one snapshot row in its place, and one deadlock 25 minutes back.</summary>
    private static async Task SeedEventsAsync(NpgsqlDataSource postgres, DateTime now, CancellationToken ct, bool snapshot = false)
    {
        var eventTime = DarlingMcpTestData.Naive(now.AddMinutes(-25));
        await using (var connection = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(connection, ct,
                snapshot
                    ? @"INSERT INTO dmv_blocking_snapshots (collection_id, collection_time, server_id, server_name, monitor_loop, event_time, database_name, blocked_spid, blocking_spid, wait_time_ms)
VALUES ($1,$2,$3,$4,-1,$5,'AppDb',444,60,7000)"
                    : @"INSERT INTO blocked_process_reports (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, blocking_spid, blocked_spid, database_name)
VALUES ($1,$2,$3,$4,$5,7000,60,444,'AppDb')",
                CollectionIdGenerator.Next(), eventTime.AddSeconds(30), ServerId, ServerName, eventTime);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,'processX','select 1','<deadlock/>')",
                CollectionIdGenerator.Next(), eventTime.AddSeconds(30), ServerId, ServerName, eventTime);
        }
    }

    private static DateTime TimeOf(JsonElement range, string name) =>
        DateTime.Parse(range.GetProperty(name).GetString()!, System.Globalization.CultureInfo.InvariantCulture, System.Globalization.DateTimeStyles.RoundtripKind);

    private static async Task LogRunAsync(NpgsqlDataSource postgres, string collector, string status, DateTime at, CancellationToken ct)
    {
        await using var connection = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO collection_log
    (log_id, server_id, server_name, collector_name, collection_time,
     duration_ms, status, error_message, rows_collected, sql_duration_ms, duckdb_duration_ms)
VALUES ($1, $2, $3, $4, $5, 100, $6, NULL, 0, 80, 20)",
            CollectionIdGenerator.Next(), ServerId, ServerName, collector, DarlingMcpTestData.Naive(at), status);
    }

    private static async Task RunAsync(Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var baseConnectionString = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), SkipReason);
        var ct = TestContext.Current.CancellationToken;

        // #1776 own-store: a scratch database, so no other class's chunks shape the store under test (#4650).
        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        var cs = scratch.ConnectionString;
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PrepareStoreAsync(cs, connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
            await body(postgres, now, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task PrepareStoreAsync(string connectionString, NpgsqlConnection connection, CancellationToken ct)
    {
        await PgMigrations.MigrateAsync(connection, ct);
        if (await LiveTimescaleProbe.TryEnableAsync(connectionString, ct))
        {
            await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
            await using var stop = new NpgsqlCommand("SELECT _timescaledb_functions.stop_background_workers()", connection);
            await stop.ExecuteNonQueryAsync(ct);
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM blocked_process_reports WHERE server_id = {ServerId}; DELETE FROM dmv_blocking_snapshots WHERE server_id = {ServerId}; DELETE FROM deadlocks WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};",
            connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
