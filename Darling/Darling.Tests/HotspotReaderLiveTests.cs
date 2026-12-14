/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10373 LIVE: the store reads behind <c>find_hotspots</c> and <c>analyze_window</c>. The 20,000-row query snapshot cap keeps the
/// heaviest snapshots instead of the earliest, the retention probes answer where retention starts without reading the whole
/// history, and <c>default_trace_growth_events</c> holds growth events only.
/// </summary>
/* #1776 own-store: every test here boots its own database through ScratchPostgres and works entirely inside it, so it
   cannot race the shared store's live collection and is left out of [Collection("live-postgres")] deliberately
   (the next sweep should not "fix" that). */
public sealed class HotspotReaderLiveTests
{
    private const int ServerId = 103730;
    private const string ServerName = "darling-hotspot-readers";
    private const int OtherServerId = 103731;

    private static DateTime End => LiveClock.AnchoredEndNotAfterNow();

    private static async Task RunAsync(Func<NpgsqlDataSource, string, CancellationToken, Task> body)
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString), "Set DARLING_TEST_PG to a Postgres connection string to run the live hotspot reader tests.");
        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var bodySucceeded = false;
        try
        {
            await using (var connection = await postgres.OpenConnectionAsync(ct))
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
                await DarlingMcpTestData.RegisterServerAsync(connection, OtherServerId, ServerName + "-other", ct);
            }

            await body(postgres, scratch.ConnectionString, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, async (cleanup, cleanupCt) =>
            {
                foreach (var table in new[] { "query_snapshots", "tempdb_stats", "default_trace_events" })
                {
                    await DarlingMcpTestData.ExecAsync(cleanup, cleanupCt, $"DELETE FROM {table} WHERE server_id = $1 OR server_id = $2", ServerId, OtherServerId);
                }
            });
        }
    }

    private static async Task SeedTempDbAsync(NpgsqlDataSource postgres, CancellationToken ct, int serverId, DateTime atUtc, long id)
    {
        await using var conn = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(conn, ct,
            """
            INSERT INTO tempdb_stats (
                collection_id, collection_time, server_id, server_name,
                user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                total_reserved_mb, unallocated_mb, total_sessions_using_tempdb,
                top_session_id, top_session_tempdb_mb
            ) VALUES ($1, $2, $3, $4, 100, 80, 10, 200, 800, 5, 55, 100)
            """,
            id, DarlingMcpTestData.Naive(atUtc), serverId, ServerName);
    }

    private static async Task SeedOneQuerySnapshotAsync(
        NpgsqlDataSource postgres, CancellationToken ct, int serverId, DateTime atUtc, long id, int sessionId, double tempDbMb, string queryHash)
    {
        await using var conn = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(conn, ct,
            """
            INSERT INTO query_snapshots (
                collection_id, collection_time, server_id, server_name,
                session_id, request_id, database_name, login_name, host_name, program_name,
                status, wait_type, total_elapsed_time_ms, cpu_time_ms,
                tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                open_transaction_count, query_hash, query_text
            ) VALUES (
                $1, $2, $3, $4,
                $5, 0, 'AppDb', 'app_user', 'app-host', 'MyApp',
                'running', 'PAGELATCH_UP', 5000, 1200,
                $6, $6, 0,
                1, $7, 'SELECT 1'
            )
            """,
            id, DarlingMcpTestData.Naive(atUtc), serverId, ServerName, sessionId, tempDbMb, queryHash);
    }

    [Fact]
    public Task QuerySnapshotCap_KeepsThePeakSnapshotThatIsNewest_InTheReaderAndInAnalyzeWindow() => RunAsync(async (postgres, _, ct) =>
    {
        var end = End;
        var start = end.AddHours(-3);

        /* 21 quiet snapshots of 1000 sessions each (21,000 rows, more than the 20,000-row cap), all older than the peak. */
        await using (var conn = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(conn, ct,
                """
                INSERT INTO query_snapshots (
                    collection_id, collection_time, server_id, server_name,
                    session_id, request_id, database_name, login_name, host_name, program_name,
                    status, wait_type, total_elapsed_time_ms, cpu_time_ms,
                    tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
                    open_transaction_count, query_hash, query_text)
                SELECT
                    -1000000 - (g * 10000 + s), $2::timestamp - make_interval(mins => 60 + g), $1, 'quiet',
                    s, 0, 'AppDb', 'app_user', 'app-host', 'MyApp',
                    'running', 'PAGELATCH_UP', 5000, 1200,
                    1, 1, 0,
                    1, '0xQUIET', 'SELECT 1'
                FROM generate_series(1, 21) AS g
                CROSS JOIN generate_series(1, 1000) AS s
                """,
                ServerId, DarlingMcpTestData.Naive(end));
        }

        /* The peak: one session holding 5000 MB at the newest snapshot of the window. */
        await SeedOneQuerySnapshotAsync(postgres, ct, ServerId, end.AddMinutes(-5), -9_000_001, 9999, 5000, "0xPEAK");
        await SeedTempDbAsync(postgres, ct, ServerId, end.AddMinutes(-5), -9_000_002);

        var rows = await DarlingHotspotReader.GetCollapsedQuerySnapshotsAsync(postgres, ServerId, start, end, ct);

        /* One row past the cap tells the payload the cut happened, and the cut kept the peak first. */
        Assert.Equal(HotspotPayloads.MaxCollapsedQuerySnapshotRows + 1, rows.Count);
        Assert.Equal(9999, rows[0].SessionId);
        Assert.Equal(5000.0, rows[0].TempDbCurrentMb);

        var json = await DarlingMcpHotspotTools.AnalyzeWindow(
            postgres, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(start),
            end_utc: HotspotPayloads.FormatUtc(end),
            server_name: ServerName, cancellationToken: ct);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("coverage").GetProperty("query_snapshots_truncated").GetBoolean());

        var requests = root.GetProperty("active_requests");
        Assert.Equal(9999, requests[0].GetProperty("session_id").GetInt32());
        Assert.Equal(5000.0, requests[0].GetProperty("peak_tempdb_current_mb").GetDouble());

        var statements = root.GetProperty("concurrent_statements");
        Assert.Equal("0xPEAK", statements[0].GetProperty("query_hash").GetString());
        Assert.Equal(5000.0, statements[0].GetProperty("sum_tempdb_current_mb_at_peak_snapshot").GetDouble());
    });

    [Fact]
    public Task RetentionProbes_AnswerTheStartWhenRetentionReachesIt_AndTheRealEarliestWhenItDoesNot() => RunAsync(async (postgres, _, ct) =>
    {
        var end = End;
        var start = end.AddHours(-3);

        /* Server 1: retention reaches back past the window start (a row within the probe's one-day bound before it).
           Server 2: retention starts an hour after it. */
        await SeedTempDbAsync(postgres, ct, ServerId, start.AddHours(-12), -8_000_001);
        await SeedTempDbAsync(postgres, ct, ServerId, start.AddHours(1), -8_000_002);
        await SeedOneQuerySnapshotAsync(postgres, ct, ServerId, start.AddHours(-12), -8_000_003, 51, 1, "0xA");
        await SeedOneQuerySnapshotAsync(postgres, ct, ServerId, start.AddHours(1), -8_000_004, 51, 1, "0xA");
        await SeedTempDbAsync(postgres, ct, OtherServerId, start.AddHours(1), -8_000_005);
        await SeedTempDbAsync(postgres, ct, OtherServerId, start.AddHours(2), -8_000_006);
        await SeedOneQuerySnapshotAsync(postgres, ct, OtherServerId, start.AddHours(1).AddMinutes(7), -8_000_007, 51, 1, "0xA");

        var reachesTempDb = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, ServerId, start, ct);
        var reachesSnapshots = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestQuerySnapshotTimeSql, ServerId, start, ct);
        Assert.NotNull(reachesTempDb);
        Assert.NotNull(reachesSnapshots);
        Assert.True(reachesTempDb <= start, "retention reaches the window start, so the answer is not later than it");
        Assert.True(reachesSnapshots <= start, "retention reaches the window start, so the answer is not later than it");

        var lateTempDb = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, OtherServerId, start, ct);
        var lateSnapshots = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestQuerySnapshotTimeSql, OtherServerId, start, ct);
        Assert.Equal(start.AddHours(1), lateTempDb);
        Assert.Equal(start.AddHours(1).AddMinutes(7), lateSnapshots);

        /* A row exactly on the start is retention reaching it, as the payload's "earliest later than start" test reads it. */
        var onStart = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, OtherServerId, start.AddHours(1), ct);
        Assert.True(onStart <= start.AddHours(1));

        /* The probe stops a day before the start: a row older than that does not count as retention reaching it, so a start more
           than a day after the newest row has no coverage to report (no row at or after it either). */
        var farPastEveryRow = start.AddHours(1 + 25);
        Assert.Null(await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, ServerId, farPastEveryRow, ct));
        Assert.Null(await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestQuerySnapshotTimeSql, ServerId, farPastEveryRow, ct));

        /* A server with no rows at all is still null, not a start. */
        var none = await DarlingHotspotReader.GetEarliestTimeAsync(postgres, DarlingHotspotReader.EarliestTempDbTimeSql, 777_777, start, ct);
        Assert.Null(none);
    });

    [Fact]
    public Task DefaultTraceGrowthEvents_DropAutoShrinks_AndKeepAutoGrows() => RunAsync(async (postgres, _, ct) =>
    {
        var end = End;
        var start = end.AddHours(-3);
        var grewAt = end.AddHours(-2);
        var shrankAt = end.AddHours(-1);

        await using (var conn = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(conn, ct,
                """
                INSERT INTO default_trace_events (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, database_name)
                VALUES ($1, $3, $5, $6, $3, 'Data File Auto Grow', 'tempdb'),
                       ($2, $4, $5, $6, $4, 'Data File Auto Shrink', 'tempdb')
                """,
                -7_000_001L, -7_000_002L, DarlingMcpTestData.Naive(grewAt), DarlingMcpTestData.Naive(shrankAt), ServerId, ServerName);
        }

        var events = await DarlingHotspotReader.GetTempDbDefaultTraceEventsAsync(postgres, ServerId, start, end, ct);

        var grow = Assert.Single(events);
        Assert.Equal("Data File Auto Grow", grow.EventName);
        Assert.DoesNotContain(events, e => e.EventName != null && e.EventName.Contains("Shrink", StringComparison.OrdinalIgnoreCase));
    });
}
