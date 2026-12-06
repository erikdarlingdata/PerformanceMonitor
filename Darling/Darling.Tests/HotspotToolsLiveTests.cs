/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Http;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: each test mints its own scratch store database through ScratchPostgres. */

/// <summary>
/// Live PostgreSQL store tests for Darling's <c>find_hotspots</c> and <c>analyze_window</c> (#10353, Part 1(e) of #10346).
/// Gated on <c>DARLING_TEST_PG</c>; runs migrations on a scratch database and verifies #9247 log-reuse gating,
/// duration weighting, MARS per-session collapse, session_id global-vs-attribution scoping, retention truncation,
/// and 32 KB response budget with auto_analyze_single.
/// </summary>
[Collection("live-postgres")]
public sealed class HotspotToolsLiveTests
{
    private const string ServerName = "darling-hotspots-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private static long _nextCollectionId = -1035300;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");
    private static DateTime End => LiveClock.AnchoredEndNotAfterNow();

    private static async Task RunAsync(Func<NpgsqlDataSource, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live hotspot tests.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
        }

        await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct);
        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var seed = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(seed, ct,
                "INSERT INTO servers (server_id, server_name, display_name, is_enabled, created_date, modified_date) VALUES ($1, $2, $2, TRUE, $3, $3)",
                ServerId, ServerName, DarlingMcpTestData.Naive(DateTime.UtcNow));
        }

        await body(postgres, ct);
    }

    private static async Task SeedTempDbAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime atUtc,
        double reservedMb, double unallocatedMb,
        double? logTotalMb = 1000, double? logUsedMb = 100, double? logUsedPct = 10,
        string? logReuseWait = "NOTHING", int? holderSpid = null, DateTime? holderBeginUtc = null,
        long? holderBytesUsed = null, string? holderLogin = null)
    {
        var collectionId = Interlocked.Decrement(ref _nextCollectionId);
        await using var conn = await postgres.OpenConnectionAsync(ct);
        await DarlingMcpTestData.ExecAsync(conn, ct,
            """
            INSERT INTO tempdb_stats (
                collection_id, collection_time, server_id, server_name,
                user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
                total_reserved_mb, unallocated_mb, total_sessions_using_tempdb,
                top_session_id, top_session_tempdb_mb,
                log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc,
                holder_session_id, holder_login_name, holder_begin_time,
                holder_log_bytes_used, holder_log_bytes_reserved
            ) VALUES (
                $1, $2, $3, $4,
                $5, $6, 10,
                $7, $8, 5,
                55, $9,
                $10, $11, $12, $13,
                $14, $15, $16,
                $17, $17
            )
            """,
            collectionId, DarlingMcpTestData.Naive(atUtc), ServerId, ServerName,
            reservedMb * 0.5, reservedMb * 0.4,
            reservedMb, unallocatedMb, reservedMb * 0.5,
            (object?)logTotalMb ?? DBNull.Value,
            (object?)logUsedMb ?? DBNull.Value,
            (object?)logUsedPct ?? DBNull.Value,
            (object?)logReuseWait ?? DBNull.Value,
            (object?)holderSpid ?? DBNull.Value,
            (object?)holderLogin ?? DBNull.Value,
            holderBeginUtc.HasValue ? DarlingMcpTestData.Naive(holderBeginUtc.Value) : DBNull.Value,
            (object?)holderBytesUsed ?? DBNull.Value);
    }

    private static async Task SeedQuerySnapshotAsync(
        NpgsqlDataSource postgres, CancellationToken ct, DateTime atUtc,
        int sessionId, int requestId, double tempDbCurrentMb, double tranLogUsedMb,
        string queryHash, string queryText)
    {
        var collectionId = Interlocked.Decrement(ref _nextCollectionId);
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
                $5, $6, 'AppDb', 'app_user', 'app-host', 'MyApp',
                'running', 'PAGELATCH_UP', 5000, 1200,
                $7, $7, $8,
                1, $9, $10
            )
            """,
            collectionId, DarlingMcpTestData.Naive(atUtc), ServerId, ServerName,
            sessionId, requestId, tempDbCurrentMb, tranLogUsedMb, queryHash, queryText);
    }

    [Fact]
    public Task FindHotspots_Applies9247Gate_AndDurationWeighting() => RunAsync(async (postgres, ct) =>
    {
        var anchor = End;
        /* NOTHING with 90% used, no holder, no growth -> ignored under LOG focus */
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-45), 100, 900, 1000, 900, 90, "NOTHING");
        /* Single-bucket ACTIVE_TRANSACTION blip */
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-30), 100, 900, 1000, 800, 80, "ACTIVE_TRANSACTION");
        /* Sustained 3-bucket crunch */
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-18), 100, 900, 1000, 800, 80, "ACTIVE_TRANSACTION", 88, anchor.AddMinutes(-25), 600_000_000, "etl_user");
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-13), 100, 900, 1000, 800, 80, "ACTIVE_TRANSACTION", 88, anchor.AddMinutes(-25), 650_000_000, "etl_user");
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-8), 100, 900, 1000, 800, 80, "ACTIVE_TRANSACTION", 88, anchor.AddMinutes(-25), 700_000_000, "etl_user");

        var json = await DarlingMcpHotspotTools.FindHotspots(
            postgres, area: "tempdb", server_name: ServerName,
            hours_back: 2, as_of: HotspotPayloads.FormatUtc(anchor),
            bucket_minutes: 5, top: 20, focus: "LOG", auto_analyze_single: false, cancellationToken: ct);

        using var doc = JsonDocument.Parse(json);
        var buckets = doc.RootElement.GetProperty("buckets");
        Assert.Equal(2, buckets.GetArrayLength());
        Assert.Equal(3, buckets[0].GetProperty("duration_buckets").GetInt32());
        Assert.Equal(1, buckets[1].GetProperty("duration_buckets").GetInt32());
        Assert.True(buckets[0].GetProperty("severity_score").GetInt32() > buckets[1].GetProperty("severity_score").GetInt32());
    });

    [Fact]
    public Task AnalyzeWindow_CollapsesMarsRows_RespectsSessionFilter_AndReportsRetentionTruncation() => RunAsync(async (postgres, ct) =>
    {
        var anchor = End;
        var winStart = anchor.AddMinutes(-15);
        var t1 = winStart.AddMinutes(3);
        var t2 = winStart.AddMinutes(8);

        await SeedTempDbAsync(postgres, ct, winStart.AddHours(-6), 200, 800);
        await SeedTempDbAsync(postgres, ct, t1, 850, 150, 1000, 750, 75, "ACTIVE_TRANSACTION", 51, t1.AddMinutes(-5), 300_000_000, "loginA");
        await SeedTempDbAsync(postgres, ct, t2, 920, 80, 1000, 850, 85, "ACTIVE_TRANSACTION", 77, t2.AddMinutes(-5), 500_000_000, "loginB");

        await SeedQuerySnapshotAsync(postgres, ct, t2, 51, 0, 400, 100, "0xMARS", "SELECT mars_0");
        await SeedQuerySnapshotAsync(postgres, ct, t2, 51, 1, 400, 100, "0xMARS", "SELECT mars_1");
        await SeedQuerySnapshotAsync(postgres, ct, t2, 77, 0, 500, 300, "0xOTHER", "SELECT other");

        var json = await DarlingMcpHotspotTools.AnalyzeWindow(
            postgres, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(winStart),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: ServerName, session_id: 51, focus: "BOTH", cancellationToken: ct);

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        Assert.Equal(2, root.GetProperty("coverage").GetProperty("query_snapshots_in_window").GetInt32());
        Assert.True(root.GetProperty("window_truncated").GetBoolean());
        Assert.Equal(920.0, root.GetProperty("summary").GetProperty("peak_total_reserved_mb").GetDouble());
        Assert.Equal(2, root.GetProperty("capacity_timeline").GetArrayLength());

        var reqs = root.GetProperty("active_requests");
        Assert.Equal(1, reqs.GetArrayLength());
        Assert.Equal(51, reqs[0].GetProperty("session_id").GetInt32());
        Assert.Equal(1, reqs[0].GetProperty("samples").GetInt32());

        var stmts = root.GetProperty("concurrent_statements");
        Assert.Equal(1, stmts.GetArrayLength());
        Assert.Equal(400.0, stmts[0].GetProperty("sum_tempdb_current_mb_at_peak_snapshot").GetDouble());
    });

    [Fact]
    public Task FindHotspots_AutoAnalyzeSingle_StaysUnder32Kb() => RunAsync(async (postgres, ct) =>
    {
        var anchor = End;
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-4), 900, 100);
        for (int spid = 100; spid < 160; spid++)
        {
            await SeedQuerySnapshotAsync(postgres, ct, anchor.AddMinutes(-4), spid, 0, 100 + spid, 50, $"0xH{spid}", new string('A', 1500) + $" -- {spid}");
        }

        var json = await DarlingMcpHotspotTools.FindHotspots(
            postgres, area: "tempdb", server_name: ServerName,
            hours_back: 1, as_of: HotspotPayloads.FormatUtc(anchor),
            bucket_minutes: 5, top: 20, focus: "DATA", auto_analyze_single: true, cancellationToken: ct);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("window_analysis", out _));
    });

    /// <summary>
    /// #10373: the web registration reads <c>auto_analyze_single</c> through the shared boolean parser, and <c>?auto_analyze_single=0</c>
    /// used to read as the default true, so the embedded <c>window_analysis</c> came back after the caller turned it off. One hotspot
    /// qualifies, so the default answer embeds it, and both <c>false</c> and <c>0</c> must leave it out.
    /// </summary>
    [Theory]
    [InlineData("false")]
    [InlineData("0")]
    public Task FindHotspotsWebRegistration_AutoAnalyzeSingleOff_OmitsWindowAnalysis(string value) => RunAsync(async (postgres, ct) =>
    {
        var anchor = End;
        await SeedTempDbAsync(postgres, ct, anchor.AddMinutes(-4), 900, 100);
        await SeedQuerySnapshotAsync(postgres, ct, anchor.AddMinutes(-4), 100, 0, 300, 50, "0xH100", "SELECT 1");

        async Task<string> WebFindHotspotsAsync(string? autoAnalyzeSingle)
        {
            var query = new System.Collections.Generic.List<System.Collections.Generic.KeyValuePair<string, string?>>
            {
                new("area", "tempdb"), new("server", ServerName), new("hours_back", "1"),
                new("as_of", HotspotPayloads.FormatUtc(anchor)), new("bucket_minutes", "5"), new("focus", "DATA"),
            };
            if (autoAnalyzeSingle is not null) query.Add(new("auto_analyze_single", autoAnalyzeSingle));
            var context = new DefaultHttpContext();
            context.Request.QueryString = QueryString.Create(query);
            return await DarlingWebEndpoints.BuildReadDispatch()["find_hotspots"](context, postgres, null!);
        }

        using (var defaulted = JsonDocument.Parse(await WebFindHotspotsAsync(null)))
        {
            Assert.True(defaulted.RootElement.TryGetProperty("window_analysis", out _), "the seed must qualify one hotspot, so the default embeds it");
        }

        using var off = JsonDocument.Parse(await WebFindHotspotsAsync(value));
        Assert.True(off.RootElement.GetProperty("buckets").GetArrayLength() > 0);
        Assert.False(off.RootElement.TryGetProperty("window_analysis", out _), $"auto_analyze_single={value} must turn the embed off");
    });

    /// <summary>
    /// #10373 item 7: an analyze_window over a window with no tempdb, query snapshot or trace rows answers the status word
    /// <c>empty</c> when the tempdb collector ran and found nothing, never a payload of zeros and never an error. The collector's run is
    /// seeded because a read that finds nothing from a collector with no logged run answers <c>unavailable</c>, not <c>empty</c>.
    /// </summary>
    [Fact]
    public Task AnalyzeWindow_EmptyWindow_AnswersAStatusWord() => RunAsync(async (postgres, ct) =>
    {
        var anchor = End;
        await using (var conn = await postgres.OpenConnectionAsync(ct))
        {
            await DarlingMcpTestData.ExecAsync(conn, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected)
                  VALUES ($1, $2, $3, 'tempdb_stats', $4, 12, 'SUCCESS', 0)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(anchor.AddMinutes(-1)));
        }

        var json = await DarlingMcpHotspotTools.AnalyzeWindow(
            postgres, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(anchor.AddMinutes(-15)),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: ServerName, cancellationToken: ct);

        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("status", out var status), $"an empty window must answer a status word: {json}");
        Assert.Equal("empty", status.GetString());
    });
}
