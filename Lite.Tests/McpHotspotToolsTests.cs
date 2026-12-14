/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// DuckDB store tests for Lite's <c>find_hotspots</c> and <c>analyze_window</c> (#10353, Part 1(e) of #10346):
/// #9247 log-reuse gating, duration weighting, MARS per-session collapse, session_id keeping global capacity,
/// coverage counts + window_truncated when query_snapshots retention is shorter than tempdb_stats, and
/// auto_analyze_single staying under 32 KB.
/// </summary>
public sealed class McpHotspotToolsTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly ServerManager _serverManager;
    private readonly LocalDataService _data;
    private readonly int _serverId;
    private long _nextId = 1;

    public McpHotspotToolsTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _data = new LocalDataService(_duckDb);

        _tempDir = Path.Combine(Path.GetTempPath(), "McpHotspots_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(Path.Combine(_tempDir, "config"));

        _serverManager = new ServerManager(Path.Combine(_tempDir, "config"));
        var server = new ServerConnection { ServerName = "HotspotServer", DisplayName = "HotspotServer" };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true); }
        catch { /* best-effort cleanup */ }
    }

    private static DateTime Naive(DateTime utc) => DateTime.SpecifyKind(utc.AddTicks(-(utc.Ticks % 10)), DateTimeKind.Unspecified);

    private async Task SeedTempDbAsync(
        DateTime atUtc,
        double reservedMb,
        double unallocatedMb,
        double versionStoreMb = 10,
        double? logTotalMb = 1000,
        double? logUsedMb = 100,
        double? logUsedPct = 10,
        string? logReuseWait = "NOTHING",
        int? holderSpid = null,
        DateTime? holderBeginUtc = null,
        long? holderBytesUsed = null,
        string? holderLogin = null,
        string? holderProgram = null,
        string? holdupReason = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO tempdb_stats (
    collection_id, collection_time, server_id, server_name,
    user_object_reserved_mb, internal_object_reserved_mb, version_store_reserved_mb,
    total_reserved_mb, unallocated_mb, total_sessions_using_tempdb,
    top_session_id, top_session_tempdb_mb,
    log_total_mb, log_used_mb, log_used_percent, log_reuse_wait_desc, log_truncation_holdup_reason,
    holder_session_id, holder_login_name, holder_program_name, holder_begin_time,
    holder_log_bytes_used, holder_log_bytes_reserved
) VALUES (
    $1, $2, $3, 'HotspotServer',
    $4, $5, $6,
    $7, $8, 5,
    55, $9,
    $10, $11, $12, $13, $14,
    $15, $16, $17, $18,
    $19, $19
)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = Naive(atUtc) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.5 });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.4 });
        cmd.Parameters.Add(new DuckDBParameter { Value = versionStoreMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = unallocatedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = reservedMb * 0.5 });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logTotalMb ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logUsedMb ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logUsedPct ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)logReuseWait ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holdupReason ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderSpid ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderLogin ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderProgram ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = holderBeginUtc.HasValue ? Naive(holderBeginUtc.Value) : DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)holderBytesUsed ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedQuerySnapshotAsync(
        DateTime atUtc,
        int sessionId,
        int requestId,
        double tempDbCurrentMb,
        double tranLogUsedMb,
        string queryHash,
        string queryText,
        string loginName = "app_user",
        string programName = "MyApp")
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name,
    session_id, request_id, database_name, login_name, host_name, program_name,
    status, wait_type, total_elapsed_time_ms, cpu_time_ms,
    tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
    open_transaction_count, query_hash, query_text
) VALUES (
    $1, $2, $3, 'HotspotServer',
    $4, $5, 'AppDb', $6, 'app-host', $7,
    'running', 'PAGELATCH_UP', 5000, 1200,
    $8, $8, $9,
    1, $10, $11
)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = Naive(atUtc) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = sessionId });
        cmd.Parameters.Add(new DuckDBParameter { Value = requestId });
        cmd.Parameters.Add(new DuckDBParameter { Value = loginName });
        cmd.Parameters.Add(new DuckDBParameter { Value = programName });
        cmd.Parameters.Add(new DuckDBParameter { Value = tempDbCurrentMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = tranLogUsedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryHash });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryText });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task SeedDefaultTraceEventAsync(DateTime atUtc, string eventName)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var conn = _duckDb.CreateConnection();
        await conn.OpenAsync();
        using var cmd = conn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, database_name)
VALUES ($1, $2, $3, 'HotspotServer', $2, $4, 'tempdb')";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = Naive(atUtc) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = eventName });
        await cmd.ExecuteNonQueryAsync();
    }

    [Fact]
    public async Task FindHotspots_Applies9247Gate_AndDurationWeighting()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));
        /* Bucket 1 (T-45m): NOTHING log wait with 90% used, no holder, no growth -> ignored under LOG focus */
        await SeedTempDbAsync(anchor.AddMinutes(-45), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 900, logUsedPct: 90, logReuseWait: "NOTHING");
        /* Bucket 2 (T-30m): single-bucket ACTIVE_TRANSACTION blip at 80% used */
        await SeedTempDbAsync(anchor.AddMinutes(-30), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 800, logUsedPct: 80, logReuseWait: "ACTIVE_TRANSACTION");
        /* Buckets 3-5 (T-18m, T-13m, T-8m): sustained 3-bucket ACTIVE_TRANSACTION at 80% used -> must outrank single blip */
        await SeedTempDbAsync(anchor.AddMinutes(-18), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 800, logUsedPct: 80, logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 88, holderBeginUtc: anchor.AddMinutes(-25), holderBytesUsed: 600_000_000, holderLogin: "etl_user");
        await SeedTempDbAsync(anchor.AddMinutes(-13), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 800, logUsedPct: 80, logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 88, holderBeginUtc: anchor.AddMinutes(-25), holderBytesUsed: 650_000_000, holderLogin: "etl_user");
        await SeedTempDbAsync(anchor.AddMinutes(-8), reservedMb: 100, unallocatedMb: 900, logTotalMb: 1000, logUsedMb: 800, logUsedPct: 80, logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 88, holderBeginUtc: anchor.AddMinutes(-25), holderBytesUsed: 700_000_000, holderLogin: "etl_user");

        var json = await McpHotspotTools.FindHotspots(
            _data, _serverManager, area: "tempdb", server_name: "HotspotServer",
            hours_back: 2, as_of: HotspotPayloads.FormatUtc(anchor),
            bucket_minutes: 5, top: 20, focus: "LOG", auto_analyze_single: false);

        using var doc = JsonDocument.Parse(json);
        var buckets = doc.RootElement.GetProperty("buckets");
        Assert.Equal(2, buckets.GetArrayLength());
        Assert.Equal(3, buckets[0].GetProperty("duration_buckets").GetInt32());
        Assert.Equal(1, buckets[1].GetProperty("duration_buckets").GetInt32());
        Assert.True(buckets[0].GetProperty("severity_score").GetInt32() > buckets[1].GetProperty("severity_score").GetInt32());
    }

    [Fact]
    public async Task AnalyzeWindow_CollapsesMarsRows_RespectsSessionFilter_AndReportsRetentionTruncation()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));
        var winStart = anchor.AddMinutes(-15);
        var t1 = winStart.AddMinutes(3);
        var t2 = winStart.AddMinutes(8);

        /* Earlier tempdb_stats row to establish older retention than query_snapshots */
        await SeedTempDbAsync(winStart.AddHours(-6), reservedMb: 200, unallocatedMb: 800);
        await SeedTempDbAsync(t1, reservedMb: 850, unallocatedMb: 150, logTotalMb: 1000, logUsedMb: 750, logUsedPct: 75, logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 51, holderBeginUtc: t1.AddMinutes(-5), holderBytesUsed: 300_000_000, holderLogin: "loginA");
        await SeedTempDbAsync(t2, reservedMb: 920, unallocatedMb: 80, logTotalMb: 1000, logUsedMb: 850, logUsedPct: 85, logReuseWait: "ACTIVE_TRANSACTION", holderSpid: 77, holderBeginUtc: t2.AddMinutes(-5), holderBytesUsed: 500_000_000, holderLogin: "loginB");

        /* MARS double-count test: TWO rows for (t2, session 51) with request_id 0 and 1 -> must collapse to 1 row! */
        await SeedQuerySnapshotAsync(t2, sessionId: 51, requestId: 0, tempDbCurrentMb: 400, tranLogUsedMb: 100, queryHash: "0xMARS", queryText: "SELECT mars_0");
        await SeedQuerySnapshotAsync(t2, sessionId: 51, requestId: 1, tempDbCurrentMb: 400, tranLogUsedMb: 100, queryHash: "0xMARS", queryText: "SELECT mars_1");
        await SeedQuerySnapshotAsync(t2, sessionId: 77, requestId: 0, tempDbCurrentMb: 500, tranLogUsedMb: 300, queryHash: "0xOTHER", queryText: "SELECT other");

        var json = await McpHotspotTools.AnalyzeWindow(
            _data, _serverManager, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(winStart),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: "HotspotServer", session_id: 51, focus: "BOTH");

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;

        /* MARS collapse: 3 raw query_snapshots rows collapsed to 2 per-(collection_time, session_id) rows. */
        Assert.Equal(2, root.GetProperty("coverage").GetProperty("query_snapshots_in_window").GetInt32());

        /* Retention truncation: earliest query_snapshot is t2 > winStart -> window_truncated = true. */
        Assert.True(root.GetProperty("window_truncated").GetBoolean());

        /* Global summary preserves session 77's 920 MB reserved peak despite session_id = 51 filter. */
        Assert.Equal(920.0, root.GetProperty("summary").GetProperty("peak_total_reserved_mb").GetDouble());
        Assert.Equal(2, root.GetProperty("capacity_timeline").GetArrayLength());

        /* Attribution filtered to session 51 and MARS collapsed (sum_tempdb_current_mb_at_peak_snapshot = 400, NOT 800!). */
        var reqs = root.GetProperty("active_requests");
        Assert.Equal(1, reqs.GetArrayLength());
        Assert.Equal(51, reqs[0].GetProperty("session_id").GetInt32());
        Assert.Equal(1, reqs[0].GetProperty("samples").GetInt32());

        var stmts = root.GetProperty("concurrent_statements");
        Assert.Equal(1, stmts.GetArrayLength());
        Assert.Equal(400.0, stmts[0].GetProperty("sum_tempdb_current_mb_at_peak_snapshot").GetDouble());
    }

    [Fact]
    public async Task FindHotspots_AutoAnalyzeSingle_StaysUnder32Kb()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));
        await SeedTempDbAsync(anchor.AddMinutes(-4), reservedMb: 900, unallocatedMb: 100);
        for (int spid = 100; spid < 160; spid++)
        {
            await SeedQuerySnapshotAsync(
                anchor.AddMinutes(-4), spid, 0, tempDbCurrentMb: 100 + spid, tranLogUsedMb: 50,
                queryHash: $"0xH{spid}", queryText: new string('A', 1500) + $" -- {spid}");
        }

        var json = await McpHotspotTools.FindHotspots(
            _data, _serverManager, area: "tempdb", server_name: "HotspotServer",
            hours_back: 1, as_of: HotspotPayloads.FormatUtc(anchor),
            bucket_minutes: 5, top: 20, focus: "DATA", auto_analyze_single: true);

        Assert.True(Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes);
        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("window_analysis", out _));
    }

    /// <summary>
    /// #10373 item 7: an analyze_window over a window with no tempdb, query snapshot or trace rows answers the status word
    /// <c>empty</c> when the tempdb collector ran and found nothing, never a payload of zeros and never an error. The collector's run is
    /// seeded because a read that finds nothing from a collector with no logged run answers <c>unavailable</c>, not <c>empty</c>.
    /// </summary>
    [Fact]
    public async Task AnalyzeWindow_EmptyWindow_AnswersAStatusWord()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));

        using (var readLock = _duckDb.AcquireReadLock())
        using (var conn = _duckDb.CreateConnection())
        {
            await conn.OpenAsync();
            using var seed = conn.CreateCommand();
            seed.CommandText = @"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status)
VALUES ($1, $2, 'HotspotServer', 'tempdb_stats', $3, 12, 'SUCCESS')";
            seed.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
            seed.Parameters.Add(new DuckDBParameter { Value = _serverId });
            seed.Parameters.Add(new DuckDBParameter { Value = anchor.AddMinutes(-1) });
            await seed.ExecuteNonQueryAsync();
        }

        var json = await McpHotspotTools.AnalyzeWindow(
            _data, _serverManager, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(anchor.AddMinutes(-15)),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: "HotspotServer");

        using var doc = JsonDocument.Parse(json);
        Assert.True(doc.RootElement.TryGetProperty("status", out var status), $"an empty window must answer a status word: {json}");
        Assert.Equal("empty", status.GetString());
    }

    /// <summary>#10373 item 3: 21 quiet snapshots of 1000 sessions (more rows than the 20,000-row cap), then one newest snapshot holding the peak.</summary>
    [Fact]
    public async Task QuerySnapshotCap_KeepsThePeakSnapshotThatIsNewest_InTheReaderAndInAnalyzeWindow()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));
        var winStart = anchor.AddHours(-3);

        using (var readLock = _duckDb.AcquireReadLock())
        using (var conn = _duckDb.CreateConnection())
        {
            await conn.OpenAsync();
            using var cmd = conn.CreateCommand();
            cmd.CommandText = @"
INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name,
    session_id, request_id, database_name, login_name, host_name, program_name,
    status, wait_type, total_elapsed_time_ms, cpu_time_ms,
    tempdb_current_mb, tempdb_allocations_mb, tran_log_used_mb,
    open_transaction_count, query_hash, query_text)
SELECT
    10000000 + g * 10000 + s, CAST($1 AS TIMESTAMP) - to_minutes(CAST(60 + g AS INTEGER)), $2, 'HotspotServer',
    CAST(s AS INTEGER), 0, 'AppDb', 'app_user', 'app-host', 'MyApp',
    'running', 'PAGELATCH_UP', 5000, 1200,
    1, 1, 0,
    1, '0xQUIET', 'SELECT 1'
FROM range(1, 22) AS t(g), range(1, 1001) AS u(s)";
            cmd.Parameters.Add(new DuckDBParameter { Value = anchor });
            cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
            await cmd.ExecuteNonQueryAsync();
        }

        /* The peak: one session holding 5000 MB at the newest snapshot of the window. */
        await SeedQuerySnapshotAsync(anchor.AddMinutes(-5), sessionId: 9999, requestId: 0, tempDbCurrentMb: 5000, tranLogUsedMb: 0, queryHash: "0xPEAK", queryText: "SELECT peak");
        await SeedTempDbAsync(anchor.AddMinutes(-5), reservedMb: 900, unallocatedMb: 100);

        var rows = await _data.GetHotspotCollapsedQuerySnapshotsAsync(_serverId, winStart, anchor);

        /* One row past the cap tells the payload the cut happened, and the cut kept the peak first. */
        Assert.Equal(HotspotPayloads.MaxCollapsedQuerySnapshotRows + 1, rows.Count);
        Assert.Equal(9999, rows[0].SessionId);
        Assert.Equal(5000.0, rows[0].TempDbCurrentMb);

        var json = await McpHotspotTools.AnalyzeWindow(
            _data, _serverManager, area: "tempdb",
            start_utc: HotspotPayloads.FormatUtc(winStart),
            end_utc: HotspotPayloads.FormatUtc(anchor),
            server_name: "HotspotServer");

        using var doc = JsonDocument.Parse(json);
        var root = doc.RootElement;
        Assert.True(root.GetProperty("coverage").GetProperty("query_snapshots_truncated").GetBoolean());

        var requests = root.GetProperty("active_requests");
        Assert.Equal(9999, requests[0].GetProperty("session_id").GetInt32());
        Assert.Equal(5000.0, requests[0].GetProperty("peak_tempdb_current_mb").GetDouble());

        var statements = root.GetProperty("concurrent_statements");
        Assert.Equal("0xPEAK", statements[0].GetProperty("query_hash").GetString());
        Assert.Equal(5000.0, statements[0].GetProperty("sum_tempdb_current_mb_at_peak_snapshot").GetDouble());
    }

    /// <summary>#10373 item 4: the probe answers the start when retention reaches it, and the real earliest time when it does not.</summary>
    [Fact]
    public async Task RetentionProbes_AnswerTheStartWhenRetentionReachesIt_AndTheRealEarliestWhenItDoesNot()
    {
        var start = Naive(DateTime.UtcNow.AddHours(-6));
        var early = start.AddHours(-12); // within the probe's one-day bound before the start
        var late = start.AddHours(1);

        await SeedTempDbAsync(early, reservedMb: 200, unallocatedMb: 800);
        await SeedTempDbAsync(late, reservedMb: 200, unallocatedMb: 800);
        await SeedQuerySnapshotAsync(early, 51, 0, 1, 0, "0xA", "SELECT 1");
        await SeedQuerySnapshotAsync(late, 51, 0, 1, 0, "0xA", "SELECT 1");

        /* Retention reaches back past the window start: the answer is not later than the start. */
        var reachesTempDb = await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, _serverId, start);
        var reachesSnapshots = await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestQuerySnapshotHotSql, LocalDataService.HotspotEarliestQuerySnapshotTimeSql, _serverId, start);
        Assert.NotNull(reachesTempDb);
        Assert.NotNull(reachesSnapshots);
        Assert.True(reachesTempDb <= start);
        Assert.True(reachesSnapshots <= start);

        /* Retention begins after the window start: the answer is the real earliest time. */
        var beforeEverything = early.AddHours(-10);
        var lateTempDb = await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, _serverId, beforeEverything);
        var lateSnapshots = await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestQuerySnapshotHotSql, LocalDataService.HotspotEarliestQuerySnapshotTimeSql, _serverId, beforeEverything);
        Assert.Equal(early, lateTempDb);
        Assert.Equal(early, lateSnapshots);

        /* The probe stops a day before the start: rows older than that do not count as retention reaching it, so a start more
           than a day after the newest row has no coverage to report (no row at or after it either). */
        var farPastEveryRow = late.AddHours(25);
        Assert.Null(await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, _serverId, farPastEveryRow));
        Assert.Null(await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestQuerySnapshotHotSql, LocalDataService.HotspotEarliestQuerySnapshotTimeSql, _serverId, farPastEveryRow));

        /* A server with no rows at all is still null, not a start. */
        var none = await _data.GetHotspotEarliestTimeAsync(
            LocalDataService.HotspotEarliestTempDbHotSql, LocalDataService.HotspotEarliestTempDbTimeSql, 777_777, start);
        Assert.Null(none);
    }

    /// <summary>Minor 3 of #10373: an auto-shrink is not a growth event.</summary>
    [Fact]
    public async Task DefaultTraceGrowthEvents_DropAutoShrinks_AndKeepAutoGrows()
    {
        var anchor = Naive(DateTime.UtcNow.AddMinutes(-2));
        await SeedDefaultTraceEventAsync(anchor.AddHours(-2), "Data File Auto Grow");
        await SeedDefaultTraceEventAsync(anchor.AddHours(-1), "Data File Auto Shrink");

        var events = await _data.GetHotspotTempDbDefaultTraceEventsAsync(_serverId, anchor.AddHours(-3), anchor, ServerClock.Utc);

        var grow = Assert.Single(events);
        Assert.Equal("Data File Auto Grow", grow.EventName);
    }
}
