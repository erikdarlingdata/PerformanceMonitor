/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10168: Lite's <c>get_blocked_process_reports</c> and <c>get_blocked_process_xml</c> listed a parallel query's threads waiting
/// on their own session (the same non-zero spid on both sides) as blocking events with nothing on the row, while the counting
/// reads (#6663) left them out. The raw rows stay, each carries <c>self_wait</c>, and the envelope counts them. The flag is
/// <c>BlockingWaits.SelfWaitSql</c>, the text <c>NotSelfWaitSql</c> negates, so the two are checked on the same stored rows.
/// </summary>
public sealed class BlockingSelfWaitMarkerTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "BlockingSelfWaitSrv";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly LocalDataService _service;
    private DuckDBConnection? _seedConn;
    private long _nextId = 930000;
    private readonly DateTime _anchor = new(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, DateTime.UtcNow.Minute, 0, DateTimeKind.Utc);

    public BlockingSelfWaitMarkerTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _service = new LocalDataService(_duckDb);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-selfwait-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private DateTime Minute(int minutesAgo) => DateTime.SpecifyKind(_anchor.AddMinutes(-minutesAgo), DateTimeKind.Unspecified);

    /// <summary>XE reports: a parallel self-wait (93 on both sides, ecid 2 waiting on ecid 1) at -5 min, a real wait (101 by 901) at -6
    /// and a report that named no session (0, 0) at -7. DMV snapshots no report covers: a self-wait (55 on both sides) at -20 and a
    /// real pair (301 by 60) at -21.</summary>
    private async Task SeedAsync()
    {
        foreach (var (minutes, blocked, blockedEcid, blocking, blockingEcid) in new[] { (5, 93, 2, 93, 1), (6, 101, 0, 901, 0), (7, 0, 0, 0, 0) })
        {
            await ExecAsync(@"
INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, database_name,
     blocked_spid, blocked_ecid, blocking_spid, blocking_ecid, wait_time_ms, lock_mode, blocked_sql_text, blocking_sql_text,
     blocked_process_report_xml, contentious_object)
VALUES ($1, $2, $3, $4, $5, 'DbA', $6, $7, $8, $9, 68000, 'X', 'SELECT 1', 'UPDATE T SET x = 1', '<blocked-process-report/>', 'dbo.T')",
                _nextId++, Minute(minutes), _serverId, ServerName, Minute(minutes), blocked, blockedEcid, blocking, blockingEcid);
        }

        foreach (var (minutes, blocked, blocking) in new[] { (20, 55, 55), (21, 301, 60) })
        {
            await ExecAsync(@"
INSERT INTO dmv_blocking_snapshots
    (collection_id, collection_time, server_id, server_name, monitor_loop, event_time, database_name,
     blocked_spid, blocking_spid, wait_time_ms, lock_mode, blocking_status, contentious_object, blocked_sql_text, blocking_sql_text)
VALUES ($1, $2, $3, $4, -1, $5, 'DbA', $6, $7, 3000, 'S', 'suspended', 'dbo.U', 'SELECT 2', 'WAITFOR DELAY ''00:01''')",
                _nextId++, Minute(minutes), _serverId, ServerName, Minute(minutes), blocked, blocking);
        }
    }

    [Fact]
    public async Task Reader_FlagsAParallelSelfWait_OnBothArms_AndLeavesARealWaitUnflagged()
    {
        await SeedAsync();

        var rows = await _service.GetRecentBlockedProcessReportsAsync(_serverId, 4);

        Assert.Equal(5, rows.Count);
        Assert.Equal(new[] { 55, 93 }, rows.Where(r => r.SelfWait).Select(r => r.BlockedSpid).OrderBy(s => s).ToArray());
        Assert.All(rows.Where(r => r.SelfWait), r => Assert.Equal(r.BlockedSpid, r.BlockingSpid));
        /* A real wait, a report that named no session (0, 0) and an ordinary DMV pair stay false. */
        Assert.Equal(3, rows.Count(r => !r.SelfWait));
    }

    /* #13737: a snapshot row does not collect these four figures, a report that says 0 keeps its 0. */
    [Fact]
    public async Task Tool_LogAndTransactionCount_AreNullOnASnapshotRow_AndZeroOnAReportThatSaysZero()
    {
        await SeedAsync();
        await ExecAsync("UPDATE blocked_process_reports SET blocked_log_used = 0, blocked_transaction_count = 0, blocked_priority = 0");

        var root = JsonDocument.Parse(await McpBlockingTools.GetBlockedProcessReports(_service, _serverManager, ServerName, limit: 50)).RootElement;
        var rows = root.GetProperty("reports").EnumerateArray().ToLookup(r => r.GetProperty("blocked_spid").GetInt32());

        var snapshot = rows[301].Single();
        Assert.Equal(JsonValueKind.Null, snapshot.GetProperty("blocked_log_used").ValueKind);
        Assert.Equal(JsonValueKind.Null, snapshot.GetProperty("blocked_transaction_count").ValueKind);
        Assert.Equal(JsonValueKind.Null, snapshot.GetProperty("blocked_priority").ValueKind);
        Assert.Equal(JsonValueKind.Null, snapshot.GetProperty("blocking_priority").ValueKind);
        var report = rows[101].Single();
        Assert.Equal(0, report.GetProperty("blocked_priority").GetInt32());
        Assert.Equal(JsonValueKind.Null, report.GetProperty("blocking_priority").ValueKind);
        Assert.Equal(0, report.GetProperty("blocked_log_used").GetInt64());
        Assert.Equal(0, report.GetProperty("blocked_transaction_count").GetInt32());
    }

    [Fact]
    public async Task Flag_AndTheCountingReadsPredicate_AgreeOnTheSameStoredRows()
    {
        await SeedAsync();

        var kept = new List<int>();
        using (var readLock = _duckDb.AcquireReadLock())
        {
            var connection = await SeedConnectionAsync();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $"SELECT blocked_spid FROM blocked_process_reports WHERE server_id = {_serverId} AND {BlockingWaits.NotSelfWaitSql} ORDER BY blocked_spid";
            using var reader = await cmd.ExecuteReaderAsync();
            while (await reader.ReadAsync()) kept.Add(reader.GetInt32(0));
        }

        var rows = await _service.GetRecentBlockedProcessReportsAsync(_serverId, 4, xmlOnly: true);
        Assert.Equal(kept, rows.Where(r => !r.SelfWait).Select(r => r.BlockedSpid).OrderBy(s => s).ToList());
    }

    [Fact]
    public async Task Tools_MarkEachRow_AndTheEnvelopeCountsTheMarkedRows()
    {
        await SeedAsync();

        var root = JsonDocument.Parse(await McpBlockingTools.GetBlockedProcessReports(_service, _serverManager, ServerName, limit: 50)).RootElement;
        Assert.Equal(5, root.GetProperty("reports_returned").GetInt32());
        Assert.Equal(2, root.GetProperty("self_wait_count").GetInt32());
        Assert.Equal(2, root.GetProperty("reports").EnumerateArray().Count(r => r.GetProperty("self_wait").GetBoolean()));

        var xml = JsonDocument.Parse(await McpBlockingTools.GetBlockedProcessXml(_service, _serverManager, ServerName, limit: 50)).RootElement;
        Assert.Equal(3, xml.GetProperty("reports_returned").GetInt32());
        Assert.Equal(1, xml.GetProperty("self_wait_count").GetInt32());
        Assert.Equal(1, xml.GetProperty("reports").EnumerateArray().Count(r => r.GetProperty("self_wait").GetBoolean()));
    }

    private async Task<DuckDBConnection> SeedConnectionAsync()
    {
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        return _seedConn;
    }

    private async Task ExecAsync(string sql, params object?[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        var connection = await SeedConnectionAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }
}
