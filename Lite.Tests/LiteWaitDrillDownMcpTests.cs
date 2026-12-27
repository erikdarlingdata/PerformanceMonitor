/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12805: <c>get_active_queries</c> with <c>related</c> answers as the wait drill-down window does.</summary>
public sealed class LiteWaitDrillDownMcpTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "WaitDrillDownSrv";
    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly DateTime _stamp;
    private long _nextId = 1;

    public LiteWaitDrillDownMcpTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-waitdrill-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, DisplayName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        var now = DateTime.UtcNow;
        _stamp = DateTime.SpecifyKind(new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond)).AddMinutes(-2), DateTimeKind.Unspecified);
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Fact]
    public async Task LockWait_WithRelated_AnswersTheHeadBlocker_AndWithoutItTheWaiter()
    {
        await InsertAsync(91, null, 0, 10, 64);
        await InsertAsync(92, "LCK_M_X", 91, 20, 0);

        var related = await ReadAsync("LCK_M_X", related: true);
        Assert.Equal("head_blockers", related.GetProperty("wait_view").GetProperty("kind").GetString());
        var head = Assert.Single(related.GetProperty("queries").EnumerateArray());
        Assert.Equal(91, head.GetProperty("session_id").GetInt32());
        Assert.Equal(1, head.GetProperty("blocked_session_count").GetInt32());
        Assert.Equal("Head SPID 91 blocking 1 session", head.GetProperty("blocking_path").GetString());
        Assert.Equal(64, head.GetProperty("requested_memory_mb").GetDouble());

        var plain = await ReadAsync("LCK_M_X", related: false);
        Assert.False(plain.TryGetProperty("wait_view", out _));
        var waiter = Assert.Single(plain.GetProperty("queries").EnumerateArray());
        Assert.Equal(92, waiter.GetProperty("session_id").GetInt32());
        Assert.False(waiter.TryGetProperty("requested_memory_mb", out _));
    }

    [Fact]
    public async Task UncapturableWait_WithRelated_ReturnsEveryRow_SortedAsTheWindowSorts()
    {
        await InsertAsync(81, "CXPACKET", 0, 10, 0);
        await InsertAsync(82, null, 0, 500, 0, minutesEarlier: 1);

        var related = await ReadAsync("THREADPOOL", related: true);
        var view = related.GetProperty("wait_view");
        Assert.Equal("uncapturable", view.GetProperty("kind").GetString());
        Assert.Equal("cpu_time_ms", view.GetProperty("sorted_by").GetString());
        Assert.Equal(new[] { 82, 81 }, related.GetProperty("queries").EnumerateArray().Select(q => q.GetProperty("session_id").GetInt32()));
        Assert.Equal(JsonValueKind.Null, related.GetProperty("filters_applied").GetProperty("wait_type").ValueKind);
    }

    /// <summary>#13459: two requests of one session, one of them blocked, a head that runs nothing, and more rows than the caps.</summary>
    [Fact]
    public async Task TwoRequestsOfASession_AHeadWithoutARequest_AndTheHighestRowsPastTheCap()
    {
        await InsertAsync(60, null, 0, 90000, 10, minutesEarlier: 50);
        await InsertAsync(60, null, 0, 80000, 20, minutesEarlier: 50, requestId: 1);
        await InsertAsync(61, "LCK_M_X", 62, 5, 0, minutesEarlier: 50);
        await InsertAsync(62, "LCK_M_S", 63, 5, 0, minutesEarlier: 50);
        await InsertCheapRowsAsync(2100);

        var cpu = await ReadAsync("SOS_SCHEDULER_YIELD", related: true, limit: 2);
        Assert.Equal(new[] { (60, 10d), (60, 20d) },
            cpu.GetProperty("queries").EnumerateArray().Select(q => (q.GetProperty("session_id").GetInt32(), q.GetProperty("requested_memory_mb").GetDouble())));
        Assert.Contains("1,000", cpu.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);

        var locks = await ReadAsync("LCK_M_X", related: true);
        var head = Assert.Single(locks.GetProperty("queries").EnumerateArray());
        Assert.Equal(63, head.GetProperty("session_id").GetInt32());
        Assert.Equal("no running request", head.GetProperty("status").GetString());

        /* The window's own reads over the same rows. */
        var service = new LocalDataService(_duckDb);
        var ranked = await service.GetAllQuerySnapshotsInRangeAsync(_serverId, hoursBack: 1, sortProperty: "CpuTimeMs");
        Assert.Equal(2000, ranked.Count);
        Assert.Equal(2104, ranked[0].MatchedRowCount);
        Assert.Equal(new[] { (60, 0), (60, 1) }, ranked.Take(2).Select(r => (r.SessionId, r.RequestId)));
        var (_, heads) = await service.GetHeadBlockersAsync(_serverId, "LCK_M_X", hoursBack: 1);
        Assert.Equal((63, "no running request", 1), heads.Select(h => (h.SessionId, h.Status, h.BlockedSessionCount)).Single());
    }

    private async Task InsertCheapRowsAsync(int count)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, request_id)
SELECT 100000 + n, $1 - to_seconds(n), $2, $3, 1000 + n, 'TestDb', 'SELECT 1', 'running', 0, 10, 0 FROM range({count}) AS t(n)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _stamp });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>#13459: the chain walk itself, for the shapes a snapshot can hold.</summary>
    [Theory]
    [InlineData("1>2 2>3 3>0", "3:2")]       /* a running head, both sessions below it counted */
    [InlineData("1>2 2>0 2>3", "3:2")]       /* one request of 2 runs and the other waits for 3, which has none */
    [InlineData("1>2 2>3 2>4 3>0 4>0", "3:2 4:2")] /* two requests of 2 wait for different sessions */
    [InlineData("1>2 2>1", "")]              /* a cycle has no head */
    [InlineData("1>1", "")]                  /* a session that names itself is not blocked by another */
    [InlineData("1>2 2>-2", "-2:2")]         /* an orphaned distributed transaction holds the lock */
    [InlineData("1>2 2>-5", "2:1")]          /* a latch without a known owner is no blocker */
    public void ChainWalk_NamesOnlySessionsThatAreNotBlocked(string requests, string expected)
    {
        var rows = requests.Split(' ').Select(r => r.Split('>')).Select(r => new PerformanceMonitor.Common.WaitDrillDownHelper.SnapshotInfo
        {
            CollectionTime = _stamp,
            SessionId = int.Parse(r[0], System.Globalization.CultureInfo.InvariantCulture),
            BlockingSessionId = int.Parse(r[1], System.Globalization.CultureInfo.InvariantCulture),
        }).ToList();
        var heads = PerformanceMonitor.Common.WaitDrillDownHelper.WalkBlockingChains(rows.Where(r => r.BlockingSessionId != 0), rows);
        Assert.Equal(expected, string.Join(' ', heads.OrderBy(h => h.SessionId).Select(h => $"{h.SessionId}:{h.BlockedSessionCount}")));
    }

    private async Task<JsonElement> ReadAsync(string waitType, bool related, int limit = 25)
    {
        var json = await McpSessionTools.GetActiveQueries(new LocalDataService(_duckDb), _serverManager, ServerName, wait_type: waitType, related: related, limit: limit);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private async Task InsertAsync(int sessionId, string? waitType, int blockedBy, long cpuMs, double requestedMb, int minutesEarlier = 0, int requestId = 0)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
    blocking_session_id, wait_type, cpu_time_ms, request_id, requested_memory_mb)
VALUES ($1, $2, $3, $4, $5, 'TestDb', 'SELECT 1', 'suspended', $6, $7, $8, $10, $9)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = _stamp.AddMinutes(-minutesEarlier) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = sessionId });
        cmd.Parameters.Add(new DuckDBParameter { Value = blockedBy });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)waitType ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = cpuMs });
        cmd.Parameters.Add(new DuckDBParameter { Value = requestedMb });
        cmd.Parameters.Add(new DuckDBParameter { Value = requestId });
        await cmd.ExecuteNonQueryAsync();
    }
}
