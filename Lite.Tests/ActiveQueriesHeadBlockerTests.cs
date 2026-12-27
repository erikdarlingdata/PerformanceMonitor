/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// The Active Queries grid keeps a head blocker whose current statement is a <c>WAITFOR</c>: the classic head blocker is a session sitting in
/// <c>WAITFOR</c> with an open transaction, and a grid that trims every <c>WAITFOR</c> row shows the victim with a blocking session id that is
/// on no row. The grid read keeps the row when another row of the SAME capture names it as its blocker, as the MCP page read does, and still
/// drops an idle <c>WAITFOR</c> shell nothing waits on.
/// </summary>
public sealed class ActiveQueriesHeadBlockerTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "TestServer";
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _dataService;
    private readonly int _serverId;
    private long _nextId = -1;
    private DuckDBConnection? _seedConn;

    public ActiveQueriesHeadBlockerTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _dataService = new LocalDataService(_duckDb);
        var server = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose() => _seedConn?.Dispose();

    private const int Head = 60;
    private const int Victim = 61;
    private const int IdleShell = 62;
    private const int Reader = 63;

    /* One capture five minutes ago: the WAITFOR head holding the lock, its victim, an idle WAITFOR shell nothing waits on, and a plain reader.
       An older capture holds the same shell session id blocking nobody, so a head is judged within its own capture and not across the window. */
    private async Task SeedAsync()
    {
        var now = DateTime.UtcNow;
        var at = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc).AddMinutes(-5);
        await InsertAsync(at, Head, "WAITFOR DELAY '00:10:00'", blockedBy: 0);
        await InsertAsync(at, Victim, "SELECT [v] FROM [dbo].[walk_rows] WHERE [id]=@1", blockedBy: Head);
        await InsertAsync(at, IdleShell, "WAITFOR DELAY '00:10:00'", blockedBy: 0);
        await InsertAsync(at, Reader, "SELECT 1", blockedBy: 0);
        await InsertAsync(at.AddMinutes(-1), Head, "WAITFOR DELAY '00:10:00'", blockedBy: 0);
    }

    private Task InsertAsync(DateTime at, int session, string text, int blockedBy, string database = "TestDb", string? wait = null, string program = "Orders.Api") => ExecAsync(@"
INSERT INTO query_snapshots
    (collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
     blocking_session_id, wait_type, cpu_time_ms, total_elapsed_time_ms, program_name, request_id)
VALUES ($1, $2, $3, $4, $5, $9, $6, 'suspended', $7, $8, 10, 300000, $10, 0)",
        _nextId--, DateTime.SpecifyKind(at, DateTimeKind.Unspecified), _serverId, ServerName, session, text, blockedBy, wait ?? (blockedBy > 0 ? "LCK_M_S" : null), database, program);

    [Fact]
    public async Task TheGridRead_KeepsTheWaitforHeadBlocker_AndDropsTheIdleShell()
    {
        await SeedAsync();

        var rows = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1);
        var newest = rows.Max(r => r.CollectionTime);
        var sessions = rows.Where(r => r.CollectionTime == newest).Select(r => r.SessionId).OrderBy(s => s).ToArray();

        Assert.Equal(new[] { Head, Victim, Reader }, sessions);
        Assert.DoesNotContain(rows, r => r.CollectionTime < newest);
    }

    [Fact]
    public async Task TheGridRead_ShowsTheSameRowsAsThePageRead()
    {
        await SeedAsync();

        var grid = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1);
        var (page, _) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 100);

        Assert.Equal(
            page.Select(r => (r.CollectionTime, r.SessionId)).OrderBy(k => k).ToArray(),
            grid.Select(r => (r.CollectionTime, r.SessionId)).OrderBy(k => k).ToArray());
    }

    /// <summary>#13797: the WAITFOR rule reads any letter case, for the idle shell and for the head blocker that stays.</summary>
    [Fact]
    public async Task WaitforInAnyCase_DropsTheIdleShells_AndKeepsTheHead()
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        await InsertAsync(at, Head, "waitfor delay '00:10:00'", blockedBy: 0);
        await InsertAsync(at, Victim, "SELECT 1", blockedBy: Head);
        await InsertAsync(at, IdleShell, "waitfor delay '00:10:00'", blockedBy: 0);
        await InsertAsync(at, Reader, "SELECT 2", blockedBy: 0);
        await InsertAsync(at, Reader + 1, "WaitFor Delay '00:10:00'", blockedBy: 0);
        await InsertAsync(at, Reader + 2, "WAITFOR DELAY '00:10:00'", blockedBy: 0);

        var grid = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1);
        var (page, _) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 100);

        Assert.Equal(new[] { Head, Victim, Reader }, grid.Select(r => r.SessionId).Order());
        Assert.Equal(new[] { Head, Victim, Reader }, page.Select(r => r.SessionId).Order());
    }

    /// <summary>#13804: the strip's sums are the list's rows, whatever the picked databases and the monitor switch, and the wait drill-down takes those sessions too.</summary>
    [Fact]
    public async Task TheStripAndTheWaitDrillDown_TakeTheListsSessions()
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        await InsertAsync(at, Head, "waitfor delay '00:10:00'", blockedBy: 0, wait: "WAITFOR");
        await InsertAsync(at, Victim, "SELECT 1", blockedBy: Head, "OtherDb");
        await InsertAsync(at, IdleShell, "WAITFOR DELAY '00:10:00'", blockedBy: 0, wait: "WAITFOR");
        await InsertAsync(at, Reader, "SELECT 2", blockedBy: 0);
        await InsertAsync(at, Reader + 1, "waitfor delay '00:10:00'", blockedBy: 0, "OtherDb", wait: "WAITFOR");
        await InsertAsync(at, Reader + 2, "SELECT 3", blockedBy: 0, program: PerformanceMonitor.Common.MonitorApplicationNames.Darling);
        await InsertAsync(at, Reader + 3, null!, blockedBy: 0);
        await InsertAsync(at.AddMinutes(-1), Head, "WAITFOR DELAY '00:10:00'", blockedBy: 0, wait: "WAITFOR");

        foreach (var (databases, includeMonitor, expected) in new (string[]?, bool, int[])[]
        {
            (null, false, [Head, Victim, Reader, Reader + 3]),
            (null, true, [Head, Victim, Reader, Reader + 2, Reader + 3]),
            (["TestDb"], false, [Head, Reader, Reader + 3]),
        })
        {
            var list = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1, databaseNames: databases, includeMonitor: includeMonitor);
            var strip = await _dataService.GetActiveQuerySlicerDataAsync(_serverId, 1, databaseNames: databases, includeMonitor: includeMonitor);
            Assert.Equal(expected, list.Select(r => r.SessionId).Order());
            Assert.Equal(list.Count, strip.Sum(b => b.SessionCount));
            Assert.Equal(list.Sum(r => r.TotalElapsedTimeMs), strip.Sum(b => b.TotalElapsed));
            Assert.Equal(list.Sum(r => r.CpuTimeMs), strip.Sum(b => b.TotalCpu));
        }

        var byWait = Assert.Single(await _dataService.GetQuerySnapshotsByWaitTypeAsync(_serverId, "WAITFOR", hoursBack: 1));
        Assert.Equal((Head, 1L, 1), (byWait.SessionId, byWait.MatchedRowCount, byWait.BlockedSessionCount));
        var inRange = await _dataService.GetAllQuerySnapshotsInRangeAsync(_serverId, hoursBack: 1);
        Assert.Equal(new[] { Head, Victim, Reader, Reader + 3 }, inRange.Select(r => r.SessionId).Order());
        Assert.All(inRange, r => Assert.Equal(4, r.MatchedRowCount));
    }

    [Fact]
    public async Task ARowWithNoQueryText_IsInBothReads()
    {
        await InsertAsync(DateTime.UtcNow.AddMinutes(-5), Reader, text: null!, blockedBy: 0);

        var grid = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1);
        var (page, _) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 100);

        Assert.Equal(Reader, Assert.Single(grid).SessionId);
        Assert.Equal(Reader, Assert.Single(page).SessionId);
    }

    /// <summary>
    /// #13661: each database of an Azure SQL Database server numbers its own sessions, so only the session of the victim's own database is
    /// its head blocker, in both reads and in the blocking chain. On every other engine a blocker can be in another database.
    /// </summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task AHeadBlocker_IsInItsVictimsDatabase_OnlyOnAzureSqlDatabase(int edition)
    {
        var at = DateTime.UtcNow.AddMinutes(-5);
        await ExecAsync(
            "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES (1, $1, $2, $3, 'E', '16.0.1000.6', 'RTM', $4, 0)",
            DateTime.SpecifyKind(at, DateTimeKind.Unspecified), _serverId, ServerName, edition);
        await InsertAsync(at, Head, "WAITFOR DELAY '00:10:00'", blockedBy: 0, "alpha");
        await InsertAsync(at, Head, "WAITFOR DELAY '00:10:00'", blockedBy: 0, "beta");
        await InsertAsync(at, Victim, "SELECT 1", blockedBy: Head, "beta");

        var expected = edition == 5 ? new[] { "beta" } : new[] { "alpha", "beta" };
        var grid = await _dataService.GetLatestQuerySnapshotsAsync(_serverId, hoursBack: 1);
        var (page, _) = await _dataService.GetActiveQueriesPageAsync(_serverId, 1, 100);
        Assert.Equal(expected, grid.Where(r => r.SessionId == Head).Select(r => r.DatabaseName).Order(StringComparer.Ordinal));
        Assert.Equal(expected, page.Where(r => r.SessionId == Head).Select(r => r.DatabaseName).Order(StringComparer.Ordinal));

        var all = new[] { ("alpha", Head, 0), ("beta", Head, 0), ("beta", Victim, Head) }
            .Select(r => new PerformanceMonitor.Common.WaitDrillDownHelper.SnapshotInfo { SessionScope = edition == 5 ? r.Item1 : "", SessionId = r.Item2, BlockingSessionId = r.Item3, CollectionTime = at })
            .ToList();
        var head = Assert.Single(PerformanceMonitor.Common.WaitDrillDownHelper.WalkBlockingChains([all[2]], all));
        Assert.Equal((Head, 1), (head.SessionId, head.BlockedSessionCount));
        if (edition == 5) Assert.Equal("beta", head.DatabaseName);
    }

    private async Task ExecAsync(string sql, params object?[] values)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = sql;
        foreach (var v in values)
            cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }
}
