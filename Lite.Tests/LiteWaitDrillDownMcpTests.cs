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
        Assert.False(related.GetProperty("truncated").GetBoolean());

        var plain = await ReadAsync("LCK_M_X", related: false);
        Assert.False(plain.TryGetProperty("wait_view", out _));
        var waiter = Assert.Single(plain.GetProperty("queries").EnumerateArray());
        Assert.Equal(92, waiter.GetProperty("session_id").GetInt32());
        Assert.False(waiter.TryGetProperty("requested_memory_mb", out _));

        /* #13856: a lock wait that no session blocks has no head, and the view says that its rows are the waiters. */
        await InsertAsync(93, "LCK_M_IX", 0, 5, 0);
        var unchained = await ReadAsync("LCK_M_IX", related: true);
        Assert.Equal("waiters", unchained.GetProperty("wait_view").GetProperty("kind").GetString());
    }

    /// <summary>#13459: SQL Server reports a session as its own blocker for some waits, and such a head misses no blocker.</summary>
    [Fact]
    public async Task AHeadThatNamesItself_HasNoMissingBlocker()
    {
        await InsertAsync(91, "PAGELATCH_EX", 91, 10, 0);
        await InsertAsync(92, "LCK_M_X", 91, 20, 0);

        var head = Assert.Single((await ReadAsync("LCK_M_X", related: true)).GetProperty("queries").EnumerateArray());
        Assert.Equal((91, 91), (head.GetProperty("session_id").GetInt32(), head.GetProperty("blocking_session_id").GetInt32()));
        Assert.Equal(JsonValueKind.Null, head.GetProperty("blocker_not_shown").ValueKind);
    }

    /// <summary>#13661: a blocker is in its victim's database on Azure SQL Database, so a head with the same id in another one is not it.</summary>
    [Theory]
    [InlineData(5)]
    [InlineData(3)]
    public async Task LockWait_AHeadIsInItsVictimsDatabase_OnlyOnAzureSqlDatabase(int edition)
    {
        using (_duckDb.AcquireReadLock())
        {
            using var connection = new DuckDBConnection(_duckDb.ConnectionString);
            await connection.OpenAsync();
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, utc_offset_minutes) VALUES (1, $1, $2, 'x', 'E', '16.0.1000.6', 'RTM', $3, 0)";
            cmd.Parameters.Add(new DuckDBParameter { Value = _stamp });
            cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
            cmd.Parameters.Add(new DuckDBParameter { Value = edition });
            await cmd.ExecuteNonQueryAsync();
        }

        await InsertAsync(91, null, 0, 10, 64, database: "alpha");
        await InsertAsync(92, "LCK_M_X", 91, 20, 0, database: "alpha");
        await InsertAsync(92, "LCK_M_X", 91, 20, 0, database: "beta");

        var heads = (await ReadAsync("LCK_M_X", related: true)).GetProperty("queries").EnumerateArray()
            .Select(q => (q.GetProperty("session_id").GetInt32(), q.GetProperty("blocked_session_count").GetInt32(), q.GetProperty("status").GetString() == "no running request")).Order();
        Assert.Equal(edition == 5 ? new[] { (91, 1, false), (91, 1, true) } : new[] { (91, 1, false) }, heads);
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

    /// <summary>#13662: a page cut to its size names wait_type only when a row left out waits on a type that opens a page of its own rows.</summary>
    [Theory]
    [InlineData("WRITELOG", false)]
    [InlineData("LCK_M_S", false)]
    [InlineData("ASYNC_NETWORK_IO", true)]
    public async Task ACutRelatedPage_NamesWaitTypeOnlyWhereItChangesThePage(string leftOutWait, bool named)
    {
        await InsertCheapRowsAsync(280, waitType: "PAGEIOLATCH_SH");
        await InsertAsync(81, leftOutWait, 0, 1, 0);

        var cut = await ReadAsync("SOS_SCHEDULER_YIELD", related: true, limit: 300);
        Assert.True(cut.GetProperty("budget_truncated").GetBoolean());
        Assert.Equal(named, cut.GetProperty("budget_note").GetString()!.Contains("wait_type", StringComparison.Ordinal));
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

    /// <summary>#13459: past the snapshot cap the ones with the most waiting requests are kept, and a database filter narrows the waiters, not the head.</summary>
    [Fact]
    public async Task LockWait_PastTheSnapshotCap_KeepsTheSnapshotWithTheMostWaiters_AndAHeadInAnotherDatabase()
    {
        await InsertAsync(70, null, 0, 10, 64, minutesEarlier: 50, database: "OtherDb");
        foreach (var waiter in new[] { 71, 72, 73 })
            await InsertAsync(waiter, "LCK_M_X", 70, 5, 0, minutesEarlier: 50);
        await InsertCheapRowsAsync(510, blockedBy: 62, waitType: "LCK_M_X");

        var locks = await ReadAsync("LCK_M_X", related: true, limit: 1, database: "TestDb");
        Assert.True(locks.GetProperty("truncated").GetBoolean());
        var head = Assert.Single(locks.GetProperty("queries").EnumerateArray());
        Assert.Equal((70, "OtherDb", 3), (head.GetProperty("session_id").GetInt32(), head.GetProperty("database_name").GetString(), head.GetProperty("blocked_session_count").GetInt32()));
        Assert.Contains("500 snapshots with the most waiting requests of 511", locks.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);

        var (chains, heads) = await new LocalDataService(_duckDb).GetHeadBlockersAsync(_serverId, "LCK_M_X", hoursBack: 1);
        Assert.Equal((500, 502), (heads.Count, chains.WalkedWaiterCount));
    }

    /// <summary>#13459: without a chain in the snapshots that were read, the answer says that not every snapshot was.</summary>
    [Fact]
    public async Task LockWait_NoChainPastTheSnapshotCap_SaysWhichSnapshotsWereRead()
    {
        await InsertCheapRowsAsync(510, waitType: "LCK_M_X");

        var description = (await ReadAsync("LCK_M_X", related: true)).GetProperty("wait_view").GetProperty("description").GetString();
        Assert.Contains("No blocking chains found, showing waiters.", description, StringComparison.Ordinal);
        Assert.Contains("500 snapshots with the most waiting requests of 510", description, StringComparison.Ordinal);
    }

    /// <summary>#13662: two waiters that block each other have no head. The page holds both, so only the snapshots left out of the chains make it truncated.</summary>
    [Fact]
    public async Task LockWait_NoChain_IsTruncatedOnlyWhenSnapshotsWereLeftOut()
    {
        await InsertAsync(81, "LCK_M_X", 82, 5, 0, minutesEarlier: 50);
        await InsertAsync(82, "LCK_M_X", 81, 5, 0, minutesEarlier: 50);
        var whole = await ReadAsync("LCK_M_X", related: true, blockingOnly: true);
        Assert.False(whole.GetProperty("truncated").GetBoolean());
        Assert.DoesNotContain("left out", whole.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);

        await InsertCheapRowsAsync(510, waitType: "LCK_M_X");
        var cut = await ReadAsync("LCK_M_X", related: true, blockingOnly: true);
        Assert.Equal((2, 2), (cut.GetProperty("snapshots_returned").GetInt32(), cut.GetProperty("total_snapshots").GetInt32()));
        Assert.True(cut.GetProperty("truncated").GetBoolean());
        Assert.Contains("11 were left out", cut.GetProperty("wait_view").GetProperty("description").GetString(), StringComparison.Ordinal);
    }

    /// <summary>#13833: an answer that shows the waiters does not carry the sentence of the answer that shows the head blockers.</summary>
    [Fact]
    public async Task LockWait_NoChain_DoesNotSayWhatTheHeadBlockerAnswerSays()
    {
        await InsertAsync(91, null, 0, 10, 0);
        await InsertAsync(92, "LCK_M_X", 91, 20, 0);
        var chain = (await ReadAsync("LCK_M_X", related: true)).GetProperty("wait_view").GetProperty("description").GetString()!;

        await InsertAsync(81, "LCK_M_S", 82, 5, 0);
        await InsertAsync(82, "LCK_M_S", 81, 5, 0);
        var waiters = (await ReadAsync("LCK_M_S", related: true)).GetProperty("wait_view").GetProperty("description").GetString()!;

        Assert.DoesNotContain(chain, waiters, StringComparison.Ordinal);
    }

    private async Task InsertCheapRowsAsync(int count, int blockedBy = 0, string? waitType = null)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status, blocking_session_id, cpu_time_ms, request_id, wait_type)
SELECT 100000 + n, $1 - to_seconds(n), $2, $3, 1000 + n, 'TestDb', 'SELECT 1', 'running', $4, 10, 0, $5 FROM range({count}) AS t(n)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _stamp });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = blockedBy });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)waitType ?? DBNull.Value });
        await cmd.ExecuteNonQueryAsync();
    }

    /// <summary>#13459: the chain walk itself, for the shapes a snapshot can hold.</summary>
    [Theory]
    [InlineData("1>2 2>3 3>0", "3:2")]       /* a running head, both sessions below it counted */
    [InlineData("1>2 2>0 2>3", "3:2")]       /* one request of 2 runs and the other waits for 3, which has none */
    [InlineData("1>2 2>3 2>4 3>0 4>0", "3:2 4:2")] /* two requests of 2 wait for different sessions */
    [InlineData("1>2 2>1", "")]              /* a cycle has no head */
    [InlineData("1>2 2>3 3>2", "")]          /* and none for the session that waits on it */
    [InlineData("1>2 2>1 2>3", "3:2")]       /* a cycle with a way out has the head behind it */
    [InlineData("1>9 2>9 3>9", "9:3")]       /* a queue that names the holder */
    [InlineData("1>2 2>3 3>4 4>5 5>6 6>7 7>8 8>9 9>10 10>11 11>12 12>13 13>14 14>15 15>16 16>17 17>18 18>19 19>20 20>21 21>22 22>23 23>24 24>25 25>26 26>27 27>28 28>29 29>30 30>31", "31:30")] /* a queue in which each names the one ahead */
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
        Assert.DoesNotContain(heads, h => h.SessionId < 0 && h.BlockingPath.Contains("SPID", StringComparison.Ordinal)); /* no session */
        Assert.Equal(expected, string.Join(' ', heads.OrderBy(h => h.SessionId).Select(h => $"{h.SessionId}:{h.BlockedSessionCount}")));
    }

    private async Task<JsonElement> ReadAsync(string waitType, bool related, int limit = 25, string? database = null, bool blockingOnly = false)
    {
        var json = await McpSessionTools.GetActiveQueries(new LocalDataService(_duckDb), _serverManager, ServerName, database_name: database, wait_type: waitType, related: related, limit: limit, blocking_only: blockingOnly);
        return JsonDocument.Parse(json).RootElement.Clone();
    }

    private async Task InsertAsync(int sessionId, string? waitType, int blockedBy, long cpuMs, double requestedMb, int minutesEarlier = 0, int requestId = 0, string database = "TestDb")
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = new DuckDBConnection(_duckDb.ConnectionString);
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"INSERT INTO query_snapshots (
    collection_id, collection_time, server_id, server_name, session_id, database_name, query_text, status,
    blocking_session_id, wait_type, cpu_time_ms, request_id, requested_memory_mb)
VALUES ($1, $2, $3, $4, $5, $11, 'SELECT 1', 'suspended', $6, $7, $8, $10, $9)";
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
        cmd.Parameters.Add(new DuckDBParameter { Value = database });
        await cmd.ExecuteNonQueryAsync();
    }
}
