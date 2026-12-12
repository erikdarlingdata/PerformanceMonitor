/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Tests;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #9195: a slow get_query_store_top call and a slow get_analysis_facts call each log one line that says how long the call waited
/// for the store's read lock and over how many connections. The lock is held by a writer until the call is seen waiting for it,
/// and the writer then lets go only after a lower bound of time has passed, so the wait the line reports does not depend on how fast
/// the machine is. The slow gate is a threshold the test sets, not a clock the test beats.
///
/// <para>Collection <c>app-logger-statics</c>: the assertions drain the process-wide log buffer, and the lock is one static for the
/// whole process, so nothing else may read the store while a writer holds it.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class ReadLockWaitLogTests : IDisposable
{
    private const string ServerName = "ReadLockWaitLogServer";

    /// <summary>The wait the writer guarantees: it lets go only once this much time has passed since the call was seen waiting.</summary>
    private static readonly TimeSpan HeldAtLeast = TimeSpan.FromMilliseconds(150);

    private readonly string _dir = Path.Combine(Path.GetTempPath(), "LiteTests_9195w_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;
    private readonly LocalDataService _service;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;

    public ReadLockWaitLogTests()
    {
        Directory.CreateDirectory(_dir);
        _duckDb = new DuckDbInitializer(Path.Combine(_dir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        _service = new LocalDataService(_duckDb);
        _serverManager = new ServerManager(_dir);
        var connection = new ServerConnection { ServerName = ServerName, DisplayName = ServerName };
        _serverManager.AddServer(connection);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(connection));
    }

    public void Dispose()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.FromSeconds(2);
        _duckDb.Dispose();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private Task<string> QueryStoreTop() => McpQueryTools.GetQueryStoreTop(_service, _serverManager, ServerName);

    private Task FactsRead() =>
        new AnalysisService(_duckDb) { MinimumDataHours = 0 }.CollectAndScoreFactsAsync(_serverId, ServerName);

    /// <summary>
    /// Runs <paramref name="call"/> while a writer holds the store's lock, and lets go once the call is seen waiting and
    /// <see cref="HeldAtLeast"/> has passed since.
    /// </summary>
    private async Task RunBehindAWriterAsync(Func<Task> call)
    {
        var writerHasIt = new ManualResetEventSlim(false);
        var releaseWriter = new ManualResetEventSlim(false);
        var writer = Task.Run(() =>
        {
            using var write = _duckDb.AcquireWriteLock(TimeSpan.FromSeconds(60));
            writerHasIt.Set();
            releaseWriter.Wait(TimeSpan.FromSeconds(60));
        });

        try
        {
            Assert.True(writerHasIt.Wait(TimeSpan.FromSeconds(60)), "the writer never took the lock");
            var running = Task.Run(call);
            Assert.True(
                SpinWait.SpinUntil(() => DuckDbInitializer.WaitingReadCountForTests >= 1, TimeSpan.FromSeconds(60)),
                "the call never waited for the lock");
            var seenWaiting = Stopwatch.StartNew();
            SpinWait.SpinUntil(() => seenWaiting.Elapsed >= HeldAtLeast);
            releaseWriter.Set();
            await running.WaitAsync(TimeSpan.FromSeconds(120));
        }
        finally
        {
            releaseWriter.Set();
            await writer.WaitAsync(TimeSpan.FromSeconds(60));
        }
    }

    private static List<string> Lines(string startsWith) =>
        AppLogger.DrainBufferedLines()
            .Where(l => l.Contains(startsWith, StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal))
            .ToList();

    /// <summary>The connections one uncontended run of <paramref name="call"/> takes the read lock for, after a first run that fills the caches.</summary>
    private static async Task<int> ConnectionsAsync(Func<Task> call)
    {
        await call();
        using var tally = ReadLockWaitTally.Begin();
        await call();
        return tally.Connections;
    }

    private static (long WaitMs, int Connections) LockWait(string line)
    {
        var m = Regex.Match(line, @"read lock wait (\d+) ms over (\d+) connections");
        Assert.True(m.Success, line);
        return (long.Parse(m.Groups[1].Value), int.Parse(m.Groups[2].Value));
    }

    [Fact]
    public async Task SlowQueryStoreTopRead_BehindAWriter_LogsTheLockWaitAndTheConnectionCount()
    {
        var expected = await ConnectionsAsync(QueryStoreTop);
        Assert.True(expected >= 1);
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        await RunBehindAWriterAsync(QueryStoreTop);

        var line = Assert.Single(Lines("Query Store top read took"));
        var (waitMs, connections) = LockWait(line);
        Assert.True(waitMs >= HeldAtLeast.TotalMilliseconds, line);
        Assert.Equal(expected, connections);
        Assert.Matches(@"tag scope \d+ ms, top read \d+ ms, window floor \d+ ms, other \d+ ms", line);
    }

    [Fact]
    public async Task FastQueryStoreTopRead_LogsNothing()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.MaxValue;
        AppLogger.DrainBufferedLines();

        await QueryStoreTop();

        Assert.Empty(Lines("Query Store top read took"));
    }

    /// <summary>#11245: one regressed query (a baseline run 40 hours back, a slower recent run), so the call goes on to the recent-plan lookup and the live plan fetch.</summary>
    private async Task SeedRegressedQueryAsync(long queryId)
    {
        var now = DateTime.UtcNow;
        await SeedQueryStoreRowAsync(now.AddHours(-40), queryId, 9, 100, 1000);
        await SeedQueryStoreRowAsync(now.AddHours(-1), queryId, 10, 1000, 4000);
    }

    private async Task SeedQueryStoreRowAsync(DateTime collectionTime, long queryId, long planId, long executions, long avgCpuUs)
    {
        var collectionId = collectionTime.Ticks;
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, query_plan_text, last_execution_time)
VALUES ($1, $2, $3, $4, 'AppDb', $5, $6, 'Regular', $7, $8, $8, 100, $9, '(@p1 int)SELECT * FROM dbo.Widgets WHERE Id = @p1', NULL, $2)";
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionId });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(collectionTime, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = planId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = planId });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>The call over the seeded query, past the recent-plan lookup and with a live fetch that answers at once (this host has no monitored instance to wait on).</summary>
    private async Task<string> QueryStoreRegressionsAsync()
    {
        LiveQueryStorePlanFetch instant = (_, _, _) => Task.FromResult(new LiveQueryStorePlans(
            new Dictionary<(string DatabaseName, long PlanId), string>(), new Dictionary<string, string>()));
        var json = await McpQueryTools.GetQueryStoreRegressionsAsync(
            _service, _serverManager, ServerName, 24, null, 30, false, null, McpDataDetail.Full, instant, TimeSpan.FromSeconds(3),
            () => Task.FromResult(new Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>
            {
                [("AppDb", 11)] = new LocalDataService.RecentQueryStorePlan(10, ""),
            }));
        Assert.Equal(1, JsonDocument.Parse(json).RootElement.GetProperty("regression_count").GetInt32());
        return json;
    }

    /// <summary>#11245: a slow get_query_store_regressions call logs one line with the lock wait, the connection count and each phase it ran.</summary>
    [Fact]
    public async Task SlowQueryStoreRegressionsRead_BehindAWriter_LogsTheLockWaitAndTheConnectionCount()
    {
        await SeedRegressedQueryAsync(11);
        var expected = await ConnectionsAsync(QueryStoreRegressionsAsync);
        Assert.True(expected >= 1);
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        await RunBehindAWriterAsync(QueryStoreRegressionsAsync);

        var line = Assert.Single(Lines("Query Store regressions read took"));
        var (waitMs, connections) = LockWait(line);
        Assert.True(waitMs >= HeldAtLeast.TotalMilliseconds, line);
        Assert.Equal(expected, connections);
        Assert.Matches(@"dropped databases \d+ ms, window floor \d+ ms, regressions read \d+ ms, window notice \d+ ms, recent plans \d+ ms, live plan fetch \d+ ms, other \d+ ms", line);
    }

    [Fact]
    public async Task FastQueryStoreRegressionsRead_LogsNothing()
    {
        await SeedRegressedQueryAsync(11);
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.MaxValue;
        AppLogger.DrainBufferedLines();

        await QueryStoreRegressionsAsync();

        Assert.Empty(Lines("Query Store regressions read took"));
    }

    [Fact]
    public async Task SlowFactsRead_BehindAWriter_LogsTheLockWaitAndTheConnectionCount()
    {
        var expected = await ConnectionsAsync(FactsRead);
        Assert.True(expected >= 1);
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        await RunBehindAWriterAsync(FactsRead);

        var line = Assert.Single(Lines("Analysis facts read took"));
        var (waitMs, connections) = LockWait(line);
        Assert.True(waitMs >= HeldAtLeast.TotalMilliseconds, line);
        Assert.Equal(expected, connections);
    }

    [Fact]
    public async Task FastFactsRead_LogsNothing()
    {
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.MaxValue;
        AppLogger.DrainBufferedLines();

        await FactsRead();

        Assert.Empty(Lines("Analysis facts read took"));
    }
}
