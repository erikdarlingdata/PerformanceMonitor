/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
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
/// #12908: a live plan fetch the budget cuts keeps the plans it had read, and a database that did not answer in time is not asked
/// again for a while. Each fetch here is the real per-database loop over a fake read, so no server is reached.
/// </summary>
public sealed class QueryStoreRegressionLivePlanHoldOffTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "HoldOffSrv";
    private const string SlowDb = "SlowDb";
    private const string FastDb = "FastDb";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly SetClock _clock = new();
    private readonly LivePlanHoldOff _holdOff;
    private readonly LivePlanValueCache _cache = new(LivePlanValueCache.MaxBytes);
    private readonly List<(string Database, long[] PlanIds)> _asked = new();
    private bool _slowAnswers;
    private long? _arrivesBeforeTheCut;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public QueryStoreRegressionLivePlanHoldOffTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _holdOff = new LivePlanHoldOff(_clock);

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-holdoff-" + Guid.NewGuid().ToString("N"));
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

    [Fact]
    public async Task ADatabaseThatNeverAnswers_IsNotAskedByTheNextCall_AndTheNoteNamesBothTries()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);

        await ReadAsync();
        _asked.Clear();
        var second = await ReadAsync();

        Assert.Empty(_asked);
        var note = Note(second);
        Assert.Contains(SlowDb, note, StringComparison.Ordinal);
        Assert.Contains("2030-01-01T00:00:00Z", note, StringComparison.Ordinal);
        Assert.Contains("2030-01-01T00:10:00Z", note, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFetchCutInTheMiddleOfADatabase_KeepsThePlansItHadRead_ForThisReplyAndTheNext()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await SeedRegressedAsync(SlowDb, 2, 52);
        _arrivesBeforeTheCut = 51;

        var first = await ReadAsync();
        Assert.Equal("(51)", Value(first, 1));

        _asked.Clear();
        _slowAnswers = true;
        _clock.Advance(LivePlanHoldOff.Duration);
        var second = await ReadAsync();

        Assert.Equal(new long[] { 52 }, Assert.Single(_asked).PlanIds);
        Assert.Equal("(51)", Value(second, 1));
        Assert.Equal("(52)", Value(second, 2));
    }

    [Fact]
    public async Task TheHoldOffEndsAfterItsTime_AndNotBefore()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await ReadAsync();
        _asked.Clear();

        _clock.Advance(LivePlanHoldOff.Duration - TimeSpan.FromSeconds(1));
        await ReadAsync();
        Assert.Empty(_asked);

        _clock.Advance(TimeSpan.FromSeconds(1));
        _slowAnswers = true;
        var json = await ReadAsync();
        Assert.Single(_asked);
        Assert.Equal("(51)", Value(json, 1));
    }

    [Fact]
    public async Task OneSlowDatabase_DoesNotHoldOffAnother()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await SeedRegressedAsync(FastDb, 2, 52);
        await ReadAsync();
        _asked.Clear();

        await SeedRegressedAsync(FastDb, 3, 53);
        var json = await ReadAsync();

        Assert.Equal(FastDb, Assert.Single(_asked).Database);
        Assert.Equal("(53)", Value(json, 3));
    }

    [Fact]
    public async Task ACallThatNamesTheDatabaseAsksAtOnce_AndAFullAnswerClearsTheHoldOff()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await ReadAsync();
        _asked.Clear();

        _slowAnswers = true;
        var named = await ReadAsync(SlowDb);
        Assert.Single(_asked);
        Assert.Equal("(51)", Value(named, 1));

        _asked.Clear();
        await SeedRegressedAsync(SlowDb, 2, 52);
        var after = await ReadAsync();

        Assert.Equal(new long[] { 52 }, Assert.Single(_asked).PlanIds);
        Assert.Equal("(52)", Value(after, 2));
    }

    [Fact]
    public async Task AConnectionThatDidNotOpenInTime_HoldsNoDatabase()
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await SeedRegressedAsync(FastDb, 2, 52);
        var fetches = 0;
        LiveQueryStorePlanFetch opensAtTheSecondTry = async (planIds, _, ct) =>
        {
            fetches++;
            if (fetches == 1)
                await Task.Delay(Timeout.Infinite, ct);
            return new LiveQueryStorePlans(
                planIds.SelectMany(kv => kv.Value.Select(id => (kv.Key, id))).ToDictionary(k => k, k => Plan(k.id)),
                new Dictionary<string, string>());
        };

        var first = await ReadAsync(fetch: opensAtTheSecondTry);
        var second = await ReadAsync(fetch: opensAtTheSecondTry);

        Assert.Contains(SlowDb, Note(first), StringComparison.Ordinal);
        Assert.Contains(FastDb, Note(first), StringComparison.Ordinal);
        Assert.Equal(2, fetches);
        Assert.Equal("(51)", Value(second, 1));
        Assert.Equal("(52)", Value(second, 2));
    }

    [Fact]
    public async Task ACutInTheSecondRow_KeepsTheFirstRow_AndDropsThePartialOne()
    {
        using var deadline = new CancellationTokenSource();
        var command = new global::Lite.Tests.FakeRowsCommand((51, Plan(51)), (52, new string('p', 100_000)));
        command.Reader.DuringChunkRead = (row, call) =>
        {
            if (row == 2 && call == 2)
                deadline.Cancel();
        };

        var cut = await Assert.ThrowsAsync<CutPlanReadException>(
            () => CutPlanReadException.ReadRowsAsync(command, deadline.Token));

        Assert.Equal(new long[] { 51 }, cut.Found.Keys);
        Assert.Equal(Plan(51), cut.Found[51]);
    }

    [Fact]
    public async Task ADatabaseReadThatStartedLate_IsNotCalledSlow()
    {
        var planIds = new Dictionary<string, IReadOnlyList<long>> { [FastDb] = new long[] { 1 }, [SlowDb] = new long[] { 2 } };
        var budget = TimeSpan.FromMinutes(10);
        using var deadline = new CancellationTokenSource();

        var result = await LocalDataService.ReadQueryStorePlansAsync(planIds, budget, async (database, ids, seconds, token) =>
        {
            /* The deadline fires as soon as the second read starts, so that read had almost none of the budget. */
            if (database == SlowDb)
            {
                deadline.Cancel();
                await Task.Delay(Timeout.Infinite, token);
            }

            return new Dictionary<long, string>();
        }, deadline.Token);

        Assert.True(result.Problems.ContainsKey(SlowDb));
        Assert.DoesNotContain(SlowDb, result.Slow ?? new HashSet<string>());
    }

    /// <summary>
    /// #13652: with a connection per database, only the read after the login decides about the hold. The clock is set by the test: the login
    /// and the read each take their share of the 1 s budget. A login of the whole budget never opens. A plan that arrived is kept.
    /// </summary>
    [Theory]
    [InlineData(1000, 0, false)]
    [InlineData(700, 300, false)]
    [InlineData(200, 800, true)]
    public async Task OnlyTheReadAfterTheLogin_HoldsADatabaseWithItsOwnConnection(int loginMs, int readMs, bool held)
    {
        await SeedRegressedAsync(SlowDb, 1, 51);
        await SeedRegressedAsync(SlowDb, 2, 52);
        _arrivesBeforeTheCut = 51;
        LiveQueryStorePlanFetch perDatabase = (planIds, budget, ct) => LocalDataService.ReadQueryStorePlansPerDatabaseAsync(
            planIds, budget,
            async (_, token) =>
            {
                if (!_slowAnswers)
                    _clock.Advance(TimeSpan.FromMilliseconds(loginMs));
                if (!_slowAnswers && readMs == 0)
                    await Task.Delay(Timeout.Infinite, token);
                return (null, (name, ids, seconds, readToken) =>
                {
                    if (!_slowAnswers)
                        _clock.Advance(TimeSpan.FromMilliseconds(readMs));
                    return ReadPlansAsync(name, ids, seconds, readToken);
                });
            },
            ct, _clock);

        var first = await ReadAsync(fetch: perDatabase);
        Assert.Contains(SlowDb, Note(first), StringComparison.Ordinal);
        if (readMs > 0)
            Assert.Equal("(51)", Value(first, 1));

        _asked.Clear();
        _slowAnswers = true;
        await ReadAsync(fetch: perDatabase);

        Assert.Equal(held ? 0 : 1, _asked.Count);
    }

    private async Task<IReadOnlyDictionary<long, string>?> ReadPlansAsync(
        string database, IReadOnlyList<long> planIds, int secondsLeft, CancellationToken token)
    {
        lock (_asked)
            _asked.Add((database, planIds.ToArray()));

        if (database != SlowDb || _slowAnswers)
            return planIds.ToDictionary(id => id, Plan);

        var arrived = new Dictionary<long, string>();
        if (_arrivesBeforeTheCut is { } first)
            arrived[first] = Plan(first);

        try
        {
            await Task.Delay(Timeout.Infinite, token);
        }
        catch (OperationCanceledException ex)
        {
            throw new CutPlanReadException(arrived, ex);
        }

        return arrived;
    }

    private static string Plan(long planId) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>"
        + $"<ParameterList><ColumnReference Column=\"@p1\" ParameterCompiledValue=\"({planId})\" /></ParameterList>"
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    private Task<string> ReadAsync(string? databaseName = null, LiveQueryStorePlanFetch? fetch = null) =>
        McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, databaseName, 30, false, null, McpDataDetail.Full,
            fetch ?? ((ids, budget, ct) => LocalDataService.ReadQueryStorePlansAsync(ids, budget, ReadPlansAsync, ct, 2)),
            TimeSpan.FromSeconds(1), livePlanCache: _cache, livePlanHoldOff: _holdOff);

    private static string Note(string json) =>
        JsonDocument.Parse(json).RootElement.GetProperty("compiled_parameters_note").GetString()!;

    private static string? Value(string json, long queryId) =>
        JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray()
            .Single(r => r.GetProperty("query_id").GetInt64() == queryId)
            .GetProperty("compiled_parameters").GetProperty("@p1").GetString();

    /// <summary>A baseline run 40 hours back and a slower recent run with no stored plan text, so the row is listed and fetched.</summary>
    private async Task SeedRegressedAsync(string database, long queryId, long planId)
    {
        var now = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await SeedAsync(now.AddHours(-40), database, queryId, 9, 100, 1000);
        await SeedAsync(now.AddHours(-1), database, queryId, planId, 1000, 4000);
    }

    private async Task SeedAsync(DateTime collectionTime, string database, long queryId, long planId, long executions, long avgCpuUs)
    {
        using var readLock = _duckDb.AcquireReadLock();
        if (_seedConn is null)
        {
            _seedConn = _duckDb.CreateConnection();
            await _seedConn.OpenAsync();
        }

        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, query_plan_text, last_execution_time, query_plan_hash)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $8, $9, $9, 100, $1, 'SELECT 1', NULL, $2, '0xAAAA')";
        foreach (var value in new object[] { _nextId++, collectionTime, _serverId, ServerName, database, queryId, planId, executions, avgCpuUs })
            cmd.Parameters.Add(new DuckDBParameter { Value = value });
        await cmd.ExecuteNonQueryAsync();
    }

    private sealed class SetClock : TimeProvider
    {
        private DateTimeOffset _now = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);

        internal void Advance(TimeSpan by) => _now += by;

        public override DateTimeOffset GetUtcNow() => _now;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _now.UtcTicks;
    }
}
