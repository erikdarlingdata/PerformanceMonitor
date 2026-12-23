/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#12930: get_query_store_regressions is held to the response budget, its notes return the page once in order, and a cut row costs no live plan fetch.</summary>
public sealed class LiteMcpQueryStoreRegressionsPaging12930Tests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "RegressionsPagingSrv";
    private const string Db = "AppDb";
    private const string Plan = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" />";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private readonly DateTime _now;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;

    public LiteMcpQueryStoreRegressionsPaging12930Tests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-regressions-paging-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);
        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
        var utc = DateTime.UtcNow;
        _now = DateTime.SpecifyKind(new DateTime(utc.Ticks - (utc.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);
    }

    public void Dispose()
    {
        _seedConn?.Dispose();
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    [Theory]
    [InlineData(40, 40, 50)]
    [InlineData(3, 30, 100)]
    [InlineData(30, 3, 100)]
    public async Task FollowingTheNotes_ReturnsEveryRowOfTheFirstPage_OnceInOrder(int cost, int failures, int limit)
    {
        await SeedAllAsync(cost, failures, Plan);

        var page = await CallAsync(limit, 0, null);
        var expected = Keys(Root(await McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, Db, limit, true, null, McpDataDetail.Full, fetch: null, McpQueryStoreLivePlans.Budget)));
        Assert.Equal(Math.Min(limit, cost + failures), expected.Length);
        Assert.True(page.GetProperty("budget_truncated").GetBoolean());

        var seen = Keys(page).ToList();
        while (page.TryGetProperty("budget_truncated", out var cut) && cut.GetBoolean())
        {
            Assert.True(page.GetProperty("truncated").GetBoolean());
            var (offset, rest, asOf) = Next(page);
            Assert.Equal(seen.Count, offset);
            page = await CallAsync(rest, offset, asOf);
            Assert.Equal(page.GetProperty("regressions").GetArrayLength(), page.GetProperty("returned_count").GetInt32());
            seen.AddRange(Keys(page));
        }

        Assert.Equal(expected, seen);
        Assert.Equal(cost + failures > limit, page.GetProperty("truncated").GetBoolean());
    }

    [Fact]
    public async Task APageAtAnOffset_IsCutAgain_AndPastTheEndIsEmpty()
    {
        await SeedAllAsync(40, 0, Plan);

        var page = await CallAsync(30, 5, null);
        Assert.True(page.GetProperty("budget_truncated").GetBoolean());
        var kept = page.GetProperty("returned_count").GetInt32();
        Assert.Contains($"offset {5 + kept}, limit {30 - kept}, as_of ", page.GetProperty("budget_note").GetString(), StringComparison.Ordinal);

        var past = await CallAsync(10, 40, null);
        Assert.Equal("empty", past.GetProperty("status").GetString());
        Assert.Contains("past offset 40: the window holds 40", past.GetProperty("message").GetString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARowTheBudgetCuts_CostsNoLiveFetch_AndNoPlanIsFetchedTwice()
    {
        await SeedAllAsync(30, 0, planText: null);
        var asked = new List<long>();
        var cache = new LivePlanValueCache(LivePlanValueCache.MaxBytes);
        LiveQueryStorePlanFetch fetch = (ids, _, _) =>
        {
            var plans = new Dictionary<(string DatabaseName, long PlanId), string>();
            foreach (var (database, planIds) in ids)
                foreach (var planId in planIds)
                {
                    asked.Add(planId);
                    plans[(database, planId)] = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>"
                        + "<ParameterList><ColumnReference Column=\"@p1\" ParameterCompiledValue=\"(" + planId + ")\" /></ParameterList></QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";
                }
            return Task.FromResult(new LiveQueryStorePlans(plans, new Dictionary<string, string>()));
        };
        async Task<JsonElement> Read(int limit, int offset, string? asOf) => Root(await McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, Db, limit, true, asOf, McpDataDetail.Full, fetch, TimeSpan.FromSeconds(3),
            livePlanCache: cache, offset: offset, responseByteBudget: McpResponseBudget.DefaultBytes));

        var page = await Read(100, 0, null);
        var returned = page.GetProperty("returned_count").GetInt32();
        Assert.True(page.GetProperty("budget_truncated").GetBoolean());
        /* At most one row can fit without its values and not with them. */
        Assert.InRange(asked.Count, returned, returned + 1);

        var total = returned;
        while (page.TryGetProperty("budget_truncated", out var cut) && cut.GetBoolean())
        {
            var (offset, rest, asOf) = Next(page);
            page = await Read(rest, offset, asOf);
            foreach (var row in page.GetProperty("regressions").EnumerateArray())
                Assert.Equal("(" + row.GetProperty("compiled_parameters_plan_id").GetInt64() + ")", row.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
            total += page.GetProperty("returned_count").GetInt32();
        }

        Assert.Equal(30, total);
        Assert.Equal(30, asked.Count);
        Assert.Equal(30, asked.Distinct().Count());
    }

    private static (int Offset, int Limit, string AsOf) Next(JsonElement page)
    {
        var note = page.GetProperty("budget_note").GetString()!;
        var next = Regex.Match(note, @"offset (\d+), limit (\d+), as_of (\S+Z)");
        Assert.True(next.Success, note);
        return (int.Parse(next.Groups[1].Value, CultureInfo.InvariantCulture), int.Parse(next.Groups[2].Value, CultureInfo.InvariantCulture), next.Groups[3].Value);
    }

    private async Task<JsonElement> CallAsync(int limit, int offset, string? asOf)
    {
        var json = await McpQueryTools.GetQueryStoreRegressions(
            new LocalDataService(_duckDb), _serverManager, ServerName, database_name: Db, limit: limit, full_text: true, as_of: asOf, offset: offset);
        Assert.InRange(Encoding.UTF8.GetByteCount(json), 1, McpResponseBudget.DefaultBytes);
        return Root(json);
    }

    private static JsonElement Root(string json) => JsonDocument.Parse(json).RootElement.Clone();

    private static string[] Keys(JsonElement root) => root.GetProperty("regressions").EnumerateArray()
        .Select(r => r.GetProperty("database_name").GetString() + "/" + r.GetProperty("query_id").GetInt64()).ToArray();

    /// <summary>Cost rows: a slower recent run. Failure rows: aborted runs the baseline had none of. Both kinds tie in pairs.</summary>
    private async Task SeedAllAsync(int cost, int failures, string? planText)
    {
        for (var i = 0; i < cost; i++)
        {
            await SeedAsync(Db, 1000 + i, 40, 50, 1000, "Regular", planText);
            await SeedAsync(Db, 1000 + i, 1, 500, 4000 + (i / 2), "Regular", planText);
        }
        for (var i = 0; i < failures; i++)
            await SeedAsync(Db, 2000 + i, 1, 5 + (i / 2), 1000, "Aborted", planText);
        await SeedAsync("OtherDb", 3000, 40, 50, 1000, "Regular", planText);
        await SeedAsync("OtherDb", 3000, 1, 5000, 90000, "Regular", planText);
    }

    private async Task SeedAsync(string database, long queryId, int hoursBack, long runs, long us, string type, string? planText)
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
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 100, $12, $13, $14, $15, '0xAAAA')";
        var id = _nextId++;
        var at = _now.AddHours(-hoursBack);
        foreach (var value in new object[]
        {
            id, at, _serverId, ServerName, database, queryId, queryId + 10_000, type, runs, us, us, id,
            "SELECT /* " + new string('x', 4_000) + " */ 1;", (object?)planText ?? DBNull.Value, at,
        })
            cmd.Parameters.Add(new DuckDBParameter { Value = value });
        await cmd.ExecuteNonQueryAsync();
    }
}
