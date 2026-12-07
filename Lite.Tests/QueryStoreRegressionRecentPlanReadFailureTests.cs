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
/// #10848 review: a get_query_store_regressions call whose recent-plan read throws still returns its rows, and compiled_parameters_note
/// says why every compiled_parameters is null, so the null is not read as "the plan has no parameter list". The read fails through the
/// call's own seam. Darling's twin is QueryStoreRegressionCompiledParametersLiveTests.
/// </summary>
public sealed class QueryStoreRegressionRecentPlanReadFailureTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "RecentPlanFailSrv";
    private const string Db = "AppDb";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private long _nextId = 1;

    public QueryStoreRegressionRecentPlanReadFailureTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-recentplanfail-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_configDir);
        _serverManager = new ServerManager(_configDir);

        var server = new ServerConnection { Id = Guid.NewGuid().ToString(), ServerName = ServerName, IsEnabled = true };
        _serverManager.AddServer(server);
        _serverId = RemoteCollectorService.GetDeterministicHashCode(RemoteCollectorService.GetServerNameForStorage(server));
    }

    public void Dispose()
    {
        try { Directory.Delete(_configDir, recursive: true); } catch (IOException) { /* temp dir */ }
    }

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    /// <summary>A query that regressed: a baseline run 40 hours back and a slower recent run, so the gate lists it.</summary>
    private async Task SeedRegressedAsync(long queryId)
    {
        var now = Truncate(DateTime.UtcNow);
        await SeedAsync(now.AddHours(-40), queryId, 9, 100, 1000);
        await SeedAsync(now.AddHours(-1), queryId, 10, 1000, 4000);
    }

    private async Task SeedAsync(DateTime collectionTime, long queryId, long planId, long executions, long avgCpuUs)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, query_plan_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $8, $9, $10, 100, $11, $12, NULL, $13)";
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = _serverId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = Db });
        cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
        cmd.Parameters.Add(new DuckDBParameter { Value = planId });
        cmd.Parameters.Add(new DuckDBParameter { Value = executions });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = avgCpuUs });
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId });
        cmd.Parameters.Add(new DuckDBParameter { Value = "(@p1 int)SELECT * FROM dbo.Widgets WHERE Id = @p1" });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        await cmd.ExecuteNonQueryAsync();
    }

    private Task<string> ReadAsync(Func<Task<Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>>>? readRecentPlans) =>
        McpQueryTools.GetQueryStoreRegressionsAsync(
            new LocalDataService(_duckDb), _serverManager, ServerName, 24, null, 30, false, null, McpDataDetail.Full,
            fetch: null, TimeSpan.FromSeconds(3), readRecentPlans);

    [Fact]
    public async Task AFailedRecentPlanRead_StillReturnsTheRows_AndSaysWhyTheFieldIsNull()
    {
        await SeedRegressedAsync(11);

        var json = await ReadAsync(() => Task.FromException<Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>>(
            new InvalidOperationException("the store read failed")));

        var root = JsonDocument.Parse(json).RootElement;
        Assert.Equal(McpQueryTools.RecentPlanReadFailedNote, root.GetProperty("compiled_parameters_note").GetString());
        var rows = root.GetProperty("regressions").EnumerateArray().ToArray();
        var row = Assert.Single(rows, r => r.GetProperty("query_id").GetInt64() == 11);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters_plan_id").ValueKind);
        Assert.DoesNotContain("the store read failed", json, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10861 item A: a row whose recent plan holds no parameter list names that plan (plan id set, values null), and a row with no plan
    /// in reach of the window has both null, so a null plan id means "no plan in reach" and nothing else.
    /// </summary>
    [Fact]
    public async Task ARowWhosePlanHasNoParameterListNamesThePlan_AndARowWithNoPlanInReachHasBothFieldsNull()
    {
        await SeedRegressedAsync(11);
        await SeedRegressedAsync(12);
        const string noList = "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan /></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

        var json = await ReadAsync(() => Task.FromResult(new Dictionary<(string DatabaseName, long QueryId), LocalDataService.RecentQueryStorePlan>
        {
            [(Db, 11)] = new LocalDataService.RecentQueryStorePlan(10, noList),
        }));

        var rows = JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray().ToArray();
        var withPlan = Assert.Single(rows, r => r.GetProperty("query_id").GetInt64() == 11);
        Assert.Equal(JsonValueKind.Null, withPlan.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(10, withPlan.GetProperty("compiled_parameters_plan_id").GetInt64());
        var noPlan = Assert.Single(rows, r => r.GetProperty("query_id").GetInt64() == 12);
        Assert.Equal(JsonValueKind.Null, noPlan.GetProperty("compiled_parameters").ValueKind);
        Assert.Equal(JsonValueKind.Null, noPlan.GetProperty("compiled_parameters_plan_id").ValueKind);
    }
}
