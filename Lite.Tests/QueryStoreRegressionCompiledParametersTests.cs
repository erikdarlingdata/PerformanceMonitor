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
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Mcp;
using PerformanceMonitorLite.Models;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10842: each get_query_store_regressions row carries compiled_parameters (parameter name to the plan's ParameterCompiledValue text,
/// as the plan writes it) and compiled_parameters_plan_id, from the plan the (database, query_id) group ran under last in the recent
/// window, with a tie going to the higher plan_id. The field is null when the plan has no parameter list or no plan text is stored,
/// and mcp.dataDetail replaces the values (maskLiterals) or withholds them (metadataOnly) and keeps the names. Darling's twin is
/// DarlingQueryStoreRegressionCompiledParametersTests.
/// </summary>
public sealed class QueryStoreRegressionCompiledParametersTests : IClassFixture<SharedDuckDbFixture>, IDisposable
{
    private const string ServerName = "CompiledParamsSrv";
    private const string Db = "AppDb";

    private readonly DuckDbInitializer _duckDb;
    private readonly string _configDir;
    private readonly ServerManager _serverManager;
    private readonly int _serverId;
    private DuckDBConnection? _seedConn;
    private long _nextId = 1;
    private long _nextInterval = 1;

    public QueryStoreRegressionCompiledParametersTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;

        _configDir = Path.Combine(Path.GetTempPath(), "pmlite-compiledparams-" + Guid.NewGuid().ToString("N"));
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

    private static string PlanWith(params (string Name, string Value)[] parameters) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\"><BatchSequence><Batch><Statements><StmtSimple><QueryPlan>"
        + (parameters.Length == 0
            ? ""
            : "<ParameterList>" + string.Concat(parameters.Select(p =>
                $"<ColumnReference Column=\"{p.Name}\" ParameterCompiledValue=\"{p.Value.Replace("'", "&apos;", StringComparison.Ordinal)}\" />")) + "</ParameterList>")
        + "</QueryPlan></StmtSimple></Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Seeds a query that regressed: a baseline run 40 hours back and a slower recent run, so the gate lists it.</summary>
    private async Task SeedRegressedAsync(long queryId, params (long PlanId, int HoursBack, string? PlanText)[] recentPlans)
    {
        var now = Truncate(DateTime.UtcNow);
        await SeedAsync(now.AddHours(-40), queryId, 9, 100, 1000, null);
        foreach (var (planId, hoursBack, planText) in recentPlans)
            await SeedAsync(now.AddHours(-hoursBack), queryId, planId, 1000, 4000, planText);
    }

    [Fact]
    public async Task AParameterizedQuery_CarriesTheCompiledValuesOfThePlanThatRanLast_AndItsId()
    {
        /* Plan 21 ran earlier in the window with other values: only plan 22, the last to run, speaks for the query. */
        await SeedRegressedAsync(11,
            (21, 3, PlanWith(("@p1", "(7)"))),
            (22, 1, PlanWith(("@p1", "(42)"), ("@name", "N'abc'"))));
        /* Two plans ran at the same instant: the higher plan_id wins, so the answer is stable. */
        await SeedRegressedAsync(12,
            (31, 2, PlanWith(("@p1", "(1)"))),
            (32, 2, PlanWith(("@p1", "(2)"))));

        var rows = await ReadRowsAsync();

        var last = Row(rows, 11);
        Assert.Equal(22, last.GetProperty("compiled_parameters_plan_id").GetInt64());
        var values = last.GetProperty("compiled_parameters");
        Assert.Equal("(42)", values.GetProperty("@p1").GetString());
        Assert.Equal("N'abc'", values.GetProperty("@name").GetString());

        var tied = Row(rows, 12);
        Assert.Equal(32, tied.GetProperty("compiled_parameters_plan_id").GetInt64());
        Assert.Equal("(2)", tied.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    [Fact]
    public async Task AQueryWithNoParameterList_OrNoStoredPlan_CarriesNone()
    {
        await SeedRegressedAsync(13, (41, 1, PlanWith()));
        await SeedRegressedAsync(14, (51, 1, null));
        /* One parameter listed twice with two values: the reader's rule gives no value. */
        await SeedRegressedAsync(15, (61, 1, PlanWith(("@p1", "(1)"), ("@p1", "(2)"))));

        var rows = await ReadRowsAsync();

        foreach (var id in new long[] { 13, 14, 15 })
        {
            var row = Row(rows, id);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters").ValueKind);
            Assert.Equal(JsonValueKind.Null, row.GetProperty("compiled_parameters_plan_id").ValueKind);
        }
    }

    [Fact]
    public async Task MaskLiteralsReplacesTheValues_AndMetadataOnlyWithholdsThem_BothKeepingTheNames()
    {
        await SeedRegressedAsync(16, (71, 1, PlanWith(("@p1", "(42)"), ("@customer_name", "N'abc'"))));
        var json = await McpQueryTools.GetQueryStoreRegressions(new LocalDataService(_duckDb), _serverManager, ServerName, 24);

        foreach (var mode in new[] { McpDataDetail.MaskLiterals, McpDataDetail.MetadataOnly })
        {
            var masked = Row(JsonDocument.Parse(McpDataDetailMasker.MaskJson(json, mode)).RootElement
                .GetProperty("regressions").EnumerateArray().ToArray(), 16);
            var values = masked.GetProperty("compiled_parameters");
            Assert.True(values.TryGetProperty("@p1", out var p1), mode.ToString());
            Assert.True(values.TryGetProperty("@customer_name", out var name), mode.ToString());
            foreach (var value in new[] { p1.GetString()!, name.GetString()! })
            {
                Assert.DoesNotContain("42", value, StringComparison.Ordinal);
                Assert.DoesNotContain("abc", value, StringComparison.Ordinal);
            }

            Assert.Equal(71, masked.GetProperty("compiled_parameters_plan_id").GetInt64());
        }

        /* Full leaves the values as the plan wrote them. */
        var full = Row(JsonDocument.Parse(McpDataDetailMasker.MaskJson(json, McpDataDetail.Full)).RootElement
            .GetProperty("regressions").EnumerateArray().ToArray(), 16);
        Assert.Equal("(42)", full.GetProperty("compiled_parameters").GetProperty("@p1").GetString());
    }

    private async Task<JsonElement[]> ReadRowsAsync()
    {
        var json = await McpQueryTools.GetQueryStoreRegressions(new LocalDataService(_duckDb), _serverManager, ServerName, 24);
        return JsonDocument.Parse(json).RootElement.GetProperty("regressions").EnumerateArray().ToArray();
    }

    private static JsonElement Row(JsonElement[] rows, long queryId) =>
        rows.Single(r => r.GetProperty("query_id").GetInt64() == queryId);

    private static DateTime Truncate(DateTime value) =>
        DateTime.SpecifyKind(new DateTime(value.Ticks - (value.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private async Task SeedAsync(DateTime collectionTime, long queryId, long planId, long executions, long avgCpuUs, string? planText)
    {
        using var readLock = _duckDb.AcquireReadLock();
        _seedConn ??= await OpenSeedAsync();
        using var cmd = _seedConn.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, execution_count, avg_duration_us, avg_cpu_time_us, avg_logical_io_reads,
     runtime_stats_interval_id, query_text, query_plan_text, last_execution_time)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'Regular', $8, $9, $10, 100, $11, $12, $13, $14)";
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
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextInterval++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = "(@p1 int)SELECT * FROM dbo.Widgets WHERE Id = @p1" });
        cmd.Parameters.Add(new DuckDBParameter { Value = (object?)planText ?? DBNull.Value });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        await cmd.ExecuteNonQueryAsync();
    }

    private async Task<DuckDBConnection> OpenSeedAsync()
    {
        var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        return connection;
    }
}
