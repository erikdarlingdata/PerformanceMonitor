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
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10262: Query Store numbers its query ids from 1 again after a clear, a restore or a drop and recreate of a same-named database, so one
/// query_id can hold the rows of two statements, one per generation, each with its own query_hash. The regressed-queries drill-down compares
/// the plans of one statement only: the older statement's cheap plan and the newer statement's dear plan are plans of two queries. One
/// statement with a cheap and a dear plan still regresses, and a NULL query_hash is a statement key of its own. The PLAN_REGRESSION fact keys
/// its compare the same way, on the raw rows and on the newest-row table (v90), so the fact and its drill-down agree, as Darling's do.
/// </summary>
public sealed class PlanRegressionRenumberedQueryIdTests : IDisposable
{
    private const int ServerId = 10262;
    private static readonly DateTime Now = Whole(DateTime.UtcNow);
    private static readonly DateTime Old = Now.AddDays(-5);
    private static readonly DateTime Recent = Now.AddHours(-1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanRegressionRenumberedQueryIdTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = "TestSrv",
        TimeRangeStart = Now.AddHours(-4),
        TimeRangeEnd = Now,
    };

    private string Row(long plan, string planHash, string? queryHash, long interval, DateTime lastExec, long executions, double cpu) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, replica_role, avg_rowcount)
VALUES ({_nextId++}, {Ts(lastExec.AddMinutes(1))}, {ServerId}, 'TestSrv', 'Db1', 1, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {Ts(lastExec)},
     'SELECT 1 FROM dbo.t', {(queryHash is null ? "NULL" : $"'{queryHash}'")}, {executions}, {cpu.ToString(System.Globalization.CultureInfo.InvariantCulture)},
     {(cpu + 20000).ToString(System.Globalization.CultureInfo.InvariantCulture)}, '{planHash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, NULL, 10)";

    /// <summary>
    /// Query 1: plan 1 (0xAAA) ran 100 times at 20,000 us a call five days ago under <paramref name="olderStatement"/>, and plan 2 (0xBBB) ran
    /// 100 times at 400,000 us a call an hour ago under <paramref name="newerStatement"/>: twenty times as dear, the newer plan the latest.
    /// </summary>
    private void Seed(string? olderStatement, string? newerStatement)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in new[]
                 {
                     Row(plan: 1, planHash: "0xAAA", queryHash: olderStatement, interval: 1, lastExec: Old, executions: 100, cpu: 20_000),
                     Row(plan: 2, planHash: "0xBBB", queryHash: newerStatement, interval: 2, lastExec: Recent, executions: 100, cpu: 400_000),
                 })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    private async Task<List<JsonElement>> ReadDrillDownRowsAsync()
    {
        var context = Context();
        var plan = await _duckDb.PlanArchiveReadAsync(
            System.Threading.CancellationToken.None,
            new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart),
            new ArchiveWindow("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14)));
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        return (await DrillDownCollector.ReadRegressedQueriesAsync(connection, context, plan, databases: null))
            .Select(r => JsonSerializer.SerializeToElement(r.Item)).ToList();
    }

    /// <summary>
    /// The PLAN_REGRESSION facts of the seeded rows. <paramref name="newestTable"/> builds the newest-row table from them first, so the cost read
    /// takes its rows from that table (the reduced source), else the store stays not ready and the read takes the raw rows.
    /// </summary>
    private async Task<List<Fact>> ReadPlanRegressionFactsAsync(bool newestTable)
    {
        if (newestTable)
        {
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            connection.Open();
            Assert.Equal(2L, QueryStoreIntervalNewest.Rebuild(connection));
        }
        var facts = new List<Fact>();
        await new DuckDbFactCollector(_duckDb).CollectPlanRegressionFactsAsync(Context(), facts);
        return facts.Where(f => f.Key == "PLAN_REGRESSION").ToList();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ThePlanRegressionFact_TwoStatementsUnderOneRenumberedQueryId_TheNewerTwentyTimesAsDear_RaisesNothing_AsTheDrillDown(bool newestTable)
    {
        Seed(olderStatement: "0xQOLD", newerStatement: "0xQNEW");

        Assert.Empty(await ReadPlanRegressionFactsAsync(newestTable));
        Assert.Empty(await ReadDrillDownRowsAsync());
    }

    [Theory]
    [InlineData("0xQ1", false)]
    [InlineData("0xQ1", true)]
    [InlineData(null, false)]
    [InlineData(null, true)]
    public async Task ThePlanRegressionFact_OneStatementWithACheapAndADearPlan_StillRaises_AsTheDrillDown(string? statement, bool newestTable)
    {
        Seed(olderStatement: statement, newerStatement: statement);

        Assert.Single(await ReadPlanRegressionFactsAsync(newestTable));
        var row = Assert.Single(await ReadDrillDownRowsAsync());
        Assert.Equal("0xBBB", row.GetProperty("latest_plan_hash").GetString());
    }

    [Fact]
    public async Task TheRegressedQueriesDrillDown_TwoStatementsUnderOneRenumberedQueryId_TheNewerTwentyTimesAsDear_RaiseNothing()
    {
        Seed(olderStatement: "0xQOLD", newerStatement: "0xQNEW");

        Assert.Empty(await ReadDrillDownRowsAsync());
    }

    [Theory]
    [InlineData("0xQ1")]
    [InlineData(null)]
    public async Task TheRegressedQueriesDrillDown_OneStatementWithACheapAndADearPlan_StillRaises(string? statement)
    {
        Seed(olderStatement: statement, newerStatement: statement);

        var row = Assert.Single(await ReadDrillDownRowsAsync());
        Assert.Equal(1L, row.GetProperty("query_id").GetInt64());
        Assert.Equal("0xBBB", row.GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(1L, row.GetProperty("best_plan_id").GetInt64());
        Assert.Equal(400_000d, row.GetProperty("latest_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(20_000d, row.GetProperty("best_cpu_per_exec_us").GetDouble(), 3);
        Assert.Equal(20d, row.GetProperty("regression_factor").GetDouble(), 3);
    }
}
