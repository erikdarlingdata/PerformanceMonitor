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
/// #10200: one plan_id can carry two query_plan_hash values (Query Store renumbers its ids after a clear, a restore or a drop and recreate of
/// a same-named database), and the plan regression reads group plan_ids by that hash. The hash a plan_id takes must be its newest row's
/// (ties on the hash), so the read returns the same rows on every run. The store holds one plan_id whose older interval carries one hash and
/// whose newer interval carries another, written first so a pick that takes the first row it meets takes the older hash.
/// </summary>
public sealed class PlanIdWithTwoHashesTests : IDisposable
{
    private const int ServerId = 10200;
    private const int Runs = 10;
    private static readonly DateTime Now = Whole(DateTime.UtcNow);
    private static readonly DateTime Old = Now.AddDays(-5);
    private static readonly DateTime Recent = Now.AddHours(-1);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanIdWithTwoHashesTests()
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

    private string Row(long plan, string hash, long interval, DateTime collected, DateTime lastExec, long executions, double cpu, bool nullTime = false) =>
        $@"INSERT INTO query_store_stats (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id,
     execution_type_desc, first_execution_time, last_execution_time, query_text, query_hash, execution_count, avg_cpu_time_us,
     avg_duration_us, query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, replica_role, avg_rowcount)
VALUES ({_nextId++}, {Ts(collected)}, {ServerId}, 'TestSrv', 'Db1', 1, {plan}, 'Regular', {Ts(lastExec.AddHours(-1))}, {(nullTime ? "NULL" : Ts(lastExec))},
     'SELECT 1 FROM dbo.t', '0xQ1', {executions}, {cpu.ToString(System.Globalization.CultureInfo.InvariantCulture)},
     {(cpu + 20000).ToString(System.Globalization.CultureInfo.InvariantCulture)}, '{hash}', false, 0, {interval}, {Ts(lastExec.AddHours(-1))}, NULL, 10)";

    /// <summary>
    /// Plan 1 carries 0xAAA in an old interval and 0xBBB in a newer one, 100 executions each. Plan 2 carries 0xAAA only. Plan 1's newest row
    /// names 0xBBB, so plan 1 is the 0xBBB group (cost blended over both its intervals) and plan 2 the 0xAAA group: a regression of plan 1
    /// against plan 2. A plan 1 that takes 0xAAA would join plan 2's group and leave nothing to compare. With <paramref name="nullTimeRow"/>,
    /// a second 0xAAA row of plan 1 has no last_execution_time: it never names the plan's hash, and the reads' window filter leaves it out.
    /// </summary>
    private void Seed(bool nullTimeRow = false)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        var rows = new List<string>
        {
            Row(plan: 1, hash: "0xAAA", interval: 1, collected: Old.AddMinutes(1), lastExec: Old, executions: 100, cpu: 20_000),
            Row(plan: 1, hash: "0xBBB", interval: 11, collected: Recent.AddMinutes(1), lastExec: Recent, executions: 100, cpu: 400_000),
            Row(plan: 2, hash: "0xAAA", interval: 2, collected: Old.AddHours(2).AddMinutes(1), lastExec: Old.AddHours(2), executions: 100, cpu: 20_000),
        };
        if (nullTimeRow)
            rows.Add(Row(plan: 1, hash: "0xAAA", interval: 12, collected: Recent.AddMinutes(2), lastExec: Recent, executions: 100, cpu: 20_000, nullTime: true));
        foreach (var sql in rows)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ThePlanRegressionCostRead_PicksThePlanIdsNewestHash_OnEveryRun(bool nullTimeRow)
    {
        Seed(nullTimeRow);
        var context = Context();
        var token = TestContext.Current.CancellationToken;

        var runs = new List<List<DuckDbFactCollector.PlanRegressionCandidate>>();
        for (var i = 0; i < Runs; i++)
        {
            var plan = await _duckDb.PlanArchiveReadAsync("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14), token);
            using var readLock = _duckDb.AcquireReadLock(token);
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync(token);
            runs.Add(await DuckDbFactCollector.ReadPlanRegressionCandidatesAsync(connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql));
        }

        /* Plan 1 is the newest group and plan 2 the cheapest: the regression exists only if plan 1 takes the hash of its newest row. */
        var candidate = Assert.Single(runs[0]);
        Assert.Equal(1L, candidate.QueryId);
        Assert.Equal(1L, candidate.LatestPlanId!.Value);
        Assert.Equal(2L, candidate.BestPlanId!.Value);
        Assert.Equal(210_000d, candidate.LatestCpu, 3);
        Assert.Equal(20_000d, candidate.BestCpu, 3);
        Assert.Equal(10.5d, candidate.RegressionFactor, 3);
        foreach (var run in runs)
            Assert.Equal(runs[0], run);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task TheRegressedQueriesDrillDown_PicksThePlanIdsNewestHash_OnEveryRun(bool nullTimeRow)
    {
        Seed(nullTimeRow);
        var context = Context();

        var runs = new List<List<string>>();
        for (var i = 0; i < Runs; i++)
        {
            var plan = await _duckDb.PlanArchiveReadAsync(
                System.Threading.CancellationToken.None,
                new ArchiveWindow("query_stats", "collection_time", context.TimeRangeStart),
                new ArchiveWindow("query_store_stats", "last_execution_time", context.TimeRangeStart.AddDays(-14)));
            using var readLock = _duckDb.AcquireReadLock();
            using var connection = _duckDb.CreateConnection();
            await connection.OpenAsync();
            runs.Add((await DrillDownCollector.ReadRegressedQueriesAsync(connection, context, plan, databases: null))
                .Select(r => JsonSerializer.Serialize(r.Item)).ToList());
        }

        var row = JsonDocument.Parse(Assert.Single(runs[0])).RootElement;
        Assert.Equal(1L, row.GetProperty("query_id").GetInt64());
        Assert.Equal("0xBBB", row.GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xAAA", row.GetProperty("best_plan_hash").GetString());
        Assert.Equal(2L, row.GetProperty("best_plan_id").GetInt64());
        foreach (var run in runs)
            Assert.Equal(runs[0], run);
    }

    /// <summary>
    /// The pick expression the three reads share, run over rows that carry a hash and a time. A NULL time ranks below every dated row, as
    /// Darling's ORDER BY last_execution_time DESC NULLS LAST ranks it (DuckDB compares a NULL struct field as larger than every value, so a
    /// bare (last_execution_time, query_plan_hash) key picks the NULL-time row). A NULL hash never wins. The reads' window filter drops a
    /// NULL-time row before the pick, so this is the one place the NULL-time rule is exercised.
    /// </summary>
    [Theory]
    [InlineData("('0xA', NULL::TIMESTAMP), ('0xB', TIMESTAMP '2026-01-01')", "0xB")]
    [InlineData("('0xB', TIMESTAMP '2026-01-01'), ('0xA', NULL::TIMESTAMP)", "0xB")]
    [InlineData("('0xA', TIMESTAMP '2026-01-01'), ('0xB', NULL::TIMESTAMP)", "0xA")]
    [InlineData("('0xC', NULL::TIMESTAMP), ('0xA', TIMESTAMP '2026-01-01'), ('0xB', TIMESTAMP '2026-02-01')", "0xB")]
    [InlineData("('0xB', TIMESTAMP '2026-01-01'), ('0xA', TIMESTAMP '2026-02-01')", "0xA")]
    [InlineData("('0xA', TIMESTAMP '2026-01-01'), ('0xB', TIMESTAMP '2026-01-01')", "0xB")]
    [InlineData("('0xA', NULL::TIMESTAMP), ('0xB', NULL::TIMESTAMP)", "0xB")]
    [InlineData("(NULL::VARCHAR, TIMESTAMP '2026-03-01'), ('0xA', TIMESTAMP '2026-01-01')", "0xA")]
    [InlineData("(NULL::VARCHAR, TIMESTAMP '2026-03-01'), ('0xA', NULL::TIMESTAMP)", "0xA")]
    [InlineData("(NULL::VARCHAR, TIMESTAMP '2026-03-01'), (NULL::VARCHAR, NULL::TIMESTAMP)", null)]
    public void ThePickExpression_RanksANullTimeLast_AndNeverPicksANullHash(string rows, string? expected)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $"SELECT {PlanIdHashPickSql.Expression} FROM (VALUES {rows}) AS v(query_plan_hash, last_execution_time)";
        var picked = cmd.ExecuteScalar();
        Assert.Equal(expected, picked is null or DBNull ? null : (string)picked);
    }
}
