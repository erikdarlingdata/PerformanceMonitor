/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11408: a statement whose query_hash moves back and forth under one query_id, plan_id and plan hash is one query, not one query per hash.
/// Query 400 runs a cheap plan under statement hash 0xMA and, once, under 0xMB (10 runs, below the floor), and a dear plan only under 0xMB.
/// Keyed by hash, 0xMA holds only the cheap plan and 0xMB holds the dear plan beside a cheap one that ran too few times, so no pair is found.
/// As one query it is a regression, named by the PLAN_REGRESSION fact with no statement hash and by the regressed-queries drill-down. Query 300 is a
/// steady statement with a real regression, and query 200 is the renumbered query_id of #10262 (two statements that share no plan key) that raises nothing.
/// </summary>
public sealed class PlanRegressionMovingQueryHashTests : IClassFixture<SharedDuckDbFixture>
{
    private const int ServerId = 114_081;

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    private static readonly DateTime WindowStart = WindowEnd.AddHours(-4);
    private static readonly DateTime Newest = WindowEnd.AddMinutes(-30);

    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public PlanRegressionMovingQueryHashTests(SharedDuckDbFixture fixture)
    {
        fixture.ResetData();
        _duckDb = fixture.DuckDb;
    }

    private static AnalysisContext Context() => new()
    {
        ServerId = ServerId,
        ServerName = "MovingHashSrv",
        TimeRangeStart = WindowStart,
        TimeRangeEnd = WindowEnd,
    };

    private async Task SeedAsync(bool signatureOnNewestHash)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();

        async Task Execute(string sql, params object?[] values)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            foreach (var v in values)
                cmd.Parameters.Add(new DuckDBParameter { Value = v ?? DBNull.Value });
            await cmd.ExecuteNonQueryAsync();
        }

        async Task Store(long query, long plan, string planHash, string statement, long interval, DateTime last, long execs, double cpu)
        {
            await Execute(@"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_id, plan_id, execution_type_desc,
     first_execution_time, last_execution_time, query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count, runtime_stats_interval_id, interval_start_time_utc, avg_rowcount)
VALUES ($1, $2, $3, 'MovingHashSrv', 'DbA', $4, $5, 'Regular', $6, $7, $8, $9, $10, $11, $12, false, 0, $13, $6, 10)",
                _nextId++, last.AddMinutes(1), ServerId, query, plan, last.AddHours(-1), last, statement, execs, cpu, cpu + 20_000, planHash, interval);
        }

        var old = WindowEnd.AddDays(-5);
        var recent = WindowEnd.AddHours(-1);

        /* Query 400: the cheap plan under 0xMA, and once under 0xMB; the dear plan only under 0xMB. */
        await Store(400, 4001, "0xM1", "0xMA", 1, old, 500, 20_000);
        await Store(400, 4001, "0xM1", "0xMB", 2, old.AddHours(1), 10, 20_000);
        await Store(400, 4002, "0xM2", "0xMB", 3, recent, 500, 400_000);
        /* Query 300: a steady statement, a cheap and a dear plan under one hash. */
        await Store(300, 3001, "0xC1", "0xST", 4, old, 500, 20_000);
        await Store(300, 3002, "0xC2", "0xST", 5, recent, 500, 300_000);
        /* Query 200: a renumbered query_id, the cheap plan of one statement and the dear plan of another, which share no plan key. */
        await Store(200, 2001, "0xR1", "0xRA", 6, old, 500, 20_000);
        await Store(200, 2002, "0xR2", "0xRB", 7, recent, 500, 400_000);

        if (signatureOnNewestHash)
        {
            /* The plan cache row of the newest statement hash, compiled before the window, with a cheapest call under 10 ms against a dearest over 250 ms. */
            await Execute(@"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash,
     creation_time, execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb,
     min_spills, max_spills, query_text, delta_execution_count)
VALUES ($1, $2, $3, 'MovingHashSrv', 'DbA', '0xMB', '0xM2', $4, 5000, 20000, 20000000, 1024, 1024, 0, 0, 'cache text', 500)",
                1000L, Newest, ServerId, WindowStart.AddDays(-3));
        }
    }

    private async Task<List<JsonElement>> DrillDownAsync(AnalysisContext context)
    {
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
    /// The fact raises the moving query once, with no statement hash, beside the steady statement with its hash, and never the renumbered query_id. The drill-down
    /// names the same two queries, the moving one by its cheap plan against its dear one, and its plan_id is the cheap plan's, not one the hash split left out.
    /// </summary>
    [Fact]
    public async Task AQueryWhoseStatementHashMoves_IsOneQuery_RaisedOnce_ByTheFactAndTheDrillDown_AndASteadyOrRenumberedQueryIsNot()
    {
        await SeedAsync(signatureOnNewestHash: false);
        var context = Context();
        var facts = new List<Fact>();
        await new DuckDbFactCollector(_duckDb).CollectPlanRegressionFactsAsync(context, facts);

        Assert.Single(facts, f => f.Key == "PLAN_REGRESSION");
        var offenders = context.PlanRegressionOffenders!.OrderBy(o => o.QueryId).Select(o => $"{o.QueryId}|{o.QueryHash ?? "<null>"}").ToArray();
        Assert.Equal(new[] { "300|0xST", "400|<null>" }, offenders);

        var rows = (await DrillDownAsync(context)).OrderBy(r => r.GetProperty("query_id").GetInt64()).ToList();
        Assert.Equal(new[] { 300L, 400L }, rows.Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.Equal("0xM2", rows[1].GetProperty("latest_plan_hash").GetString());
        Assert.Equal("0xM1", rows[1].GetProperty("best_plan_hash").GetString());
        Assert.Equal(4001L, rows[1].GetProperty("best_plan_id").GetInt64());
        Assert.Equal(20d, rows[1].GetProperty("regression_factor").GetDouble(), 3);
        Assert.Equal("0xC2", rows[0].GetProperty("latest_plan_hash").GetString());
    }

    /// <summary>
    /// Query 400's newest statement hash, 0xMB, carries the parameter-sensitivity signature in the plan cache, and 0xMA, the older one, does not. The query's hash is NULL
    /// in the compare, so the flag is looked up by the newest hash of the latest plan. Query 300 has no signature and is not flagged.
    /// </summary>
    [Fact]
    public async Task AMovingQuery_KeepsItsParameterSensitivityFlag_FromItsNewestStatementHash()
    {
        await SeedAsync(signatureOnNewestHash: true);

        var rows = (await DrillDownAsync(Context())).OrderBy(r => r.GetProperty("query_id").GetInt64()).ToList();

        Assert.Equal(new[] { 300L, 400L }, rows.Select(r => r.GetProperty("query_id").GetInt64()).ToArray());
        Assert.False(rows[0].GetProperty("parameter_sensitivity_cofired").GetBoolean(), "query 300 carries no signature");
        Assert.True(rows[1].GetProperty("parameter_sensitivity_cofired").GetBoolean(), "query 400's newest statement hash carries the signature");
    }
}
