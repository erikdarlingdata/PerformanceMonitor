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
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: a pass someone waits on (an on-demand analyze_server) reads the plan regression failures beside the cost read, as a compare
/// does, so the failures read's time stops adding to the cost read's on the pass's longest collector. The scheduled pass keeps its two
/// statements one after the other. The failures a pass hands over are the same in both orders.
/// </summary>
public sealed class PlanRegressionFailuresBesideCostReadTests : IDisposable
{
    private const int ServerId = 11246;
    private const string ServerName = "FailuresBesideCostServer";

    private readonly string _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_11246_" + Guid.NewGuid().ToString("N")[..8]);
    private readonly DuckDbInitializer _duckDb;

    public PlanRegressionFailuresBesideCostReadTests()
    {
        Directory.CreateDirectory(Path.Combine(_tempDir, "archive"));
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best effort */ }
    }

    private static AnalysisContext Context(int familyParallelism)
    {
        var now = DateTime.UtcNow;
        return new AnalysisContext
        {
            ServerId = ServerId,
            ServerName = ServerName,
            TimeRangeStart = now.AddHours(-4),
            TimeRangeEnd = now,
            FamilyParallelism = familyParallelism,
        };
    }

    /// <summary>Three queries that aborted and one that raised an exception inside the window, each with its executions.</summary>
    private async Task SeedFailuresAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync();
        var collected = DateTime.UtcNow.AddHours(-2);
        long id = 1;
        foreach (var (type, queryId, executions) in new[] { ("Aborted", 1L, 9L), ("Aborted", 2L, 14L), ("Aborted", 3L, 22L), ("Exception", 4L, 11L) })
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = @"
INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ($1, $2, $3, $4, 'FailDb', $5, $6, $7, $8, $9, $10, $11, 1000, 2000, $12, false, 0, $13, $8, NULL, 'SELECT 1', NULL)";
            cmd.Parameters.Add(new DuckDBParameter { Value = id });
            cmd.Parameters.Add(new DuckDBParameter { Value = collected });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
            cmd.Parameters.Add(new DuckDBParameter { Value = queryId });
            cmd.Parameters.Add(new DuckDBParameter { Value = queryId * 10 });
            cmd.Parameters.Add(new DuckDBParameter { Value = type });
            cmd.Parameters.Add(new DuckDBParameter { Value = collected.AddMinutes(-30) });
            cmd.Parameters.Add(new DuckDBParameter { Value = collected });
            cmd.Parameters.Add(new DuckDBParameter { Value = "0xQH" + queryId });
            cmd.Parameters.Add(new DuckDBParameter { Value = executions });
            cmd.Parameters.Add(new DuckDBParameter { Value = "0xPH" + queryId });
            cmd.Parameters.Add(new DuckDBParameter { Value = id });
            await cmd.ExecuteNonQueryAsync();
            id++;
        }
    }

    [Fact]
    public async Task AnOnDemandPass_ReadsTheFailuresWhileTheCostReadStarts_AndHandsOverTheScheduledPassesFailures()
    {
        await SeedFailuresAsync();

        var scheduled = Context(familyParallelism: 1);
        await new DuckDbFactCollector(_duckDb).CollectPlanRegressionFactsAsync(scheduled, new List<Fact>());
        Assert.NotNull(scheduled.PlanRegressionFailures);
        Assert.Equal(4, scheduled.PlanRegressionFailures!.Count);

        /* The failures read holds its first slice of the store open until the cost read is about to start, or gives up: the scheduled order
           has the cost read start after the failures read has ended, so it never sees the signal. The signal is set with no lock held, so
           the wait depends on nothing another test's writer can queue. */
        var costReadAboutToStart = new ManualResetEventSlim(false);
        var costReadStartedDuringFailuresHold = false;
        var collector = new DuckDbFactCollector(_duckDb)
        {
            BeforePlanRegressionCostReadForTests = _ => costReadAboutToStart.Set(),
            InPlanRegressionFailuresOwnHoldForTests = () => costReadStartedDuringFailuresHold = costReadAboutToStart.Wait(TimeSpan.FromSeconds(30)),
        };
        var onDemand = Context(familyParallelism: DuckDbFactCollector.MaxFamilyParallelism);
        var facts = new List<Fact>();
        await collector.CollectPlanRegressionFactsAsync(onDemand, facts);

        Assert.True(costReadStartedDuringFailuresHold, "the cost read did not start while the failures read was still in its first hold: the pass read them one after the other");
        Assert.Equal(scheduled.PlanRegressionFailures, onDemand.PlanRegressionFailures);
        Assert.Empty(onDemand.CollectionFailures);
        var fact = Assert.Single(facts);
        Assert.Equal("PLAN_REGRESSION", fact.Key);
    }

    [Fact]
    public async Task AnOnDemandPass_WhoseFailuresReadFaults_RecordsTheFailureOnItsOwnFlow_AndStillReadsTheCosts()
    {
        await SeedFailuresAsync();

        var costReadRan = false;
        var collector = new DuckDbFactCollector(_duckDb)
        {
            BeforePlanRegressionCostReadForTests = _ => costReadRan = true,
            InPlanRegressionFailuresOwnHoldForTests = () => throw new InvalidOperationException("the failures read broke"),
        };
        var context = Context(familyParallelism: DuckDbFactCollector.MaxFamilyParallelism);
        await collector.CollectPlanRegressionFactsAsync(context, new List<Fact>());

        Assert.True(costReadRan);
        var failure = Assert.Single(context.CollectionFailures);
        Assert.Equal(CollectionFailureOutcome.Error, failure.Outcome);
        Assert.Equal("CollectPlanRegressionFactsAsync", failure.Read);
        Assert.Empty(context.PlanRegressionFailures ?? []);
    }
}
