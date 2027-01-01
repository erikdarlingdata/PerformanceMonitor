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
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11617: a fact pass read of <c>v_query_store_stats</c> that opts in reads the hot table and only the archive files that can hold
/// its window. Each test seeds one store with hot rows and archived rows, adds archive files beside the real one (a copy whose name
/// bounds nothing, and files named long before the window), and compares a read through a plan that opts in with the same read over
/// the view.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class FactPassArchiveFilesTests : IDisposable
{
    private const int ServerId = 11617;
    private const string ServerName = "fact-pass-archive-files";
    private const string Table = "query_store_stats";

    private static readonly DateTime Now = Whole(DateTime.UtcNow);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = -9_000_000_000;
    private long _nextInterval = 1;

    public FactPassArchiveFilesTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
        global::Lite.Tests.RawQueryStoreReads.Mark(_duckDb);
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try
        {
            if (Directory.Exists(_tempDir)) Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    private static DateTime Whole(DateTime t) =>
        DateTime.SpecifyKind(new DateTime(t.Ticks - (t.Ticks % TimeSpan.TicksPerSecond)), DateTimeKind.Unspecified);

    private static string Ts(DateTime t) => $"TIMESTAMP '{t:yyyy-MM-dd HH:mm:ss}'";

    private static AnalysisContext Window(DateTime end, int hours = 1) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = end.AddHours(-hours),
        TimeRangeEnd = end,
    };

    private Task SeedAsync(string type, string database, long queryId, long executions, DateTime lastExecution, DateTime collected) =>
        SeedPlanAsync(type, database, queryId, queryId * 10, "0xPH" + queryId, 1000, executions, lastExecution, collected);

    private async Task SeedPlanAsync(
        string type, string database, long queryId, long planId, string planHash, long cpuUs, long executions, DateTime lastExecution, DateTime collected)
    {
        var id = _nextId++;
        var interval = _nextInterval++;
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ({id}, {Ts(collected)}, {ServerId}, '{ServerName}', '{database}', {queryId}, {planId}, '{type}',
        {Ts(lastExecution.AddMinutes(-30))}, {Ts(lastExecution)}, '0xQH{queryId}', {executions}, {cpuUs}, 2000,
        '{planHash}', false, 0, {interval}, {Ts(lastExecution.AddMinutes(-30))}, NULL, 'SELECT 1', NULL)";
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>Failing queries in three databases. Db1 has a baseline in the archive and a recent rise in the hot table, Db2 only
    /// archived failures, Db3 only recent ones. The archive holds rows collected 9 to 12 days back, inside the 14-day lookback.</summary>
    private async Task SeedAndArchiveAsync(bool twoPlans = false)
    {
        for (var q = 1; q <= 6; q++)
        {
            await SeedAsync("Aborted", "Db1", q, 4, Now.AddDays(-9 - q % 3), Now.AddDays(-9 - q % 3));
            await SeedAsync("Aborted", "Db1", q, 900 + q, Now.AddHours(-2), Now.AddHours(-2));
            await SeedAsync("Exception", "Db2", q, 30, Now.AddDays(-11), Now.AddDays(-11));
            await SeedAsync("Exception", "Db3", q, 800 + q, Now.AddHours(-3), Now.AddHours(-3));
            await SeedAsync("Regular", "Db1", q, 50, Now.AddDays(-10), Now.AddDays(-10));
        }

        if (twoPlans)
        {
            /* #11638: Regular queries with two plans. The cheap plan ran only in the archived days, so the plan regression cost reads find
               it in the archive file alone. The costly plan is hot: query 101's ran two hours back (the second cost window only), and
               query 102's five hours back (both cost windows, the first ending three hours back). */
            foreach (var (queryId, costlyAt) in new[] { (101L, Now.AddHours(-2)), (102L, Now.AddHours(-5)) })
            {
                await SeedPlanAsync("Regular", "Db1", queryId, queryId * 10 + 1, "0xCHEAP" + queryId, 1_000, 50, Now.AddDays(-10), Now.AddDays(-10));
                await SeedPlanAsync("Regular", "Db1", queryId, queryId * 10 + 2, "0xCOSTLY" + queryId, 50_000, 900, costlyAt, costlyAt);
            }
        }

        var archiver = new ArchiveService(_duckDb, _archiveDir);
        Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");
        Assert.NotEmpty(_duckDb.ArchiveParquetFiles(Table));

        /* A file whose name bounds nothing is read by every plan, so a copy of the real one proves a kept file is read. */
        var real = _duckDb.ArchiveParquetFiles(Table)[0];
        File.Copy(real.Path, Path.Combine(_archiveDir, "imported_" + Table + ".parquet"));
        await _duckDb.CreateArchiveViewsAsync();
    }

    /// <summary>Files named long before the window that are not Parquet: any statement that opens one fails.</summary>
    private void WriteDecoys()
    {
        foreach (var name in new[] { "202001_" + Table + ".parquet", "20200115_" + Table + "_pt001.parquet", "20200201_0300_" + Table + ".parquet" })
        {
            File.WriteAllText(Path.Combine(_archiveDir, name), "not a parquet file");
        }
    }

    private async Task<ArchiveReadPlan> PlanAsync(DateTime start, bool prune) =>
        await _duckDb.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow(Table, "last_execution_time", start, PruneFiles: prune));

    private sealed record Reads(
        List<PlanRegressionFailureRule.Failure> One,
        List<PlanRegressionFailureRule.Failure> First,
        List<PlanRegressionFailureRule.Failure> Second,
        List<DuckDbFactCollector.PlanRegressionDatabase> Databases);

    /// <summary>The opted-in reads of the plan regression family over one plan: a window's failures, the failures of two windows in one
    /// statement, and the database list of the failure statement.</summary>
    private async Task<Reads> ReadAsync(bool prune)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Window(Now.AddHours(-3));
        var second = Window(Now);
        var start = first.TimeRangeStart.AddDays(-14);
        var plan = await PlanAsync(start, prune);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        var one = await DuckDbFactCollector.ReadPlanRegressionFailuresAsync(connection, second, plan);
        var (firstRows, secondRows) = await DuckDbFactCollector.ReadPlanRegressionFailuresForBothAsync(connection, first, second, plan);
        var databases = await DuckDbFactCollector.ReadPlanRegressionDatabasesAsync(
            connection, second, plan, new DuckDbFactCollector.PlanRegressionCostWindow(start, Now), failures: true);
        return new Reads(one, firstRows, secondRows, databases);
    }

    /// <summary>The cost reads keep a query only when its costly plan ran in the window, so their windows reach the seeded runs.</summary>
    private const int CostWindowHours = 6;

    /// <summary>The one-window cost statement over <see cref="Window"/> of now, through a plan that listed the archive for the window's scan.</summary>
    private async Task<List<DuckDbFactCollector.RankedPlanRegression>> ReadRankedCostAsync(bool prune)
    {
        var token = TestContext.Current.CancellationToken;
        var context = Window(Now, CostWindowHours);
        var scan = DuckDbFactCollector.PlanRegressionCostWindow.Exact(context);
        var plan = await PlanAsync(scan.ScanStart, prune);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        return await DuckDbFactCollector.ReadRankedPlanRegressionCandidatesAsync(
            connection, context, plan, DuckDbFactCollector.PlanRegressionCostSql, databases: null);
    }

    /// <summary>The two-window cost statement over a window ending three hours back and one ending now, through a plan that listed the archive for both.</summary>
    private async Task<List<DuckDbFactCollector.WindowedPlanRegression>> ReadCostPairAsync(bool prune)
    {
        var token = TestContext.Current.CancellationToken;
        var first = Window(Now.AddHours(-3), CostWindowHours);
        var second = Window(Now, CostWindowHours);
        var firstScan = DuckDbFactCollector.PlanRegressionCostWindow.Exact(first);
        var secondScan = DuckDbFactCollector.PlanRegressionCostWindow.Exact(second);
        var both = new DuckDbFactCollector.PlanRegressionCostWindow(firstScan.ScanStart, secondScan.ScanEnd);
        var plan = await PlanAsync(both.ScanStart, prune);

        using var readLock = _duckDb.AcquireReadLock(token);
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(token);
        return await DuckDbFactCollector.ReadRankedPlanRegressionPairAsync(connection, second, plan, null, both, firstScan, secondScan);
    }

    private static void AssertSame(Reads expected, Reads actual)
    {
        Assert.Equal(expected.One, actual.One);
        Assert.Equal(expected.First, actual.First);
        Assert.Equal(expected.Second, actual.Second);
        Assert.Equal(expected.Databases, actual.Databases);
    }

    [Fact]
    public async Task TheFailureReads_ThroughAPlanThatPrunesFiles_ReturnTheRowsOfTheView()
    {
        await SeedAndArchiveAsync();
        var view = await ReadAsync(prune: false);
        Assert.NotEmpty(view.One);
        Assert.NotEmpty(view.Databases);

        AssertSame(view, await ReadAsync(prune: true));
    }

    [Fact]
    public async Task ArchiveFilesNamedBeforeTheWindow_AreNeverOpened()
    {
        await SeedAndArchiveAsync();
        var view = await ReadAsync(prune: false);

        /* The span and the generation are as the product holds them between archive passes: the decoys arrive after both. */
        Assert.NotNull(await _duckDb.GetArchiveSpanAsync(Table, "last_execution_time", TestContext.Current.CancellationToken));
        WriteDecoys();

        AssertSame(view, await ReadAsync(prune: true));
    }

    [Fact]
    public async Task APlanThatDoesNotPrune_StillReadsEveryFile()
    {
        await SeedAndArchiveAsync();
        Assert.NotNull(await _duckDb.GetArchiveSpanAsync(Table, "last_execution_time", TestContext.Current.CancellationToken));
        WriteDecoys();

        await Assert.ThrowsAnyAsync<Exception>(() => ReadAsync(prune: false));
    }

    [Fact]
    public async Task AGenerationThatMovesBetweenThePlanAndApply_KeepsTheView()
    {
        await SeedAndArchiveAsync();
        var start = Now.AddDays(-15);
        var plan = await PlanAsync(start, prune: true);
        const string sql = "SELECT count(*) FROM v_query_store_stats";
        Assert.NotEqual(sql, plan.Apply(sql, start));

        _duckDb.BumpArchiveViewGeneration();

        Assert.Equal(sql, plan.Apply(sql, start));
    }

    [Fact]
    public async Task AStatementThatReadsFromBeforeThePlansListing_KeepsTheView()
    {
        await SeedAndArchiveAsync();
        var start = Now.AddDays(-15);
        var plan = await PlanAsync(start, prune: true);
        const string sql = "SELECT count(*) FROM v_query_store_stats";

        Assert.Equal(sql, plan.Apply(sql, start.AddDays(-1)));
        Assert.Equal(sql, plan.Apply(sql));
        Assert.NotEqual(sql, plan.Apply(sql, start.AddHours(1)));
    }

    /// <summary>
    /// #11638: the cost statement's reads opt in to the files cut with the statement's own lower bound (#11635). A store whose Regular
    /// rows hold a query with two plans, the cheap one in the archive file only, gives the reads rows; the decoys are named before the
    /// window, so a read that kept the view instead of the cut opens one and fails, and a read that dropped the file with the cheap plan
    /// returns fewer rows.
    /// </summary>
    [Fact]
    public async Task TheRankedCostRead_ThroughAPlanThatPrunesFiles_ReturnsTheRowsOfTheView()
    {
        await SeedAndArchiveAsync(twoPlans: true);
        var view = await ReadRankedCostAsync(prune: false);
        Assert.Equal(new long[] { 101, 102 }, view.Select(r => r.Candidate.QueryId).Order().ToArray());

        Assert.NotNull(await _duckDb.GetArchiveSpanAsync(Table, "last_execution_time", TestContext.Current.CancellationToken));
        WriteDecoys();

        Assert.Equal(view, await ReadRankedCostAsync(prune: true));
    }

    [Fact]
    public async Task TheCostPairRead_ThroughAPlanThatPrunesFiles_ReturnsTheRowsOfTheView()
    {
        await SeedAndArchiveAsync(twoPlans: true);
        var view = await ReadCostPairAsync(prune: false);
        /* Query 101 has its costly plan in the second window only, query 102 in both. */
        Assert.Equal(new[] { (0, 102L), (1, 101L), (1, 102L) }, view.Select(r => (r.Window, r.Row.Candidate.QueryId)).Order().ToArray());

        Assert.NotNull(await _duckDb.GetArchiveSpanAsync(Table, "last_execution_time", TestContext.Current.CancellationToken));
        WriteDecoys();

        Assert.Equal(view, await ReadCostPairAsync(prune: true));
    }
}
