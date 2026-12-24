/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Net;
using System.Reflection;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11634: the fact pass reads of <c>v_query_stats</c> (the spill and high DOP aggregate, parameter sensitivity, bad actors and the plan
/// advisory, each with the stamp of its first raw row) read the hot table and only the archive files that can hold their window. Each test
/// seeds one store with hot rows and archived rows, adds archive files beside the real one (a copy whose name bounds nothing, and files
/// named long before the window), and compares a read through the plan that opts in with the same read over the view.
/// </summary>
[Collection("CollectionResetGate")]
public sealed class FactPassQueryStatsArchiveFilesTests : IDisposable
{
    private const int ServerId = 11634;
    private const string ServerName = "fact-pass-query-stats";
    private const string Table = "query_stats";

    private static readonly DateTime Now = Whole(DateTime.UtcNow);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public FactPassQueryStatsArchiveFilesTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        _archiveDir = Path.Combine(_tempDir, "archive");
        Directory.CreateDirectory(_archiveDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
        _duckDb.InitializeFromTemplateAsync().GetAwaiter().GetResult();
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

    /// <summary>The window reaches 14 days back, so it holds the archived rows (9 to 11 days back) and the hot rows (2 and 3 hours back).</summary>
    private static AnalysisContext Window() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = Now.AddDays(-14),
        TimeRangeEnd = Now,
    };

    /* Synchronous on purpose: the database lock is thread-affine (#2463), so no await may sit between taking it and releasing it. */
    private Task ExecuteAsync(params string[] statements)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        connection.Open();
        foreach (var sql in statements)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        return Task.CompletedTask;
    }

    /// <summary>A plan with one statement that wraps a column in a function, so the analyzer raises a warning that names the column.</summary>
    private static string WarningPlan(string column) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"" + WebUtility.HtmlEncode($"SELECT * FROM dbo.t WHERE UPPER({column}) = 1") + "\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + "StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "<Predicate><ScalarOperator ScalarString=\"" + WebUtility.HtmlEncode($"upper([db].[dbo].[t].[{column}])=(1)") + "\"><Const ConstValue=\"(1)\"/></ScalarOperator></Predicate>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>One snapshot row of a query. A row with <paramref name="maxWorker"/> of 20 million against a minimum of 20 thousand is a
    /// wide worker time spread (parameter sensitivity), compiled before the window starts.</summary>
    private string Row(DateTime collected, string hash, long executions, long worker, long spills, long maxWorker, string? planXml)
    {
        var plan = planXml is null ? "NULL" : "'" + planXml.Replace("'", "''") + "'";
        return $@"INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     creation_time, execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb, min_spills, max_spills,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_spills, max_dop, query_text, query_plan_xml)
VALUES ({_nextId++}, {Ts(collected)}, {ServerId}, '{ServerName}', 'Sales', '{hash}', '{hash}P', '{hash}H',
        {Ts(Now.AddDays(-17))}, 5000, 20000, {maxWorker}, 1024, 1048576, 0, 50,
        {executions}, {worker}, {worker}, 1000, {spills}, 8, 'SELECT 1', {plan})";
    }

    /// <summary>Three queries with archived rows, one with hot rows only, and one (0xS1) whose 120 executions need both its archived and its
    /// hot row to reach the bad actor floor of 100. Rows older than 7 days then go to one Parquet file named for today, and a copy of it
    /// named so that its name bounds nothing joins it.</summary>
    private async Task SeedAndArchiveAsync()
    {
        await ExecuteAsync(
            Row(Now.AddDays(-10), "0xA1", 200, 5_000_000, 40, 20_000_000, WarningPlan("c_a1")),
            Row(Now.AddDays(-9), "0xS1", 60, 2_400_000, 10, 20_000_000, null),
            Row(Now.AddDays(-11), "0xA2", 150, 3_000_000, 0, 20_000, WarningPlan("c_a2")),
            Row(Now.AddHours(-2), "0xH1", 300, 9_000_000, 70, 20_000_000, WarningPlan("c_h1")),
            Row(Now.AddHours(-3), "0xS1", 60, 2_400_000, 10, 20_000_000, null));

        var path = Path.Combine(_archiveDir, $"{Now:yyyyMMdd}_0300_{Table}.parquet").Replace("\\", "/");
        var before = Ts(Now.AddDays(-7));
        await ExecuteAsync(
            $"COPY (SELECT * FROM {Table} WHERE collection_time < {before}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)",
            $"DELETE FROM {Table} WHERE collection_time < {before}");
        Assert.NotEmpty(_duckDb.ArchiveParquetFiles(Table));

        /* A file whose name bounds nothing is read by every plan, so a copy of the real one proves a kept file is read. */
        File.Copy(path, Path.Combine(_archiveDir, "imported_" + Table + ".parquet"));
        await _duckDb.CreateArchiveViewsAsync();
        Assert.NotNull(await _duckDb.GetArchiveSpanAsync(Table, "collection_time", TestContext.Current.CancellationToken));
    }

    /// <summary>Parquet files named long before the window that hold rows from before it only: a read over the view opens them and drops their rows.</summary>
    private async Task WriteParquetDecoysAsync()
    {
        foreach (var name in new[] { "20200110_0300_" + Table + ".parquet", "202001_" + Table + ".parquet" })
        {
            var path = Path.Combine(_archiveDir, name).Replace("\\", "/");
            await ExecuteAsync(
                $"COPY (SELECT * REPLACE (TIMESTAMP '2020-01-10 00:00:00' AS collection_time) FROM {Table}) TO '{DuckDbInitializer.EscapeSqlPath(path)}' (FORMAT PARQUET)");
        }
    }

    /// <summary>Files named long before the window that are not Parquet: any statement that opens one fails.</summary>
    private void WriteDecoys()
    {
        foreach (var name in new[] { "202001_" + Table + ".parquet", "20200115_" + Table + "_pt001.parquet", "20200201_0300_" + Table + ".parquet" })
        {
            File.WriteAllText(Path.Combine(_archiveDir, name), "not a parquet file");
        }
    }

    /// <summary>The facts of one fact collector over the window, and the first raw row it stamped, as text: the same read gives the same text.
    /// The collector's own failure handling returns no facts for a read that throws.</summary>
    private async Task<string> ReadAsync(string collectMethod, bool prune)
    {
        var collector = new DuckDbFactCollector(_duckDb) { QueryStatsPruneFilesForTests = prune };
        var method = typeof(DuckDbFactCollector).GetMethod(collectMethod, BindingFlags.NonPublic | BindingFlags.Instance)!;
        var context = Window();
        var facts = new List<Fact>();
        await (Task)method.Invoke(collector, [context, facts])!;

        static string Number(double value) => value.ToString("R", CultureInfo.InvariantCulture);
        var lines = facts.OrderBy(f => f.Key, StringComparer.Ordinal).Select(f => string.Join("|",
            f.Key, Number(f.Value), f.ObjectName, f.DatabaseName,
            string.Join(",", f.Metadata.OrderBy(m => m.Key, StringComparer.Ordinal).Select(m => m.Key + "=" + Number(m.Value))),
            string.Join(";", f.Ranked.Select(r => r.ObjectName + "/" + r.DatabaseName + "=" + Number(r.Value)))));
        var stamps = context.RawFirstRows.OrderBy(r => r.Key, StringComparer.Ordinal).Select(r => "first row " + r.Key + " " + r.Value.ToString("O", CultureInfo.InvariantCulture));
        return string.Join("\n", lines.Concat(stamps));
    }

    [Theory]
    [InlineData("CollectQueryStatsFactsAsync", "QUERY_SPILLS")]
    [InlineData("CollectParameterSensitivityFactsAsync", "PARAMETER_SENSITIVITY")]
    [InlineData("CollectBadActorFactsAsync", "BAD_ACTOR_0xS1")]
    [InlineData("CollectPlanAdvisoryFactsAsync", "PLAN_WARNING")]
    public async Task TheQueryStatsFactRead_ThroughAPlanThatPrunesFiles_ReturnsTheFactsOfTheView(string collectMethod, string expectedKey)
    {
        await SeedAndArchiveAsync();
        await WriteParquetDecoysAsync();

        var view = await ReadAsync(collectMethod, prune: false);
        Assert.Contains(expectedKey, view);

        Assert.Equal(view, await ReadAsync(collectMethod, prune: true));
    }

    [Theory]
    [InlineData("CollectQueryStatsFactsAsync", "QUERY_SPILLS")]
    [InlineData("CollectParameterSensitivityFactsAsync", "PARAMETER_SENSITIVITY")]
    [InlineData("CollectBadActorFactsAsync", "BAD_ACTOR_0xS1")]
    [InlineData("CollectPlanAdvisoryFactsAsync", "PLAN_WARNING")]
    public async Task ArchiveFilesNamedBeforeTheWindow_AreNeverOpenedByTheQueryStatsFactRead(string collectMethod, string expectedKey)
    {
        await SeedAndArchiveAsync();
        var view = await ReadAsync(collectMethod, prune: false);
        Assert.Contains(expectedKey, view);

        /* The span and the generation are as the product holds them between archive passes: the decoys arrive after both. */
        WriteDecoys();

        Assert.Equal(view, await ReadAsync(collectMethod, prune: true));
    }

    [Theory]
    [InlineData("CollectQueryStatsFactsAsync")]
    [InlineData("CollectParameterSensitivityFactsAsync")]
    [InlineData("CollectBadActorFactsAsync")]
    [InlineData("CollectPlanAdvisoryFactsAsync")]
    public async Task APlanThatDoesNotPrune_StillOpensEveryFile(string collectMethod)
    {
        await SeedAndArchiveAsync();
        var view = await ReadAsync(collectMethod, prune: false);
        WriteDecoys();

        Assert.NotEqual(view, await ReadAsync(collectMethod, prune: false));
    }
}
