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
using System.Reflection;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11657: a plan that opts in to the files cut (#11617, #11634) keeps the archive files it listed and kept for each opted-in table, and
/// the fact pass's slow lines carry them. Each test seeds one store with archived rows in <c>query_store_stats</c> and <c>query_stats</c>
/// and adds archive files beside the real ones: a copy whose name bounds nothing (kept), and three copies named long before the window
/// (listed, never kept). The tests assert the counts and the reason a table fell back to the view, never the line's wording.
///
/// <para>Collection <c>app-logger-statics</c>: the line tests drain the process-wide log buffer and set the process-wide slow threshold.</para>
/// </summary>
[Collection("app-logger-statics")]
public sealed class ArchiveFilesKeptLineTests : IDisposable
{
    private const int ServerId = 11657;
    private const string ServerName = "ArchiveFilesKeptServer";
    private const string StoreTable = "query_store_stats";
    private const string StatsTable = "query_stats";
    private const int OldFiles = 3;

    private static readonly DateTime Now = Whole(DateTime.UtcNow);

    private readonly string _tempDir;
    private readonly string _archiveDir;
    private readonly DuckDbInitializer _duckDb;
    private readonly Dictionary<string, int> _realFiles = new(StringComparer.Ordinal);
    private long _nextStoreId = -8_000_000_000;
    private long _nextInterval = 1;

    public ArchiveFilesKeptLineTests()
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
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.FromSeconds(2);
        DuckDbFactCollector.FactPassSlowThreshold = DuckDbFactCollector.DefaultFactPassSlowThreshold;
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

    /// <summary>The window reaches 14 days back, so it holds the archived rows (9 to 11 days back) and the hot rows (2 hours back).</summary>
    private static AnalysisContext Window() => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = Now.AddDays(-14),
        TimeRangeEnd = Now,
    };

    /* Synchronous on purpose: the database lock is thread-affine (#2463), so no await may sit between taking it and releasing it. */
    private void Execute(params string[] statements)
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
    }

    private string StoreRow(string type, long queryId, long executions, DateTime lastExecution) =>
        $@"INSERT INTO query_store_stats
    (collection_id, collection_time, server_id, server_name, database_name,
     query_id, plan_id, execution_type_desc, first_execution_time, last_execution_time,
     query_hash, execution_count, avg_cpu_time_us, avg_duration_us,
     query_plan_hash, is_forced_plan, force_failure_count,
     runtime_stats_interval_id, interval_start_time_utc, replica_role, query_text, avg_rowcount)
VALUES ({_nextStoreId++}, {Ts(lastExecution)}, {ServerId}, '{ServerName}', 'Db1', {queryId}, {queryId * 10}, '{type}',
        {Ts(lastExecution.AddMinutes(-30))}, {Ts(lastExecution)}, '0xQH{queryId}', {executions}, 1000, 2000,
        '0xPH{queryId}', false, 0, {_nextInterval++}, {Ts(lastExecution.AddMinutes(-30))}, NULL, 'SELECT 1', NULL)";

    private static string StatsRow(long id, DateTime collected) =>
        $@"INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     creation_time, execution_count, min_worker_time, max_worker_time, min_grant_kb, max_grant_kb, min_spills, max_spills,
     delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_spills, max_dop, query_text, query_plan_xml)
VALUES ({id}, {Ts(collected)}, {ServerId}, '{ServerName}', 'Sales', '0xA1', '0xA1P', '0xA1H',
        {Ts(Now.AddDays(-17))}, 5000, 20000, 20000000, 1024, 1048576, 0, 50,
        200, 5000000, 5000000, 1000, 40, 8, 'SELECT 1', NULL)";

    /// <summary>Rows in both tables, the older ones archived to one file each by the archive pass, then for each table a copy of its file
    /// whose name bounds nothing and <see cref="OldFiles"/> copies named long before the window.</summary>
    private async Task SeedAndArchiveAsync()
    {
        for (var q = 1; q <= 3; q++)
        {
            Execute(StoreRow("Aborted", q, 4, Now.AddDays(-9 - q % 3)), StoreRow("Aborted", q, 900 + q, Now.AddHours(-2)));
        }

        Execute(StatsRow(1, Now.AddDays(-10)), StatsRow(2, Now.AddHours(-2)));

        var archiver = new ArchiveService(_duckDb, _archiveDir);
        Assert.True(await archiver.ArchiveOldDataAsync(hotDataDays: 7), "the archive pass did not run");

        foreach (var table in new[] { StoreTable, StatsTable })
        {
            var real = _duckDb.ArchiveParquetFiles(table);
            Assert.NotEmpty(real);
            _realFiles[table] = real.Count;

            /* Real Parquet files, so no statement fails on one. A file whose name bounds nothing is read by every plan. */
            File.Copy(real[0].Path, Path.Combine(_archiveDir, "imported_" + table + ".parquet"));
            foreach (var name in new[] { "20200110_0300_" + table + ".parquet", "202001_" + table + ".parquet", "20200115_" + table + "_pt001.parquet" })
            {
                File.Copy(real[0].Path, Path.Combine(_archiveDir, name));
            }
        }

        await _duckDb.CreateArchiveViewsAsync();
    }

    private Task<ArchiveReadPlan> PlanAsync(string table, string timeColumn, DateTime start) =>
        _duckDb.PlanArchiveReadAsync(TestContext.Current.CancellationToken, new ArchiveWindow(table, timeColumn, start, PruneFiles: true));

    /// <summary>The two numbers that follow <paramref name="table"/> in <paramref name="text"/>: the files kept, then the files listed.</summary>
    private static (int Kept, int Listed) CountsAfter(string text, string table)
    {
        var match = Regex.Match(text, Regex.Escape(table) + @"\D+(\d+)\D+(\d+)", RegexOptions.CultureInvariant);
        Assert.True(match.Success, "no counts after " + table + " in: " + text);
        return (int.Parse(match.Groups[1].Value, CultureInfo.InvariantCulture), int.Parse(match.Groups[2].Value, CultureInfo.InvariantCulture));
    }

    private int ExpectedKept(string table) => _realFiles[table] + 1;

    private int ExpectedListed(string table) => _realFiles[table] + 1 + OldFiles;

    [Fact]
    public async Task ACutTable_ReportsTheFilesKeptOfTheFilesListed()
    {
        await SeedAndArchiveAsync();

        var plan = await PlanAsync(StoreTable, "last_execution_time", Now.AddDays(-15));

        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));
        Assert.Equal(ArchiveFilesOutcome.Cut, files.Outcome);
        Assert.Equal(ExpectedKept(StoreTable), files.Kept);
        Assert.Equal(ExpectedListed(StoreTable), files.Listed);
        Assert.Equal((files.Kept, files.Listed), CountsAfter(plan.DescribeArchiveFiles(), StoreTable));
    }

    [Fact]
    public async Task ATableWhoseArchiveHoldsNothingInTheWindow_IsReportedAsHotOnly()
    {
        await SeedAndArchiveAsync();

        /* The archive's newest row is 9 days back. */
        var plan = await PlanAsync(StoreTable, "last_execution_time", Now.AddDays(-1));

        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));
        Assert.Equal(ArchiveFilesOutcome.HotOnly, files.Outcome);
        Assert.Contains(StoreTable, plan.DescribeArchiveFiles(), StringComparison.Ordinal);
        Assert.DoesNotMatch(@"\d", plan.DescribeArchiveFiles());
    }

    [Fact]
    public async Task ATableWhoseViewRemovesCopies_IsReportedAsKeepingTheView()
    {
        var plan = await PlanAsync("config_alert_log", "collection_time", Now.AddDays(-15));

        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf("config_alert_log"));
        Assert.Equal(ArchiveFilesOutcome.DedupView, files.Outcome);
        Assert.Equal(0, files.Listed);
        Assert.Contains("config_alert_log", plan.DescribeArchiveFiles(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task ATableWithAnUnreadableFile_IsReadThroughTheView()
    {
        await SeedAndArchiveAsync();
        await File.WriteAllTextAsync(Path.Combine(_archiveDir, "imported_damaged_" + StoreTable + ".parquet"), "not a parquet file", TestContext.Current.CancellationToken);
        await _duckDb.CreateArchiveViewsAsync();

        var plan = await PlanAsync(StoreTable, "last_execution_time", Now.AddDays(-15));

        const string sql = "SELECT count(*) FROM v_query_store_stats";
        Assert.Equal(sql, plan.Apply(sql, Now.AddDays(-14)));
        Assert.Null(_duckDb.ArchiveFilesPickedAt(StoreTable, Now.AddDays(-15)));
        Execute(plan.Apply(sql, Now.AddDays(-14)));
    }

    [Fact]
    public async Task AListingThatThrows_IsReportedAsKeepingTheView()
    {
        await SeedAndArchiveAsync();
        _duckDb.ArchiveListingForTests = _ => throw new IOException("the archive folder cannot be listed");

        var plan = await PlanAsync(StoreTable, "last_execution_time", Now.AddDays(-15));

        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));
        Assert.Equal(ArchiveFilesOutcome.ListingFailed, files.Outcome);
        Assert.Equal(0, files.Kept);
        const string sql = "SELECT count(*) FROM v_query_store_stats";
        Assert.Equal(sql, plan.Apply(sql, Now.AddDays(-14)));
    }

    [Fact]
    public async Task AGenerationThatMovesAfterThePlan_IsCountedAsViewReadsOnTheTable()
    {
        await SeedAndArchiveAsync();
        var start = Now.AddDays(-15);
        var plan = await PlanAsync(StoreTable, "last_execution_time", start);
        const string sql = "SELECT count(*) FROM v_query_store_stats";

        Assert.NotEqual(sql, plan.Apply(sql, start));
        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));
        Assert.Equal(0, files.MovedGenerationViews);

        _duckDb.BumpArchiveViewGeneration();
        Assert.Equal(sql, plan.Apply(sql, start));
        Assert.Equal(sql, plan.Apply(sql, start));

        Assert.Equal(2, files.MovedGenerationViews);
        Assert.Equal(0, files.UnboundedViews);
        Assert.Equal(ExpectedKept(StoreTable), files.Kept);
    }

    [Fact]
    public async Task AStatementThatPassesNoStartTheFilesWereListedFor_IsCountedAsAViewReadOnTheTable()
    {
        await SeedAndArchiveAsync();
        var start = Now.AddDays(-15);
        var plan = await PlanAsync(StoreTable, "last_execution_time", start);
        const string sql = "SELECT count(*) FROM v_query_store_stats";

        Assert.Equal(sql, plan.Apply(sql));
        Assert.Equal(sql, plan.Apply(sql, start.AddDays(-1)));
        Assert.NotEqual(sql, plan.Apply(sql, start.AddHours(1)));

        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));
        Assert.Equal(2, files.UnboundedViews);
        Assert.Equal(0, files.MovedGenerationViews);
    }

    /// <summary>#11664: a statement that names one table's view twice is one statement, so it adds one view read to the table.</summary>
    [Fact]
    public async Task AStatementNamingOneViewTwice_PassingNoStart_CountsOneViewRead_AndTwoStatementsCountTwo()
    {
        await SeedAndArchiveAsync();
        var plan = await PlanAsync(StoreTable, "last_execution_time", Now.AddDays(-15));
        const string twice = "SELECT count(*) FROM v_query_store_stats a JOIN v_query_store_stats b ON a.query_id = b.query_id";
        const string once = "SELECT count(*) FROM v_query_store_stats";
        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));

        Assert.Equal(twice, plan.Apply(twice));
        Assert.Equal(1, files.UnboundedViews);

        Assert.Equal(once, plan.Apply(once));
        Assert.Equal(2, files.UnboundedViews);
        Assert.Equal(0, files.MovedGenerationViews);
    }

    /// <summary>#11664: the same count when the archive view generation moved after the plan was taken.</summary>
    [Fact]
    public async Task AStatementNamingOneViewTwice_AfterTheGenerationMoved_CountsOneViewRead_AndTwoStatementsCountTwo()
    {
        await SeedAndArchiveAsync();
        var start = Now.AddDays(-15);
        var plan = await PlanAsync(StoreTable, "last_execution_time", start);
        const string twice = "SELECT count(*) FROM v_query_store_stats a JOIN v_query_store_stats b ON a.query_id = b.query_id";
        const string once = "SELECT count(*) FROM v_query_store_stats";
        var files = Assert.IsType<ArchiveTableFiles>(plan.ArchiveFilesOf(StoreTable));

        _duckDb.BumpArchiveViewGeneration();
        Assert.Equal(twice, plan.Apply(twice, start));
        Assert.Equal(1, files.MovedGenerationViews);

        Assert.Equal(once, plan.Apply(once, start));
        Assert.Equal(2, files.MovedGenerationViews);
        Assert.Equal(0, files.UnboundedViews);
    }

    /// <summary>#11664: the two-window cost read of a compare plans its archive read for the earlier scan, and its slow line says what the plan kept.</summary>
    [Fact]
    public async Task ASlowTwoWindowCostReadLine_CarriesTheFilesTheReadKept()
    {
        await SeedAndArchiveAsync();
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        var earlier = new AnalysisContext { ServerId = ServerId, ServerName = ServerName, TimeRangeStart = Now.AddDays(-15), TimeRangeEnd = Now.AddDays(-7) };
        var collector = new DuckDbFactCollector(_duckDb) { CostKeep = new PlanRegressionCostKeep() };
        Assert.True(await collector.ReadPlanRegressionCostForBothAsync(earlier, Window()));

        var line = Assert.Single(AppLogger.DrainBufferedLines(),
            l => l.Contains("Plan regression cost read for two windows", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
        Assert.Equal((ExpectedKept(StoreTable), ExpectedListed(StoreTable)), CountsAfter(line, StoreTable));
    }

    [Fact]
    public async Task TheQueryStatsReadsOfTheFactPass_NoteTheFilesEachKept()
    {
        await SeedAndArchiveAsync();
        var collector = new DuckDbFactCollector(_duckDb);
        var context = Window();

        foreach (var method in new[] { "CollectQueryStatsFactsAsync", "CollectBadActorFactsAsync" })
        {
            var read = typeof(DuckDbFactCollector).GetMethod(method, BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance)!;
            await (Task)read.Invoke(collector, [context, new List<Fact>()])!;
        }

        var text = ArchiveFileReadNotes.Describe(context);
        foreach (var family in new[] { RawDataClips.QueryStatsFamily, RawDataClips.BadActorFamily })
        {
            var counts = CountsAfter(text[text.IndexOf(family + ":", StringComparison.Ordinal)..], StatsTable);
            Assert.Equal((ExpectedKept(StatsTable), ExpectedListed(StatsTable)), counts);
        }
    }

    [Fact]
    public async Task ASlowPlanRegressionLine_CarriesTheFilesTheReadKept()
    {
        await SeedAndArchiveAsync();
        ReadLockWaitTally.SlowReadThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        await new DuckDbFactCollector(_duckDb).CollectPlanRegressionFactsAsync(Window(), new List<Fact>());

        var line = Assert.Single(AppLogger.DrainBufferedLines(),
            l => l.Contains("Plan regression read took", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
        Assert.Equal((ExpectedKept(StoreTable), ExpectedListed(StoreTable)), CountsAfter(line, StoreTable));
    }

    [Fact]
    public async Task ASlowFactPassLine_EndsWithTheFilesTheOptedInReadsKept()
    {
        await SeedAndArchiveAsync();
        var collector = new DuckDbFactCollector(_duckDb);
        var context = Window();
        var read = typeof(DuckDbFactCollector).GetMethod("CollectQueryStatsFactsAsync", BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance)!;
        await (Task)read.Invoke(collector, [context, new List<Fact>()])!;

        var timer = new CollectorPassTimer(ServerName, ServerId, TimeSpan.Zero);
        await timer.RunAsync("CollectQueryStatsFactsAsync", () => Task.CompletedTask);
        AppLogger.DrainBufferedLines();
        timer.Finish(ArchiveFileReadNotes.Describe(context));

        var line = Assert.Single(AppLogger.DrainBufferedLines(),
            l => l.Contains("Fact collection took", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
        Assert.Equal((ExpectedKept(StatsTable), ExpectedListed(StatsTable)), CountsAfter(line, StatsTable));
    }

    /// <summary>#11664: the slow line the real fact pass logs when it ends carries the files its opted-in reads kept, so a pass that ends
    /// without them fails here and not only the timer's own line.</summary>
    [Fact]
    public async Task TheSlowLineOfARealFactPass_CarriesTheFilesTheOptedInReadsKept()
    {
        await SeedAndArchiveAsync();
        DuckDbFactCollector.FactPassSlowThreshold = TimeSpan.Zero;
        AppLogger.DrainBufferedLines();

        await new DuckDbFactCollector(_duckDb).CollectFactsAsync(Window());

        var line = Assert.Single(AppLogger.DrainBufferedLines(),
            l => l.Contains("Fact collection took", StringComparison.Ordinal) && l.Contains(ServerName, StringComparison.Ordinal));
        Assert.Equal((ExpectedKept(StatsTable), ExpectedListed(StatsTable)), CountsAfter(line, StatsTable));
    }
}
