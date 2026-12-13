/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11246: a bad actor's plan (handle lookup, live fetch, parse, analysis) used to start after the finding's own read, and a finding only
/// began once one of the four slots was free. An on-demand pass now starts every bad actor's plan read before any enricher runs and the
/// finding attaches the block at the end of its own enrichers. The reply must stay what the serial pass builds, key order included.
/// </summary>
[Collection("timing")]
public sealed class DrillDownPlanReadStartsFirstTests : IDisposable
{
    private const int ServerId = -112_462;
    private const string ServerName = "drill-plan-first";
    private const string Database = "DrillDb";

    /// <summary>A bound on a wait that only fails a test (an old pass never fetches before its own read ends). No passing run depends on it.</summary>
    private static readonly TimeSpan Stuck = TimeSpan.FromSeconds(10);

    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(
        new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);

    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;
    private long _nextId = 1;

    public DrillDownPlanReadStartsFirstTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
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

    private static AnalysisContext Context(int familyParallelism) => new()
    {
        ServerId = ServerId,
        ServerName = ServerName,
        TimeRangeStart = WindowEnd.AddHours(-4),
        TimeRangeEnd = WindowEnd,
        FamilyParallelism = familyParallelism,
    };

    private static AnalysisFinding BadActor(string hash, double severity = 1.0) => new()
    {
        RootFactKey = "BAD_ACTOR_" + hash,
        StoryPath = "BAD_ACTOR_" + hash,
        PathKeys = ["BAD_ACTOR_" + hash],
        Severity = severity,
        DatabaseName = Database,
    };

    private async Task SeedAsync(params string[] hashes)
    {
        await _duckDb.InitializeFromTemplateAsync();
        foreach (var hash in hashes)
            await SeedQueryStatsAsync(hash, "H" + hash, 10, 20, WindowEnd.AddMinutes(-30));
        await SeedServerPropertiesAsync();
    }

    [Fact]
    public async Task EveryBadActorsPlanIsFetched_BeforeAnyOfTheirOwnReadsHaveFinished()
    {
        await SeedAsync("0xA", "0xB", "0xC");

        var fetched = new ManualResetEventSlim(false);
        var fetcher = new RecordingFetcher(onFetch: () => fetched.Set());
        var readsThatSawAFetch = new ConcurrentBag<bool>();
        var collector = new DrillDownCollector(_duckDb, fetcher)
        {
            /* The observer runs as each bad actor's own read is about to open. Held there until a plan fetch has started, it can only be released
               by a pass that fetches before that read ends. A pass that fetches after it never releases it, so the wait runs out and the test fails. */
            StatementObserver = (key, _) =>
            {
                if (key == "bad_actor_query")
                    readsThatSawAFetch.Add(fetched.Wait(Stuck));
            }
        };
        var findings = new[] { "0xA", "0xB", "0xC" }.Select(h => BadActor(h)).ToList();

        await collector.EnrichFindingsAsync(findings, Context(DuckDbFactCollector.MaxFamilyParallelism));

        Assert.Equal(3, readsThatSawAFetch.Count);
        Assert.All(readsThatSawAFetch, saw => Assert.True(saw, "a bad actor's own read ended before any plan was fetched"));
    }

    [Fact]
    public async Task TheDrillDownOfEachBadActor_IsTheSerialPassesAtTheOnDemandWidth_KeysInOrder()
    {
        await SeedAsync("0xA", "0xB", "0xC", "0xD", "0xE");

        static List<AnalysisFinding> Findings() => new[] { "0xA", "0xB", "0xC", "0xD", "0xE" }.Select(h => BadActor(h)).ToList();
        static string Render(List<AnalysisFinding> findings) =>
            string.Join("\n", findings.Select(f => $"{f.RootFactKey}={string.Join(",", (f.DrillDown ?? []).Keys)}={JsonSerializer.Serialize(f.DrillDown)}"));

        var serial = Findings();
        await new DrillDownCollector(_duckDb, new RecordingFetcher()).EnrichFindingsAsync(serial, Context(1));
        var beside = Findings();
        await new DrillDownCollector(_duckDb, new RecordingFetcher()).EnrichFindingsAsync(beside, Context(DuckDbFactCollector.MaxFamilyParallelism));

        /* The block is there at all, after the bad actor's own, so the comparison is not of two empties. */
        Assert.All(serial, f => Assert.Equal(["bad_actor_query", "plan_analysis"], f.DrillDown!.Keys.ToArray()));
        Assert.Equal(Render(serial), Render(beside));
    }

    [Fact]
    public async Task ABadActorBelowTheDisplayGate_GetsNoPlanRead()
    {
        await SeedAsync("0xA", "0xB");

        var fetcher = new RecordingFetcher();
        var findings = new List<AnalysisFinding> { BadActor("0xA", severity: 0.3), BadActor("0xB") };

        await new DrillDownCollector(_duckDb, fetcher).EnrichFindingsAsync(findings, Context(DuckDbFactCollector.MaxFamilyParallelism));

        Assert.Equal(["statement H0xB 10 20"], fetcher.Calls);
    }

    /// <summary>A plan read over the slow threshold says where its time went: the handle lookup, the live fetch with the plan's size, the parse and analysis.</summary>
    [Fact]
    public async Task ASlowPlanRead_LogsWhereItsTimeWent()
    {
        await SeedAsync("0xA");
        var levelBefore = AppLogger.MinimumLevel;
        try
        {
            AppLogger.SetMinimumLevel(LogLevel.Information);
            AppLogger.DrainBufferedLines();

            var collector = new DrillDownCollector(_duckDb, new RecordingFetcher()) { SlowPlanReadThreshold = TimeSpan.Zero };
            await collector.EnrichFindingsAsync([BadActor("0xA")], Context(1));

            var line = Assert.Single(AppLogger.DrainBufferedLines(), l => l.Contains("Plan analysis for 0xA", StringComparison.Ordinal));
            Assert.Contains(ServerName, line, StringComparison.Ordinal);
            Assert.Contains("handle lookup", line, StringComparison.Ordinal);
            Assert.Contains("live fetch", line, StringComparison.Ordinal);
            Assert.Contains("filter, parse and analysis", line, StringComparison.Ordinal);
        }
        finally
        {
            AppLogger.SetMinimumLevel(levelBefore);
        }
    }

    private async Task SeedQueryStatsAsync(string hash, string planHandle, int statementStart, int statementEnd, DateTime collectionTime)
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO query_stats
    (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, delta_execution_count, delta_worker_time,
     delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 10, 500000, 1000000, 1000, 0, 'SELECT 1')";
        cmd.Parameters.Add(new DuckDBParameter { Value = -_nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        cmd.Parameters.Add(new DuckDBParameter { Value = Database });
        cmd.Parameters.Add(new DuckDBParameter { Value = hash });
        cmd.Parameters.Add(new DuckDBParameter { Value = planHandle + "P" });
        cmd.Parameters.Add(new DuckDBParameter { Value = planHandle });
        cmd.Parameters.Add(new DuckDBParameter { Value = statementStart });
        cmd.Parameters.Add(new DuckDBParameter { Value = statementEnd });
        cmd.Parameters.Add(new DuckDBParameter { Value = collectionTime.AddDays(-1) });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task SeedServerPropertiesAsync()
    {
        using var readLock = _duckDb.AcquireReadLock();
        using var connection = _duckDb.CreateConnection();
        await connection.OpenAsync(TestContext.Current.CancellationToken);
        using var cmd = connection.CreateCommand();
        cmd.CommandText = @"
INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, cpu_count, physical_memory_mb, engine_edition)
VALUES (-1, $1, $2, $3, 'Enterprise Edition', '16.0.4215.2', 'RTM', 16, 65536, 3)";
        cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd.AddHours(-1) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerName });
        await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    /// <summary>A one-statement plan that wraps a column in a function (a plan warning) and carries one missing index.</summary>
    private static string Plan(string column) =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"" + WebUtility.HtmlEncode($"SELECT * FROM dbo.t WHERE UPPER({column}) = 1") + "\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + "StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + "<MissingIndexes><MissingIndexGroup Impact=\"85.5\">"
        + "<MissingIndex Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\"><ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[" + column + "]\" ColumnId=\"1\"/></ColumnGroup></MissingIndex>"
        + "</MissingIndexGroup></MissingIndexes>"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "<Predicate><ScalarOperator ScalarString=\"" + WebUtility.HtmlEncode($"upper([db].[dbo].[t].[{column}])=(1)") + "\"><Const ConstValue=\"(1)\"/></ScalarOperator></Predicate>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Records each fetch as <c>statement &lt;handle&gt; &lt;start&gt; &lt;end&gt;</c> and answers a plan with a warning and a missing index, one column per handle.</summary>
    private sealed class RecordingFetcher(Action? onFetch = null) : IPlanFetcher
    {
        private readonly ConcurrentQueue<string> _calls = new();

        public IReadOnlyCollection<string> Calls => _calls.ToArray();

        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken)
        {
            _calls.Enqueue($"batch {planHandle}");
            onFetch?.Invoke();
            return Task.FromResult<string?>(Plan("c" + planHandle.TrimStart('H')));
        }

        public Task<string?> FetchStatementPlanXmlAsync(
            int serverId, string planHandle, int statementStartOffset, int statementEndOffset, CancellationToken cancellationToken)
        {
            _calls.Enqueue($"statement {planHandle} {statementStartOffset} {statementEndOffset}");
            onFetch?.Invoke();
            return Task.FromResult<string?>(Plan("c" + planHandle.TrimStart('H')));
        }
    }
}
