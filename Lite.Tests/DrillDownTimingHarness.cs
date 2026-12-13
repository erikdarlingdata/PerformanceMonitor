using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Analysis;
using PerformanceMonitorLite.Analysis;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>Scratch timing harness for #11246 (removed before the PR).</summary>
public sealed class DrillDownTimingHarness : IDisposable
{
    private const int ServerId = -112_463;
    private static readonly DateTime WindowEnd = DateTime.SpecifyKind(new DateTime(DateTime.UtcNow.Ticks / TimeSpan.TicksPerSecond * TimeSpan.TicksPerSecond), DateTimeKind.Unspecified);
    private readonly string _tempDir;
    private readonly DuckDbInitializer _duckDb;

    public DrillDownTimingHarness()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _duckDb = new DuckDbInitializer(Path.Combine(_tempDir, "test.duckdb"));
    }

    public void Dispose()
    {
        _duckDb.Dispose();
        try { Directory.Delete(_tempDir, true); } catch { }
    }

    private static string BigPlan(int statements)
    {
        var sb = new System.Text.StringBuilder();
        sb.Append("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements>");
        for (var i = 0; i < statements; i++)
        {
            var col = "c" + i;
            sb.Append("<StmtSimple StatementText=\"" + WebUtility.HtmlEncode($"SELECT * FROM dbo.t WHERE UPPER({col}) = 1") + "\" StatementId=\"" + (i + 1) + "\" StatementCompId=\"" + (i + 1) + "\" StatementType=\"SELECT\" StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">");
            sb.Append("<MissingIndexes><MissingIndexGroup Impact=\"85.5\"><MissingIndex Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\"><ColumnGroup Usage=\"EQUALITY\"><Column Name=\"[" + col + "]\" ColumnId=\"1\"/></ColumnGroup></MissingIndex></MissingIndexGroup></MissingIndexes>");
            sb.Append("<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\"><OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/><Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/><Predicate><ScalarOperator ScalarString=\"" + WebUtility.HtmlEncode($"upper([db].[dbo].[t].[{col}])=(1)") + "\"><Const ConstValue=\"(1)\"/></ScalarOperator></Predicate></TableScan></RelOp></QueryPlan></StmtSimple>");
        }

        sb.Append("</Statements></Batch></BatchSequence></ShowPlanXML>");
        return sb.ToString();
    }

    private sealed class DelayFetcher(string plan, int delayMs) : IPlanFetcher
    {
        public async Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken ct) { await Task.Delay(delayMs, ct); return plan; }
        public async Task<string?> FetchStatementPlanXmlAsync(int serverId, string planHandle, int s, int e, CancellationToken ct) { await Task.Delay(delayMs, ct); return plan; }
    }


    [Fact]
    public async Task Sweep()
    {
        if (Environment.GetEnvironmentVariable("PM_SWEEP_11246") is not { Length: > 0 }) return;
        foreach (var n in new[] { 300, 3000, 9000 })
        {
            var plan = BigPlan(n);
            var sw = Stopwatch.StartNew();
            var filtered = PerformanceMonitor.Common.SensitiveStatements.Xml(plan)!;
            var filterMs = sw.Elapsed.TotalMilliseconds;
            sw.Restart();
            var parsed = PerformanceMonitor.PlanAnalysis.ShowPlanParser.Parse(filtered, CancellationToken.None);
            var parseMs = sw.Elapsed.TotalMilliseconds;
            sw.Restart();
            PerformanceMonitor.PlanAnalysis.PlanAnalysisPipeline.Run(parsed, PerformanceMonitorLite.App.AnalyzerConfig, null, CancellationToken.None);
            var analyzeMs = sw.Elapsed.TotalMilliseconds;
            sw.Restart();
            await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
            {
                var f = PerformanceMonitor.Common.SensitiveStatements.Xml(plan)!;
                var p = PerformanceMonitor.PlanAnalysis.ShowPlanParser.Parse(f, CancellationToken.None);
                PerformanceMonitor.PlanAnalysis.PlanAnalysisPipeline.Run(p, PerformanceMonitorLite.App.AnalyzerConfig, null, CancellationToken.None);
            })));
            var threeMs = sw.Elapsed.TotalMilliseconds;
            Console.WriteLine($"HARNESS sweep {plan.Length / 1024} KB filter {filterMs:F0} ms parse {parseMs:F0} ms analyze {analyzeMs:F0} ms three at once {threeMs:F0} ms cores {Environment.ProcessorCount}");
        }
    }

    [Fact]
    public async Task Harness()
    {
        if (Environment.GetEnvironmentVariable("PM_TIMING_11246") is not { Length: > 0 } label) return;
        var statements = int.Parse(Environment.GetEnvironmentVariable("PM_PLAN_STMTS") ?? "300");
        var delay = int.Parse(Environment.GetEnvironmentVariable("PM_FETCH_MS") ?? "300");
        var badActors = int.Parse(Environment.GetEnvironmentVariable("PM_BAD_ACTORS") ?? "6");
        var rows = int.Parse(Environment.GetEnvironmentVariable("PM_ROWS") ?? "2000000");

        await _duckDb.InitializeFromTemplateAsync();
        using (var readLock = _duckDb.AcquireReadLock())
        using (var connection = _duckDb.CreateConnection())
        {
            await connection.OpenAsync(TestContext.Current.CancellationToken);
            using var cmd = connection.CreateCommand();
            cmd.CommandText = $@"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
    statement_start_offset, statement_end_offset, creation_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
SELECT -i, $1::TIMESTAMP - to_minutes((i % 230)::INTEGER), {ServerId}, 'h', 'DrillDb', '0x' || (i % 5000)::VARCHAR, 'P' || (i % 5000)::VARCHAR, 'H' || (i % 5000)::VARCHAR,
    10, 20, $1::TIMESTAMP - INTERVAL 2 DAY, 10, 500000, 1000000, 1000, 0, 'SELECT 1'
FROM range(1, {rows}) t(i)";
            cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd });
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
            cmd.Parameters.Clear();
            cmd.CommandText = "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, cpu_count, physical_memory_mb, engine_edition) VALUES (-1, $1, $2, 'h', 'Enterprise Edition', '16.0.4215.2', 'RTM', 16, 65536, 3)";
            cmd.Parameters.Add(new DuckDBParameter { Value = WindowEnd.AddHours(-1) });
            cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
            await cmd.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var plan = BigPlan(statements);
        var fetcher = new DelayFetcher(plan, delay);

        /* plan CPU alone, one plan */
        var cpu = Stopwatch.StartNew();
        var parsed = PerformanceMonitor.PlanAnalysis.ShowPlanParser.Parse(plan, CancellationToken.None);
        var parseMs = cpu.Elapsed.TotalMilliseconds;
        cpu.Restart();
        PerformanceMonitor.PlanAnalysis.PlanAnalysisPipeline.Run(parsed, PerformanceMonitorLite.App.AnalyzerConfig, null, CancellationToken.None);
        var analyzeMs = cpu.Elapsed.TotalMilliseconds;
        Console.WriteLine($"HARNESS {label} plan {plan.Length} bytes parse {parseMs:F0} ms analyze {analyzeMs:F0} ms");

        for (var run = 0; run < 4; run++)
        {
            var findings = Enumerable.Range(0, badActors).Select(i => new AnalysisFinding
            {
                RootFactKey = "BAD_ACTOR_0x" + (i + 1), StoryPath = "x", PathKeys = ["BAD_ACTOR_0x" + (i + 1)], Severity = 1.0, DatabaseName = "DrillDb"
            }).ToList();
            var ctx = new AnalysisContext
            {
                ServerId = ServerId, ServerName = "h", TimeRangeStart = WindowEnd.AddHours(-4), TimeRangeEnd = WindowEnd,
                FamilyParallelism = DuckDbFactCollector.MaxFamilyParallelism,
            };
            var sw = Stopwatch.StartNew();
            await new DrillDownCollector(_duckDb, fetcher).EnrichFindingsAsync(findings, ctx);
            Console.WriteLine($"HARNESS {label} run {run} {sw.Elapsed.TotalMilliseconds:F0} ms keys {string.Join("|", findings.Select(f => f.DrillDown?.Count ?? 0))}");
        }
    }
}
