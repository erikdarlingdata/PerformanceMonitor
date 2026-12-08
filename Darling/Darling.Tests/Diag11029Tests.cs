using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading.Tasks;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

public sealed class Diag11029Tests
{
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

    [Fact]
    public void Diag()
    {
        var plans = new[] { WarningPlan("c_hot"), WarningPlan("c_second"), WarningPlan("c_third") };
        var sb = new System.Text.StringBuilder();
        for (var i = 0; i < 3; i++)
        {
            var d = PlanAdvisoryAggregator.Extract([plans[i]]);
            sb.AppendLine($"plan{i} count={d.Warnings.Count} " + string.Join(" | ", d.Warnings.Select(w => $"{w.RuleNumber}/{w.WarningType}/{w.Severity}")));
        }
        var all = PlanAdvisoryAggregator.Extract(plans);
        sb.AppendLine($"all count={all.Warnings.Count} " + string.Join(" | ", all.Warnings.Select(w => $"{w.RuleNumber}/{w.WarningType}/{w.Severity}")));
        var hist = new ConcurrentDictionary<int, int>();
        for (var i = 0; i < 500; i++)
            hist.AddOrUpdate(PlanAdvisoryAggregator.Summarize(plans).WarningCount, 1, (_, n) => n + 1);
        sb.AppendLine("serial500 " + string.Join(",", hist.OrderBy(k => k.Key).Select(k => $"{k.Key}x{k.Value}")));
        var phist = new ConcurrentDictionary<int, int>();
        Parallel.For(0, 32 * 100, new ParallelOptions { MaxDegreeOfParallelism = 32 }, _ =>
            phist.AddOrUpdate(PlanAdvisoryAggregator.Summarize(plans).WarningCount, 1, (_, n) => n + 1));
        sb.AppendLine("parallel3200 " + string.Join(",", phist.OrderBy(k => k.Key).Select(k => $"{k.Key}x{k.Value}")));
        File.WriteAllText(Path.Combine(Path.GetTempPath(), "diag11029.txt"), sb.ToString());
    }
}
