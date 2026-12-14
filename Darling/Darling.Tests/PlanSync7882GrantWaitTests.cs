/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #7882, #7899 and #11670. MemoryGrantInfo's GrantWaitTime is already MILLISECONDS (#7882 read it as
/// seconds, which made every wait 1,000 times too long, #11670). The parser stores it as read, so the
/// warning text, its severity cut, the benefit score and every other consumer see the real wait.
/// #7899: the benefit scorer keys the grant-wait benefit on the analyzer's "Memory Grant Wait" warning,
/// and a modified table variable is one finding.
/// </summary>
public sealed class PlanSync7882GrantWaitTests
{
    private const string Fixture = "memory_grant_wait_plan.sqlplan";
    private const string FixtureWait = "GrantWaitTime=\"1000\"";

    /// <summary>The fixture's statement ran 26,819 ms, so a wait is a fraction of that.</summary>
    private const long FixtureElapsedMs = 26819;

    private static ParsedPlan AnalyzeWithWaitMs(int milliseconds)
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", Fixture);
        var xml = File.ReadAllText(path);
        Assert.Contains(FixtureWait, xml);

        var plan = ShowPlanParser.Parse(xml.Replace(FixtureWait, $"GrantWaitTime=\"{milliseconds}\""));
        PlanAnalysisPipeline.Run(plan, null, null, CancellationToken.None);
        return plan;
    }

    private static PlanStatement FirstStatement(ParsedPlan plan) =>
        PlanStatements.EnumerateAll(plan).First(s => s.MemoryGrant != null);

    private static PlanWarning WaitWarning(ParsedPlan plan) =>
        Assert.Single(FirstStatement(plan).PlanWarnings, w => w.WarningType == "Memory Grant Wait");

    [Fact]
    public void ParsedGrantWait_IsTheAttributeAsMilliseconds()
    {
        var plan = AnalyzeWithWaitMs(12_000);

        Assert.Equal(12_000, FirstStatement(plan).MemoryGrant!.GrantWaitTimeMs);
    }

    [Fact]
    public void WaitWarningText_ReadsTheWaitInMilliseconds()
    {
        var plan = AnalyzeWithWaitMs(12_000);

        Assert.Contains("12,000ms", WaitWarning(plan).Message);
    }

    [Fact]
    public void FiveSecondWait_IsCritical()
    {
        Assert.Equal(PlanWarningSeverity.Critical, WaitWarning(AnalyzeWithWaitMs(5_000)).Severity);
    }

    [Fact]
    public void FourSecondWait_IsWarning()
    {
        Assert.Equal(PlanWarningSeverity.Warning, WaitWarning(AnalyzeWithWaitMs(4_999)).Severity);
    }

    /// <summary>The scorer used to key on the parser's "Memory Grant" warning, so the analyzer's wait
    /// warning was never scored and a query that waited a third of its time for a grant ranked last.</summary>
    [Fact]
    public void WaitWarning_GetsBenefitOfWaitOverWaitPlusElapsed()
    {
        var plan = AnalyzeWithWaitMs(12_000);

        var expected = Math.Round(12_000.0 / (FixtureElapsedMs + 12_000) * 100, 1);
        Assert.Equal(expected, WaitWarning(plan).MaxBenefitPercent);
    }

    /// <summary>The parser's "Memory Grant" warning is the engine's own grant note. It says nothing about
    /// time waited, so it earns no benefit, whatever the statement's grant wait was.</summary>
    [Fact]
    public void ParserMemoryGrantWarning_GetsNoWaitBenefit()
    {
        var stmt = new PlanStatement
        {
            QueryTimeStats = new QueryTimeInfo { ElapsedTimeMs = 1000, CpuTimeMs = 1000 },
            MemoryGrant = new MemoryGrantInfo { GrantWaitTimeMs = 500 },
            PlanWarnings =
            [
                new PlanWarning { WarningType = "Memory Grant", Severity = PlanWarningSeverity.Warning }
            ]
        };
        var plan = new ParsedPlan { Batches = [new PlanBatch { Statements = [stmt] }] };

        BenefitScorer.Score(plan, CancellationToken.None);

        Assert.Null(stmt.PlanWarnings.Single(w => w.WarningType == "Memory Grant").MaxBenefitPercent);
    }

    /// <summary>#11670: a real SQL Server 2022 actual plan whose statement held for a memory grant. The
    /// attribute reads 26003 beside Warnings/Wait WaitTime="26" (seconds), so the parsed wait is 26,003 ms
    /// and agrees with the wait warning's seconds. Read as seconds it was 26,003,000 ms.</summary>
    [Fact]
    public void RealPlanGrantWait_AgreesWithTheWaitWarningSeconds()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", "memory_grant_wait_ms_plan.sqlplan");
        var xml = File.ReadAllText(path);
        var plan = ShowPlanParser.Parse(xml);
        PlanAnalysisPipeline.Run(plan, null, null, CancellationToken.None);

        var stmt = FirstStatement(plan);
        var waitSeconds = double.Parse(
            System.Xml.Linq.XDocument.Parse(xml).Descendants()
                .First(e => e.Name.LocalName == "Wait" && (string?)e.Attribute("WaitType") == "Memory Grant")
                .Attribute("WaitTime")!.Value,
            System.Globalization.CultureInfo.InvariantCulture);

        Assert.Equal(26_003, stmt.MemoryGrant!.GrantWaitTimeMs);
        Assert.InRange(stmt.MemoryGrant.GrantWaitTimeMs / 1000.0, waitSeconds - 1, waitSeconds + 1);
        Assert.Contains("26,003ms", WaitWarning(plan).Message);
    }

    /// <summary>#11673: ElapsedTime (3,687 ms) does not include the 26,003 ms grant wait, so the wait is
    /// 26003 / (26003 + 3687) of the statement's duration. Wait over elapsed alone clamped it to 100.</summary>
    [Fact]
    public void RealPlanGrantWait_BenefitIsWaitOverWaitPlusElapsed()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", "memory_grant_wait_ms_plan.sqlplan");
        var plan = ShowPlanParser.Parse(File.ReadAllText(path));
        PlanAnalysisPipeline.Run(plan, null, null, CancellationToken.None);

        Assert.Equal(87.6, WaitWarning(plan).MaxBenefitPercent);
    }

    /// <summary>#11673: a plan that carries a grant wait but no QueryTimeStats has no timings to compare
    /// the wait against. The wait warning still appears, but it stays unscored instead of reading 100.</summary>
    [Fact]
    public void RealPlanGrantWait_WithoutQueryTimeStats_IsUnscored()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", "memory_grant_wait_ms_plan.sqlplan");
        var xml = File.ReadAllText(path);
        var stripped = System.Text.RegularExpressions.Regex.Replace(
            xml, @"<QueryTimeStats\b[^>]*?(/>|>.*?</QueryTimeStats>)", "",
            System.Text.RegularExpressions.RegexOptions.Singleline);
        Assert.DoesNotContain("<QueryTimeStats", stripped);

        var plan = ShowPlanParser.Parse(stripped);
        PlanAnalysisPipeline.Run(plan, null, null, CancellationToken.None);

        Assert.Null(FirstStatement(plan).QueryTimeStats);
        Assert.Null(WaitWarning(plan).MaxBenefitPercent);
    }

    /// <summary>One table variable modified by one operator: the statement warning is the one report,
    /// so the counts the MCP result publishes read 1, and the operators stay named in origin_node_ids.</summary>
    [Fact]
    public void ModifiedTableVariable_IsOneCriticalFinding()
    {
        const string xml = """
            <ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.564" Build="16.0.4215.2"><BatchSequence><Batch><Statements>
            <StmtSimple StatementText="INSERT INTO @tv SELECT a FROM dbo.t" StatementId="1" StatementCompId="1" StatementType="INSERT">
              <QueryPlan CachedPlanSize="16" CompileTime="1" CompileCPU="1" CompileMemory="104">
                <RelOp NodeId="10" PhysicalOp="Table Insert" LogicalOp="Insert" EstimateRows="1" EstimateIO="0" EstimateCPU="0" AvgRowSize="9" EstimatedTotalSubtreeCost="1" TableCardinality="0" Parallel="0" EstimateRebinds="0" EstimateRewinds="0" EstimatedExecutionMode="Row">
                  <OutputList/>
                  <TableInsert>
                    <Object Database="[Repro]" Table="[@tv]" Storage="RowStore"/>
                    <RelOp NodeId="11" PhysicalOp="Table Scan" LogicalOp="Table Scan" EstimateRows="1" EstimateIO="0" EstimateCPU="0" AvgRowSize="9" EstimatedTotalSubtreeCost="1" TableCardinality="0" Parallel="0" EstimateRebinds="0" EstimateRewinds="0" EstimatedExecutionMode="Row">
                      <OutputList/>
                      <TableScan Storage="RowStore">
                        <Object Database="[Repro]" Schema="[dbo]" Table="[t]" Storage="RowStore"/>
                      </TableScan>
                    </RelOp>
                  </TableInsert>
                </RelOp>
              </QueryPlan>
            </StmtSimple>
            </Statements></Batch></BatchSequence></ShowPlanXML>
            """;

        var json = McpPlanAnalysisFormatter.BuildAnalysisResult(xml, "test-server", "showplan", null);

        using var doc = JsonDocument.Parse(json);
        var stmt = doc.RootElement.GetProperty("statements").EnumerateArray().Single();
        var tableVariable = stmt.GetProperty("warnings").EnumerateArray()
            .Where(w => w.GetProperty("type").GetString() == "Table Variable")
            .ToList();

        Assert.Single(tableVariable);
        Assert.Equal("Critical", tableVariable[0].GetProperty("severity").GetString());
        Assert.Equal(10, tableVariable[0].GetProperty("origin_node_ids").EnumerateArray().Single().GetInt32());
        Assert.Equal(1, stmt.GetProperty("critical_count").GetInt32());
    }
}
