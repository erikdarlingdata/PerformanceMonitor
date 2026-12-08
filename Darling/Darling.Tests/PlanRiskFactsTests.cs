/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Globalization;
using System.Linq;
using System.Threading;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Showplan XML fixtures for the plan risk tests (#10535), built as strings: input data for <see cref="ShowPlanParser.Parse"/>, as the
/// plan analyzer tests build theirs. Every operator gets its own NodeId.
/// </summary>
internal static class PlanRiskPlanXml
{
    private static int _nodeId;

    private static string N(double v) => v.ToString("0.###", CultureInfo.InvariantCulture);

    private static string Id() => Interlocked.Increment(ref _nodeId).ToString(CultureInfo.InvariantCulture);

    private static string RelOp(string physical, string logical, double rows, string body, double? tableRows = null) =>
        $"<RelOp NodeId=\"{Id()}\" PhysicalOp=\"{physical}\" LogicalOp=\"{logical}\" EstimateRows=\"{N(rows)}\"" +
        (tableRows is { } t ? $" TableCardinality=\"{N(t)}\"" : "") +
        " EstimateIO=\"1\" EstimateCPU=\"1\" AvgRowSize=\"100\" EstimatedTotalSubtreeCost=\"1\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\">" +
        "<OutputList />" + body + "</RelOp>";

    private const string Object = "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" Index=\"[pk_t]\" />";

    public static string Scan(double rows, double tableRows) =>
        RelOp("Clustered Index Scan", "Clustered Index Scan", rows, $"<IndexScan Ordered=\"0\">{Object}</IndexScan>", tableRows);

    public static string Seek(double rows, double tableRows) =>
        RelOp("Index Seek", "Index Seek", rows, $"<IndexScan Ordered=\"1\">{Object}</IndexScan>", tableRows);

    public static string KeyLookup(double tableRows) =>
        RelOp("Clustered Index Seek", "Clustered Index Seek", 1, $"<IndexScan Lookup=\"1\" Ordered=\"1\">{Object}</IndexScan>", tableRows);

    public static string ConstantScan(double rows) => RelOp("Constant Scan", "Constant Scan", rows, "<ConstantScan />");

    public static string Sort(string child) => RelOp("Sort", "Sort", 100000, $"<Sort Distinct=\"0\"><OrderBy />{child}</Sort>");

    public static string TopNSort(string child) => RelOp("Sort", "TopN Sort", 10, $"<TopSort Distinct=\"0\" Rows=\"10\"><OrderBy />{child}</TopSort>");

    public static string Hash(string build, string probe) =>
        RelOp("Hash Match", "Inner Join", 100000, $"<Hash><DefinedValues /><HashKeysBuild /><HashKeysProbe />{build}{probe}</Hash>");

    public static string Top(double rows, string child, bool percent = false, bool withTies = false) =>
        RelOp("Top", "Top", rows, $"<Top RowCount=\"0\" IsPercent=\"{(percent ? 1 : 0)}\" WithTies=\"{(withTies ? 1 : 0)}\">{child}</Top>");

    public static string NestedLoops(string outer, string inner) =>
        RelOp("Nested Loops", "Inner Join", 30000, $"<NestedLoops Optimized=\"0\">{outer}{inner}</NestedLoops>");

    /// <summary>One statement. <paramref name="maxUsedKb"/> makes it an actual plan's statement. A null required figure leaves
    /// MemoryGrantInfo out.</summary>
    public static string Statement(long? requiredKb, long desiredKb, string relOp, long? availableKb = 52428, long? maxUsedKb = null) =>
        "<StmtSimple StatementText=\"SELECT 1\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" StatementSubTreeCost=\"1\" StatementEstRows=\"10\">" +
        "<QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"100\">" +
        (requiredKb is { } r
            ? $"<MemoryGrantInfo SerialRequiredMemory=\"{r}\" SerialDesiredMemory=\"{desiredKb}\"" + (maxUsedKb is { } u ? $" RequiredMemory=\"{r}\" DesiredMemory=\"{desiredKb}\" RequestedMemory=\"{desiredKb}\" GrantedMemory=\"{desiredKb}\" MaxUsedMemory=\"{u}\"" : "") + " />"
            : "") +
        (availableKb is { } a ? $"<OptimizerHardwareDependentProperties EstimatedAvailableMemoryGrant=\"{a}\" EstimatedPagesCached=\"1000\" EstimatedAvailableDegreeOfParallelism=\"4\" MaxCompileMemory=\"100000\" />" : "") +
        relOp + "</QueryPlan></StmtSimple>";

    public static string Plan(params string[] statements) =>
        "<?xml version=\"1.0\" encoding=\"utf-16\"?><ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.1000.6\">" +
        "<BatchSequence><Batch><Statements>" + string.Concat(statements) + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    public static PlanRiskPlanFacts Facts(string xml) => PlanRiskFacts.From(ShowPlanParser.Parse(xml));
}

/// <summary>#10535: the grant facts <see cref="PlanRiskFacts.From"/> reads off a parsed plan.</summary>
public sealed class PlanRiskFactsTests
{
    [Fact]
    public void MemoryConsumers_TopNSortIsNot_SortOverAScanGrows_HashOverAPointSeekDoesNot()
    {
        var topN = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.TopNSort(PlanRiskPlanXml.Scan(100000, 100000)))));
        Assert.False(topN.ConsumerInputGrows);
        Assert.Empty(topN.MemoryOperators);

        var sort = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        Assert.True(sort.ConsumerInputGrows);
        Assert.Equal(["Sort"], sort.MemoryOperators);
        Assert.Equal(1024, sort.SerialRequiredKb);
        Assert.Equal(40960, sort.SerialDesiredKb);
        Assert.Equal(52428, sort.EstimatedAvailableKb);
        Assert.True(PlanRiskEngine.Scales(sort));

        var hash = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Hash(PlanRiskPlanXml.Seek(3, 100000), PlanRiskPlanXml.Seek(5, 100000)))));
        Assert.False(hash.ConsumerInputGrows);
        Assert.Equal(["Hash Match"], hash.MemoryOperators);

        /* A source with no table cardinality (a constant scan) does not grow, however many rows it estimates. */
        var constant = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.ConstantScan(50000)))));
        Assert.False(constant.ConsumerInputGrows);
    }

    [Fact]
    public void PlanKind_EstimatedWithoutMaxUsedMemory_ActualWithIt()
    {
        var estimated = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)))));
        Assert.False(estimated.Actual);

        var actual = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)), maxUsedKb: 30000)));
        Assert.True(actual.Actual);

        var request = new PlanRiskRequest([new PlanRiskCandidate("0xA", "db", 10, 1, actual, false, 0, null)], StoreLineKb: 10000);
        Assert.Equal("actual", Assert.Single(PlanRiskEngine.Compute(request).Queries).PlanKind);
    }

    [Fact]
    public void SortOverTop_DoesNotGrow_TheSameSortOverTheScanAloneDoes()
    {
        /* TOP (5000) bounds the rows the sort reads, whatever the table below it holds. */
        var overTop = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Sort(PlanRiskPlanXml.Top(5000, PlanRiskPlanXml.Scan(1_000_000, 1_000_000))))));
        Assert.False(overTop.ConsumerInputGrows);
        Assert.False(PlanRiskEngine.Scales(overTop));

        var overScan = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(1_000_000, 1_000_000)))));
        Assert.True(overScan.ConsumerInputGrows);
    }

    [Fact]
    public void SortOverTopPercentOrWithTies_Grows_APlainTopStillStopsTheWalk()
    {
        /* #10978: TOP (10) PERCENT returns a share of its input and TOP (5000) WITH TIES every row tied with the last, so the rows the sort
           reads grow with the table below them. A plain TOP (5000) over the same scan still bounds them. */
        var percent = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Sort(PlanRiskPlanXml.Top(100_000, PlanRiskPlanXml.Scan(1_000_000, 1_000_000), percent: true)))));
        Assert.True(percent.ConsumerInputGrows);
        Assert.True(PlanRiskEngine.Scales(percent));

        var ties = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Sort(PlanRiskPlanXml.Top(5000, PlanRiskPlanXml.Scan(1_000_000, 1_000_000), withTies: true)))));
        Assert.True(ties.ConsumerInputGrows);
        Assert.True(PlanRiskEngine.Scales(ties));

        var plain = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Sort(PlanRiskPlanXml.Top(5000, PlanRiskPlanXml.Scan(1_000_000, 1_000_000))))));
        Assert.False(plain.ConsumerInputGrows);

        /* Listed: each grows past a 4 MB line inside the range, the plain Top is not judged to scale. */
        var request = new PlanRiskRequest([
            new PlanRiskCandidate("0xA", "db", 30, 1, percent, false, 0, null),
            new PlanRiskCandidate("0xB", "db", 20, 2, ties, false, 0, null),
            new PlanRiskCandidate("0xC", "db", 10, 3, plain, false, 0, null),
        ], StoreLineKb: 50000);
        var listed = PlanRiskEngine.Compute(request).Queries.Select(q => q.QueryHash).OrderBy(h => h, System.StringComparer.Ordinal).ToList();
        Assert.Equal(["0xA", "0xB"], listed);
    }

    [Fact]
    public void HashMatch_WithASmallBuildAndALargeProbe_DoesNotGrow()
    {
        /* The build input sizes the hash table, so only it counts: a 3-row build over a 100,000-row probe holds a fixed grant. */
        var smallBuild = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Hash(PlanRiskPlanXml.Seek(3, 100000), PlanRiskPlanXml.Scan(100000, 100000)))));
        Assert.False(smallBuild.ConsumerInputGrows);
        Assert.Equal(["Hash Match"], smallBuild.MemoryOperators);

        var largeBuild = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(PlanRiskPlanXml.Statement(1024, 40960,
            PlanRiskPlanXml.Hash(PlanRiskPlanXml.Scan(100000, 100000), PlanRiskPlanXml.Seek(3, 100000)))));
        Assert.True(largeBuild.ConsumerInputGrows);
    }

    [Fact]
    public void TwoStatements_TheLargestSerialDesiredIsTheQueryGrant()
    {
        var facts = PlanRiskPlanXml.Facts(PlanRiskPlanXml.Plan(
            PlanRiskPlanXml.Statement(512, 2048, PlanRiskPlanXml.Sort(PlanRiskPlanXml.Scan(100000, 100000)), availableKb: 1000),
            PlanRiskPlanXml.Statement(2048, 90000, PlanRiskPlanXml.Hash(PlanRiskPlanXml.Scan(200000, 200000), PlanRiskPlanXml.Scan(100000, 100000)), availableKb: 70000)));
        Assert.Equal(2048, facts.SerialRequiredKb);
        Assert.Equal(90000, facts.SerialDesiredKb);
        Assert.Equal(70000, facts.EstimatedAvailableKb);
        Assert.True(facts.ConsumerInputGrows);
        Assert.Equal(["Hash Match"], facts.MemoryOperators);
    }
}
