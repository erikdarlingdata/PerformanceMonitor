/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12703 — three plan analysis faults ported from PerformanceStudio #921 and #922. A serial operator
/// or a lone worker thread raised a Parallel Skew warning (and a "skewed" breakdown header) for putting
/// every row on one thread, and the IO_COMPLETION waits a spill causes found no operator to be scored
/// against. The two plans are copied verbatim from PerformanceStudio's <c>tests/PlanViewer.Core.Tests/Plans/</c>.
/// </summary>
public sealed class PlanSync12703SkewSerialIoSpillTests
{
    private static string PlanXml(string fileName) =>
        File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", fileName))
            .Replace("encoding=\"utf-16\"", "encoding=\"utf-8\"");

    private static PlanStatement FirstStatement(ParsedPlan plan) =>
        plan.Batches.SelectMany(b => b.Statements).First();

    private static IEnumerable<PlanNode> Operators(PlanNode node) =>
        node.Children.SelectMany(Operators).Prepend(node);

    /// <summary>The spill plan with its IO_COMPLETION wait renamed to <paramref name="waitType"/>, analyzed and scored.</summary>
    private static PlanStatement SpillStatement(string waitType)
    {
        var xml = PlanXml("spill_plan.sqlplan");
        Assert.Contains("WaitType=\"IO_COMPLETION\"", xml);
        xml = xml.Replace("WaitType=\"IO_COMPLETION\"", $"WaitType=\"{waitType}\"");

        var plan = ShowPlanParser.Parse(xml);
        PlanAnalyzer.Analyze(plan);
        BenefitScorer.Score(plan);
        return FirstStatement(plan);
    }

    /// <summary>A node with a coordinator thread and <paramref name="workers"/> worker threads: the first worker has
    /// nearly all of the rows and the others one each, above the rows-per-worker floor.</summary>
    private static PlanNode NodeWithWorkers(bool parallel, int workers)
    {
        var node = new PlanNode { NodeId = 0, PhysicalOp = "Hash Match", LogicalOp = "Inner Join", Parallel = parallel };
        node.PerThreadStats.Add(new PerThreadRuntimeInfo { ThreadId = 0, ActualRows = 0 });
        for (var thread = 1; thread <= workers; thread++)
            node.PerThreadStats.Add(new PerThreadRuntimeInfo { ThreadId = thread, ActualRows = thread == 1 ? 9000 : 1 });
        return node;
    }

    /// <summary>The serial Top at node 5 runs on one worker thread, and the Gather Streams under it puts all
    /// of its rows out on one as every gather does. Neither has a split to be uneven across.</summary>
    [Theory]
    [InlineData(5, false)]
    [InlineData(6, true)]
    public void AnOperatorWithOneWorkerThread_IsNeitherWarnedNorHeadedAsSkewed(int nodeId, bool parallel)
    {
        var plan = ShowPlanParser.Parse(PlanXml("excellent-parallel-spill.sqlplan"));
        PlanAnalyzer.Analyze(plan);
        var node = Operators(FirstStatement(plan).RootNode!).First(n => n.NodeId == nodeId);

        Assert.Equal(parallel, node.Parallel);
        Assert.Single(node.PerThreadStats, t => t.ThreadId > 0);
        Assert.True(node.PerThreadStats.Count > 1);

        Assert.DoesNotContain(node.Warnings, w => w.WarningType == "Parallel Skew");

        var breakdown = ThreadBreakdown.Build(node, ("Rows", t => t.ActualRows, true, ""));
        Assert.NotNull(breakdown);
        Assert.False(breakdown!.IsSkewed);
        Assert.Equal("", breakdown.SkewSuffix);
    }

    [Theory]
    [InlineData(false, 3, false)] // serial: one thread has every row by design
    [InlineData(true, 1, false)]  // one worker: nothing to be uneven against
    [InlineData(true, 3, true)]   // parallel, three workers, one holds the rows
    public void ThreadRowSkew_NeedsAParallelOperatorWithTwoOrMoreWorkers(bool parallel, int workers, bool expected)
    {
        var (isSkewed, _, _) = ThreadBreakdown.ThreadRowSkew(NodeWithWorkers(parallel, workers));

        Assert.Equal(expected, isSkewed);
    }

    [Theory]
    [InlineData(false, 3, false)]
    [InlineData(true, 1, false)]
    [InlineData(true, 3, true)]
    public void Rule8_NeedsAParallelOperatorWithTwoOrMoreWorkers(bool parallel, int workers, bool expected)
    {
        var stmt = new PlanStatement { RootNode = NodeWithWorkers(parallel, workers) };
        var plan = new ParsedPlan { Batches = [new PlanBatch { Statements = [stmt] }] };

        PlanAnalyzer.Analyze(plan);

        Assert.Equal(expected, stmt.RootNode!.Warnings.Any(w => w.WarningType == "Parallel Skew"));
    }

    /// <summary>The Sort is the only operator that spills and none read a page from disk. The wait is scored by
    /// the Sort's longest thread against all of its threads, a share of elapsed time. With no operator to tie it
    /// to, the whole wait is read against elapsed time and clamps to 100.</summary>
    [Theory]
    [InlineData("IO_COMPLETION")]
    [InlineData("ASYNC_IO_COMPLETION")]
    public void AnIoCompletionWaitFromASpill_IsScoredPerThread(string waitType)
    {
        var stmt = SpillStatement(waitType);

        var benefit = Assert.Single(stmt.WaitBenefits, b => b.WaitType == waitType);
        Assert.Equal(13.0, benefit.MaxBenefitPercent);

        var warning = Assert.Single(stmt.PlanWarnings, w => w.WarningType == "Wait: " + waitType);
        Assert.Equal(PlanWarningSeverity.Warning, warning.Severity);

        // PAGEIOLATCH is a read from disk, so a spill alone does not claim it: with no operator reading a
        // page, the wait keeps its plain share of elapsed time.
        var latch = Assert.Single(stmt.WaitBenefits, b => b.WaitType == "PAGEIOLATCH_EX");
        Assert.Equal(3.3, latch.MaxBenefitPercent);
    }
}
