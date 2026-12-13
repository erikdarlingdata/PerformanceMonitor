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
/// #11605: an operator above a parallelism exchange takes the exchange's own per-thread counters off on the SAME
/// thread. The exchange's entries are its consumer side, under the parent's thread numbers, and they already include
/// the wait on the branch below. The branch below is another set of workers whose threads are numbered from 1 again,
/// so pairing it by number (CPU) or taking its slowest thread off every thread (elapsed) left the parent with time
/// that belongs to the exchange. CPU always follows this rule. Elapsed follows it unless the parent spilled, because
/// a spilling parent's tempdb time lands in the exchange's own elapsed (#7979).
///
/// The shape is DOP 4 with two branches that both number their threads 1 to 4. Thread 3 received most of the rows.
///   Hash Match (above):  elapsed 590 on every thread, CPU 8, 8, 500, 8
///   Repartition Streams: elapsed 585, 585, 390, 585, CPU 4, 4, 300, 4
///   Scan (below):        elapsed 12, 15, 18, 20, CPU 12, 15, 18, 20
/// </summary>
public sealed class PlanSync11605SelfTimeAboveExchangeTests
{
    private static PerThreadRuntimeInfo T(int id, long elapsedMs, long cpuMs) =>
        new() { ThreadId = id, ActualElapsedMs = elapsedMs, ActualCPUMs = cpuMs };

    private static PerThreadRuntimeInfo[] Coordinator(params PerThreadRuntimeInfo[] workers) =>
        [T(0, 0, 0), .. workers];

    private static PlanNode Scan() => new()
    {
        NodeId = 3,
        PhysicalOp = "Clustered Index Scan",
        HasActualStats = true,
        ActualElapsedMs = 20,
        ActualCPUMs = 65,
        PerThreadStats = [.. Coordinator(T(1, 12, 12), T(2, 15, 15), T(3, 18, 18), T(4, 20, 20))],
    };

    private static PlanNode Exchange(PlanNode child, bool withCounters = true) => new()
    {
        NodeId = 2,
        PhysicalOp = "Parallelism",
        LogicalOp = "Repartition Streams",
        HasActualStats = withCounters,
        ActualElapsedMs = withCounters ? 585 : 0,
        ActualCPUMs = withCounters ? 312 : 0,
        PerThreadStats = withCounters
            ? [.. Coordinator(T(1, 585, 4), T(2, 585, 4), T(3, 390, 300), T(4, 585, 4))]
            : [],
        Children = [child],
    };

    private static PlanNode HashMatchAbove(PlanNode child, bool spilled = false) => new()
    {
        NodeId = 1,
        PhysicalOp = "Hash Match",
        LogicalOp = "Aggregate",
        HasActualStats = true,
        ActualElapsedMs = 590,
        ActualCPUMs = 524,
        PerThreadStats = [.. Coordinator(T(1, 590, 8), T(2, 590, 8), T(3, 590, 500), T(4, 590, 8))],
        Warnings = spilled
            ? [new PlanWarning { WarningType = "Hash Spill", SpillDetails = new SpillDetail { SpillType = "Hash" } }]
            : [],
        Children = [child],
    };

    /// <summary>Thread 3: 500 - 300 = 200 ms of CPU. The other threads give 4 ms. Pairing the scan by thread number
    /// (the unfixed code) gave thread 3 500 - 18 = 482 ms.</summary>
    [Fact]
    public void CpuAboveAnExchange_SubtractsTheExchangesOwnCpuOnTheSameThread()
    {
        var hash = HashMatchAbove(Exchange(Scan()));

        Assert.Equal(200, PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(hash));
    }

    /// <summary>Thread 3: 590 - 390 = 200 ms. The other threads give 5 ms. Taking the scan's slowest thread (20 ms)
    /// off every thread (the unfixed code) gave 590 - 20 = 570 ms, nearly the whole statement.</summary>
    [Fact]
    public void ElapsedAboveAnExchange_SubtractsTheExchangesOwnElapsedOnTheSameThread()
    {
        var hash = HashMatchAbove(Exchange(Scan()));

        Assert.Equal(200, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
    }

    /// <summary>A parent with a spill warning keeps the older elapsed rule: the slowest scan thread (20 ms) comes off
    /// every thread, 590 - 20 = 570 ms. The exchange's own 390 ms is not used because it holds the parent's tempdb
    /// wait. CPU follows the exchange's own CPU either way, 200 ms.</summary>
    [Fact]
    public void SpillingParent_KeepsTheSlowestProducerRuleForElapsedAndTheExchangeRuleForCpu()
    {
        var hash = HashMatchAbove(Exchange(Scan()), spilled: true);

        Assert.Equal(570, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
        Assert.Equal(200, PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(hash));
    }

    /// <summary>The spill carve-out holds when a Compute Scalar with no runtime stats sits between the parent and
    /// the exchange.</summary>
    [Fact]
    public void SpillingParent_KeepsTheCarveOutThroughAPassThrough()
    {
        var passThrough = new PlanNode { PhysicalOp = "Compute Scalar", HasActualStats = false, Children = [Exchange(Scan())] };
        var hash = HashMatchAbove(passThrough, spilled: true);

        Assert.Equal(570, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
    }

    /// <summary>Without a spill the same pass-through is looked through to the exchange's own threads.</summary>
    [Fact]
    public void ExchangeBehindAPassThrough_SubtractsItsOwnThreadsWhenTheParentDidNotSpill()
    {
        var passThrough = new PlanNode { PhysicalOp = "Compute Scalar", HasActualStats = false, Children = [Exchange(Scan())] };
        var hash = HashMatchAbove(passThrough);

        Assert.Equal(200, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
        Assert.Equal(200, PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(hash));
    }

    /// <summary>An exchange with no per-thread counters subtracts nothing: any number from below belongs to other
    /// workers, so the parent keeps its whole per-thread time. 590 ms elapsed, 500 ms CPU.</summary>
    [Fact]
    public void ExchangeWithoutCounters_SubtractsNothing()
    {
        var hash = HashMatchAbove(Exchange(Scan(), withCounters: false));

        Assert.Equal(590, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
        Assert.Equal(500, PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(hash));
    }

    /// <summary>The external-wait benefit sums each operator's max per-thread self CPU. The Hash Match above the
    /// exchange is 200 ms (thread 3: 500 - 300), the exchange 282 ms (thread 3: 300 - 18, the exchange node's own
    /// pairing is not part of #11605) and the scan 20 ms, 502 ms in all. A 100 ms wait over 1,000 ms of CPU and a 600 ms
    /// statement scores 0.1 * 502 / 600 = 8.4 % (the score is kept to one decimal). The unfixed code gave the Hash Match
    /// 482 ms (500 - 18) and scored 13.1 %.</summary>
    [Fact]
    public void ExternalWaitBenefit_UsesTheSelfCpuAboveTheExchange()
    {
        var stmt = new PlanStatement
        {
            RootNode = HashMatchAbove(Exchange(Scan())),
            QueryTimeStats = new QueryTimeInfo { CpuTimeMs = 1000, ElapsedTimeMs = 600 },
            WaitStats = [new WaitStatInfo { WaitType = "PREEMPTIVE_OS_WRITEFILEGATHER", WaitTimeMs = 100 }],
        };
        var plan = new ParsedPlan { Batches = [new PlanBatch { Statements = [stmt] }] };

        BenefitScorer.Score(plan);

        var benefit = Assert.Single(stmt.WaitBenefits);
        Assert.Equal(8.4, benefit.MaxBenefitPercent, precision: 2);
    }

    // ---- fixtures -------------------------------------------------------------------------------------------------

    private static IEnumerable<PlanNode> Nodes(PlanNode node)
    {
        yield return node;
        foreach (var child in node.Children)
            foreach (var descendant in Nodes(child))
                yield return descendant;
    }

    private static PlanNode FixtureNode(string fileName, int nodeId)
    {
        var xml = File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "Fixtures", "OriginPlans", fileName));
        var plan = ShowPlanParser.Parse(xml);
        return PlanStatements.EnumerateAll(plan)
            .Where(s => s.RootNode != null)
            .SelectMany(s => Nodes(s.RootNode!))
            .Single(n => n.NodeId == nodeId);
    }

    /// <summary>In <c>spill_plan.sqlplan</c> node 2 is a Hash Match above an exchange that did not spill. Its own
    /// time moves to the exchange.</summary>
    [Fact]
    public void SpillPlan_HashMatchAboveAnExchangeLosesTheExchangesTime()
    {
        var hash = FixtureNode("spill_plan.sqlplan", 2);
        Assert.Equal("Hash Match", hash.PhysicalOp);

        Assert.Equal(3, PlanAnalyzer.GetOperatorOwnElapsedMs(hash));
    }
}
