/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Net;
using PerformanceMonitor.PlanAnalysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11029: the analyzer adds an Info note ("Analysis Checks Skipped", rule 40) when its time limit cuts a check short.
/// Whether that happens depends on how busy the machine is, not on the plan, so the plan advisory counts and lists
/// (<see cref="PlanAdvisoryAggregator"/>, shared by Lite and Darling) leave the note out. Before, three plans that raise
/// one warning each counted 4 when the first read was slow and 3 on the next, and
/// <c>PlanAdvisoryDistinctPlansLiveTests</c> failed once on that difference.
/// </summary>
public sealed class PlanAdvisorySkippedChecksNoteTests
{
    /// <summary>A plan whose statement declares a cursor (a check with no text-search fallback, so a spent limit names it) and wraps a column in a function.</summary>
    private static string Plan() =>
        "<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\">"
        + "<BatchSequence><Batch><Statements>"
        + "<StmtSimple StatementText=\"" + WebUtility.HtmlEncode("DECLARE c CURSOR FAST_FORWARD FOR SELECT * FROM dbo.t WHERE UPPER(c_a) = 1") + "\" StatementId=\"1\" StatementCompId=\"1\" StatementType=\"SELECT\" "
        + "StatementSubTreeCost=\"5\" StatementOptmLevel=\"FULL\"><QueryPlan CachedPlanSize=\"16\" CompileTime=\"1\" CompileCPU=\"1\" CompileMemory=\"104\">"
        + "<RelOp NodeId=\"0\" PhysicalOp=\"Table Scan\" LogicalOp=\"Table Scan\" EstimateRows=\"100\" EstimateIO=\"1\" EstimateCPU=\"0.1\" AvgRowSize=\"9\" "
        + "EstimatedTotalSubtreeCost=\"5\" TableCardinality=\"100\" Parallel=\"0\" EstimateRebinds=\"0\" EstimateRewinds=\"0\" EstimatedExecutionMode=\"Row\">"
        + "<OutputList/><TableScan Ordered=\"0\" ForcedIndex=\"0\" ForceScan=\"0\" NoExpandHint=\"0\" Storage=\"RowStore\"><DefinedValues/>"
        + "<Object Database=\"[db]\" Schema=\"[dbo]\" Table=\"[t]\" IndexKind=\"Heap\" Storage=\"RowStore\"/>"
        + "<Predicate><ScalarOperator ScalarString=\"" + WebUtility.HtmlEncode("upper([db].[dbo].[t].[c_a])=(1)") + "\"><Const ConstValue=\"(1)\"/></ScalarOperator></Predicate>"
        + "</TableScan></RelOp></QueryPlan></StmtSimple>"
        + "</Statements></Batch></BatchSequence></ShowPlanXML>";

    /// <summary>Every read of the clock is three seconds later, so the two second plan limit is spent at the analysis's first check, on every run.</summary>
    private static Func<TimeSpan> SlowClock()
    {
        var now = TimeSpan.Zero;
        return () => now += TimeSpan.FromSeconds(3);
    }

    /// <summary>The clock never advances, so the plan's time limit is never spent.</summary>
    private static Func<TimeSpan> FrozenClock() => () => TimeSpan.Zero;

    [Fact]
    public void WhenTheTimeLimitIsSpent_TheNoteIsOnThePlan_ButNotInThePlanAdvisoryCountsOrList()
    {
        var plan = Plan();

        // The unhurried read: the plan's own warnings, no note. It runs on a frozen clock, so a very
        // slow machine cannot spend the time limit during it (#11035 review).
        PlanRegex.ClockForTest = FrozenClock();
        try
        {
            var unhurried = PlanAdvisoryAggregator.Extract([plan]);
            Assert.DoesNotContain(unhurried.Warnings, w => w.WarningType == PlanAnalyzer.SkippedChecksWarningType);

            PlanRegex.ClockForTest = SlowClock();
            // The slow read puts the note on the plan, so the aggregator has one to leave out.
            var parsed = PlanAnalysisPipeline.Run(ShowPlanParser.Parse(plan));
            Assert.Contains(parsed.AllWarnings, w => w.WarningType == PlanAnalyzer.SkippedChecksWarningType);
            var ownWarnings = parsed.AllWarnings.Count(w => w.WarningType != PlanAnalyzer.SkippedChecksWarningType);

            PlanRegex.ClockForTest = SlowClock();
            var summary = PlanAdvisoryAggregator.Summarize([plan]);
            PlanRegex.ClockForTest = SlowClock();
            var details = PlanAdvisoryAggregator.Extract([plan]);

            Assert.Equal(ownWarnings, summary.WarningCount);
            Assert.Equal(ownWarnings, details.Warnings.Count);
            Assert.DoesNotContain(details.Warnings, w => w.WarningType == PlanAnalyzer.SkippedChecksWarningType);
        }
        finally
        {
            PlanRegex.ClockForTest = null;
        }
    }
}
