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
using System.Linq;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>One thing the rules found in a plan. <see cref="Message"/> states the measured numbers, <see cref="Fix"/> the setting or SQL to try and what it costs.</summary>
internal sealed record PgPlanFinding(
    string RuleId, PlanWarningSeverity Severity, int NodeId, string NodeType, string? Relation, string Message, string Fix);

/// <summary>A rule that could not run because the plan lacks what it reads. Never the same as a clean plan.</summary>
internal sealed record PgPlanRuleSkip(string RuleId, string Needs);

/// <summary>What the plan carried, so a reader can tell "no finding" from "nothing was measured".</summary>
internal sealed record PgPlanEvidence(
    int Nodes, int NodesWithActuals, bool BuffersPresent, double? SharedHitBlocks, double? SharedReadBlocks, double? TempReadBlocks,
    double? TempWrittenBlocks, double? PlanningTimeMs, double? ExecutionTimeMs, double? CaptureDurationMs, double? RootTimeMs,
    bool JitPresent, double? JitFunctions, double? JitTotalMs, double? JitShareOfDuration);

internal sealed record PgPlanAnalysis(
    IReadOnlyList<PgPlanFinding> Findings, IReadOnlyList<PgPlanRuleSkip> Skipped, PgPlanEvidence Evidence);

/// <summary>
/// The PostgreSQL plan rules behind <c>analyze_pg_plan</c> (#12275). Each rule runs on ONE plan, since captures of one plan hash
/// carry different numbers. A rule whose input the plan lacks lands in <see cref="PgPlanAnalysis.Skipped"/>, and one with
/// nothing to look at is not applicable. Neither is reported as clean.
/// <para><c>Actual Rows</c> and <c>Rows Removed by Filter</c> are per loop, so totals multiply by <c>Actual Loops</c>
/// (<see cref="PgPlanNode"/>). A node with 0 loops is skipped.</para>
/// </summary>
internal static class PgPlanRules
{
    public const string RuleMisestimateIntoNestedLoop = "PGP01";
    public const string RuleSpill = "PGP02";
    public const string RuleLossyBitmap = "PGP03";
    public const string RuleFilteredOutIndexScan = "PGP04";
    public const string RuleWorkersShort = "PGP05";
    public const string RuleJitShare = "PGP06";
    public const string RuleInnerSeqScan = "PGP07";

    /// <summary>PGP01: the planner's row estimate and the rows seen differ by at least this factor, either way.</summary>
    public const double MisestimateFactor = 10;
    /// <summary>PGP01: Critical from this factor up.</summary>
    public const double MisestimateCriticalFactor = 100;
    /// <summary>PGP01: below this many rows on both sides (per loop) a 10x gap is noise: 1 row estimated and 12 seen is not a plan problem.</summary>
    public const double MisestimateMinRows = 100;

    /// <summary>PGP02: exclusive time at or above which a spill is Critical.</summary>
    public const double SpillCriticalExclusiveMs = 1_000;

    /// <summary>PGP04: rows removed by the filter, over every loop, must reach this many times the rows returned.</summary>
    public const double FilteredOutRatio = 10;
    /// <summary>PGP04: and reach at least this many rows, so a node that removed 30 rows to return 2 is not reported.</summary>
    public const double FilteredOutMinRows = 1_000;
    /// <summary>PGP04: Critical from this removed-to-returned ratio, with at least <see cref="FilteredOutCriticalRows"/> removed.</summary>
    public const double FilteredOutCriticalRatio = 100;
    public const double FilteredOutCriticalRows = 100_000;

    /// <summary>PGP06: JIT time over the statement's duration at or above this share is reported.</summary>
    public const double JitShareWarning = 0.2;
    /// <summary>PGP06: Critical from this share.</summary>
    public const double JitShareCritical = 0.5;
    /// <summary>PGP06: JIT below this many milliseconds is never reported, whatever its share of a very short statement.</summary>
    public const double JitMinMs = 10;

    /// <summary>PGP07: a Seq Scan on the inner side runs at least this many loops, measured or (without actuals) estimated from the outer side.</summary>
    public const double InnerSeqScanMinLoops = 2;
    /// <summary>PGP07: planner cost units of one loop of the scan, so a one-page table scanned twice is not reported. 100 is a table of about 100 pages at default costs.</summary>
    public const double InnerSeqScanMinCost = 100;
    /// <summary>PGP07: measured time over every loop at or above which the finding is Critical.</summary>
    public const double InnerSeqScanCriticalMs = 1_000;

    private const string NeedsActuals = "Actual Rows and Actual Loops (auto_explain.log_analyze = on)";

    /// <summary>#12361: why a rule that reads measured values is skipped on an estimated plan.</summary>
    private const string NeedsExecutedPlan = "an executed plan: this one is an estimate (EXPLAIN GENERIC_PLAN), with no actual rows, timings or buffers";

    /// <param name="plan">One parsed plan.</param>
    /// <param name="captureDurationMs">The capture's <c>duration_ms</c>: auto_explain JSON has no <c>Execution Time</c>, so the JIT share divides by this. Null for a plan the caller supplied.</param>
    /// <param name="estimated">#12361: the plan is an estimate (<c>plan_source</c> generic, from <c>EXPLAIN (GENERIC_PLAN)</c>). Every rule that reads actual rows, loops,
    /// timings, buffers or the statement duration (PGP01 to PGP06) is listed in <see cref="PgPlanAnalysis.Skipped"/> instead of running, and PGP07 runs on cost and estimated rows alone.</param>
    public static PgPlanAnalysis Analyze(PgPlan plan, double? captureDurationMs, bool estimated = false)
    {
        ArgumentNullException.ThrowIfNull(plan);

        var nodes = plan.Root.Descendants().ToList();
        var findings = new List<PgPlanFinding>();
        var skipped = new List<PgPlanRuleSkip>();

        if (estimated)
        {
            foreach (var rule in new[] { RuleMisestimateIntoNestedLoop, RuleSpill, RuleLossyBitmap, RuleFilteredOutIndexScan, RuleWorkersShort, RuleJitShare })
                skipped.Add(new PgPlanRuleSkip(rule, NeedsExecutedPlan));
        }
        else
        {
            MisestimateIntoNestedLoop(nodes, findings, skipped);
            Spill(nodes, findings, skipped);
            LossyBitmap(nodes, findings, skipped);
            FilteredOutIndexScan(nodes, findings, skipped);
            WorkersShort(nodes, findings, skipped);
        }

        var duration = captureDurationMs is > 0 ? captureDurationMs : plan.ExecutionTimeMs is > 0 ? plan.ExecutionTimeMs + (plan.PlanningTimeMs ?? 0) : null;
        if (!estimated)
            JitShare(plan, duration, findings, skipped);
        InnerSeqScan(nodes, findings, estimated);

        var share = plan.Jit?.TotalTimeMs is { } jitMs && duration is { } d ? jitMs / d : (double?)null;
        var evidence = new PgPlanEvidence(
            nodes.Count,
            nodes.Count(n => n.HasActuals),
            plan.Root.SharedHitBlocks is not null || plan.Root.SharedReadBlocks is not null,
            plan.Root.SharedHitBlocks, plan.Root.SharedReadBlocks, plan.Root.TempReadBlocks, plan.Root.TempWrittenBlocks,
            plan.PlanningTimeMs, plan.ExecutionTimeMs, captureDurationMs, plan.Root.TotalTimeMs,
            plan.Jit != null, plan.Jit?.Functions, plan.Jit?.TotalTimeMs, share);

        return new PgPlanAnalysis(findings, skipped, evidence);
    }

    private static string Label(PgPlanNode node) =>
        string.IsNullOrEmpty(node.RelationName) ? node.NodeType : node.NodeType + " on " + Qualified(node);

    private static string Qualified(PgPlanNode node) =>
        string.IsNullOrEmpty(node.SchemaName) ? node.RelationName ?? "" : node.SchemaName + "." + node.RelationName;

    private static string? Relation(PgPlanNode node) => string.IsNullOrEmpty(node.RelationName) ? null : Qualified(node);

    private static string N(double value) => value.ToString("N0", CultureInfo.InvariantCulture);

    private static string Ms(double? value) => value is { } v ? " (" + v.ToString("N0", CultureInfo.InvariantCulture) + " ms in this node alone)" : "";

    private static PgPlanFinding Finding(string rule, PlanWarningSeverity severity, PgPlanNode node, string message, string fix) =>
        new(rule, severity, node.Id, node.NodeType, Relation(node), message, fix);

    private static bool Ran(PgPlanNode node) => node.HasActuals && node.ActualLoops!.Value > 0;

    /* PGP01: the estimate behind a Nested Loop. A loop is chosen when the planner expects few outer rows, and an
       underestimate of the outer side is the usual way it picks one that then runs thousands of times. */
    private static void MisestimateIntoNestedLoop(List<PgPlanNode> nodes, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        var feeders = nodes.Where(n => n.Parent is { NodeType: "Nested Loop" }).ToList();
        if (feeders.Count == 0)
            return;
        if (!feeders.Any(Ran))
        {
            skipped.Add(new PgPlanRuleSkip(RuleMisestimateIntoNestedLoop, NeedsActuals));
            return;
        }

        foreach (var node in feeders.Where(Ran))
        {
            if (node.PlanRows is not { } planned)
                continue;
            var actual = node.ActualRows!.Value;
            var high = Math.Max(actual, planned);
            if (high < MisestimateMinRows)
                continue;
            var factor = high / Math.Max(Math.Min(actual, planned), 1);
            if (factor < MisestimateFactor)
                continue;

            var under = actual > planned;
            var loops = node.ActualLoops!.Value;
            findings.Add(Finding(
                RuleMisestimateIntoNestedLoop,
                factor >= MisestimateCriticalFactor ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning,
                node,
                $"{Label(node)} {(under ? "returned" : "was estimated at")} {N(under ? actual : planned)} rows per loop but {(under ? "was estimated at" : "returned")} {N(under ? planned : actual)}, "
                + $"{factor.ToString("N0", CultureInfo.InvariantCulture)} times {(under ? "more" : "fewer")} than the planner expected, over {N(loops)} loop(s) ({N(actual * loops)} rows in total), "
                + $"and it feeds a Nested Loop that was costed on the estimate.{Ms(node.ExclusiveTimeMs)}",
                "Refresh the statistics with ANALYZE on the relation. When the predicate names columns that move together, add extended statistics with "
                + "CREATE STATISTICS ... (dependencies, ndistinct, mcv) ON col_a, col_b FROM table, then ANALYZE again. ANALYZE reads a sample and takes a "
                + "light lock. For one statement, SET enable_nestloop = off in the session shows whether a hash or merge join is faster, as a test and not a standing setting."));
        }
    }

    /* PGP02: a sort or hash that did not fit in work_mem wrote temp files. */
    private static void Spill(List<PgPlanNode> nodes, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        var candidates = nodes.Where(n => n.NodeType is "Sort" or "Incremental Sort" or "Hash").ToList();
        if (candidates.Count == 0)
            return;
        if (!candidates.Any(n => n.SortSpaceType != null || n.WorkerSortMeasured || n.HashBatches != null))
        {
            skipped.Add(new PgPlanRuleSkip(RuleSpill, "Sort Space Type and Hash Batches (auto_explain.log_analyze = on)"));
            return;
        }

        foreach (var node in candidates)
        {
            var ownSortSpill = node.NodeType != "Hash" && string.Equals(node.SortSpaceType, "Disk", StringComparison.OrdinalIgnoreCase);
            var workerSortSpill = node.NodeType != "Hash" && node.WorkerSortsOnDisk > 0;
            var sortSpill = ownSortSpill || workerSortSpill;
            var hashSpill = node.NodeType == "Hash" && node.HashBatches is > 1;
            if (!sortSpill && !hashSpill)
                continue;

            var exclusive = node.ExclusiveTimeMs;
            var severity = exclusive is { } e && e >= SpillCriticalExclusiveMs ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning;
            if (sortSpill)
            {
                var used = ownSortSpill && node.SortSpaceUsedKb is { } kb
                    ? (node.NodeType == "Incremental Sort" ? $" and wrote up to {N(kb)} kB to temp files in one group" : $" and wrote {N(kb)} kB to temp files")
                    : "";
                var workerCount = node.WorkerSortsOnDisk == 1 ? "1 parallel worker" : $"{node.WorkerSortsOnDisk} parallel workers";
                var workerUsed = node.WorkerSortDiskKb is { } workerKb
                    ? (node.NodeType == "Incremental Sort" ? $", which wrote up to {N(workerKb)} kB to temp files, counting one group for each worker" : $", which wrote {N(workerKb)} kB to temp files")
                    : "";
                var message = ownSortSpill
                    ? $"{Label(node)} did not fit in work_mem{used} (sort method {node.SortMethod ?? "unknown"})."
                        + (workerSortSpill ? $" It also spilled in {workerCount}{workerUsed}." : "")
                    : $"{Label(node)} did not fit in work_mem in {workerCount}{workerUsed} (sort method {node.WorkerSortMethod ?? "unknown"}).";
                findings.Add(Finding(
                    RuleSpill, severity, node,
                    message + Ms(exclusive),
                    "Give the statement more sort memory: SET work_mem = '<size>' for the session, or the same work_mem on the role that runs it (a role-level SET, used from its next session). "
                    + "work_mem applies per sort or hash node per backend, so a high global value multiplies across concurrent queries. Read the current value from pg_server_config first, "
                    + "and size it above the kB written. An index on the sort keys avoids the sort at the cost of a build and write overhead."));
            }
            else
            {
                var batches = node.HashBatches!.Value;
                var peak = node.PeakMemoryUsageKb is { } kb ? $", peak memory {N(kb)} kB" : "";
                findings.Add(Finding(
                    RuleSpill, severity, node,
                    $"{Label(node)} split the hash into {N(batches)} batches{peak}, so the build side did not fit in work_mem and was written to temp files.{Ms(exclusive)}",
                    "Give the statement more hash memory: SET work_mem = '<size>' or, on PostgreSQL 13 and later, raise hash_mem_multiplier so hash nodes get a larger share than sorts. "
                    + "Both are per node per backend. A tighter join predicate or a smaller build side (filter earlier) also cuts batches."));
            }
        }
    }

    /* PGP03: a bitmap that outgrew work_mem keeps a page, not a row, and the heap scan rechecks every row on it. */
    private static void LossyBitmap(List<PgPlanNode> nodes, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        var candidates = nodes.Where(n => n.NodeType == "Bitmap Heap Scan").ToList();
        if (candidates.Count == 0)
            return;
        if (!candidates.Any(n => n.LossyHeapBlocks != null || n.ExactHeapBlocks != null))
        {
            skipped.Add(new PgPlanRuleSkip(RuleLossyBitmap, "Exact Heap Blocks and Lossy Heap Blocks (auto_explain.log_analyze = on)"));
            return;
        }

        foreach (var node in candidates.Where(n => n.LossyHeapBlocks is > 0))
        {
            var lossy = node.LossyHeapBlocks!.Value;
            var recheck = node.RowsRemovedByIndexRecheck is { } removed && node.ActualLoops is { } loops
                ? $" and the recheck removed {N(removed * loops)} rows"
                : "";
            findings.Add(Finding(
                RuleLossyBitmap, PlanWarningSeverity.Warning, node,
                $"{Label(node)} read {N(lossy)} lossy heap blocks next to {N(node.ExactHeapBlocks ?? 0)} exact ones{recheck}. The bitmap outgrew work_mem, so it tracks whole pages and rechecks every row on them.{Ms(node.ExclusiveTimeMs)}",
                "Raise work_mem for the statement (SET work_mem = '<size>', per node per backend) so the bitmap stays exact. A more selective index condition shrinks the bitmap and "
                + "avoids the question: CREATE INDEX CONCURRENTLY on the filtered columns builds without blocking writes but reads the table twice."));
        }
    }

    /* PGP04: an index found the rows and a Filter threw most of them away, so the index does not hold the predicate's other columns. */
    private static void FilteredOutIndexScan(List<PgPlanNode> nodes, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        var candidates = nodes.Where(n => n.NodeType is "Index Scan" or "Index Only Scan" or "Bitmap Heap Scan" && n.HasFilter).ToList();
        if (candidates.Count == 0)
            return;
        if (!candidates.Any(n => n.TotalRowsRemovedByFilter != null && n.HasActuals))
        {
            skipped.Add(new PgPlanRuleSkip(RuleFilteredOutIndexScan, "Rows Removed by Filter and Actual Rows (auto_explain.log_analyze = on)"));
            return;
        }

        foreach (var node in candidates.Where(n => Ran(n) && n.TotalRowsRemovedByFilter != null))
        {
            var removed = node.TotalRowsRemovedByFilter!.Value;
            var returned = node.TotalActualRows!.Value;
            if (removed < FilteredOutMinRows || removed < FilteredOutRatio * Math.Max(returned, 1))
                continue;

            var critical = removed >= FilteredOutCriticalRows && removed >= FilteredOutCriticalRatio * Math.Max(returned, 1);
            findings.Add(Finding(
                RuleFilteredOutIndexScan, critical ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning, node,
                $"{Label(node)}{(string.IsNullOrEmpty(node.IndexName) ? "" : " using " + node.IndexName)} removed {N(removed)} rows with its Filter to return {N(returned)} "
                + $"({N(node.ActualLoops!.Value)} loop(s), counted over every loop). The index condition does not cover the Filter's columns, so every row is fetched from the heap first.{Ms(node.ExclusiveTimeMs)}",
                "Put the Filter's columns into the index: CREATE INDEX CONCURRENTLY ... ON <table> (<index columns>, <filter columns>), or INCLUDE them for an index-only scan, "
                + "or a partial index (WHERE <constant predicate>) when the Filter is a fixed condition. A new index costs build time, disk and a write on every insert and update of the table."));
        }
    }

    /* PGP05: the planner asked for workers and the pool could not give them all. */
    private static void WorkersShort(List<PgPlanNode> nodes, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        var candidates = nodes.Where(n => n.NodeType is "Gather" or "Gather Merge").ToList();
        if (candidates.Count == 0)
            return;
        if (!candidates.Any(n => n.WorkersLaunched != null))
        {
            skipped.Add(new PgPlanRuleSkip(RuleWorkersShort, "Workers Launched (auto_explain.log_analyze = on)"));
            return;
        }

        foreach (var node in candidates.Where(n => n.WorkersLaunched != null && n.WorkersPlanned != null && n.WorkersLaunched < n.WorkersPlanned))
        {
            findings.Add(Finding(
                RuleWorkersShort, PlanWarningSeverity.Warning, node,
                $"{node.NodeType} planned {N(node.WorkersPlanned!.Value)} worker(s) and launched {N(node.WorkersLaunched!.Value)}. The plan was costed for the planned count, so it ran slower than the planner priced it.{Ms(node.ExclusiveTimeMs)}",
                "Parallel workers come from one pool: max_parallel_workers, limited by max_worker_processes (a restart to change), and each Gather is also capped by max_parallel_workers_per_gather. "
                + "Count the busy ones with SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'parallel worker'. Raise max_parallel_workers and max_worker_processes only with spare CPU cores, "
                + "or spread the concurrent parallel queries."));
        }
    }

    /* PGP06: JIT time is spent before the first row, so on a statement that JIT does not speed up it is pure cost. */
    private static void JitShare(PgPlan plan, double? duration, List<PgPlanFinding> findings, List<PgPlanRuleSkip> skipped)
    {
        if (plan.Jit == null)
            return;
        if (plan.Jit.TotalTimeMs == null || duration == null)
        {
            skipped.Add(new PgPlanRuleSkip(
                RuleJitShare,
                plan.Jit.TotalTimeMs == null ? "JIT timing (auto_explain.log_timing = on)" : "the statement duration (the capture's duration_ms or an Execution Time)"));
            return;
        }

        var jitMs = plan.Jit.TotalTimeMs.Value;
        var share = jitMs / duration.Value;
        if (jitMs < JitMinMs || share < JitShareWarning)
            return;

        findings.Add(Finding(
            RuleJitShare, share >= JitShareCritical ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning, plan.Root,
            $"JIT compilation took {N(jitMs)} ms of a {N(duration.Value)} ms statement ({(share * 100).ToString("N0", CultureInfo.InvariantCulture)} percent) for {N(plan.Jit.Functions ?? 0)} function(s).",
            "When the statement is not a long analytic scan, raise the JIT cost thresholds so it stops compiling: SET jit_above_cost = <higher>, and jit_inline_above_cost / jit_optimize_above_cost above it, "
            + "for one role or one database (a role-level or database-level SET). SET jit = off turns it off outright and loses the speedup on the large queries it was built for. "
            + "No restart is needed for either."));
    }

    /* PGP07: a Seq Scan the Nested Loop runs once per outer row. Cost-only, so it also runs on a plan that was never analyzed. */
    private static void InnerSeqScan(List<PgPlanNode> nodes, List<PgPlanFinding> findings, bool estimatedPlan)
    {
        foreach (var node in nodes)
        {
            if (node.NodeType != "Seq Scan" || node.ParentRelationship != "Inner" || node.Parent is not { NodeType: "Nested Loop" } loop)
                continue;
            if (node.TotalCost is not { } cost || cost < InnerSeqScanMinCost)
                continue;

            double loops;
            string basis;
            if (!estimatedPlan && node.ActualLoops is { } measured)
            {
                loops = measured;
                basis = "measured";
            }
            else
            {
                var outer = loop.Children.FirstOrDefault(c => c.ParentRelationship == "Outer");
                if (outer?.PlanRows is not { } estimated)
                    continue;
                loops = estimated;
                basis = "estimated from the outer side";
            }

            if (loops < InnerSeqScanMinLoops)
                continue;

            var time = estimatedPlan ? null : node.TotalTimeMs;
            var severity = time is { } t && t >= InnerSeqScanCriticalMs ? PlanWarningSeverity.Critical : PlanWarningSeverity.Warning;
            var timing = time is { } total ? $" for {N(total)} ms over every loop" : "";
            findings.Add(Finding(
                RuleInnerSeqScan, severity, node,
                $"{Label(node)} sits on the inner side of a Nested Loop and runs {N(loops)} time(s) ({basis}){timing}. Each loop reads the whole relation (cost {N(cost)} per loop).",
                "Index the relation's join column so each loop is an index lookup: CREATE INDEX CONCURRENTLY ... ON <table> (<join column>). The build reads the table twice and the index adds a write to every "
                + "insert and update. When the outer side is large, a hash join is the better plan and the cause is usually the row estimate, as PGP01 reports."));
        }
    }
}
