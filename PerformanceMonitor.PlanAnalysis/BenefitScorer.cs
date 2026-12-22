using System;
using System.Globalization;
using System.Collections.Generic;
using System.Linq;
using System.Threading;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Second-pass analysis that calculates MaxBenefitPercent for each PlanWarning.
/// Runs after PlanAnalyzer.Analyze() — the analyzer creates findings, the scorer quantifies them.
/// Benefit = maximum % of elapsed time that could be saved by addressing the finding.
/// </summary>
public static class BenefitScorer
{
    // Warning types that map to specific scoring strategies
    private static readonly HashSet<string> OperatorTimeRules = new(StringComparer.OrdinalIgnoreCase)
    {
        "Filter Operator",      // Rule 1
        "Eager Index Spool",    // Rule 2
        // Key Lookup / RID Lookup (Rule 10) handled separately by ScoreKeyLookupWarning
        "Scan With Predicate",  // Rule 11
        "Non-SARGable Predicate", // Rule 12
        "Scan Cardinality Misestimate", // Rule 32
        "Bare Scan",            // Rule 34
    };

    /// <summary>
    /// #4512: the node-tree walk (<see cref="ScoreNodeTree"/>) survives a depth-999 tree on a 1 MB caller thread with
    /// well over 2x stack margin, so the analyze-then-score step needs no dedicated thread.
    /// </summary>
    public static void Score(ParsedPlan plan, CancellationToken cancellationToken = default)
    {
        /* #4514: PlanAnalyzer.Analyze creates findings on statements inside a stored procedure
           or UDF body via the same PlanStatements.EnumerateAll walk. Without it here, those
           findings would never get a MaxBenefitPercent or wait-stat score.
           #4512: cancellationToken is checked per statement and down the node-tree walk, the
           same shape as PlanAnalyzer.Analyze. */
        foreach (var stmt in PlanStatements.EnumerateAll(plan))
        {
            cancellationToken.ThrowIfCancellationRequested();
            ScoreStatementWarnings(stmt);

            if (stmt.RootNode != null)
                ScoreNodeTree(stmt.RootNode, stmt, cancellationToken);
            if (stmt.WaitStats.Count > 0 && stmt.QueryTimeStats != null)
                ScoreWaitStats(stmt);

            if (stmt.WaitStats.Count > 0)
                EmitWaitStatWarnings(stmt);
        }
    }

    /// <summary>
    /// Emits a PlanWarning per wait stat entry, merging the per-wait benefit % from
    /// ScoreWaitStats with display flags and the curated description from WaitStatsConfig.
    /// The existing wait-stats card/chart stays as a complementary view.
    /// </summary>
    private static void EmitWaitStatWarnings(PlanStatement stmt)
    {
        // Lookup benefit % by wait type (populated by ScoreWaitStats)
        var benefitByType = new Dictionary<string, double>(StringComparer.OrdinalIgnoreCase);
        foreach (var wb in stmt.WaitBenefits)
            benefitByType[wb.WaitType] = wb.MaxBenefitPercent;

        foreach (var wait in stmt.WaitStats)
        {
            if (wait.WaitTimeMs <= 0) continue;

            double? benefitPct = benefitByType.TryGetValue(wait.WaitType, out var b) ? b : null;

            var msg = new System.Text.StringBuilder();
            msg.Append(wait.WaitType);
            msg.Append(" Observed ").Append(wait.WaitTimeMs.ToString("N0", CultureInfo.InvariantCulture)).Append(" ms");
            if (wait.WaitCount > 0)
                msg.Append(" across ").Append(wait.WaitCount.ToString("N0", CultureInfo.InvariantCulture)).Append(" wait").Append(wait.WaitCount == 1 ? "" : "s");
            msg.Append('.');

            if (WaitStatsConfig.ShowAverageWaitTime(wait.WaitType) && wait.WaitCount > 0)
            {
                var effLatency = (double)wait.WaitTimeMs / wait.WaitCount;
                msg.Append(" Effective latency: ")
                   .Append(FormatWaitLatency(effLatency))
                   .Append(" per wait.");
            }

            var description = WaitStatsConfig.Description(wait.WaitType);
            if (!string.IsNullOrEmpty(description))
                msg.Append(' ').Append(description);

            var severity = benefitPct switch
            {
                >= 50 => PlanWarningSeverity.Critical,
                >= 10 => PlanWarningSeverity.Warning,
                _ => PlanWarningSeverity.Info,
            };

            // The grant wait has its own warning, rated by the time waited. One wait, one severity.
            if (wait.WaitType.Equals("RESOURCE_SEMAPHORE", StringComparison.OrdinalIgnoreCase))
                severity = stmt.PlanWarnings.FirstOrDefault(w => w.WarningType == "Memory Grant Wait")?.Severity
                    ?? severity;

            stmt.PlanWarnings.Add(new PlanWarning
            {
                WarningType = "Wait: " + wait.WaitType,
                Message = msg.ToString(),
                Severity = severity,
                MaxBenefitPercent = benefitPct,
                ActionableFix = null
            });
        }
    }

    private static string FormatWaitLatency(double ms)
    {
        // The unit comes from the value as it will print, so 999.6 ms reads in seconds and not "1,000 ms".
        static double Shown(double value, int decimals) => Math.Round(value, decimals, MidpointRounding.AwayFromZero);

        if (Shown(ms * 1000, 0) < 1000) return string.Create(CultureInfo.InvariantCulture, $"{ms * 1000:N0} \u00b5s");
        if (Shown(ms, 1) < 10) return string.Create(CultureInfo.InvariantCulture, $"{ms:N1} ms");
        if (Shown(ms, 0) < 1000) return string.Create(CultureInfo.InvariantCulture, $"{ms:N0} ms");
        return string.Create(CultureInfo.InvariantCulture, $"{ms / 1000:N2} s");
    }

    /// <summary>A wait the statement had before it could run: RESOURCE_SEMAPHORE and
    /// RESOURCE_SEMAPHORE_QUERY_COMPILE.</summary>
    private static bool IsStatementStartWait(string waitType) =>
        waitType.StartsWith("RESOURCE_SEMAPHORE", StringComparison.OrdinalIgnoreCase);

    /// <summary>The share of the time the user waited, wait and run together, that a wait before the
    /// run took (#11673).</summary>
    private static double WaitedBeforeStartPercent(long waitMs, long elapsedMs) =>
        (double)waitMs / (elapsedMs + waitMs) * 100;

    private static void ScoreStatementWarnings(PlanStatement stmt)
    {
        var elapsedMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        foreach (var warning in stmt.PlanWarnings)
        {
            switch (warning.WarningType)
            {
                case "Serial Plan": // Rule 3
                    // Benefit = (cpu * (DOP - 1) / DOP) / elapsed * 100, assuming DOP 4 when
                    // the plan doesn't say otherwise. No benefit for a trivial statement
                    // (StatementSubTreeCost < 1) — it wouldn't gain anything from parallelism.
                    if (elapsedMs > 0 && stmt.QueryTimeStats != null && stmt.StatementSubTreeCost >= 1.0)
                    {
                        var cpu = stmt.QueryTimeStats.CpuTimeMs;
                        var potentialDop = 4;
                        if (cpu > 0)
                        {
                            var benefit = ((double)cpu * (potentialDop - 1) / potentialDop) / elapsedMs * 100;
                            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
                        }
                    }
                    break;

                // #7899: keyed on the analyzer's wait warning. The parser's separate "Memory Grant" warning
                // (the engine's own grant note) says nothing about time waited, so it gets no benefit.
                case "Memory Grant Wait": // Rule 9
                    // The grant wait happens before the time QueryTimeStats/@ElapsedTime counts, so it is
                    // not part of elapsedMs. Score it against the statement's whole duration, wait plus
                    // elapsed. Wait over elapsed alone overstated it and clamped to 100 (#11673).
                    // A plan with no QueryTimeStats has no timings to compare against, so it stays unscored.
                    if (stmt.QueryTimeStats != null && stmt.MemoryGrant?.GrantWaitTimeMs > 0)
                    {
                        var benefit = WaitedBeforeStartPercent(stmt.MemoryGrant.GrantWaitTimeMs, elapsedMs);
                        warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
                    }
                    break;

                case "High Compile CPU": // Rule 19
                    if (elapsedMs > 0 && stmt.CompileCPUMs > 0)
                    {
                        var benefit = (double)stmt.CompileCPUMs / elapsedMs * 100;
                        warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
                    }
                    break;

                // Rules that cannot be quantified: leave MaxBenefitPercent as null
                // Rule 18 (Compile Memory Exceeded), Rule 20 (Local Variables),
                // Rule 27 (Optimize For Unknown)
            }
        }
    }

    private static void ScoreNodeTree(PlanNode node, PlanStatement stmt, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ScoreNodeWarnings(node, stmt);

        foreach (var child in node.Children)
            ScoreNodeTree(child, stmt, cancellationToken);
    }

    private static void ScoreNodeWarnings(PlanNode node, PlanStatement stmt)
    {
        var elapsedMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        foreach (var warning in node.Warnings)
        {
            // Already scored (e.g., by a different pass)
            if (warning.MaxBenefitPercent != null)
                continue;

            if (warning.WarningType == "UDF Execution") // Rule 4
            {
                ScoreUdfWarning(warning, node, elapsedMs);
            }
            else if (warning.WarningType == "Filter Operator") // Rule 1
            {
                ScoreFilterWarning(warning, node, stmt);
            }
            else if (warning.WarningType == "Nested Loops High Executions") // Rule 16
            {
                ScoreNestedLoopsWarning(warning, node, stmt);
            }
            else if (PlanAnalyzer.IsSpillWarning(warning)) // Rule 7
            {
                ScoreSpillWarning(warning, node, stmt);
            }
            else if (warning.WarningType is "Key Lookup" or "RID Lookup") // Rule 10
            {
                ScoreKeyLookupWarning(warning, node, stmt);
            }
            else if (OperatorTimeRules.Contains(warning.WarningType))
            {
                ScoreByOperatorTime(warning, node, stmt);
            }
            else if (warning.WarningType == "Row Estimate Mismatch") // Rule 5
            {
                ScoreEstimateMismatchWarning(warning, node, stmt);
            }
            // Rules with no benefit score: 6, 8, 13, 14, 15, 17, 22, 23, 24, 26, 28, 29, 30, 33, and 41 (estimates
            // only, nothing measures a cost).
        }
    }

    /// <summary>
    /// Rule 4: UDF Execution — benefit is UDF elapsed time / statement elapsed.
    /// </summary>
    private static void ScoreUdfWarning(PlanWarning warning, PlanNode node, long stmtElapsedMs)
    {
        if (stmtElapsedMs > 0 && node.UdfElapsedTimeMs > 0)
        {
            var benefit = (double)node.UdfElapsedTimeMs / stmtElapsedMs * 100;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Rule 1: Filter Operator — benefit is child subtree elapsed / statement elapsed.
    /// The filter discards rows late; eliminating it means the child subtree work was unnecessary.
    /// </summary>
    private static void ScoreFilterWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        if (node.HasActualStats && stmtMs > 0 && node.Children.Count > 0)
        {
            var childElapsed = node.Children.Max(c => c.ActualElapsedMs);
            var benefit = (double)childElapsed / stmtMs * 100;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
        else if (!node.HasActualStats && stmt.StatementSubTreeCost > 0 && node.Children.Count > 0
            && !node.Children.Any(c => c.CostCapped))
        {
            // Estimated plan fallback: child subtree cost / statement cost. A capped child's
            // subtree cost is the statement cost, not its own, so that figure is no benefit.
            var childCost = node.Children.Sum(c => c.EstimatedTotalSubtreeCost);
            var benefit = childCost / stmt.StatementSubTreeCost * 100;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Rule 16: Nested Loops High Executions — benefit is inner-side elapsed / statement elapsed.
    /// </summary>
    private static void ScoreNestedLoopsWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        if (node.Children.Count >= 2)
        {
            var innerChild = node.Children[1];

            if (innerChild.HasActualStats && stmtMs > 0 && innerChild.ActualElapsedMs > 0)
            {
                var benefit = (double)innerChild.ActualElapsedMs / stmtMs * 100;
                warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
            }
            /* The estimate stands in only when nothing on the inner side was measured. A Compute Scalar
               has no counters of its own, and the operators below it can measure 0 ms (#12797). */
            else if (PlanAnalyzer.FindFirstNodeWithStats(innerChild) == null
                && stmt.StatementSubTreeCost > 0 && !innerChild.CostCapped)
            {
                var benefit = innerChild.EstimatedTotalSubtreeCost / stmt.StatementSubTreeCost * 100;
                warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
            }
        }
    }

    /// <summary>
    /// Rule 7: Spill — benefit is the spilling operator's self-time / statement elapsed.
    /// Exchange spills use the parallelism operator time (unreliable but best we have).
    /// </summary>
    private static void ScoreSpillWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;
        if (stmtMs <= 0) return;

        long operatorMs;
        if (PlanAnalyzer.IsExchangeSpill(warning, node))
            operatorMs = GetParallelismOperatorElapsedMs(node);
        else
            operatorMs = PlanAnalyzer.GetOperatorOwnElapsedMs(node);

        if (operatorMs > 0)
        {
            var benefit = (double)operatorMs / stmtMs * 100;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Generic operator-time scoring for rules where the fix would eliminate or drastically reduce the operator's
    /// work (lookups, scan with predicate, non-SARGable predicate, eager index spool, scan cardinality misestimate).
    /// </summary>
    private static void ScoreByOperatorTime(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        if (node.HasActualStats && stmtMs > 0)
        {
            var operatorMs = PlanAnalyzer.GetOperatorOwnElapsedMs(node);
            if (operatorMs > 0)
            {
                var benefit = (double)operatorMs / stmtMs * 100;
                warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
            }
            else
            {
                // Operator self-time is 0 — negligible benefit
                warning.MaxBenefitPercent = 0;
            }
        }
        else if (!node.HasActualStats && stmt.StatementSubTreeCost > 0 && !node.OperatorCostUnknown)
        {
            // Estimated plan fallback: use operator cost percentage. An operator whose own cost
            // is unknown has no percentage to use, so no benefit is claimed.
            var benefit = (double)node.CostPercent;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Rule 10: Key Lookup / RID Lookup. Benefit includes the lookup operator's time, plus the parent Nested Loops when
    /// it only exists to drive the lookup.
    /// </summary>
    private static void ScoreKeyLookupWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        if (node.HasActualStats && stmtMs > 0)
        {
            var operatorMs = PlanAnalyzer.GetOperatorOwnElapsedMs(node);

            // The parent NL join is a pure lookup driver: 2 children, this node inner, the outer a childless seek/scan.
            var parent = node.Parent;
            if (parent != null
                && parent.PhysicalOp == "Nested Loops"
                && parent.Children.Count == 2
                && parent.Children[1] == node
                && parent.Children[0].Children.Count == 0)
            {
                operatorMs += PlanAnalyzer.GetOperatorOwnElapsedMs(parent);
            }

            if (operatorMs > 0)
            {
                var benefit = (double)operatorMs / stmtMs * 100;
                warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
            }
            else
            {
                warning.MaxBenefitPercent = 0;
            }
        }
        else if (!node.HasActualStats && stmt.StatementSubTreeCost > 0 && !node.OperatorCostUnknown)
        {
            var benefit = (double)node.CostPercent;
            // Same parent-NL logic for estimated plans
            var parent = node.Parent;
            if (parent != null
                && parent.PhysicalOp == "Nested Loops"
                && parent.Children.Count == 2
                && parent.Children[1] == node
                && parent.Children[0].Children.Count == 0)
            {
                // A parent whose own cost is unknown adds nothing real: claim no benefit.
                if (parent.OperatorCostUnknown) return;
                benefit += parent.CostPercent;
            }
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Rule 5: Row Estimate Mismatch. Benefit is the harmed operator's time: the spilling operator, else the join that
    /// chose badly, else the misestimated operator's own time (conservative).
    /// </summary>
    private static void ScoreEstimateMismatchWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;
        if (stmtMs <= 0 || !node.HasActualStats) return;

        // Walk up to find the harmed operator (same logic as AssessEstimateHarm)
        var harmedNode = FindHarmedOperator(node);
        if (harmedNode != null)
        {
            var operatorMs = PlanAnalyzer.GetOperatorOwnElapsedMs(harmedNode);
            if (operatorMs > 0)
            {
                var benefit = (double)operatorMs / stmtMs * 100;
                warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
                return;
            }
        }

        // Fallback: use the misestimated node's own time
        var ownMs = PlanAnalyzer.GetOperatorOwnElapsedMs(node);
        if (ownMs > 0)
        {
            var benefit = (double)ownMs / stmtMs * 100;
            warning.MaxBenefitPercent = Math.Round(Math.Min(100, benefit), 1);
        }
    }

    /// <summary>
    /// Walks up from a node with a bad row estimate to the operator it harmed (a spilling sort/hash, or a join that
    /// chose the wrong strategy). Null if no specific harm can be attributed.
    /// </summary>
    private static PlanNode? FindHarmedOperator(PlanNode node)
    {
        // The node itself has a spill — it harmed itself
        if (PlanAnalyzer.HasSpillWarning(node))
            return node;

        // Walk up through transparent operators
        var ancestor = node.Parent;
        while (ancestor != null)
        {
            if (ancestor.PhysicalOp == "Parallelism" ||
                ancestor.PhysicalOp == "Compute Scalar" ||
                ancestor.PhysicalOp == "Segment" ||
                ancestor.PhysicalOp == "Sequence Project" ||
                ancestor.PhysicalOp == "Top" ||
                ancestor.PhysicalOp == "Filter")
            {
                ancestor = ancestor.Parent;
                continue;
            }

            // Parent join — bad row count from below caused wrong join choice
            if (ancestor.LogicalOp.Contains("Join", StringComparison.OrdinalIgnoreCase))
            {
                if (ancestor.IsAdaptive)
                    return null; // Adaptive join self-corrects
                return ancestor;
            }

            // Parent Sort/Hash that spilled
            if (PlanAnalyzer.HasSpillWarning(ancestor))
                return ancestor;

            // Parent Sort/Hash with no spill — benign
            if (ancestor.PhysicalOp.Contains("Sort", StringComparison.OrdinalIgnoreCase) ||
                ancestor.PhysicalOp.Contains("Hash", StringComparison.OrdinalIgnoreCase))
                return null;

            break;
        }

        return null;
    }

    /// <summary>
    /// Calculates a Parallelism (exchange) operator's own elapsed time.
    /// Mirrors PlanAnalyzer.GetParallelismOperatorElapsedMs but accessible here.
    /// </summary>
    private static long GetParallelismOperatorElapsedMs(PlanNode node)
    {
        if (node.Children.Count == 0)
            return node.ActualElapsedMs;

        if (node.PerThreadStats.Count > 1)
            return PlanAnalyzer.GetOperatorOwnElapsedMs(node);

        var maxChildElapsed = node.Children.Max(c => c.ActualElapsedMs);
        return Math.Max(0, node.ActualElapsedMs - maxChildElapsed);
    }

    // ---------------------------------------------------------------
    //  Stage 2: Wait Stats Benefit
    // ---------------------------------------------------------------

    /// <summary>
    /// Calculates MaxBenefitPercent for each wait type in the statement's wait stats. Serial plans use the ratio of wait
    /// time to elapsed time, parallel plans allocate proportionally across relevant operators.
    /// </summary>
    private static void ScoreWaitStats(PlanStatement stmt)
    {
        var elapsedMs = stmt.QueryTimeStats!.ElapsedTimeMs;

        var isParallel = stmt.DegreeOfParallelism > 1 && stmt.RootNode != null;

        // Collect all operators with per-thread stats for parallel benefit calculation.
        // Collect operator profiles even for serial plans — the external-wait formula
        // uses sum-of-max-thread-cpu across operators and works for both.
        var operatorProfiles = new List<OperatorWaitProfile>();
        if (stmt.RootNode != null)
            CollectOperatorWaitProfiles(stmt.RootNode, isParallel, operatorProfiles);

        foreach (var wait in stmt.WaitStats)
        {
            if (wait.WaitTimeMs <= 0) continue;

            var category = ClassifyWaitType(wait.WaitType);
            double benefitPct;

            if (IsStatementStartWait(wait.WaitType))
            {
                /* A wait for a memory grant, or for memory to compile with, holds up the statement and no
                   operator, and elapsed leaves it out, as under the Memory Grant Wait warning. The grant's
                   own GrantWaitTime is used when the plan has it, so the two findings give one figure. An
                   elapsed time of 0 is a real one here (#7882). */
                var grantWaitMs = stmt.MemoryGrant?.GrantWaitTimeMs ?? 0;
                var waitMs = wait.WaitType.Equals("RESOURCE_SEMAPHORE", StringComparison.OrdinalIgnoreCase)
                    && grantWaitMs > 0 ? grantWaitMs : wait.WaitTimeMs;
                benefitPct = WaitedBeforeStartPercent(waitMs, elapsedMs);
            }
            else if (elapsedMs <= 0)
            {
                continue;
            }
            else if (IsExternalWait(wait.WaitType) && operatorProfiles.Count > 0)
            {
                // External / preemptive waits (MEMORY_ALLOCATION_*, PREEMPTIVE_*): the worker
                // is CPU-busy in kernel, so operator elapsed ≈ operator cpu and the wait
                // barely shows in the per-thread (elapsed - cpu) calculation. Joe's formula:
                //   benefit = (wait_ms / total_cpu_ms) * Σ max_thread_cpu_per_operator / elapsed
                benefitPct = CalculateExternalWaitBenefit(wait, operatorProfiles, stmt.QueryTimeStats!.CpuTimeMs, elapsedMs);
            }
            else if (category == "Parallelism" && isParallel)
            {
                // CXPACKET/CXCONSUMER/CXSYNC: benefit is the parallelism efficiency gap,
                // not the raw wait time. Threads waiting for other threads is a symptom
                // of imperfect parallelism, not directly addressable time.
                /* #7888: the gap is bounded by the wait's own share of elapsed time. Wait time is
                   summed across threads, so the share is a loose ceiling, but it keeps a few
                   milliseconds of CXCONSUMER on an I/O-bound plan from scoring as the whole gap. */
                var ownSharePct = (double)wait.WaitTimeMs / elapsedMs * 100;
                var cpu = stmt.QueryTimeStats!.CpuTimeMs;
                var dop = stmt.DegreeOfParallelism;
                if (cpu > 0 && dop > 1)
                {
                    var idealElapsed = (double)cpu / dop;
                    var gapPct = Math.Max(0, (elapsedMs - idealElapsed) / elapsedMs * 100);
                    benefitPct = Math.Min(gapPct, ownSharePct);
                }
                else
                {
                    benefitPct = ownSharePct;
                }
            }
            else if (!isParallel || operatorProfiles.Count == 0)
            {
                // Serial plan or no operator data: simple ratio
                benefitPct = (double)wait.WaitTimeMs / elapsedMs * 100;
            }
            else
            {
                // Parallel plan: proportional allocation across relevant operators
                benefitPct = CalculateParallelWaitBenefit(wait, category, operatorProfiles, elapsedMs);
            }

            stmt.WaitBenefits.Add(new WaitBenefit
            {
                WaitType = wait.WaitType,
                MaxBenefitPercent = Math.Round(Math.Min(100, Math.Max(0, benefitPct)), 1),
                Category = category
            });
        }
    }

    /* Which operators and threads a parallel plan's wait is split over (#12797). CX waits are scored
       from the parallelism gap and external waits from CPU, both above. For the rest:

       Threads: an operator that ran on worker threads counts those threads only, because thread 0 is
       the coordinator. An operator on thread 0 alone (a serial zone) counts only its own wait, own
       elapsed less own CPU, because its counters also cover the parallel branch below it.

       Operators, by category:
         I/O              read a table from disk (physical, read-ahead, LOB), or spilled for IO_COMPLETION
         WRITELOG         data modification operators
         CPU              used CPU
         Hash, Sort       the hash operators, the sorts
         Latch            spools and spills
         Lock and others  every operator
       An exchange never counts, because its wait is other operators' time. The one exception is an
       exchange that spilled, for the waits a spill causes (IO_COMPLETION and latches).

       When no operator of the category measured a wait, the split is over every operator that is not
       an exchange. A client wait (network) or a memory wait belongs to no operator, so it is the wait
       over elapsed, as is every wait when no operator measured one. The RESOURCE_SEMAPHORE waits are
       scored above: elapsed leaves them out, so they are the wait over elapsed plus the wait, in serial
       plans too. */

    /// <summary>
    /// Parallel wait benefit = (SUM relevant operator max waits) * (total wait for type) / (SUM relevant operator
    /// total waits), as a % of statement elapsed time.
    /// </summary>
    private static double CalculateParallelWaitBenefit(
        WaitStatInfo wait, string category,
        List<OperatorWaitProfile> profiles, long stmtElapsedMs)
    {
        // A client wait or a memory wait belongs to no operator. For the rest, when no operator of the
        // category measured a wait, the split is over every operator that is not an exchange (#12797).
        var relevant = new List<OperatorWaitProfile>();
        if (category is not ("Network" or "Memory"))
        {
            relevant.AddRange(profiles.Where(p => p.TotalWaitMs > 0 && IsOperatorRelevantForWait(p, wait.WaitType, category)));
            if (relevant.Count == 0)
                relevant.AddRange(profiles.Where(p => p.TotalWaitMs > 0 && !p.IsExchange));
        }

        // No operator measured a wait: simple ratio
        if (relevant.Count == 0)
            return (double)wait.WaitTimeMs / stmtElapsedMs * 100;

        // Joe's formula:
        // sum_max = SUM of each relevant operator's max per-thread wait time
        // sum_total = SUM of each relevant operator's total wait time across all threads
        // benefit_ms = sum_max * wait.WaitTimeMs / sum_total
        double sumMax = 0;
        double sumTotal = 0;
        foreach (var p in relevant)
        {
            sumMax += p.MaxThreadWaitMs;
            sumTotal += p.TotalWaitMs;
        }

        var benefitMs = sumMax * wait.WaitTimeMs / sumTotal;
        return benefitMs / stmtElapsedMs * 100;
    }

    /// <summary>
    /// Benefit for external/preemptive waits (MEMORY_ALLOCATION_*, PREEMPTIVE_*), where the worker is CPU-busy in kernel
    /// and elapsed is about cpu, so the per-thread (elapsed - cpu) math misses them. benefit_ms = (wait_ms / total_cpu_ms)
    /// * sum of max thread CPU across operators, as a % of statement elapsed.
    /// </summary>
    private static double CalculateExternalWaitBenefit(
        WaitStatInfo wait, List<OperatorWaitProfile> profiles,
        long stmtCpuMs, long stmtElapsedMs)
    {
        if (stmtCpuMs <= 0 || stmtElapsedMs <= 0)
            return (double)wait.WaitTimeMs / Math.Max(1, stmtElapsedMs) * 100;

        long sumMaxCpu = 0;
        foreach (var p in profiles)
            sumMaxCpu += p.MaxThreadCpuMs;

        if (sumMaxCpu <= 0)
            return (double)wait.WaitTimeMs / stmtElapsedMs * 100;

        var waitCpuShare = (double)wait.WaitTimeMs / stmtCpuMs;
        var benefitMs = waitCpuShare * sumMaxCpu;
        return benefitMs / stmtElapsedMs * 100;
    }

    /// <summary>
    /// External / preemptive waits, where the worker is CPU-busy in kernel rather than descheduled. Their wait time
    /// counts toward CPU time, so the (elapsed - cpu) per-thread wait math misses them.
    /// </summary>
    public static bool IsExternalWait(string waitType)
    {
        if (string.IsNullOrEmpty(waitType)) return false;
        var wt = waitType.ToUpperInvariant();
        return wt.Contains("MEMORY_ALLOCATION", StringComparison.Ordinal)
            || wt.StartsWith("PREEMPTIVE_", StringComparison.Ordinal);
    }

    /// <summary>
    /// Determines if an operator is relevant for a wait of the given type and category. The IO_COMPLETION waits
    /// come from spills as much as from reads (#12703), so an operator that spills counts for them. The other
    /// I/O waits need reads from disk. An exchange's wait is other operators' time, so it counts only when it
    /// spilled, for the waits a spill causes (#12797).
    /// </summary>
    private static bool IsOperatorRelevantForWait(OperatorWaitProfile profile, string waitType, string category)
    {
        var spillWait = category == "Latch"
            || waitType.Contains("IO_COMPLETION", StringComparison.OrdinalIgnoreCase);

        if (profile.IsExchange)
            return spillWait && profile.HasSpill;

        return category switch
        {
            "I/O" when waitType.StartsWith("WRITELOG", StringComparison.OrdinalIgnoreCase) => profile.IsDataModification,
            "I/O" => profile.HasDiskReads || (spillWait && profile.HasSpill),
            "CPU" => profile.HasCpuWork,
            "Hash" => profile.IsHashOperator,
            "Sort" => profile.IsSortOperator,
            "Latch" => profile.HasTempDbActivity,
            "Lock" => true,  // any operator can be blocked by locks
            "Network" => false,  // ASYNC_NETWORK_IO is client-side, not attributable to operators
            "Memory" => false,  // memory waits are statement-level
            _ => true,  // unknown category: include all operators
        };
    }

    /// <summary>
    /// Walks the operator tree and collects wait time profiles for each operator.
    /// Wait time per thread = max(0, elapsed - cpu) for that thread.
    /// </summary>
    private static void CollectOperatorWaitProfiles(PlanNode node, bool isParallel, List<OperatorWaitProfile> profiles)
    {
        if (node.HasActualStats && node.PerThreadStats.Count > 0)
        {
            long maxThreadWait = 0;
            long totalWait = 0;

            /* In a parallel plan thread 0 is the coordinator, so an operator that ran on workers counts
               the workers only. An operator on thread 0 alone (a serial zone) holds the parallel branch
               below it in its counters, so it counts its own elapsed less its own CPU (#12797). */
            var hasWorkers = node.PerThreadStats.Any(t => t.ThreadId > 0);
            if (isParallel && !hasWorkers)
            {
                totalWait = maxThreadWait = Math.Max(0,
                    PlanAnalyzer.GetOperatorOwnElapsedMs(node) - PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(node));
            }
            else
            {
                foreach (var ts in node.PerThreadStats)
                {
                    if (hasWorkers && ts.ThreadId == 0)
                        continue;

                    var threadWait = Math.Max(0, ts.ActualElapsedMs - ts.ActualCPUMs);
                    totalWait += threadWait;
                    if (threadWait > maxThreadWait)
                        maxThreadWait = threadWait;
                }
            }

            // Max per-thread SELF CPU (non-cumulative) — critical-path CPU contribution
            // from this operator. Used by the external-wait formula.
            var maxThreadCpu = PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(node);

            if (totalWait > 0 || maxThreadWait > 0 || maxThreadCpu > 0)
            {
                var isHash = node.PhysicalOp.StartsWith("Hash", StringComparison.OrdinalIgnoreCase)
                          || node.PhysicalOp == "Adaptive Join";
                var isSort = node.PhysicalOp.StartsWith("Sort", StringComparison.OrdinalIgnoreCase);
                var hasSpill = PlanAnalyzer.HasSpillWarning(node);
                profiles.Add(new OperatorWaitProfile
                {
                    Node = node,
                    MaxThreadWaitMs = maxThreadWait,
                    TotalWaitMs = totalWait,
                    MaxThreadCpuMs = maxThreadCpu,
                    // A cold scan reads ahead, and columnstore reads count as LOB. A sort or a hash
                    // reads no table: pages it counts are its spill's (#12797).
                    HasDiskReads = !isHash && !isSort
                        && (node.ActualPhysicalReads > 0 || node.ActualReadAheads > 0
                            || node.ActualLobPhysicalReads > 0 || node.ActualLobReadAheads > 0),
                    HasCpuWork = node.ActualCPUMs > 0,
                    IsExchange = node.PhysicalOp == "Parallelism",
                    IsDataModification = node.PhysicalOp.EndsWith(" Insert", StringComparison.OrdinalIgnoreCase)
                        || node.PhysicalOp.EndsWith(" Update", StringComparison.OrdinalIgnoreCase)
                        || node.PhysicalOp.EndsWith(" Delete", StringComparison.OrdinalIgnoreCase)
                        || node.PhysicalOp.EndsWith(" Merge", StringComparison.OrdinalIgnoreCase),
                    IsHashOperator = isHash,
                    IsSortOperator = isSort,
                    HasSpill = hasSpill,
                    HasTempDbActivity = hasSpill
                                     || node.PhysicalOp.Contains("Spool", StringComparison.OrdinalIgnoreCase)
                });
            }
        }

        foreach (var child in node.Children)
            CollectOperatorWaitProfiles(child, isParallel, profiles);
    }

    /// <summary>
    /// Classifies a wait type into a category for operator-to-wait mapping.
    /// </summary>
    internal static string ClassifyWaitType(string waitType)
    {
        var wt = waitType.ToUpperInvariant();
        return wt switch
        {
            _ when wt.StartsWith("PAGEIOLATCH", StringComparison.Ordinal) => "I/O",
            _ when wt.Contains("IO_COMPLETION", StringComparison.Ordinal) => "I/O",
            _ when wt.StartsWith("WRITELOG", StringComparison.Ordinal) => "I/O",
            _ when wt == "SOS_SCHEDULER_YIELD" => "CPU",
            _ when wt.StartsWith("CXPACKET", StringComparison.Ordinal) || wt.StartsWith("CXCONSUMER", StringComparison.Ordinal) => "Parallelism",
            _ when wt.StartsWith("CXSYNC", StringComparison.Ordinal) => "Parallelism",
            _ when wt.StartsWith("HT", StringComparison.Ordinal) => "Hash",
            _ when wt == "BPSORT" => "Sort",
            _ when wt == "BMPBUILD" => "Hash",
            _ when wt.StartsWith("PAGELATCH", StringComparison.Ordinal) => "Latch",
            _ when wt.StartsWith("LATCH_", StringComparison.Ordinal) => "Latch",
            _ when wt.StartsWith("LCK_", StringComparison.Ordinal) => "Lock",
            _ when wt == "ASYNC_NETWORK_IO" => "Network",
            _ when wt.Contains("MEMORY_ALLOCATION", StringComparison.Ordinal) => "Memory",
            _ when wt == "SOS_PHYS_PAGE_CACHE" => "Memory",
            _ when wt.StartsWith("RESOURCE_SEMAPHORE", StringComparison.Ordinal) => "Memory",
            _ => "Other"
        };
    }

    /// <summary>
    /// Per-operator wait time profile used for parallel benefit allocation.
    /// </summary>
    private sealed class OperatorWaitProfile
    {
        public PlanNode Node { get; init; } = null!;
        public long MaxThreadWaitMs { get; init; }
        public long TotalWaitMs { get; init; }
        /// <summary>Max CPU time among this operator's threads (critical-path CPU for external-wait formula).</summary>
        public long MaxThreadCpuMs { get; init; }
        public bool IsDataModification { get; init; }
        /// <summary>Read pages from disk, one at a time or ahead, in-row or LOB.</summary>
        public bool HasDiskReads { get; init; }
        public bool HasCpuWork { get; init; }
        public bool IsExchange { get; init; }
        public bool IsHashOperator { get; init; }
        public bool IsSortOperator { get; init; }
        public bool HasSpill { get; init; }
        public bool HasTempDbActivity { get; init; }
    }
}
