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
        "Spill",                // Rule 7
        // Key Lookup / RID Lookup (Rule 10) handled separately by ScoreKeyLookupWarning
        "Scan With Predicate",  // Rule 11
        "Non-SARGable Predicate", // Rule 12
        "Scan Cardinality Misestimate", // Rule 32
        "Bare Scan",            // Rule 34
    };

    /// <summary>
    /// #4512 follow-up: measured directly against a depth-999 tree shaped like this walk's own
    /// recursion (<see cref="ScoreNodeTree"/>), the same way <see cref="PlanAnalyzer.Analyze"/>
    /// was measured. It survives on a 1 MB caller thread (the plan viewer's WPF UI thread size)
    /// down to roughly 68 KB of stack, and on a 1.5 MB caller (the Darling service's
    /// analysis-pass thread size) with the same margin — well over 2x below either real caller
    /// size, so the analyze-then-score step needs no dedicated thread of its own. (No caller
    /// wires this in yet; the margin holds regardless of which thread eventually calls it,
    /// since it is measured against caller thread SIZE, not a specific call site.)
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
        if (ms >= 1000) return string.Create(CultureInfo.InvariantCulture, $"{ms / 1000:N2} s");
        if (ms >= 10) return string.Create(CultureInfo.InvariantCulture, $"{ms:N0} ms");
        if (ms >= 1) return string.Create(CultureInfo.InvariantCulture, $"{ms:N1} ms");
        return string.Create(CultureInfo.InvariantCulture, $"{ms * 1000:N0} \u00b5s");
    }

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
                        var waitMs = (double)stmt.MemoryGrant.GrantWaitTimeMs;
                        var benefit = waitMs / (elapsedMs + waitMs) * 100;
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
            else if (warning.SpillDetails != null) // Rule 7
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
            // Rules that stay null: Scalar UDF (Rule 6, informational reference),
            // Parallel Skew (Rule 8 — will be integrated per-operator later),
            // Data Type Mismatch (Rule 13),
            // Lazy Spool Ineffective (Rule 14), Join OR Clause (Rule 15),
            // Many-to-Many Merge Join (Rule 17),
            // Table Variable (Rule 22), Table-Valued Function (Rule 23),
            // Top Above Scan (Rule 24), Row Goal (Rule 26),
            // NOT IN with Nullable Column (Rule 28), Implicit Conversion (Rule 29),
            // Wide Index Suggestion (Rule 30), Estimated Plan CE Guess (Rule 33),
            // Nested Loops Inner Executions (Rule 41, estimates only, nothing measures a cost)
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
            else if (!innerChild.HasActualStats && stmt.StatementSubTreeCost > 0 && !innerChild.CostCapped)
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
        if (warning.SpillDetails?.SpillType == "Exchange")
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
    /// Generic operator-time scoring for rules where the fix would eliminate or
    /// drastically reduce the operator's work: Key Lookup, RID Lookup,
    /// Scan With Predicate, Non-SARGable Predicate, Eager Index Spool,
    /// Scan Cardinality Misestimate.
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
    /// Rule 10: Key Lookup / RID Lookup — benefit includes the lookup operator's time,
    /// plus the parent Nested Loops join when the NL only exists to drive the lookup
    /// (inner child is the lookup, outer child is a seek/scan with no subtree).
    /// </summary>
    private static void ScoreKeyLookupWarning(PlanWarning warning, PlanNode node, PlanStatement stmt)
    {
        var stmtMs = stmt.QueryTimeStats?.ElapsedTimeMs ?? 0;

        if (node.HasActualStats && stmtMs > 0)
        {
            var operatorMs = PlanAnalyzer.GetOperatorOwnElapsedMs(node);

            // Check if the parent NL join is purely a lookup driver:
            // - Parent is Nested Loops
            // - Has exactly 2 children
            // - This node (the lookup) is the inner child (index 1)
            // - The outer child (index 0) is a simple seek/scan with no children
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
    /// Rule 5: Row Estimate Mismatch — benefit is the harmed operator's time.
    /// If the mismatch caused a spill, benefit = spilling operator time.
    /// If it caused a bad join choice, benefit = join operator time.
    /// Otherwise, benefit is the misestimated operator's own time (conservative).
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
    /// Walks up from a node with a bad row estimate to find the operator that was
    /// harmed by it (spilling sort/hash, or join that chose the wrong strategy).
    /// Returns null if no specific harm can be attributed.
    /// </summary>
    private static PlanNode? FindHarmedOperator(PlanNode node)
    {
        // The node itself has a spill — it harmed itself
        if (node.Warnings.Any(w => w.SpillDetails != null))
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
            if (ancestor.Warnings.Any(w => w.SpillDetails != null))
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
    /// Calculates MaxBenefitPercent for each wait type in the statement's wait stats.
    /// Serial plans: simple ratio of wait time to elapsed time.
    /// Parallel plans: proportional allocation across relevant operators (Joe's formula).
    /// </summary>
    private static void ScoreWaitStats(PlanStatement stmt)
    {
        var elapsedMs = stmt.QueryTimeStats!.ElapsedTimeMs;
        if (elapsedMs <= 0) return;

        var isParallel = stmt.DegreeOfParallelism > 1 && stmt.RootNode != null;

        // Collect all operators with per-thread stats for parallel benefit calculation.
        // Collect operator profiles even for serial plans — the external-wait formula
        // uses sum-of-max-thread-cpu across operators and works for both.
        var operatorProfiles = new List<OperatorWaitProfile>();
        if (stmt.RootNode != null)
            CollectOperatorWaitProfiles(stmt.RootNode, operatorProfiles);

        foreach (var wait in stmt.WaitStats)
        {
            if (wait.WaitTimeMs <= 0) continue;

            var category = ClassifyWaitType(wait.WaitType);
            double benefitPct;

            if (IsExternalWait(wait.WaitType) && operatorProfiles.Count > 0)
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

    /// <summary>
    /// Parallel wait benefit using Joe's formula:
    /// benefit = (SUM relevant operator max waits) * (total_wait_for_type) / (SUM relevant operator total waits)
    /// Then convert to % of statement elapsed time.
    /// </summary>
    private static double CalculateParallelWaitBenefit(
        WaitStatInfo wait, string category,
        List<OperatorWaitProfile> profiles, long stmtElapsedMs)
    {
        // Filter to operators relevant for this wait category
        var relevant = new List<OperatorWaitProfile>();
        foreach (var p in profiles)
        {
            if (IsOperatorRelevantForCategory(p, category))
                relevant.Add(p);
        }

        // If no operators match, fall back to simple ratio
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

        if (sumTotal <= 0)
            return (double)wait.WaitTimeMs / stmtElapsedMs * 100;

        var benefitMs = sumMax * wait.WaitTimeMs / sumTotal;
        return benefitMs / stmtElapsedMs * 100;
    }

    /// <summary>
    /// Joe's formula for external/preemptive waits where the worker is CPU-busy in kernel
    /// (MEMORY_ALLOCATION_*, PREEMPTIVE_*). The standard (elapsed-cpu) per-thread
    /// wait accounting misses these because elapsed ≈ cpu for those threads. Use the
    /// wait's share of total CPU, scaled by the plan's critical-path CPU.
    ///   wait_cpu_share = wait_ms / total_cpu_ms
    ///   sum_max_cpu = Σ max_thread_cpu across operators
    ///   benefit_ms  = wait_cpu_share * sum_max_cpu
    /// Then convert to % of statement elapsed.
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
    /// External / preemptive waits where the worker is CPU-busy in kernel rather than
    /// descheduled. Their wait time counts toward the query's CPU time, so the usual
    /// (elapsed - cpu) per-thread wait math misses them entirely.
    /// </summary>
    public static bool IsExternalWait(string waitType)
    {
        if (string.IsNullOrEmpty(waitType)) return false;
        var wt = waitType.ToUpperInvariant();
        return wt.Contains("MEMORY_ALLOCATION", StringComparison.Ordinal)
            || wt.StartsWith("PREEMPTIVE_", StringComparison.Ordinal);
    }

    /// <summary>
    /// Determines if an operator is relevant for a given wait category.
    /// </summary>
    private static bool IsOperatorRelevantForCategory(OperatorWaitProfile profile, string category)
    {
        return category switch
        {
            "I/O" => profile.HasPhysicalReads,
            "CPU" => profile.HasCpuWork,
            "Parallelism" => profile.IsExchange,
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
    private static void CollectOperatorWaitProfiles(PlanNode node, List<OperatorWaitProfile> profiles)
    {
        if (node.HasActualStats && node.PerThreadStats.Count > 0)
        {
            long maxThreadWait = 0;
            long totalWait = 0;

            foreach (var ts in node.PerThreadStats)
            {
                var threadWait = Math.Max(0, ts.ActualElapsedMs - ts.ActualCPUMs);
                totalWait += threadWait;
                if (threadWait > maxThreadWait)
                    maxThreadWait = threadWait;
            }

            // Max per-thread SELF CPU (non-cumulative) — critical-path CPU contribution
            // from this operator. Used by the external-wait formula.
            var maxThreadCpu = PlanAnalyzer.GetOperatorMaxThreadOwnCpuMs(node);

            if (totalWait > 0 || maxThreadWait > 0 || maxThreadCpu > 0)
            {
                profiles.Add(new OperatorWaitProfile
                {
                    Node = node,
                    MaxThreadWaitMs = maxThreadWait,
                    TotalWaitMs = totalWait,
                    MaxThreadCpuMs = maxThreadCpu,
                    HasPhysicalReads = node.ActualPhysicalReads > 0,
                    HasCpuWork = node.ActualCPUMs > 0,
                    IsExchange = node.PhysicalOp == "Parallelism",
                    IsHashOperator = node.PhysicalOp.StartsWith("Hash", StringComparison.OrdinalIgnoreCase),
                    IsSortOperator = node.PhysicalOp.StartsWith("Sort", StringComparison.OrdinalIgnoreCase),
                    HasTempDbActivity = node.Warnings.Any(w => w.SpillDetails != null)
                                     || node.PhysicalOp.Contains("Spool", StringComparison.OrdinalIgnoreCase)
                });
            }
        }

        foreach (var child in node.Children)
            CollectOperatorWaitProfiles(child, profiles);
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
        public bool HasPhysicalReads { get; init; }
        public bool HasCpuWork { get; init; }
        public bool IsExchange { get; init; }
        public bool IsHashOperator { get; init; }
        public bool IsSortOperator { get; init; }
        public bool HasTempDbActivity { get; init; }
    }
}
