/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Analysis;

/// <summary>
/// One node of a PostgreSQL <c>EXPLAIN (FORMAT JSON)</c> or <c>auto_explain</c> plan (#12275), separate from the SQL Server
/// showplan model: only the severity enum and finding shape are shared with <c>PlanAnalyzer</c>.
/// <para>PostgreSQL reports actual rows, time and rows removed per loop (average), so totals multiply by
/// <see cref="ActualLoops"/>. A field the plan did not carry is null, never 0.</para>
/// </summary>
internal sealed class PgPlanNode
{
    /// <summary>Pre-order position in the plan, 0 for the root. Stable for one plan, so a finding can name its node.</summary>
    public int Id { get; init; }

    public string NodeType { get; init; } = "";
    public string? ParentRelationship { get; init; }
    public string? JoinType { get; init; }
    public string? RelationName { get; init; }
    public string? SchemaName { get; init; }
    public string? IndexName { get; init; }
    public string? SubplanName { get; init; }

    /// <summary>The <c>Alias</c> a scan carries (#12275 part 2), shown in the plan tree beside the relation.</summary>
    public string? Alias { get; init; }

    /// <summary>The <c>CTE Name</c> of a CTE Scan (#12275 part 2).</summary>
    public string? CteName { get; init; }

    /// <summary>The <c>Strategy</c> of an Aggregate, Setop or similar node, for example Hashed or Sorted (#12275 part 2).</summary>
    public string? Strategy { get; init; }

    /// <summary>True when the node carries a <c>Filter</c> string. The text is not kept: it is redacted at collection and rules never read it.</summary>
    public bool HasFilter { get; init; }

    public double? TotalCost { get; init; }

    /// <summary>The planner's row estimate for ONE loop.</summary>
    public double? PlanRows { get; init; }

    /// <summary>Rows per loop. Null when the plan was not analyzed.</summary>
    public double? ActualRows { get; init; }

    /// <summary>How many times the node ran. 0 means it never ran. Null when the plan was not analyzed.</summary>
    public double? ActualLoops { get; init; }

    /// <summary>Milliseconds per loop, children included. Null when the plan was not analyzed with timing.</summary>
    public double? ActualTotalTimeMs { get; init; }

    public double? RowsRemovedByFilter { get; init; }
    public double? RowsRemovedByIndexRecheck { get; init; }
    public double? ExactHeapBlocks { get; init; }
    public double? LossyHeapBlocks { get; init; }

    public string? SortMethod { get; init; }
    public string? SortSpaceType { get; init; }
    public double? SortSpaceUsedKb { get; init; }

    /// <summary>The parallel workers' own sorts (#13473). The sort fields above are the leader's, and are null when it sorted nothing.</summary>
    public bool WorkerSortMeasured { get; init; }
    public int WorkerSortsOnDisk { get; init; }
    public double? WorkerSortDiskKb { get; init; }
    public string? WorkerSortMethod { get; init; }

    public double? HashBatches { get; init; }
    public double? OriginalHashBatches { get; init; }
    public double? PeakMemoryUsageKb { get; init; }

    public double? WorkersPlanned { get; init; }
    public double? WorkersLaunched { get; init; }

    public double? SharedHitBlocks { get; init; }
    public double? SharedReadBlocks { get; init; }
    public double? TempReadBlocks { get; init; }
    public double? TempWrittenBlocks { get; init; }

    public PgPlanNode? Parent { get; set; }
    public List<PgPlanNode> Children { get; } = [];

    /// <summary>True when the plan carries actual counters for this node (it was run, with <c>log_analyze</c> or <c>EXPLAIN ANALYZE</c>).</summary>
    public bool HasActuals => ActualRows is not null && ActualLoops is not null;

    /// <summary>Rows over every loop: per-loop rows times loops. Null without actuals.</summary>
    public double? TotalActualRows => HasActuals ? ActualRows!.Value * ActualLoops!.Value : null;

    /// <summary>Rows the filter removed over every loop. Null when the field is absent.</summary>
    public double? TotalRowsRemovedByFilter => RowsRemovedByFilter is { } removed && ActualLoops is { } loops ? removed * loops : null;

    /// <summary>Milliseconds over every loop, children included. Null without timing.</summary>
    public double? TotalTimeMs => ActualTotalTimeMs is { } t && ActualLoops is { } loops ? t * loops : null;

    /// <summary>
    /// Milliseconds spent in this node alone: its total over every loop minus its children's totals, never below 0 (parallel workers and
    /// rounding can dip it under). Null when the node or any child has no timing, because a partial subtraction would blame this node for
    /// the missing child's time.
    /// </summary>
    public double? ExclusiveTimeMs
    {
        get
        {
            if (TotalTimeMs is not { } total)
                return null;
            var children = 0.0;
            foreach (var child in Children)
            {
                if (child.TotalTimeMs is not { } childTotal)
                    return null;
                children += childTotal;
            }

            return Math.Max(0, total - children);
        }
    }

    /// <summary>This node and everything beneath it, pre-order.</summary>
    public IEnumerable<PgPlanNode> Descendants()
    {
        var stack = new Stack<PgPlanNode>();
        stack.Push(this);
        while (stack.Count > 0)
        {
            var node = stack.Pop();
            yield return node;
            for (var i = node.Children.Count - 1; i >= 0; i--)
                stack.Push(node.Children[i]);
        }
    }
}

/// <summary>The <c>JIT</c> block of a plan. Every field is null when the plan did not carry it; the timings need <c>log_timing</c>.</summary>
internal sealed record PgPlanJit(double? Functions, double? TotalTimeMs);

/// <summary>One parsed plan: the node tree and the plan-level counters. <c>auto_explain</c> JSON carries no <c>Execution Time</c> or <c>Planning Time</c>, so those are null for a captured plan.</summary>
internal sealed class PgPlan
{
    public required PgPlanNode Root { get; init; }
    public PgPlanJit? Jit { get; init; }
    public double? PlanningTimeMs { get; init; }
    public double? ExecutionTimeMs { get; init; }
    public int NodeCount { get; init; }
}
