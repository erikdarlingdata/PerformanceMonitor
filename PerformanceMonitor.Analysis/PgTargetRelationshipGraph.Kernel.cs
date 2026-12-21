/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The kernel chain: <c>PG_CPU_DECOMPOSITION</c> → <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> (through
/// <see cref="PgTargetFactKeys.BadActorFamily"/>) when compute-bound, or the <c>PG_WAIT_*</c> fact that is itself a
/// finding when wait-bound. Predicates read the destination's <see cref="Fact.BaseSeverity"/>.
/// The source is the decomposition and not <c>PG_CPU_BURN_CORES</c>: that proxy has base 0, and a base-0 fact is
/// outside <c>InferenceEngine</c>'s lookup, so an edge from it would never fire.
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string KernelCategory = "cpu_burn";

    /* filled by lane 28 */
    private partial void BuildKernelEdges()
    {
        /* Compute-bound → the statement. Requires a fired bad actor in the pass (the alias resolution drops the
           edge when none is emitted, never throws) and the decomposition's burn share at or past the dominant line.
           No edge to PG_CPU_BURN_CORES: base 0, unreachable (class summary). */
        AddEdge(PgTargetFactKeys.CpuDecomposition, PgTargetFactKeys.BadActorFamily, KernelCategory,
            "Compute-bound, the CPU this window is burning is attributable: a top statement crossed its own threshold in the same pass",
            facts => PgTargetScorer.IsDominant(facts, PgTargetScorer.KernelBurnShareKey) && AnyBadActorFired(facts));

        /* Wait-bound → the fired wait. Standouts first, then the rollups: InferenceEngine orders a node's active
           edges by the destination's severity, so the walk lands on the wait with the strongest verdict, and a
           rollup whose standout fired scores 0 (PgTargetScorer.Waits.cs) and is never chosen over it. */
        foreach (var (type, waitEvent) in new (string, string?)[]
                 {
                     ("Lock", "relation"), ("LWLock", "WALWrite"), ("IO", "DataFileRead"), ("IO", "WALSync"),
                     ("Lock", null), ("LWLock", null), ("IO", null), ("IPC", null),
                 })
        {
            var waitKey = PgTargetFactKeys.WaitKey(type, waitEvent);
            AddEdge(PgTargetFactKeys.CpuDecomposition, waitKey, KernelCategory,
                $"Wait-bound: backend time this window was parked, and {(waitEvent is null ? type : type + ":" + waitEvent)} is itself a finding",
                facts => PgTargetScorer.IsDominant(facts, PgTargetScorer.KernelWaitShareKey)
                    && facts.TryGetValue(waitKey, out var wait) && wait.BaseSeverity > 0);
        }
    }

    /// <summary>Whether any <c>PG_BAD_ACTOR_*</c> fact in the lookup is a finding — the alias then resolves to the
    /// strongest of them.</summary>
    private static bool AnyBadActorFired(System.Collections.Generic.IReadOnlyDictionary<string, Fact> facts)
    {
        foreach (var (key, fact) in facts)
        {
            if (key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal) && fact.BaseSeverity > 0)
                return true;
        }
        return false;
    }
}
