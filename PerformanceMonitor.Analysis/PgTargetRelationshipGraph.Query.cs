/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The query chain: <c>PG_BAD_ACTOR_*</c> is the leaf wherever a statement is the answer, so no edge leaves it.
/// <para><c>PG_TEMP_SPILL → CONFIG_PG_WORK_MEM</c> fires when the collector stamped this spill onto the knob. The spill has
/// no edge into a bad actor: its statements come through the drill-down (<c>pg_temp_spill_statements</c>).</para>
/// <para><c>PG_TEMP_SPILL → CONFIG_PG_MEMORY_OVERCOMMIT</c> (#3809) sits here because one source node's edges live in one
/// place. Traversal takes the higher-severity destination and skips a consumed leaf, so a host whose
/// <c>PG_HOST_MEMORY_PRESSURE</c> outranks the spill keeps that story. A stock target has no sum fact, so the edge is inert.</para>
/// <para>Edges INTO a bad actor name <see cref="PgTargetFactKeys.BadActorFamily"/>, since
/// <see cref="RelationshipGraph.AddEdge"/> takes an exact key and the family's keys are per <c>queryid</c>. The root graph's
/// <c>GetActiveEdges</c> override resolves the alias to the highest-severity bad actor present, or drops the edge.</para>
/// <para><c>ANOMALY_PG_BAD_ACTOR_SHARE → PG_BAD_ACTOR</c> opens only when the alias resolves to the statement the anomaly
/// names (<see cref="PgTargetScorer.OwnNormalAnomalyNames"/>, as the card's lift uses). When the lifted card outranks the
/// anomaly, <c>InferenceEngine.ClusterIntoIncidents</c> unions the two stories. The static <c>AnomalyToFamilies</c> entry
/// cannot fold on an alias (an exact-key lookup), so this edge is the mechanism.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private partial void BuildQueryEdges()
    {
        /* Lane 6: the spill leads to the knob when the knob fired on the spill's own evidence. The predicate reads
           the knob's verdict, never a size of its own; the bar is PgTargetScorer.Temp.cs's with its lineage. */
        AddEdge(PgTargetFactKeys.TempSpill, PgTargetFactKeys.ConfigWorkMem, TempCategory,
            "work_mem is the per-sort budget these temp files exceeded: the knob fired on this spill's evidence (D5)",
            facts => facts.TryGetValue(PgTargetFactKeys.ConfigWorkMem, out var knob) && knob.Severity > 0);

        /* Lane 32's co-fire, as a story (#3809): the spill leads to the composition check when the configured worst
           case exceeds this host. Base-gated on the sum's own verdict — the arithmetic is the scorer's, with its
           lineage — and inert wherever the sum fact is absent (a stock target has no host-memory source). */
        AddEdge(PgTargetFactKeys.TempSpill, PgTargetFactKeys.ConfigMemoryOvercommit, TempCategory,
            "The configured memory worst case exceeds this host, and these spills say the per-backend work_mem term is being spent, not merely budgeted (D5)",
            facts => facts.TryGetValue(PgTargetFactKeys.ConfigMemoryOvercommit, out var sum) && sum.BaseSeverity > 0);

        /* Lane 34: the own-normal deviation leads to the statement it names — see the class summary. Predicate reads
           the anomaly's verdict (BaseSeverity > 0, the shared deviation ramp's) and the alias resolution, never a bar. */
        AddEdge(PgTargetFactKeys.AnomalyBadActorShare, PgTargetFactKeys.BadActorFamily, QueriesCategory,
            "PG_BAD_ACTOR fired for the statement the anomaly names: its share of the window is beyond its own hour-of-week normal",
            facts =>
            {
                var resolved = ResolveBadActor(facts);
                return resolved is not null && PgTargetScorer.OwnNormalAnomalyNames(facts, resolved);
            });

        /* No edges OUT of a bad actor — see the class summary; the family's anomaly is an edge INTO it. */
    }

    /// <summary>The edge category of the queries chain — the anomaly into its statement.</summary>
    private const string QueriesCategory = "queries";

    /// <summary>The edge category of the temp chain (the audit label; a story's category is its root fact's
    /// source, so a spill-rooted finding files under <c>pg_temp</c> regardless).</summary>
    private const string TempCategory = "temp_spill";
}
