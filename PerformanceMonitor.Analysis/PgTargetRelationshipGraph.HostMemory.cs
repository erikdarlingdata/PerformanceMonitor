/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The host-memory chain: <c>PG_HOST_MEMORY_PRESSURE</c> → <c>CONFIG_PG_MEMORY_OVERCOMMIT</c> and
/// <c>CONFIG_PG_SHARED_BUFFERS</c> → <c>CONFIG_PG_MEMORY_OVERCOMMIT</c>. Named <c>HostMemory</c> because
/// <c>PgTargetRelationshipGraph.Memory.cs</c> holds the buffer chain. <c>PG_TEMP_SPILL</c> → overcommit lives in
/// <c>PgTargetRelationshipGraph.Query.cs</c>, where the spill's other edges are.
/// Predicates read the destination's <see cref="Fact.BaseSeverity"/>, never <see cref="Fact.Severity"/>.
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    /* filled by lane 32 of #3691 — the marker stays, as v1's did. */
    private partial void BuildHostMemoryEdges()
    {
        /* The measured shortage leads to the arithmetic that predicted it. The predicate reads the sum's verdict
           (BaseSeverity > 0: the configured worst case exceeds this host), never a ratio of its own; the bar is
           PgTargetScorer.Memory.cs's with its lineage. When the sum fits the box, the pressure roots alone and its
           advice says the memory is going to something the configuration did not budget. */
        AddEdge(PgTargetFactKeys.HostMemoryPressure, PgTargetFactKeys.ConfigMemoryOvercommit, HostMemoryCategory,
            "The configured memory worst case exceeds this host: the arithmetic predicted the shortage the OS is reporting",
            facts => facts.TryGetValue(PgTargetFactKeys.ConfigMemoryOvercommit, out var sum) && sum.BaseSeverity > 0);

        /* Lane 2's knob is one term of the sum. Both are 0.4 advisories on a quiet server; joined, the knob's card carries
           the composition as its leaf rather than two sizing cards standing beside each other. */
        AddEdge(PgTargetFactKeys.ConfigSharedBuffers, PgTargetFactKeys.ConfigMemoryOvercommit, HostMemoryCategory,
            "shared_buffers is one term of a configured worst case that exceeds this host's memory",
            facts => facts.TryGetValue(PgTargetFactKeys.ConfigMemoryOvercommit, out var sum) && sum.BaseSeverity > 0);
    }

    /// <summary>The edge category of the host-memory chain (the audit label; a story's category is its root fact's
    /// source, so a pressure-rooted finding files under <c>pg_memory</c> regardless).</summary>
    private const string HostMemoryCategory = "host_memory";
}
