/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The PostgreSQL-target relationship graph (#3542): causal chains the inference engine walks from a PostgreSQL root
/// fact, declared against <see cref="PgTargetFactKeys"/> through <see cref="RelationshipGraph.AddEdge"/>. It derives
/// EMPTY because a PostgreSQL fact never carries a SQL Server key, so a SQL Server edge could never fire.
/// One partial file per chain. Posture facts have no chain by design: a posture card stands alone.
///
/// <para>An edge's PREDICATE reads the fact set, never a bar of its own. Thresholds live in
/// <see cref="PgTargetScorer"/>.</para>
///
/// <para>The bad-actor alias: <c>InferenceEngine.Traverse</c> looks the destination up by exact key, but the queries
/// family's keys are dynamic (<see cref="PgTargetFactKeys.BadActorKey"/>, one per <c>queryid</c>). Edges INTO a bad actor
/// name <see cref="PgTargetFactKeys.BadActorFamily"/>, and <see cref="GetActiveEdges"/> rewrites that destination per
/// call to the highest-severity <c>PG_BAD_ACTOR_*</c> fact (ties by ordinal key). With none, the edge is dropped. The
/// rewrite returns a COPY because the graph is a process-wide singleton, and a mutated destination would leak one
/// pass's statement into the next.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph : RelationshipGraph
{
    public PgTargetRelationshipGraph()
        : base(buildSqlServerEdges: false)
    {
        BuildSaturationEdges();
        BuildVacuumEdges();
        BuildWriteEdges();
        BuildMemoryEdges();
        BuildQueryEdges();
        /* v2 (#3691): the three new chains, each an empty stub until its lane lands (11 / 12 / 13). */
        BuildIoEdges();
        BuildReplicationEdges();
        BuildBloatEdges();
        /* wave 3 (#3691, between waves): the blocking chain, an empty stub until lane 17. */
        BuildBlockingEdges();
        /* v3 (#3691 plumbing): the plan, kernel and host-memory chains, each an empty stub until its lane lands
           (27 / 28 / 32). The memory family's partial is HostMemory.cs — Memory.cs is lane 2's v1 buffer chain. */
        BuildPlanEdges();
        BuildKernelEdges();
        BuildHostMemoryEdges();
        /* lane 38 (#3691): the object-growth chain (PgTargetRelationshipGraph.Growth.cs) — growth → the bloat trend on the
           same database, and the growth-rate anomaly → the trend fact. */
        BuildGrowthEdges();
        /* #12203: checksum failures → corruption log events, so one damaged page is one incident and one page. */
        BuildCorruptionEdges();
    }

    private partial void BuildSaturationEdges();
    private partial void BuildVacuumEdges();
    private partial void BuildWriteEdges();
    private partial void BuildMemoryEdges();
    private partial void BuildQueryEdges();
    private partial void BuildIoEdges();
    private partial void BuildReplicationEdges();
    private partial void BuildBloatEdges();
    private partial void BuildBlockingEdges();
    private partial void BuildPlanEdges();
    private partial void BuildKernelEdges();
    private partial void BuildHostMemoryEdges();
    private partial void BuildGrowthEdges();
    private partial void BuildCorruptionEdges();

    /// <summary>
    /// The shared active-edge read with the bad-actor alias resolved (see the class summary). Non-alias edges pass through
    /// as the same <see cref="Edge"/> instances. An alias edge becomes a copy pointing at <see cref="ResolveBadActor"/>'s
    /// answer, or is omitted when there is none.
    /// </summary>
    public override List<Edge> GetActiveEdges(string sourceKey, IReadOnlyDictionary<string, Fact> factsByKey)
    {
        var active = base.GetActiveEdges(sourceKey, factsByKey);
        if (active.Count == 0 || !active.Any(e => IsBadActorAlias(e.Destination)))
            return active;

        var resolved = ResolveBadActor(factsByKey);
        var result = new List<Edge>(active.Count);
        foreach (var edge in active)
        {
            if (!IsBadActorAlias(edge.Destination))
            {
                result.Add(edge);
                continue;
            }

            if (resolved is null)
                continue;

            result.Add(new Edge
            {
                Source = edge.Source,
                Destination = resolved,
                Category = edge.Category,
                PredicateDescription = edge.PredicateDescription,
                Predicate = edge.Predicate,
            });
        }

        return result;
    }

    /// <summary>Whether <paramref name="destination"/> is the alias, exactly — ordinal, because the alias is
    /// declared upper-case and edges are written against the constant.</summary>
    public static bool IsBadActorAlias(string? destination) =>
        string.Equals(destination, PgTargetFactKeys.BadActorFamily, StringComparison.Ordinal);

    /// <summary>
    /// The key of the highest-severity <c>PG_BAD_ACTOR_*</c> fact, or null when the pass emitted none. Severity, not base
    /// severity, because the traversal orders candidates by <see cref="Fact.Severity"/>. Ties break on the ordinal key.
    /// </summary>
    public static string? ResolveBadActor(IReadOnlyDictionary<string, Fact> factsByKey)
    {
        string? bestKey = null;
        Fact? best = null;
        foreach (var (key, fact) in factsByKey)
        {
            if (!key.StartsWith(PgTargetFactKeys.BadActorKeyPrefix, StringComparison.Ordinal))
                continue;

            if (best is null
                || fact.Severity > best.Severity
                || (fact.Severity == best.Severity && string.CompareOrdinal(key, bestKey) < 0))
            {
                best = fact;
                bestKey = key;
            }
        }

        return bestKey;
    }
}
