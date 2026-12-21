/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The bloat chain (#3691): <c>PG_BLOAT_TREND</c> ↔ <c>PG_AUTOVACUUM_BACKLOG</c> on the SAME table (bloat is the damage whose cause is the backlog),
/// and <c>PG_INDEX_BLOAT_TREND</c> → <c>PG_BLOAT_TREND</c> when the index's parent table is one the table trend names.
/// Predicates read the destination fact's verdict and the two facts' object names, never a bar of their own.
/// <para>The predicate intersects the backlog fact's table (<see cref="Fact.ObjectName"/>) with the set the bloat fact names (its worst table plus <see cref="Fact.Ranked"/>,
/// through <see cref="PgTargetScorer.BloatNamedObjects"/>), because an edge on co-presence alone would join two stories about different tables.
/// When the backlog fact carries no name the edge falls back to co-presence, the weaker claim. <see cref="PgTargetScorer.BloatAndBacklogShareATable"/> is the one definition the edge and the amplifier share.</para>
/// <para>Both directions exist because the inference engine roots at the highest amplified severity and either fact can lead (see <c>PgTargetRelationshipGraph.Vacuum.cs</c>).
/// One direction would leave the other fact rooting a second story about the same table. The backlog → trend edge is declared here because it exists only when the trend does.</para>
/// <para>No edge into <c>PG_XMIN_HOLD</c> (the hold reaches bloat through the backlog, so a direct edge would tell the story twice) and no buffer-cache leaf
/// (the buffer fact grades a server-wide miss share and cannot be attributed to one table). No config co-fire: no server knob makes a table bloat.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string BloatCategory = "bloat_growth";

    private partial void BuildBloatEdges()
    {
        /* filled by lane 13 of #3691. */

        /* trend ↔ backlog, same table: the damage and its cause, either one leading. */
        AddEdge(PgTargetFactKeys.BloatTrend, PgTargetFactKeys.AutovacuumBacklog, BloatCategory,
            "PG_AUTOVACUUM_BACKLOG fired on a table this trend names: the dead tuples autovacuum is not clearing are where the growth is coming from",
            facts => BloatTrendAndBacklogCoFire(facts));
        AddEdge(PgTargetFactKeys.AutovacuumBacklog, PgTargetFactKeys.BloatTrend, BloatCategory,
            "PG_BLOAT_TREND fired on this table, the backlog's damage: the bloat estimate has grown past the measured line across the lookback",
            facts => BloatTrendAndBacklogCoFire(facts));

        /* index trend → table trend, same parent table: the heap and its index churning together. */
        AddEdge(PgTargetFactKeys.IndexBloatTrend, PgTargetFactKeys.BloatTrend, BloatCategory,
            "PG_BLOAT_TREND fired on this index's table: heap and index are growing together, which is churn on the table, not an index-only shape",
            facts => Fired(facts, PgTargetFactKeys.BloatTrend)
                && facts.TryGetValue(PgTargetFactKeys.IndexBloatTrend, out var index)
                && facts.TryGetValue(PgTargetFactKeys.BloatTrend, out var table)
                && PgTargetScorer.BloatNamedObjects(index, parentTables: true).Overlaps(PgTargetScorer.BloatNamedObjects(table)));
    }

    /// <summary>Both fired, and they share a table (or the backlog carries no name to test — see the class summary).</summary>
    private static bool BloatTrendAndBacklogCoFire(IReadOnlyDictionary<string, Fact> facts) =>
        Fired(facts, PgTargetFactKeys.BloatTrend)
        && Fired(facts, PgTargetFactKeys.AutovacuumBacklog)
        && PgTargetScorer.BloatAndBacklogShareATable(facts[PgTargetFactKeys.BloatTrend], facts[PgTargetFactKeys.AutovacuumBacklog]);
}
