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
/// The object-growth chain: <c>PG_DATABASE_GROWTH</c> → <c>PG_BLOAT_TREND</c> on the SAME database (bloat and data
/// growth need different remedies), and <c>ANOMALY_PG_DATABASE_GROWTH</c> → <c>PG_DATABASE_GROWTH</c>.
/// Predicates read the destination fact's verdict and the two facts' database names.
/// <see cref="PgTargetScorer.GrowthAndBloatShareADatabase"/> is the one definition the edge and the amplifier share.
/// With no database name on the bloat fact the edge falls back to co-presence. One direction only (growth → bloat),
/// and no edge into the write, sessions or CPU families.
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string GrowthCategory = "object_growth";

    private partial void BuildGrowthEdges()
    {
        /* filled by lane 38 of #3691. */

        /* growth → bloat trend, same database: is the growth dead space? */
        AddEdge(PgTargetFactKeys.DatabaseGrowth, PgTargetFactKeys.BloatTrend, GrowthCategory,
            "PG_BLOAT_TREND fired on a table in a database this trend names: part of the growth is dead space autovacuum has not reclaimed, so the bloat card's levers come before any storage decision",
            facts => Fired(facts, PgTargetFactKeys.DatabaseGrowth)
                && Fired(facts, PgTargetFactKeys.BloatTrend)
                && PgTargetScorer.GrowthAndBloatShareADatabase(facts[PgTargetFactKeys.DatabaseGrowth], facts[PgTargetFactKeys.BloatTrend]));

        /* the deviation → the trend that names the database. */
        AddEdge(PgTargetFactKeys.AnomalyDatabaseGrowth, PgTargetFactKeys.DatabaseGrowth, GrowthCategory,
            "PG_DATABASE_GROWTH fired: the unusual growth rate this window sits on a fortnight's trend that names the database",
            facts => Fired(facts, PgTargetFactKeys.DatabaseGrowth));
    }
}
