/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The corruption chain (#12203): <c>PG_CHECKSUM_FAILURES</c> → <c>PG_CORRUPTION_LOG_EVENTS</c>. A page that fails its checksum on a
/// read also writes an <c>XX001</c> (data_corrupted) error to the server log, so one damaged page fires both facts. With no edge
/// between them <c>InferenceEngine.ClusterIntoIncidents</c> (which groups stories by graph edges only) made two incidents and the
/// notifier sent two pages for one event. With the edge, the two facts are one incident and one page.
///
/// <para><b>Direction.</b> The checksum count is the root and the log lines are the corroboration: the counter is the server's own
/// tally of failed pages and needs no log format, while the log fact needs a SQLSTATE-bearing log and only names the relation
/// and block. Both score the same CRITICAL band, so the order they are rooted in is the order the collector emits them (checksum
/// first), and a walk from the checksum fact takes the log fact as the second step of its path. If the log fact roots first (its
/// own story), the edge still unions the two stories into one incident, so the page count is one either way. Either root
/// pages on its own under the routing exemption in <c>FindingRouting</c>.</para>
///
/// <para><b>Same database only (review of #12210).</b> Each fact names one database, the one with the most failures or events, so
/// the edge follows only when the two name the same one. The rule is the one <c>InferenceEngine.CanUnionAcrossDatabase</c> applies
/// between stories: a fact with no database is server-scoped and links to either side. The checksum fact has none when the shared
/// catalogs failed the most, and the log fact has none when its top group is log lines the collector could not attach to a
/// database (<c>pg_log_events.database_name</c> is null there). Damage in database A and an error logged for database B stay two
/// stories, because the walk never joins them and <c>CanUnionAcrossDatabase</c> then keeps the two incidents apart, so two pages.</para>
///
/// <para><b>What it does not do.</b> No reverse edge (a log line alone does not say a checksum failed: checksums may be off).
/// No edge to any other fact. It does not claim the log lines are the very page the counter counted: an index-corruption
/// error (XX002) feeds the log fact too.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string CorruptionCategory = "corruption";

    private partial void BuildCorruptionEdges()
    {
        AddEdge(PgTargetFactKeys.ChecksumFailures, PgTargetFactKeys.CorruptionLogEvents, CorruptionCategory,
            "PG_CORRUPTION_LOG_EVENTS fired: the server also logged corruption errors in the window, naming no other database than the failed checksums",
            facts => Fired(facts, PgTargetFactKeys.ChecksumFailures) && Fired(facts, PgTargetFactKeys.CorruptionLogEvents)
                && NameSameDatabaseOrOneIsServerScoped(facts[PgTargetFactKeys.ChecksumFailures], facts[PgTargetFactKeys.CorruptionLogEvents]));
    }

    /// <summary>The database rule of <c>InferenceEngine.CanUnionAcrossDatabase</c> on two facts: a missing name on either side links,
    /// two names link only when equal (ignoring case).</summary>
    private static bool NameSameDatabaseOrOneIsServerScoped(Fact a, Fact b) =>
        string.IsNullOrEmpty(a.DatabaseName) || string.IsNullOrEmpty(b.DatabaseName)
        || string.Equals(a.DatabaseName, b.DatabaseName, StringComparison.OrdinalIgnoreCase);
}
