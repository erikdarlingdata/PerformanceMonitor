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
/// The corruption chain (#12203): <c>PG_CHECKSUM_FAILURES</c> → <c>PG_CORRUPTION_LOG_EVENTS</c>. A page that fails its checksum on a read also writes an <c>XX001</c> error to the server log,
/// so one damaged page fires both facts. <c>InferenceEngine.ClusterIntoIncidents</c> groups stories by graph edges only, so without the edge the notifier sent two pages for one event.
/// <para>The checksum count is the root: the counter needs no log format, while the log fact needs a SQLSTATE-bearing log. If the log fact roots first, the edge still unions the two stories, so the page count is one either way.
/// Either root pages on its own under the routing exemption in <c>FindingRouting</c>.</para>
/// <para>Same database only (#12210): each fact names one database (the one with the most failures or events), so the edge follows only when the two match. A fact with no database is server-scoped and links to either side,
/// the rule <c>InferenceEngine.CanUnionAcrossDatabase</c> applies. The checksum fact has none when the shared catalogs failed most, and the log fact has none when its top group is log lines with no database
/// (<c>pg_log_events.database_name</c> is null). Damage in database A and an error logged for database B stay two incidents.</para>
/// <para>No reverse edge (a log line alone does not say a checksum failed, because checksums may be off), and no edge to any other fact. The log lines are not claimed to be the very page the counter counted: XX002 feeds the log fact too.</para>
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
