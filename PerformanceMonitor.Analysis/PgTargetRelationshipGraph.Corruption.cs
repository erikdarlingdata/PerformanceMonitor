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
/// The corruption chain (#12203): <c>PG_CHECKSUM_FAILURES</c> to <c>PG_CORRUPTION_LOG_EVENTS</c>. A bad page also writes
/// <c>XX001</c>, and <c>InferenceEngine.ClusterIntoIncidents</c> groups only by edges, so the edge makes one page of one event.
/// The checksum count is the root (no log format needed). Either root pages alone under <c>FindingRouting</c>'s exemption.
/// <para>Same database only (#12210). A fact with no database (shared catalogs failed most, or log lines with none) links to
/// either side, per <c>InferenceEngine.CanUnionAcrossDatabase</c>.</para>
/// <para>No reverse edge (checksums may be off) and no other edges. Log lines are not claimed to be the counted page (XX002).</para>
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
