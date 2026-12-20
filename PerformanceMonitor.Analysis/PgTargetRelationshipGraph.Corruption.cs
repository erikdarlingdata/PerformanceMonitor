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
/// <para><b>What it does not do.</b> No reverse edge (a log line alone does not say a checksum failed: checksums may be off).
/// No edge to any other fact.</para>
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string CorruptionCategory = "corruption";

    private partial void BuildCorruptionEdges()
    {
        AddEdge(PgTargetFactKeys.ChecksumFailures, PgTargetFactKeys.CorruptionLogEvents, CorruptionCategory,
            "PG_CORRUPTION_LOG_EVENTS fired: the server also logged damaged page errors in the window, the same damaged page the checksum counter counted",
            facts => Fired(facts, PgTargetFactKeys.ChecksumFailures) && Fired(facts, PgTargetFactKeys.CorruptionLogEvents));
    }
}
