/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Alerting;

/// <summary>
/// A forced plan whose <c>force_failure_count</c> rose between the two latest collections (#2157). The delta, not the level: the
/// count is cumulative and travels with a restored database. A rise means the query silently uses the optimizer's plan, a drop
/// (unforce and re-force) silently re-arms. <see cref="ObservedAtUtc"/> fires once per observation, not per cooldown (#3579).
/// </summary>
public sealed class ForcePlanFailureInfo
{
    /// <summary>The user database the forced plan lives in.</summary>
    public string DatabaseName { get; set; } = "";

    /// <summary>Query Store <c>query_id</c> — half of the identity an operator needs to find the plan.</summary>
    public long QueryId { get; set; }

    /// <summary>Query Store <c>plan_id</c> — the forced plan itself.</summary>
    public long PlanId { get; set; }

    /// <summary>
    /// <c>plan_forcing_type_desc</c>: MANUAL (a person or tool forced it) or AUTO (Automatic Plan Correction did).
    /// Both are reported.
    /// </summary>
    public string ForcingType { get; set; } = "";

    /// <summary>
    /// <c>last_force_failure_reason_desc</c>, the engine's own words for why the plan could not be reproduced
    /// (NO_PLAN, NO_INDEX, INVALID_STARTING_JOIN_ORDER, ...). Carried into the alert body.
    /// </summary>
    public string FailureReason { get; set; } = "";

    /// <summary>How much the counter rose between the two samples — how many failures are NEW.</summary>
    public long FailureDelta { get; set; }

    /// <summary>The cumulative count as of the newer sample, for context on whether this is chronic.</summary>
    public long TotalFailures { get; set; }

    /// <summary>
    /// The newer sample's <c>collection_time</c> (collector's clock), the identity of this observation (#3579). The engine keeps the
    /// last stamp it alerted on per plan and does not re-fire it, whatever the cooldown.
    ///
    /// <para>Null never equals a remembered stamp, so only the cooldown rate-limits it. Both adapters always supply it.</para>
    /// </summary>
    public DateTime? ObservedAtUtc { get; set; }
}
