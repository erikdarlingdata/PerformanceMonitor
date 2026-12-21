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
/// A forced Query Store plan whose <c>force_failure_count</c> rose between the two most recent collections, the unit
/// the forced-plan-failure alert fires on (#2157). The read adapter returns only risen rows.
///
/// <para>The delta, not the level: <c>force_failure_count</c> is cumulative and travels with a restored database, so
/// an alert on the level would fire forever about failures on a machine the operator may not own. A rise means
/// the engine fails to reproduce the plan now, and the query silently falls back to the optimizer's plan.</para>
///
/// <para>A counter that drops (an unforce and re-force resets it) is a silent re-arm, not a failure.</para>
///
/// <para>A row carries its own identity (#3579). A rise stays true until the next collection, and the adapter re-reads
/// the same two rows on every alert pass in between. <see cref="ObservedAtUtc"/> lets the engine fire once per
/// observation rather than once per cooldown.</para>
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
    /// The <c>collection_time</c> of the newer sample (the collector's clock, not the alert sweep's), the identity of the
    /// observation this row reports (#3579). The same stamp for the same plan is the same observation, a newer one is a
    /// new rise. The engine keeps the last stamp it alerted on per plan and does not re-fire it regardless of cooldown.
    ///
    /// <para>Null never equals a remembered stamp, so every read counts as new and only the cooldown rate-limits it.
    /// Both adapters always supply it, because <c>collection_time</c> is NOT NULL in both stores.</para>
    /// </summary>
    public DateTime? ObservedAtUtc { get; set; }
}
